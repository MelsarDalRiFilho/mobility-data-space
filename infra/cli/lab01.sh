#!/usr/bin/env bash
set -euo pipefail

usage() {
  cat <<'USAGE'
Usage: bash infra/cli/lab01.sh check | identity | plan | provision --execute

check     Report local tool versions.
identity  Validate the configured AWS profile and inspect the STS identity.
plan      Verify the expected account and check that the proposed bucket is new.
provision --execute
          Create and verify the approved bucket, then run a PUT/GET smoke test.

AWS commands require AWS_PROFILE and AWS_REGION. Plan and provision also
require MOBILITY_AWS_ACCOUNT_ID and MOBILITY_DATA_LAKE_BUCKET.
USAGE
}

fail() {
  printf 'ERROR: %s\n' "$*" >&2
  exit 1
}

check_aws_cli() {
  local version
  version=$(aws --version 2>&1) || fail 'AWS CLI is required.'
  [[ "$version" == aws-cli/2.* ]] || fail 'AWS CLI v2 is required.'
  printf '%s\n' "$version"
}

check_environment() {
  local utility
  check_aws_cli
  python3 --version
  git --version
  bash --version
  make --version
  jq --version
  for utility in mktemp sha256sum; do
    command -v "$utility" >/dev/null || fail "$utility is required."
  done
}

configure_target() {
  profile=${AWS_PROFILE:?Set AWS_PROFILE to the approved AWS CLI profile}
  region=${AWS_REGION:?Set AWS_REGION to the approved AWS region}
  expected_account=${MOBILITY_AWS_ACCOUNT_ID:-}

  [[ "$region" =~ ^[a-z]{2}(-[a-z]+)+-[0-9]+$ ]] || fail 'Invalid AWS region format.'
  if [[ -n "$expected_account" && ! "$expected_account" =~ ^[0-9]{12}$ ]]; then
    fail 'MOBILITY_AWS_ACCOUNT_ID must contain 12 digits.'
  fi

  aws_args=(--profile "$profile" --region "$region" --no-cli-pager)
  export AWS_IGNORE_CONFIGURED_ENDPOINT_URLS=true
  export AWS_RETRY_MODE=standard AWS_MAX_ATTEMPTS=3
}

validate_identity() {
  local profiles configured_region identity account arn

  profiles=$(aws configure list-profiles) || fail 'Could not list AWS profiles.'
  if ! grep -Fxq -- "$profile" <<< "$profiles"; then
    fail "AWS profile '$profile' is not configured."
  fi
  configured_region=$(aws configure get region --profile "$profile") || configured_region='unset'
  printf 'profile=%s configured_region=%s request_region=%s\n' "$profile" "$configured_region" "$region"

  identity=$(aws "${aws_args[@]}" sts get-caller-identity --query '[Account, Arn]' --output text) ||
    fail 'STS identity verification failed.'
  IFS=$'\t' read -r account arn <<< "$identity"
  [[ "$account" =~ ^[0-9]{12}$ && "$arn" == arn:* ]] || fail 'Invalid identity returned by STS.'
  [[ "$arn" != *:root ]] || fail 'The root identity cannot be used for this lab.'
  if [[ -z "$expected_account" ]]; then
    printf 'identity=discovered account_suffix=%s\n' "${account: -4}"
  elif [[ "$account" == "$expected_account" ]]; then
    printf 'identity=verified account_suffix=%s\n' "${account: -4}"
  else
    fail 'Authenticated account does not match MOBILITY_AWS_ACCOUNT_ID.'
  fi
}

configure_bucket() {
  [[ -n "$expected_account" ]] || fail 'Set MOBILITY_AWS_ACCOUNT_ID before planning or provisioning.'
  bucket=${MOBILITY_DATA_LAKE_BUCKET:?Set MOBILITY_DATA_LAKE_BUCKET to the approved bucket name}
  [[ "$bucket" =~ ^mobility-data-space-lab-[a-z0-9-]+[a-z0-9]$ && ${#bucket} -le 63 ]] ||
    fail 'Use a unique bucket name with the mobility-data-space-lab- prefix.'
  bucket_args=(--bucket "$bucket" --expected-bucket-owner "$expected_account")
}

check_bucket_is_new() {
  local existing result
  existing=$(aws "${aws_args[@]}" s3api list-buckets --page-size 100 --prefix "$bucket" --output json) ||
    fail 'Could not check the account bucket inventory.'
  jq -e --arg bucket "$bucket" 'all(.Buckets[]; .Name != $bucket)' <<< "$existing" >/dev/null ||
    fail 'Bucket already exists in this account or inventory could not be verified.'

  if result=$(aws "${aws_args[@]}" s3api head-bucket "${bucket_args[@]}" 2>&1); then
    fail 'Bucket already exists.'
  fi
  if [[ "$result" != *'(404) when calling the HeadBucket operation'* ]]; then
    printf '%s\n' "$result" >&2
    fail 'Bucket availability is uncertain. Review the error before continuing.'
  fi
  printf 'bucket=%s region=%s availability=checked\n' "$bucket" "$region"
}

verify_bucket_region() {
  local actual_region
  actual_region=$(aws "${aws_args[@]}" s3api head-bucket "${bucket_args[@]}"     --query BucketRegion --output text) || fail 'Bucket ownership or region could not be verified.'
  [[ "$actual_region" == "$region" ]] || fail "Bucket is in '$actual_region', expected '$region'."
}

configure_bucket_controls() {
  local actual_tags
  aws "${aws_args[@]}" s3api put-public-access-block "${bucket_args[@]}"     --public-access-block-configuration     'BlockPublicAcls=true,IgnorePublicAcls=true,BlockPublicPolicy=true,RestrictPublicBuckets=true'
  aws "${aws_args[@]}" s3api put-bucket-encryption "${bucket_args[@]}"     --server-side-encryption-configuration     '{"Rules":[{"ApplyServerSideEncryptionByDefault":{"SSEAlgorithm":"AES256"}}]}'
  aws "${aws_args[@]}" s3api put-bucket-tagging "${bucket_args[@]}" --tagging "$tags"

  aws "${aws_args[@]}" s3api get-public-access-block "${bucket_args[@]}" --output json |
    jq -e '.PublicAccessBlockConfiguration |
      .BlockPublicAcls and .IgnorePublicAcls and .BlockPublicPolicy and .RestrictPublicBuckets' >/dev/null
  aws "${aws_args[@]}" s3api get-bucket-encryption "${bucket_args[@]}" --output json |
    jq -e '.ServerSideEncryptionConfiguration.Rules[0].ApplyServerSideEncryptionByDefault.SSEAlgorithm == "AES256"' >/dev/null
  aws "${aws_args[@]}" s3api get-bucket-ownership-controls "${bucket_args[@]}" --output json |
    jq -e '.OwnershipControls.Rules[0].ObjectOwnership == "BucketOwnerEnforced"' >/dev/null
  actual_tags=$(aws "${aws_args[@]}" s3api get-bucket-tagging "${bucket_args[@]}" --output json)
  jq -e --argjson expected "$tags" '
    (.TagSet | sort_by(.Key)) == ($expected.TagSet | sort_by(.Key))
  ' <<< "$actual_tags" >/dev/null
  printf 'bucket=%s controls=verified encryption=SSE-S3 public_access=blocked ownership=bucket_owner_enforced\n' "$bucket"
}

smoke_test() {
  local object_key expected_digest actual_digest
  test_dir=$(mktemp -d)
  object_key="lab-tests/01/${test_dir##*/}.txt"
  printf 'mobility-data-space lab 01\n' > "$test_dir/expected.txt"
  printf 'bucket=%s smoke_test_key=%s\n' "$bucket" "$object_key"

  aws "${aws_args[@]}" s3api put-object "${bucket_args[@]}"     --key "$object_key" --body "$test_dir/expected.txt" --if-none-match '*' --output json |
    jq -e '.ServerSideEncryption == "AES256"' >/dev/null
  aws "${aws_args[@]}" s3api get-object "${bucket_args[@]}"     --key "$object_key" --output json "$test_dir/actual.txt" |
    jq -e '.ServerSideEncryption == "AES256"' >/dev/null

  expected_digest=$(sha256sum < "$test_dir/expected.txt")
  actual_digest=$(sha256sum < "$test_dir/actual.txt")
  [[ "$expected_digest" == "$actual_digest" ]] || fail 'Downloaded content differs from the source.'
  printf 'smoke_test=passed sha256=%s\n' "${expected_digest%% *}"
}

provision_bucket() {
  local -a create_location=()
  if [[ "$region" != us-east-1 ]]; then
    create_location=(--create-bucket-configuration "LocationConstraint=$region")
  fi
  tags='{"TagSet":[{"Key":"project","Value":"mobility-data-space"},{"Key":"environment","Value":"lab"},{"Key":"managed-by","Value":"aws-cli"},{"Key":"lab","Value":"01"}]}'

  # CreateBucket can succeed on an existing owned bucket in us-east-1.
  if ! AWS_MAX_ATTEMPTS=1 aws "${aws_args[@]}" s3api create-bucket     --bucket "$bucket" "${create_location[@]}" >/dev/null; then
    fail "Bucket creation failed or is uncertain. Reconcile '$bucket' before retrying."
  fi

  printf 'bucket=%s region=%s status=created\n' "$bucket" "$region"
  trap 'printf "Provisioning did not finish. Reconcile bucket %s and any logged smoke-test key before retrying.\n" "$bucket" >&2' EXIT
  verify_bucket_region
  configure_bucket_controls
  smoke_test
  cleanup_local_test_files
  trap - EXIT
}

cleanup_local_test_files() {
  rm -f -- "$test_dir/expected.txt" "$test_dir/actual.txt"
  rmdir -- "$test_dir"
}

case "${1:-}" in
  check)
    [[ $# -eq 1 ]] || fail 'Unexpected argument for check.'
    check_environment
    ;;
  identity)
    [[ $# -eq 1 ]] || fail 'Unexpected argument for identity.'
    configure_target
    validate_identity
    ;;
  plan | provision)
    if [[ "$1" == provision ]]; then
      [[ $# -eq 2 && "${2:-}" == --execute ]] || fail 'Provision requires --execute and prior AWS authorization.'
    else
      [[ $# -eq 1 ]] || fail 'Unexpected argument for plan.'
    fi
    for utility in jq mktemp sha256sum; do
      command -v "$utility" >/dev/null || fail "$utility is required."
    done
    configure_target
    configure_bucket
    validate_identity
    check_bucket_is_new
    if [[ "$1" == provision ]]; then
      provision_bucket
    fi
    ;;
  -h | --help)
    usage
    ;;
  *)
    usage >&2
    exit 2
    ;;
esac
