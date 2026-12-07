#!/usr/bin/env bash
set -euo pipefail
umask 077

usage() {
  cat <<'USAGE'
Usage: bash infra/cli/lab03.sh plan RUN_ID
       bash infra/cli/lab03.sh provision RUN_ID --execute
       bash infra/cli/lab03.sh verify RUN_ID CA_FILE --execute

All commands require MOBILITY_AWS_ACCOUNT_ID and use us-east-2.
Provisioning and verification require separate AWS authorization and AWS_PROFILE=mobility-lab.
The local plan uses no AWS calls. Run IDs use 6 to 16 lowercase letters or digits.
USAGE
}

fail() {
  jq -cn --arg error "$*" '{event:"lab03_failed", error:$error}' >&2
  exit 1
}

aws_iot() {
  aws --profile "$AWS_PROFILE" --region "$region" --no-cli-pager --no-cli-auto-prompt \
    --cli-connect-timeout 5 --cli-read-timeout 15 iot "$@"
}

aws_change() {
  AWS_MAX_ATTEMPTS=1 aws_iot "$@" --output json
}

validate_target() {
  [[ ${AWS_PROFILE:-} == mobility-lab ]] || fail 'Set AWS_PROFILE=mobility-lab.'
  [[ ${AWS_REGION:-} == "$region" ]] || fail "Set AWS_REGION=$region."
  export AWS_IGNORE_CONFIGURED_ENDPOINT_URLS=true AWS_RETRY_MODE=standard AWS_MAX_ATTEMPTS=3
  local configured_region
  configured_region=$(aws configure get region --profile "$AWS_PROFILE") ||
    fail 'The AWS profile needs a configured region.'
  [[ "$configured_region" == "$region" ]] || fail 'The AWS profile is configured for a different region.'
  bash "$root/infra/cli/lab01.sh" identity >&2
}

ensure_absent() {
  local response
  if response=$(AWS_CLI_ERROR_FORMAT=legacy aws_iot "$@" 2>&1); then
    fail "Resource already exists for $*. Pick a new run ID after reviewing the inventory."
  fi
  if [[ "$response" != *'(ResourceNotFoundException) when calling'* ]]; then
    printf '%s\n' "$response" >&2
    fail "Resource availability could not be verified for $*."
  fi
}

configure_identity() {
  local identity=$1 id name thing attributes cert_arn cert_id directory
  id=$(jq -er '.client_id' <<< "$identity")
  name=$(jq -er '.policy_name' <<< "$identity")
  thing=$(jq -r '.thing_name // empty' <<< "$identity")
  directory="$state/$id"
  mkdir -- "$directory"
  if [[ -n "$thing" ]]; then
    attributes=$(jq -c '{attributes:{operator_id, vehicle_id}}' <<< "$identity")
    aws_change create-thing --thing-name "$thing" --attribute-payload "$attributes" > "$directory/thing.json"
    aws_change add-thing-to-thing-group --thing-name "$thing" --thing-group-name "$group" >/dev/null
  fi

  jq -c '.policy' <<< "$identity" > "$directory/policy.json"
  aws_change create-policy --policy-name "$name" --policy-document "file://$directory/policy.json" \
    --tags "${tags[@]}" > "$directory/policy-created.json"
  openssl req -new -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -subj "/CN=$id" \
    -keyout "$directory/private.key" -out "$directory/request.csr" 2> "$directory/openssl.log"
  aws_change create-certificate-from-csr --certificate-signing-request "file://$directory/request.csr" \
    --no-set-as-active > "$directory/certificate-created.json"
  cert_arn=$(jq -er '.certificateArn | strings | select(length > 0)' "$directory/certificate-created.json")
  cert_id=$(jq -er '.certificateId | strings | select(length > 0)' "$directory/certificate-created.json")
  [[ "$cert_id" =~ ^[a-f0-9]{64}$ && "$cert_arn" == "arn:aws:iot:$region:$account:cert/$cert_id" ]] ||
    fail 'Certificate ARN does not match the verified AWS target.'
  jq -er '.certificatePem | strings | select(length > 0)' "$directory/certificate-created.json" \
    > "$directory/certificate.pem"
  local certificate_key csr_key
  certificate_key=$(openssl x509 -in "$directory/certificate.pem" -noout -pubkey)
  csr_key=$(openssl req -in "$directory/request.csr" -noout -pubkey)
  [[ "$certificate_key" == "$csr_key" ]] || fail 'Registered certificate does not match the CSR.'

  if [[ -n "$thing" ]]; then
    aws_change attach-thing-principal --thing-name "$thing" --principal "$cert_arn" \
      --thing-principal-type EXCLUSIVE_THING >/dev/null
  fi
  aws_change attach-policy --policy-name "$name" --target "$cert_arn" >/dev/null
  aws_change update-certificate --certificate-id "$cert_id" --new-status ACTIVE >/dev/null
  aws_iot describe-certificate --certificate-id "$cert_id" --output json > "$directory/certificate-status.json"
  jq -e '.certificateDescription.status == "ACTIVE"' "$directory/certificate-status.json" >/dev/null
  aws_iot list-attached-policies --target "$cert_arn" --output json > "$directory/attached-policies.json"
  jq -e --arg name "$name" '[.policies[].policyName] == [$name]' "$directory/attached-policies.json" >/dev/null
  if [[ -n "$thing" ]]; then
    aws_iot list-thing-principals-v2 --thing-name "$thing" --output json > "$directory/thing-principals.json"
    jq -e --arg arn "$cert_arn" '.thingPrincipalObjects == [{principal:$arn, thingPrincipalType:"EXCLUSIVE_THING"}]' \
      "$directory/thing-principals.json" >/dev/null
  fi
  jq -cn --arg client_id "$id" '{event:"iot_identity_created", $client_id}'
}

case ${1:-} in
  -h|--help) usage; exit 0 ;;
  plan) [[ $# -eq 2 ]] || { usage >&2; exit 2; } ;;
  provision) [[ $# -eq 3 && ${3:-} == --execute ]] || { usage >&2; exit 2; } ;;
  verify) [[ $# -eq 4 && ${4:-} == --execute ]] || { usage >&2; exit 2; } ;;
  *) usage >&2; exit 2 ;;
esac

command -v jq >/dev/null || { printf 'jq is required.\n' >&2; exit 1; }
root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd)
python=${MOBILITY_LAB03_PYTHON:-"$root/.venv/bin/python"}
export PYTHONPATH="$root/simulator/src"
region=us-east-2
account=${MOBILITY_AWS_ACCOUNT_ID:?Set the expected 12-digit AWS account ID}
run_id=$2
plan=$("$python" -m mobility_simulator.iot_plan --account "$account" --run-id "$run_id")
if [[ "$1" == plan ]]; then
  printf '%s\n' "$plan"
  exit 0
fi

state="$root/.certificates/lab03/$run_id"
if [[ "$1" == verify ]]; then
  [[ -f "$state/provisioned" && -r "$3" ]] || fail 'Completed provisioning and a readable CA file are required.'
  jq -e --argjson expected "$plan" '. == $expected' "$state/plan.json" >/dev/null ||
    fail 'The saved plan does not match the requested account and run.'
  validate_target
  exec 9>"$state/verify.lock"
  flock -n 9 || fail 'A verification is already using the MQTT client IDs for this run.'
  exec timeout 180s "$python" -m mobility_simulator.iot_verify --state "$state" --ca "$3"
fi

[[ ! -e "$state" && ! -L "$state" ]] || fail 'Run directory already exists. Reconcile any prior resources before retrying.'
validate_target
group=$(jq -er '.group_name' <<< "$plan")
ensure_absent describe-thing-group --thing-group-name "$group"
identities=$(jq -c '.vehicles[], .observer' <<< "$plan")
while IFS= read -r identity; do
  thing=$(jq -r '.thing_name // empty' <<< "$identity")
  [[ -z "$thing" ]] || ensure_absent describe-thing --thing-name "$thing"
  ensure_absent get-policy --policy-name "$(jq -er '.policy_name' <<< "$identity")"
done <<< "$identities"

command -v openssl >/dev/null || fail 'OpenSSL is required.'
mkdir -p -- "$root/.certificates/lab03"
mkdir -- "$state" || fail 'Run directory already exists. Reconcile any prior resources before retrying.'
printf '%s\n' "$plan" > "$state/plan.json"
trap 'status=$?; if (( status != 0 )); then
  jq -cn --arg directory "$state" '\''{event:"iot_provisioning_incomplete", $directory}'\'' >&2
fi' EXIT
tags=(Key=project,Value=mobility-data-space Key=environment,Value=lab Key=managed-by,Value=aws-cli Key=lab,Value=03)
aws_change create-thing-group --thing-group-name "$group" --tags "${tags[@]}" > "$state/group.json"
while IFS= read -r identity; do
  configure_identity "$identity"
done <<< "$identities"
aws_iot list-things-in-thing-group --thing-group-name "$group" --output json > "$state/group-members.json"
jq -e --argjson expected "$plan" '(.things | sort) == ([$expected.vehicles[].thing_name] | sort)' \
  "$state/group-members.json" >/dev/null

# The first DescribeEndpoint request can create the account's endpoint.
AWS_MAX_ATTEMPTS=1 aws_iot describe-endpoint --endpoint-type iot:Data-ATS --query endpointAddress --output text \
  > "$state/endpoint.txt"
[[ $(< "$state/endpoint.txt") =~ ^[a-z0-9]+-ats\.iot\.us-east-2\.amazonaws\.com$ ]] ||
  fail 'AWS returned an unexpected IoT endpoint.'
touch -- "$state/provisioned"
jq -cn --arg directory "$state" '{event:"iot_provisioning_completed", $directory}'
