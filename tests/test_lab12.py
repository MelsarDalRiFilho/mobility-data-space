"""Verify the Lab 12 operational contracts without AWS credentials."""

import pytest

from infra.observability.lab12 import cloud_scope, deploy_role_spec, verify_quality
from infra.observability.terraform import check_changes
from infra.orchestration.lab10_plan import NAMES
from pipelines.incremental import control


@pytest.fixture
def plan():
    return {
        "lab": "12", "run_id": "sample12", "account": "123456789012",
        "bucket": "mobility-data-space-lab-us-east-2-a1b2c3d4",
        "prefix": "lab-tests/12/sample12/",
        "resources": {name: f"mobility-lab12-sample12-{name}" for name in NAMES},
        "artifacts": [],
        "initial_checkpoint": {"key": "lab-tests/12/sample12/checkpoint.json", "source": "checkpoint.json"},
    }


def test_guard_rejects_mutated_scope(plan):
    cloud_scope(plan)
    plan["initial_checkpoint"]["key"] = "lab-tests/10/sample10/checkpoint.json"
    with pytest.raises(ValueError, match="outside"):
        cloud_scope(plan)


def test_oidc_role_locks_repository_and_only_deletes_lockfile(plan):
    spec = deploy_role_spec(plan, "owner/mobility-data-space")
    conditions = spec["trust"]["Statement"][0]["Condition"]["StringEquals"]
    assert conditions["token.actions.githubusercontent.com:sub"] == "repo:owner/mobility-data-space:ref:refs/heads/main"
    assert conditions["token.actions.githubusercontent.com:aud"] == "sts.amazonaws.com"
    deletions = [item for item in spec["policy"]["Statement"] if item["Action"] == "s3:DeleteObject"]
    assert len(deletions) == 1 and deletions[0]["Resource"].endswith("monitoring.tfstate.tflock")
    assert "athena:" not in str(spec["policy"])


def test_immutable_github_subject_preserves_repository_and_branch_scope(plan):
    spec = deploy_role_spec(plan, "owner/mobility-data-space", "repo:owner@12/mobility-data-space@34")
    conditions = spec["trust"]["Statement"][0]["Condition"]["StringEquals"]
    assert conditions["token.actions.githubusercontent.com:sub"] == (
        "repo:owner@12/mobility-data-space@34:ref:refs/heads/main"
    )
    with pytest.raises(ValueError, match="exact GitHub repository"):
        deploy_role_spec(plan, "owner/mobility-data-space", "repo:owner@12/unrelated@34")


@pytest.mark.parametrize("actions", [["delete"], ["delete", "create"], ["create", "delete"]])
def test_terraform_cannot_delete_or_replace_alarms(actions):
    with pytest.raises(ValueError, match="Unexpected Terraform action"):
        check_changes({"resource_changes": [{
            "address": 'aws_cloudwatch_metric_alarm.pipeline["failures"]', "change": {"actions": actions},
        }]}, "monitoring")


def test_terraform_import_requires_no_changes():
    address = "aws_athena_workgroup.publisher"
    check_changes({"resource_changes": [{"address": address, "change": {"actions": ["no-op"]}}]}, "athena")
    with pytest.raises(ValueError, match="Unexpected Terraform action"):
        check_changes({"resource_changes": [{"address": address, "change": {"actions": ["update"]}}]}, "athena")


def test_quality_reconciles_and_rejects_different_counts():
    counters = {"input": 9, "silver": 7, "duplicate": 2, "quarantine": 0}
    checkpoint = {"days": {"2026-01-01": counters}}
    verify_quality(checkpoint)
    counters["duplicate"] = 1
    with pytest.raises(ValueError, match="reconcile"):
        verify_quality(checkpoint)
    counters["quarantine"] = 1
    with pytest.raises(ValueError, match="quarantined"):
        verify_quality(checkpoint)


def test_observation_uses_bounded_dimensions_and_omits_payload(monkeypatch, capsys):
    import json

    monkeypatch.setenv("LAB_OBSERVABILITY", "sample12")
    monkeypatch.setattr(control, "process", lambda _event: ({"action": "published"}, 0))
    event = {"operation": "promote", "attempt": "attempt", "request": {"request_id": "test", "payload": "hidden"}}
    assert control.handle(event, None) == {"action": "published"}
    log = json.loads(capsys.readouterr().out)
    assert log["_aws"]["CloudWatchMetrics"][0]["Dimensions"] == [["RunId"]]
    assert log["request_id"] == "test" and log["QuarantinedRecords"] == 0
    assert "hidden" not in str(log)

    def fail(_event):
        raise ValueError("private context")

    monkeypatch.setattr(control, "process", fail)
    with pytest.raises(ValueError, match="private context"):
        control.handle(event, None)
    log = json.loads(capsys.readouterr().out)
    assert log["outcome"] == "failed"
    assert "_aws" not in log and "private context" not in str(log)
