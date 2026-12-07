"""Exercise the Lab 11 plan and authorization verifier without AWS."""

import json

import pytest

from infra.lakeformation import lab11
from infra.lakeformation.lab11_plan import (
    CONSUMERS, FLEET, ROUTE, SCAN_LIMIT, build_plan, consumer_policy, filter_definition,
    fleet_proof, workgroup,
)
from pipelines.bronze.lab05 import AwsError


@pytest.fixture
def plan(tmp_path):
    (tmp_path / "plan.json").write_text(json.dumps({
        "account": "123456789012", "bucket": "mobility-data-space-lab-us-east-2-a1b2c3d4",
    }))
    for name in ("orchestration-summary", "streaming-summary", "final-checkpoint"):
        (tmp_path / f"{name}.json").write_text('{"verified":true}')
    return build_plan(tmp_path, "check11")


def test_plan_rejects_invalid_run_and_missing_evidence(tmp_path):
    with pytest.raises(ValueError, match="Run ID"):
        build_plan(tmp_path, "../name")
    with pytest.raises(FileNotFoundError):
        build_plan(tmp_path, "check11")


def test_consumer_results_are_scoped_to_their_workgroup_and_prefix(plan):
    groups = [workgroup(plan, name) for name in CONSUMERS]
    assert len({group["Name"] for group in groups}) == len(CONSUMERS)
    assert {group["Configuration"]["BytesScannedCutoffPerQuery"] for group in groups} == {SCAN_LIMIT}
    for name in CONSUMERS:
        document = consumer_policy(plan, name)
        serialized = json.dumps(document)
        assert f"/results/{name}/*" in serialized
        assert "/data/" not in serialized
        assert "s3:GetObject" in serialized
        assert "glue:UpdateTable" not in serialized


def test_row_filter_and_column_allowlist_match_contract(plan):
    north = filter_definition(plan, "north", CONSUMERS["north"])
    south = filter_definition(plan, "south", CONSUMERS["south"])
    municipality = filter_definition(plan, "municipality", CONSUMERS["municipality"])
    assert north["TableName"] == south["TableName"] == FLEET
    assert north["RowFilter"]["FilterExpression"] == "operator_id = 'operator-01'"
    assert south["RowFilter"]["FilterExpression"] == "operator_id = 'operator-02'"
    assert "quality_status" not in north["ColumnNames"]
    assert municipality["TableName"] == ROUTE
    assert {"vehicle_id", "operator_id"}.isdisjoint(municipality["ColumnNames"])
    assert fleet_proof(CONSUMERS["manufacturer"]) == [["diesel-a", "0.2000", "0.0840"]]
    assert fleet_proof(CONSUMERS["energy"]) == [["2026-01-01", "0.1785"], ["2026-01-02", None]]


@pytest.mark.parametrize("reason, known_table, accepted", [
    ("Insufficient Lake Formation permission(s) on table", None, True),
    ("COLUMN_NOT_FOUND: column cannot be resolved or requester is not authorized", None, True),
    ("SYNTAX_ERROR: unexpected input", None, False),
    ("TABLE_NOT_FOUND: Table 'awsdatacatalog.mobility_lab11_check11.route_daily_kpi' does not exist", ROUTE, True),
    ("TABLE_NOT_FOUND: Table 'awsdatacatalog.mobility_lab11_check11.route_daily_kpi' does not exist", None, False),
    ("TABLE_NOT_FOUND: Table 'awsdatacatalog.mobility_lab11_check11.typo' does not exist", ROUTE, False),
])
def test_denial_requires_permission_evidence(plan, tmp_path, monkeypatch, reason, known_table, accepted):
    runner = lab11.QueryRunner(plan, tmp_path, "north", False)
    config = runner.group["Configuration"]
    monkeypatch.setattr(runner, "call", lambda *args, **kwargs: {"QueryExecutionId": "id"})
    monkeypatch.setattr(runner, "await_execution", lambda _: {
        "Status": {"State": "FAILED", "StateChangeReason": reason},
        "Statistics": {}, "WorkGroup": runner.group["Name"], "EngineVersion": {
            "EffectiveEngineVersion": lab11.ENGINE,
        },
        "ResultConfiguration": {"OutputLocation": config["ResultConfiguration"]["OutputLocation"]},
    })
    action = {"denied": True, "known_table": known_table}
    if accepted:
        assert runner.run("restricted", "SELECT quality_status FROM fleet_daily_kpi", **action) == []
    else:
        with pytest.raises(ValueError, match=reason.split(":")[0]):
            runner.run("restricted", "SELECT quality_status FROM fleet_daily_kpi", **action)
    assert json.loads((tmp_path / "north-restricted.json").read_text())["passed"] is accepted


def test_direct_s3_error_must_be_access_denied(plan, monkeypatch):
    class Runner:
        credentials = {"SessionToken": "temporary"}

        def run(self, name, sql, **options):
            if name == "allowed":
                return lab11.ROUTE_PROOF
            assert options["denied"]
            return []

    def missing(*args, **kwargs):
        raise AwsError("(404) when calling the HeadObject operation")

    monkeypatch.setattr(lab11, "aws", missing)
    with pytest.raises(AwsError, match="404"):
        lab11.prove(plan, Runner(), "municipality", CONSUMERS["municipality"], "data/part.parquet")
