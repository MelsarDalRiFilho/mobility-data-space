import json
import os
from pathlib import Path
import shutil
import stat
import subprocess
import sys

import pytest

ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture
def local_lab(tmp_path: Path):
    scripts = tmp_path / "infra/cli"
    scripts.mkdir(parents=True)
    for name in ("lab01.sh", "lab03.sh"):
        shutil.copy(ROOT / "infra/cli" / name, scripts / name)
    for name in ("simulator", "schemas"):
        (tmp_path / name).symlink_to(ROOT / name, target_is_directory=True)
    aws = tmp_path / "aws"
    shutil.copy(ROOT / "tests/fixtures/lab03_aws.py", aws)
    aws.chmod(0o755)
    calls = tmp_path / "calls.log"

    def run(*args: str, scenario: str = "success") -> subprocess.CompletedProcess:
        return subprocess.run(
            ["bash", str(scripts / "lab03.sh"), *args], cwd=tmp_path,
            env={
                **os.environ, "AWS_PROFILE": "mobility-lab", "AWS_REGION": "us-east-2",
                "MOBILITY_AWS_ACCOUNT_ID": "123456789012", "MOBILITY_LAB03_PYTHON": sys.executable,
                "PATH": f"{tmp_path}:{os.environ['PATH']}", "LAB03_TEST_SCENARIO": scenario,
                "LAB03_TEST_CALLS": str(calls),
            },
            capture_output=True, text=True, timeout=20,
        )

    return run, calls, tmp_path / ".certificates/lab03/testrun"


def test_local_plan_and_execution_gate_make_no_aws_iot_calls(local_lab) -> None:
    run, calls, state = local_lab
    plan = run("plan", "testrun")
    assert plan.returncode == 0, plan.stderr
    assert len(json.loads(plan.stdout)["vehicles"]) == 2
    assert run("provision", "testrun").returncode == 2
    assert run("verify", "testrun", "ca.pem").returncode == 2
    assert not calls.exists()
    assert not state.exists()


@pytest.mark.parametrize("scenario", ["existing", "denied", "wrong_account"])
def test_provisioning_stops_before_mutations_when_target_is_uncertain(local_lab, scenario: str) -> None:
    run, calls, state = local_lab
    result = run("provision", "testrun", "--execute", scenario=scenario)
    assert result.returncode != 0
    assert not state.exists()
    assert not calls.exists() or calls.read_text() == "describe-thing-group 3\n"


def test_provisioning_records_exclusive_associations_and_protects_keys(local_lab) -> None:
    run, calls, state = local_lab
    result = run("provision", "testrun", "--execute")
    assert result.returncode == 0, result.stderr
    history = calls.read_text().splitlines()
    assert history.count("create-thing 1") == 2
    assert history.count("create-policy 1") == 3
    assert history.count("create-certificate-from-csr 1") == 3
    assert history.count("attach-thing-principal 1") == 2
    assert history[-1] == "describe-endpoint 1"
    assert (state / "provisioned").exists()
    keys = list(state.glob("*/private.key"))
    assert len(keys) == 3
    assert all(stat.S_IMODE(path.stat().st_mode) == 0o600 for path in keys)
    assert stat.S_IMODE(state.stat().st_mode) == 0o700
    assert "PRIVATE KEY" not in result.stdout + result.stderr


def test_provisioning_preserves_partial_state_without_repeating_certificate_creation(local_lab) -> None:
    run, calls, state = local_lab
    result = run("provision", "testrun", "--execute", scenario="uncertain_certificate")
    assert result.returncode != 0
    assert "iot_provisioning_incomplete" in result.stderr
    assert not (state / "provisioned").exists()
    assert len(list(state.glob("*/request.csr"))) == 1
    assert calls.read_text().splitlines()[-1] == "create-certificate-from-csr 1"
    assert run("provision", "testrun", "--execute").returncode != 0
    assert calls.read_text().count("create-certificate-from-csr") == 1
