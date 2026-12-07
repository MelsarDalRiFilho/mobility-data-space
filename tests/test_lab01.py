"""Exercise the LAB 01 CLI with a local stand-in for AWS."""

import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "infra/cli/lab01.sh"
FIXTURE = ROOT / "tests/fixtures/lab01_aws.py"


class Lab01Test(unittest.TestCase):
    def run_lab(
        self,
        *args: str,
        scenario: str = "normal",
        region: str = "us-east-2",
    ) -> tuple[subprocess.CompletedProcess[str], list[dict]]:
        with tempfile.TemporaryDirectory(prefix="mobility-lab01-test-") as tmp:
            state = Path(tmp)
            mock_aws = state / "aws"
            shutil.copyfile(FIXTURE, mock_aws)
            mock_aws.chmod(0o700)
            env = {
                **os.environ,
                "PATH": f"{state}{os.pathsep}{os.environ['PATH']}",
                "TMPDIR": tmp,
                "LAB01_TEST_STATE": tmp,
                "LAB01_TEST_SCENARIO": scenario,
                "AWS_PROFILE": "mobility-lab",
                "AWS_REGION": region,
                "MOBILITY_AWS_ACCOUNT_ID": "111111111111",
                "MOBILITY_DATA_LAKE_BUCKET": f"mobility-data-space-lab-{region}-fixture",
            }
            run = subprocess.run(
                ["bash", str(SCRIPT), *args], env=env, text=True,
                capture_output=True, check=False, timeout=15,
            )
            trace = state / "calls.jsonl"
            calls = [json.loads(line) for line in trace.read_text().splitlines()] if trace.exists() else []
            return run, calls

    def assert_no_writes(self, calls: list[dict]) -> None:
        for call in calls:
            for arg in call["args"]:
                self.assertFalse(arg == "create-bucket" or arg.startswith(("put-", "delete-")), call)

    def test_identity_with_expected_account(self) -> None:
        run, calls = self.run_lab("identity")
        self.assertEqual(run.returncode, 0, run.stderr)
        self.assertIn("identity=verified account_suffix=1111", run.stdout)
        self.assertNotIn("111111111111", run.stdout)
        self.assert_no_writes(calls)

    def test_bad_identity_stops_before_s3(self) -> None:
        for scenario in ("missing_profile", "wrong_account", "root"):
            with self.subTest(scenario=scenario):
                run, calls = self.run_lab("provision", "--execute", scenario=scenario)
                self.assertNotEqual(run.returncode, 0)
                self.assertFalse(any("s3api" in call["args"] for call in calls))

    def test_plan_is_read_only(self) -> None:
        run, calls = self.run_lab("plan")
        self.assertEqual(run.returncode, 0, run.stderr)
        self.assertIn("availability=checked", run.stdout)
        self.assert_no_writes(calls)

    def test_provision_requires_execute(self) -> None:
        run, calls = self.run_lab("provision")
        self.assertNotEqual(run.returncode, 0)
        self.assertEqual(calls, [])

    def test_existing_or_ambiguous_bucket_is_preserved(self) -> None:
        for scenario in ("existing_owned", "existing_unlisted", "head_denied"):
            with self.subTest(scenario=scenario):
                run, calls = self.run_lab("provision", "--execute", scenario=scenario)
                self.assertNotEqual(run.returncode, 0)
                self.assert_no_writes(calls)

    def test_create_bucket_and_smoke_test(self) -> None:
        for region in ("us-east-1", "us-east-2"):
            with self.subTest(region=region):
                run, calls = self.run_lab("provision", "--execute", region=region)
                self.assertEqual(run.returncode, 0, run.stderr)
                self.assertIn("controls=verified", run.stdout)
                self.assertRegex(run.stdout, r"smoke_test=passed sha256=[0-9a-f]{64}")
                create, = [call for call in calls if "create-bucket" in call["args"]]
                self.assertEqual(create["attempts"], "1")
                if region == "us-east-1":
                    self.assertNotIn("--create-bucket-configuration", create["args"])
                else:
                    self.assertIn(f"LocationConstraint={region}", create["args"])
                upload, = [call["args"] for call in calls if "put-object" in call["args"]]
                self.assertIn("--if-none-match", upload)
                self.assertIn("--expected-bucket-owner", upload)

    def test_uncertain_creation_stops_configuration(self) -> None:
        run, calls = self.run_lab("provision", "--execute", scenario="uncertain_create")
        self.assertNotEqual(run.returncode, 0)
        self.assertIn("Reconcile", run.stderr)
        self.assertEqual(sum("create-bucket" in call["args"] for call in calls), 1)
        self.assertFalse(any("put-public-access-block" in call["args"] for call in calls))

    def test_bucket_control_failures_stop_upload(self) -> None:
        for scenario in ("wrong_region", "encryption_denied", "public_access_mismatch"):
            with self.subTest(scenario=scenario):
                run, calls = self.run_lab("provision", "--execute", scenario=scenario)
                self.assertNotEqual(run.returncode, 0)
                self.assertIn("Reconcile bucket", run.stderr)
                self.assertFalse(any("put-object" in call["args"] for call in calls))

    def test_body_mismatch_fails_smoke_test_and_preserves_object(self) -> None:
        run, calls = self.run_lab("provision", "--execute", scenario="body_mismatch")
        self.assertNotEqual(run.returncode, 0)
        self.assertIn("Downloaded content differs", run.stderr)
        self.assertNotIn("smoke_test=passed", run.stdout)
        self.assertFalse(any("delete-object" in call["args"] for call in calls))


if __name__ == "__main__":
    unittest.main()
