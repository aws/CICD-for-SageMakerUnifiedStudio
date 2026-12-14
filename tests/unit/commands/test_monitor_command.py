"""Unit tests for monitor command exit codes."""

import pytest
import typer
from typer.testing import CliRunner
from unittest.mock import patch, MagicMock

from smus_cicd.cli import app


class TestMonitorCommandExitCodes:
    """Test exit codes for monitor command failure scenarios."""

    def setup_method(self):
        """Set up test fixtures."""
        self.runner = CliRunner()

    def test_invalid_manifest_returns_exit_code_1(self):
        """Test that monitor command returns exit code 1 when manifest file is invalid."""
        result = self.runner.invoke(app, ["monitor", "--manifest", "nonexistent.yaml"])

        # Verify exit code 1
        assert result.exit_code == 1

    def test_invalid_target_returns_exit_code_1(self):
        """Test that monitor command returns exit code 1 when target doesn't exist."""
        # Create a temporary valid manifest file
        import tempfile
        import os

        manifest_content = """
applicationName: test-pipeline

content:
  workflows:
    - workflowName: test-workflow
      connectionName: default.workflow_serverless

stages:
  dev:
    domain:
      name: test-domain
      region: ${DEV_DOMAIN_REGION:us-east-1}
    stage: DEV
    project:
      name: dev-project
"""

        with tempfile.NamedTemporaryFile(mode="w", suffix=".yaml", delete=False) as f:
            f.write(manifest_content)
            temp_file = f.name

        try:
            result = self.runner.invoke(
                app, ["monitor", "--manifest", temp_file, "--targets", "nonexistent"]
            )

            # Verify exit code 1
            assert result.exit_code == 1
            assert "Target 'nonexistent' not found" in result.stderr
        finally:
            os.unlink(temp_file)


def test_check_status_changes_uses_same_key_as_table_monitor():
    """_monitor_airflow_serverless_workflows stores live state under the project
    name; _check_status_changes must look it up under the same key, even when
    the stage name differs from the project name."""
    from smus_cicd.commands import monitor

    manifest = MagicMock()
    manifest.application_name = "App"
    stage = MagicMock()
    stage.project.name = "proj"
    manifest.stages = {"stage-x": stage}
    wf = {
        "workflow_arn": "arn:wf",
        "name": "wf1",
        "tags": {"Pipeline": "App", "Target": "proj"},
    }
    previous_states = {"proj:wf1:run-12345678": "RUNNING"}
    run = {"run_id": "run-12345678", "status": "SUCCESS"}
    with patch.object(
        monitor.ApplicationManifest, "from_file", return_value=manifest
    ), patch.object(
        monitor, "build_domain_config", return_value={"region": "r"}
    ), patch.object(
        monitor, "target_uses_serverless_airflow", return_value=True
    ), patch(
        "smus_cicd.helpers.airflow_serverless.list_workflows", return_value=[wf]
    ), patch(
        "smus_cicd.helpers.airflow_serverless.list_workflow_runs", return_value=[run]
    ), patch(
        "smus_cicd.helpers.airflow_serverless.is_workflow_run_active",
        return_value=False,
    ), patch.object(
        monitor.typer, "echo"
    ) as echo:
        monitor._check_status_changes("stage-x", "m.yaml", "TEXT", previous_states)
    assert any("RUNNING → SUCCESS" in str(c.args[0]) for c in echo.call_args_list)
    assert previous_states == {"proj:wf1:run-12345678": "SUCCESS"}
