"""Unit tests for deploying every target passed to ``deploy --targets``.

Covers the multi-target loop in deploy_command (up-front validation,
sequential order, fail-fast reporting, whitespace/duplicate handling) and
the per-target helper _deploy_single_target.
"""

from unittest.mock import MagicMock, patch

import pytest
import typer
from typer.testing import CliRunner

from smus_cicd.cli import app
from smus_cicd.commands.deploy import (
    TargetDeploymentError,
    _deploy_single_target,
)

runner = CliRunner()

PATCH_FROM_FILE = "smus_cicd.commands.deploy.ApplicationManifest.from_file"
PATCH_SINGLE = "smus_cicd.commands.deploy._deploy_single_target"
PATCH_EMIT_FAILED = "smus_cicd.commands.deploy._emit_deploy_failed_event"


def _make_manifest(stages=("a", "b")):
    manifest = MagicMock()
    manifest.application_name = "App"
    manifest.stages = {name: MagicMock(name=f"stage-{name}") for name in stages}
    manifest.get_stage.side_effect = lambda n: manifest.stages.get(n)
    return manifest


def _invoke(targets):
    return runner.invoke(
        app,
        ["deploy", "-m", "m.yaml", "--targets", targets, "--skip-validation"],
    )


def _output(result):
    return result.output + (result.stderr or "")


def _deployed_stages(mock_single):
    return [c.args[0] for c in mock_single.call_args_list]


class TestMultiTargetLoop:
    @patch(PATCH_EMIT_FAILED)
    @patch(PATCH_SINGLE)
    @patch(PATCH_FROM_FILE)
    def test_deploys_all_targets_in_order(self, mock_from_file, mock_single, _emit):
        mock_from_file.return_value = _make_manifest(("a", "b"))

        result = _invoke("a,b")

        assert result.exit_code == 0, _output(result)
        assert _deployed_stages(mock_single) == ["a", "b"]
        out = _output(result)
        assert "Target 1/2: a" in out
        assert "Target 2/2: b" in out
        assert "Deployment completed successfully for 2 targets: a, b" in out

    @patch(PATCH_SINGLE)
    @patch(PATCH_FROM_FILE)
    def test_same_bundle_passed_to_every_target(self, mock_from_file, mock_single):
        mock_from_file.return_value = _make_manifest(("a", "b"))

        result = runner.invoke(
            app,
            [
                "deploy",
                "-m",
                "m.yaml",
                "--targets",
                "a,b",
                "--bundle-archive-path",
                "bundle.zip",
                "--skip-validation",
            ],
        )

        assert result.exit_code == 0, _output(result)
        assert [c.args[3] for c in mock_single.call_args_list] == [
            "bundle.zip",
            "bundle.zip",
        ]

    @patch(PATCH_SINGLE)
    @patch(PATCH_FROM_FILE)
    def test_unknown_targets_rejected_before_any_deploy(
        self, mock_from_file, mock_single
    ):
        mock_from_file.return_value = _make_manifest(("a", "b"))

        result = _invoke("a,missing,also_missing")

        assert result.exit_code == 1
        mock_single.assert_not_called()
        out = _output(result)
        assert "Target(s) not found in manifest: missing, also_missing" in out
        assert "Available targets: a, b" in out

    @patch(PATCH_EMIT_FAILED)
    @patch(PATCH_SINGLE)
    @patch(PATCH_FROM_FILE)
    def test_failure_in_first_target_stops_before_second(
        self, mock_from_file, mock_single, mock_emit
    ):
        manifest = _make_manifest(("a", "b"))
        mock_from_file.return_value = manifest
        mock_single.side_effect = [RuntimeError("boom"), None]

        result = _invoke("a,b")

        assert result.exit_code == 1
        assert _deployed_stages(mock_single) == ["a"]
        out = _output(result)
        assert "Deployment failed for target 'a': boom" in out
        assert "Already deployed: none" in out
        assert "Not deployed: b" in out
        # Failure event is emitted for the stage that failed.
        mock_emit.assert_called_once()
        assert mock_emit.call_args.args[1] == "a"
        assert mock_emit.call_args.args[4] == "boom"

    @patch(PATCH_EMIT_FAILED)
    @patch(PATCH_SINGLE)
    @patch(PATCH_FROM_FILE)
    def test_failure_in_second_target_reports_deployed(
        self, mock_from_file, mock_single, mock_emit
    ):
        mock_from_file.return_value = _make_manifest(("a", "b"))
        mock_single.side_effect = [None, RuntimeError("bad b")]

        result = _invoke("a,b")

        assert result.exit_code == 1
        out = _output(result)
        assert "Target 'a' deployed successfully" in out
        assert "Deployment failed for target 'b': bad b" in out
        assert "Already deployed: a" in out
        assert "Not deployed: none" in out
        assert mock_emit.call_args.args[1] == "b"

    @patch(PATCH_EMIT_FAILED)
    @patch(PATCH_SINGLE)
    @patch(PATCH_FROM_FILE)
    def test_target_deployment_error_not_double_emitted(
        self, mock_from_file, mock_single, mock_emit
    ):
        mock_from_file.return_value = _make_manifest(("a", "b"))
        mock_single.side_effect = TargetDeploymentError("bundle errors")

        result = _invoke("a,b")

        assert result.exit_code == 1
        mock_emit.assert_not_called()
        assert "Deployment failed for target 'a': bundle errors" in _output(result)

    @patch(PATCH_EMIT_FAILED)
    @patch(PATCH_SINGLE)
    @patch(PATCH_FROM_FILE)
    def test_helper_exit_reports_see_error_above(
        self, mock_from_file, mock_single, _emit
    ):
        mock_from_file.return_value = _make_manifest(("a", "b"))
        mock_single.side_effect = typer.Exit(1)

        result = _invoke("a,b")

        assert result.exit_code == 1
        assert "Deployment failed for target 'a': see error above" in _output(result)
        assert _deployed_stages(mock_single) == ["a"]

    @patch(PATCH_SINGLE)
    @patch(PATCH_FROM_FILE)
    def test_whitespace_and_duplicates(self, mock_from_file, mock_single):
        mock_from_file.return_value = _make_manifest(("a", "b"))

        result = _invoke(" a , ,a, b ")

        assert result.exit_code == 0, _output(result)
        assert _deployed_stages(mock_single) == ["a", "b"]

    @patch(PATCH_SINGLE)
    @patch(PATCH_FROM_FILE)
    def test_only_separators_is_no_target(self, mock_from_file, mock_single):
        mock_from_file.return_value = _make_manifest(("a", "b"))

        result = _invoke(" , ")

        assert result.exit_code == 1
        mock_single.assert_not_called()
        assert "No target specified" in _output(result)

    @patch(PATCH_SINGLE)
    @patch(PATCH_FROM_FILE)
    def test_repeated_t_flags_deploy_all(self, mock_from_file, mock_single):
        mock_from_file.return_value = _make_manifest(("a", "b", "c"))

        result = runner.invoke(
            app,
            ["deploy", "-m", "m.yaml", "-t", "a,b", "-t", "c", "--skip-validation"],
        )

        assert result.exit_code == 0, _output(result)
        assert _deployed_stages(mock_single) == ["a", "b", "c"]


class TestSingleTargetUnchanged:
    @patch(PATCH_SINGLE)
    @patch(PATCH_FROM_FILE)
    def test_single_target_success_output(self, mock_from_file, mock_single):
        mock_from_file.return_value = _make_manifest(("a", "b"))

        result = _invoke("a")

        assert result.exit_code == 0, _output(result)
        assert _deployed_stages(mock_single) == ["a"]
        out = _output(result)
        assert "✅ Deployment completed successfully!" in out
        assert "Target 1/" not in out
        assert "deployed successfully" not in out

    @patch(PATCH_EMIT_FAILED)
    @patch(PATCH_SINGLE)
    @patch(PATCH_FROM_FILE)
    def test_single_target_failure_output(self, mock_from_file, mock_single, _emit):
        mock_from_file.return_value = _make_manifest(("a", "b"))
        mock_single.side_effect = RuntimeError("boom")

        result = _invoke("a")

        assert result.exit_code == 1
        out = _output(result)
        assert "Deployment failed: boom" in out
        assert "Already deployed" not in out

    @patch(PATCH_FROM_FILE)
    def test_manifest_load_failure(self, mock_from_file):
        mock_from_file.side_effect = ValueError("bad yaml")

        result = _invoke("a")

        assert result.exit_code == 1
        assert "Deployment failed: bad yaml" in _output(result)


# ---------------------------------------------------------------------------
# _deploy_single_target
# ---------------------------------------------------------------------------

_D = "smus_cicd.commands.deploy"
_M = "smus_cicd.helpers.monitoring"


@pytest.fixture
def single_target_env():
    """Patch every external dependency of _deploy_single_target."""
    emitter = MagicMock()
    target_config = MagicMock()
    target_config.deployment_configuration = MagicMock()
    target_config.bootstrap = MagicMock()

    with patch(f"{_D}._get_target_config", return_value=target_config), patch(
        f"{_D}._display_deployment_info"
    ), patch(
        f"{_D}.build_domain_config", return_value={"region": "test-region"}
    ), patch(
        f"{_M}.create_event_emitter", return_value=emitter
    ), patch(
        f"{_M}.build_target_info", return_value={}
    ), patch(
        f"{_M}.collect_metadata", return_value={}
    ), patch(
        f"{_M}.build_bundle_info", return_value={}
    ), patch(
        f"{_D}.ProjectManager"
    ), patch(
        "smus_cicd.helpers.utils.get_datazone_project_info", return_value={}
    ), patch(
        f"{_D}._find_bundle_file", return_value="bundle.zip"
    ), patch(
        f"{_D}._deploy_quicksight_dashboards", return_value=None
    ), patch(
        f"{_D}._validate_deployed_workflows"
    ), patch(
        f"{_D}._process_bootstrap_actions"
    ) as mock_bootstrap, patch(
        f"{_D}._deploy_bundle_to_target"
    ) as mock_bundle, patch(
        f"{_D}.handle_success"
    ) as mock_success:
        yield {
            "emitter": emitter,
            "bootstrap": mock_bootstrap,
            "bundle": mock_bundle,
            "success": mock_success,
        }


def test_single_target_bundle_failure_raises(single_target_env):
    single_target_env["bundle"].return_value = False

    with pytest.raises(TargetDeploymentError):
        _deploy_single_target("b", MagicMock(), "m.yaml", None, None, None)

    emitter = single_target_env["emitter"]
    emitter.deploy_failed.assert_called_once()
    assert emitter.deploy_failed.call_args.args[2]["code"] == "DEPLOYMENT_FAILED"
    emitter.deploy_completed.assert_not_called()
    single_target_env["bootstrap"].assert_not_called()
    single_target_env["success"].assert_not_called()


def test_single_target_success_runs_full_pipeline(single_target_env):
    single_target_env["bundle"].return_value = True

    _deploy_single_target("b", MagicMock(), "m.yaml", None, None, None)

    assert single_target_env["bootstrap"].call_args.args[1] == "b"
    single_target_env["emitter"].deploy_completed.assert_called_once()
    single_target_env["success"].assert_not_called()


def test_single_target_looks_up_bundle_once(single_target_env):
    single_target_env["bundle"].return_value = True
    with patch(f"{_D}._find_bundle_file", return_value="bundle.zip") as mock_find:
        _deploy_single_target("b", MagicMock(), "m.yaml", None, None, None)
    mock_find.assert_called_once()
    assert single_target_env["bundle"].call_args.args[3] == "bundle.zip"


@patch(PATCH_EMIT_FAILED)
@patch(PATCH_SINGLE)
@patch(PATCH_FROM_FILE)
def test_typer_exit_event_uses_readable_reason(mock_from_file, mock_single, mock_emit):
    """str(typer.Exit(1)) is '1'; the DEPLOYMENT_ERROR event must not carry it."""
    mock_from_file.return_value = _make_manifest(("a",))
    mock_single.side_effect = typer.Exit(1)
    result = _invoke("a")
    assert result.exit_code == 1
    mock_emit.assert_called_once()
    assert mock_emit.call_args.args[4] == "see error above"
