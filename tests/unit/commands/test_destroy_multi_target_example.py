"""Scope test: what `destroy --targets test-group-a,test-group-b --force` deletes
for examples/analytic-workflow/multi-target-operators/manifest.yaml.

All AWS access is mocked. The fake S3 bucket also holds objects that belong to
the python-bash-operators example, other applications' ``operatorFiles/``
folders and legacy un-namespaced ``operatorFiles/<wf>-<ts>/`` folders, so the
test shows exactly which of them destroy touches.
"""

from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
from typer.testing import CliRunner

from smus_cicd.cli import app

REPO = Path(__file__).resolve().parents[3]
MANIFEST = REPO / "examples/analytic-workflow/multi-target-operators/manifest.yaml"

BUCKET = "proj-bucket"
BASE = "dzd_x/proj_y/shared"  # connection s3Uri: s3://proj-bucket/dzd_x/proj_y/shared/
OURS = f"{BASE}/multi-target-operators/bundle"
OWN_KEYS = [
    f"{OURS}/code/python/group_a_task.py",
    f"{OURS}/code/bash/group_b_task.sh",
    f"{OURS}/workflows/group_a.yaml",
]
APP = "MultiTargetOperatorsExample"
OPS = f"{BASE}/operatorFiles/{APP}"
OWN_OPERATOR_KEYS = [
    f"{OPS}/group_a_python_workflow-1700000000000/group_a_task.py",
    f"{OPS}/group_a_python_workflow-1700000009999/group_a_task.py",
    f"{OPS}/group_b_bash_workflow-1700000000000/group_b_task.sh",
]
OTHER_KEYS = [
    f"{BASE}/python-bash-operators/bundle/code/bash/greet.sh",
    f"{BASE}/python-bash-operators/bundle/workflows/w.yaml",
    # legacy un-namespaced folders from older deploys: never deleted
    f"{BASE}/operatorFiles/group_a_python_workflow-1700000000000/group_a_task.py",
    f"{BASE}/operatorFiles/python_operator_workflow-1700000000000/hello.zip",
    # another application, same project, same workflowName
    f"{BASE}/operatorFiles/OtherApp/group_a_python_workflow-1700000000000/group_a_task.py",
    f"{BASE}/operatorFiles/PythonBashOperatorsExample/python_operator_workflow-1/hello.zip",
    # sibling names that merely start with this application's name
    f"{BASE}/operatorFiles/{APP}-other/group_a_python_workflow-1/group_a_task.py",
    f"{BASE}/operatorFiles/{APP}x/group_a_python_workflow-1/group_a_task.py",
    f"{BASE}/operatorFiles/{APP}",
    f"{BASE}/unrelated/file.txt",
]
ARN = "arn:aws:airflow-serverless:us-east-1:111:workflow/"
WORKFLOWS = [
    {"name": "MultiTargetOperatorsExample_test_marketing_group_a_python_workflow"},
    {"name": "MultiTargetOperatorsExample_test_marketing_group_b_bash_workflow"},
    {"name": "PythonBashOperatorsExample_test_marketing_python_operator_workflow"},
    {"name": "PythonBashOperatorsExample_test_marketing_bash_operator_workflow"},
    {"name": "MultiTargetOperatorsExample_test_marketing_group_a_python_workflow_x"},
    {"name": "MultiTargetOperatorsExample_dev_marketing_group_a_python_workflow"},
]
for _wf in WORKFLOWS:
    _wf["workflow_arn"] = ARN + _wf["name"]
    _wf["status"] = "READY"


@pytest.fixture
def aws(monkeypatch):
    monkeypatch.setenv("TEST_DOMAIN_REGION", "us-east-1")
    sts = MagicMock()
    sts.get_caller_identity.return_value = {"Account": "111111111111"}
    state = {
        "bucket": set(OWN_KEYS + OWN_OPERATOR_KEYS + OTHER_KEYS),
        "deleted_arns": [],
        "list_prefixes": [],
    }

    def list_objects(bucket, prefix, connection_info=None, region=None):
        assert bucket == BUCKET
        state["list_prefixes"].append(prefix)
        return [{"Key": k} for k in sorted(state["bucket"]) if k.startswith(prefix)]

    def delete_objects(bucket, keys, connection_info=None, region=None):
        state["bucket"] -= set(keys)
        return True

    def delete_workflow(arn, connection_info=None, region=None):
        if arn in state["deleted_arns"]:
            raise Exception(
                f"Failed to delete workflow {arn}: An error occurred "
                "(ResourceNotFoundException) when calling DeleteWorkflow"
            )
        state["deleted_arns"].append(arn)

    patches = [
        patch(
            "smus_cicd.helpers.destroy_validator.get_domain_from_target_config",
            return_value=("dzd_x", "domain"),
        ),
        patch(
            "smus_cicd.helpers.destroy_validator.get_project_id_by_name",
            return_value="proj_y",
        ),
        patch(
            "smus_cicd.helpers.destroy_validator.get_project_connections",
            return_value={
                "default.s3_shared": {
                    "s3Uri": f"s3://{BUCKET}/{BASE}/",
                    "bucket_name": BUCKET,
                }
            },
        ),
        patch(
            "smus_cicd.helpers.destroy_validator.list_workflows",
            return_value=WORKFLOWS,
        ),
        patch(
            "smus_cicd.helpers.destroy_validator.list_workflow_runs", return_value=[]
        ),
        patch(
            "smus_cicd.helpers.destroy_validator.get_workflow_definition",
            return_value="wf:\n  tasks:\n    t:\n      operator: "
            "airflow.providers.amazon.aws.operators.python.PythonOperator\n",
        ),
        patch("smus_cicd.helpers.destroy_executor.create_client"),
        patch(
            "smus_cicd.helpers.destroy_executor.delete_workflow",
            side_effect=delete_workflow,
        ),
        patch(
            "smus_cicd.helpers.destroy_executor.s3_helper.list_objects",
            side_effect=list_objects,
        ),
        patch(
            "smus_cicd.helpers.destroy_executor.s3_helper.delete_objects",
            side_effect=delete_objects,
        ),
        patch("smus_cicd.helpers.destroy_executor.delete_project"),
        # ${AWS_ACCOUNT_ID} in the manifest is resolved through STS; never
        # let the unit tests reach AWS.
        patch("smus_cicd.helpers.utils.create_client", return_value=sts),
    ]
    mocks = [p.start() for p in patches]
    state["delete_project"] = mocks[10]
    state["create_client"] = mocks[6]
    yield state
    for p in patches:
        p.stop()


def _run(targets):
    return CliRunner().invoke(
        app,
        ["destroy", "--manifest", str(MANIFEST), "--targets", targets, "--force"],
    )


def test_destroy_both_targets_deletes_only_manifest_resources(aws):
    result = _run("test-group-a,test-group-b")
    assert result.exit_code == 0, result.output

    # (a) workflows: exact manifest-derived names only, nothing from other examples
    assert sorted(aws["deleted_arns"]) == sorted(
        [
            ARN + "MultiTargetOperatorsExample_test_marketing_group_a_python_workflow",
            ARN + "MultiTargetOperatorsExample_test_marketing_group_b_bash_workflow",
        ]
    )

    # (b) S3: the declared bundle prefix (workflows/ is a subdir, deduped) and
    # this application's operatorFiles/<app>/ folder, nothing else
    assert set(aws["list_prefixes"]) == {OURS, f"{OPS}/"}
    assert aws["bucket"] == set(OTHER_KEYS)

    # (c) project never deleted (project.create defaults to False)
    aws["delete_project"].assert_not_called()


def test_second_target_with_already_removed_resources_is_not_an_error(aws):
    result = _run("test-group-a,test-group-b")
    assert result.exit_code == 0, result.output
    # stage b saw the same workflows/prefix after stage a deleted them
    assert "not_found=" in result.output
    assert "error=0" in result.output


def test_destroy_removes_only_this_applications_operator_files(aws):
    result = _run("test-group-a")
    assert result.exit_code == 0, result.output
    assert not any(k.startswith(f"{OPS}/") for k in aws["bucket"])
    # other applications, legacy un-namespaced folders and siblings survive
    assert aws["bucket"] == set(OTHER_KEYS)


def test_operator_files_listed_in_plan_and_preview_is_non_mutating(aws):
    result = CliRunner().invoke(
        app,
        ["destroy", "--manifest", str(MANIFEST), "--targets", "test-group-a"],
        input="n\n",
    )
    assert f"s3://{BUCKET}/{OPS}/" in result.output
    assert aws["bucket"] == set(OWN_KEYS + OWN_OPERATOR_KEYS + OTHER_KEYS)
    assert aws["deleted_arns"] == []


def test_destroy_without_operator_files_reports_not_found_not_error(aws):
    aws["bucket"] -= set(OWN_OPERATOR_KEYS)
    result = _run("test-group-a")
    assert result.exit_code == 0, result.output
    assert "error=0" in result.output


def test_operator_files_batched_in_chunks_of_1000(aws):
    for n in range(2500):
        aws["bucket"].add(f"{OPS}/group_a_python_workflow-{n}/group_a_task.py")
    calls = []
    real = aws["bucket"]

    def delete_objects(bucket, keys, connection_info=None, region=None):
        calls.append(len(keys))
        real.difference_update(keys)
        return True

    with patch(
        "smus_cicd.helpers.destroy_executor.s3_helper.delete_objects",
        side_effect=delete_objects,
    ):
        result = _run("test-group-a")
    assert result.exit_code == 0, result.output
    assert max(calls) <= 1000
    assert not any(k.startswith(f"{OPS}/") for k in real)


def test_operator_files_delete_failure_is_reported(aws):
    def delete_objects(bucket, keys, connection_info=None, region=None):
        if any(k.startswith(f"{OPS}/") for k in keys):
            return False
        aws["bucket"] -= set(keys)
        return True

    with patch(
        "smus_cicd.helpers.destroy_executor.s3_helper.delete_objects",
        side_effect=delete_objects,
    ):
        result = _run("test-group-a")
    assert "error=1" in result.output
    assert set(OWN_OPERATOR_KEYS) <= aws["bucket"]


def test_s3_prefix_has_no_trailing_slash_so_sibling_prefix_would_match(aws):
    """Documents a latent caveat: the prefix is a plain string prefix, so a
    sibling directory named ``bundle-old`` would also be listed and deleted."""
    sibling = f"{OURS}-old/file.txt"
    aws["bucket"].add(sibling)
    _run("test-group-a")
    assert sibling not in aws["bucket"]
