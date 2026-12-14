"""Scope test: what `destroy --targets test-group-a,test-group-b --force` deletes
for examples/analytic-workflow/multi-target-operators/manifest.yaml.

All AWS access is mocked. The fake S3 bucket also holds objects that belong to
the python-bash-operators example and to the shared ``operatorFiles/`` folder,
so the test shows exactly which of them destroy touches.
"""

from pathlib import Path
from unittest.mock import patch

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
OTHER_KEYS = [
    f"{BASE}/python-bash-operators/bundle/code/bash/greet.sh",
    f"{BASE}/python-bash-operators/bundle/workflows/w.yaml",
    f"{BASE}/operatorFiles/group_a_python_workflow-1700000000000/group_a_task.py",
    f"{BASE}/operatorFiles/python_operator_workflow-1700000000000/hello.zip",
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
    monkeypatch.setenv("AWS_ACCOUNT_ID", "111111111111")
    state = {
        "bucket": set(OWN_KEYS + OTHER_KEYS),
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

    # (b) S3: only the declared bundle prefix (workflows/ is a subdir, deduped)
    assert set(aws["list_prefixes"]) == {OURS}
    assert aws["bucket"] == set(OTHER_KEYS)

    # (c) project never deleted (project.create defaults to False)
    aws["delete_project"].assert_not_called()


def test_second_target_with_already_removed_resources_is_not_an_error(aws):
    result = _run("test-group-a,test-group-b")
    assert result.exit_code == 0, result.output
    # stage b saw the same workflows/prefix after stage a deleted them
    assert "not_found=" in result.output
    assert "error=0" in result.output


def test_operator_files_are_not_removed_by_destroy(aws):
    """Documents a gap: operatorFiles/<wf>-<ts>/ sits next to, not inside, the
    declared target directories, so destroy leaves it behind."""
    _run("test-group-a")
    assert any("/operatorFiles/group_a_python_workflow-" in k for k in aws["bucket"])


def test_s3_prefix_has_no_trailing_slash_so_sibling_prefix_would_match(aws):
    """Documents a latent caveat: the prefix is a plain string prefix, so a
    sibling directory named ``bundle-old`` would also be listed and deleted."""
    sibling = f"{OURS}-old/file.txt"
    aws["bucket"].add(sibling)
    _run("test-group-a")
    assert sibling not in aws["bucket"]
