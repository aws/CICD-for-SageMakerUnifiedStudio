"""Application-scoped operatorFiles/ prefix shared by deploy and destroy."""

from types import SimpleNamespace

import pytest

from smus_cicd.helpers.destroy_models import S3Target
from smus_cicd.helpers.destroy_validator import _resolve_operator_code_targets
from smus_cicd.helpers.operator_code import operator_files_app_prefix


def test_prefix_is_slash_terminated_and_encoded():
    assert operator_files_app_prefix("p/", "My-App") == "p/operatorFiles/My-App/"
    assert operator_files_app_prefix("", "a/b ../c") == (
        "operatorFiles/a_2Fb_20_2E_2E_2Fc/"
    )
    assert operator_files_app_prefix("", "..") == "operatorFiles/_2E_2E/"


def test_distinct_names_never_share_a_folder():
    names = ["My-App", "My.App", "My_App", "My App", "My/App", "MyApp", "My_5FApp"]
    prefixes = [operator_files_app_prefix("p/", n) for n in names]
    assert len(set(prefixes)) == len(names)
    for p in prefixes:
        assert p.count("/") == 3 and p.endswith("/")


def test_prefix_requires_application_name():
    with pytest.raises(ValueError):
        operator_files_app_prefix("p/", "")


def _stage(*conn_names):
    storage = [SimpleNamespace(connectionName=c) for c in conn_names]
    return SimpleNamespace(deployment_configuration=SimpleNamespace(storage=storage))


CONNS = {
    "c1": {"s3Uri": "s3://b/dom/proj/shared/", "bucket_name": "b"},
    "c2": {"s3Uri": "s3://b/dom/proj/shared/", "bucket_name": "b"},
}


def test_targets_dedupe_and_use_exact_app_prefix():
    targets = _resolve_operator_code_targets(_stage("c1", "c2"), CONNS, "App", [])
    assert [(t.bucket, t.prefix) for t in targets] == [
        ("b", "dom/proj/shared/operatorFiles/App/")
    ]


def test_target_covered_by_declared_prefix_is_skipped():
    declared = [S3Target(bucket="b", prefix="dom/proj/shared", connection_name="c1")]
    assert _resolve_operator_code_targets(_stage("c1"), CONNS, "App", declared) == []


def test_no_storage_or_unknown_connection_yields_nothing():
    assert _resolve_operator_code_targets(_stage(), CONNS, "App", []) == []
    assert _resolve_operator_code_targets(_stage("zz"), CONNS, "App", []) == []
