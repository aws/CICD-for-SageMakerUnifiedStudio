"""Regression tests for issue #413: domain.id must not trigger ListDomains."""

from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from smus_cicd.helpers import datazone
from smus_cicd.helpers.context_resolver import ContextResolver
from smus_cicd.helpers.project_manager import ProjectManager

DOMAIN_ID = "dzd_abc123"
REGION = "us-east-1"


def _client():
    client = MagicMock()
    client.list_domains.side_effect = AssertionError("ListDomains must not be called")
    client.list_environments.return_value = {
        "items": [{"id": "env-1", "name": "Tooling"}]
    }
    client.get_environment.return_value = {
        "provisionedResources": [{"name": "userRoleArn", "value": "arn:role/x"}]
    }
    return client


def test_get_project_user_role_arn_uses_domain_id():
    client = _client()
    with patch.object(
        datazone, "_get_datazone_client", return_value=client
    ), patch.object(datazone, "get_project_id_by_name", return_value="proj-1"):
        role = datazone.get_project_user_role_arn(
            "p", None, REGION, domain_id=DOMAIN_ID
        )
    assert role == "arn:role/x"
    client.list_domains.assert_not_called()


def test_get_project_user_role_arn_name_only_still_resolves_by_name():
    with patch.object(
        datazone, "get_domain_id_by_name", return_value=DOMAIN_ID
    ) as by_name, patch.object(
        datazone, "get_project_id_by_name", return_value="proj-1"
    ), patch.object(
        datazone, "_get_datazone_client", return_value=_client()
    ):
        role = datazone.get_project_user_role_arn("p", "my-domain", REGION)
    assert role == "arn:role/x"
    by_name.assert_called_once_with("my-domain", REGION)


def test_context_resolver_passes_domain_id():
    with patch.object(
        datazone, "get_project_id_by_name", return_value="proj-1"
    ), patch.object(
        datazone, "get_project_user_role_arn", return_value="arn:aws:iam::1:role/R"
    ) as role, patch.object(
        datazone, "_get_datazone_client", return_value=MagicMock()
    ), patch(
        "smus_cicd.helpers.connections.get_project_connections", return_value={}
    ):
        resolver = ContextResolver(
            project_name="p", domain_id=DOMAIN_ID, domain_name=None, region=REGION
        )
        try:
            resolver._build_context()
        except Exception:
            pass
    assert role.call_args.kwargs["domain_id"] == DOMAIN_ID


def _target(with_bootstrap=True):
    return SimpleNamespace(
        bootstrap=SimpleNamespace(actions=[]) if with_bootstrap else None
    )


def test_ensure_environments_exist_uses_domain_id():
    pm = ProjectManager(MagicMock(), {})
    with patch.object(
        datazone,
        "get_domain_id_by_name",
        side_effect=AssertionError("name lookup must not happen"),
    ), patch.object(pm, "_ensure_manifest_connections") as conns:
        ok = pm._ensure_environments_exist(
            "dev", _target(), {"project_id": "proj-1"}, "name", REGION, DOMAIN_ID
        )
    assert ok is True
    conns.assert_called_once()
    assert conns.call_args.args[1] == DOMAIN_ID


def test_ensure_environments_exist_falls_back_to_name_lookup():
    pm = ProjectManager(MagicMock(), {})
    with patch.object(
        datazone, "get_domain_id_by_name", return_value=DOMAIN_ID
    ) as by_name, patch.object(pm, "_ensure_manifest_connections"):
        pm._ensure_environments_exist(
            "dev", _target(), {"project_id": "proj-1"}, "name", REGION
        )
    by_name.assert_called_once_with("name", REGION)


def test_ensure_project_exists_id_only_no_list_domains():
    client = _client()
    target = SimpleNamespace(
        project=SimpleNamespace(name="p", create=False),
        domain=SimpleNamespace(id=DOMAIN_ID, name=None, tags=None, region=REGION),
        bootstrap=SimpleNamespace(actions=[]),
    )
    pm = ProjectManager(MagicMock(), {"domain": {"id": DOMAIN_ID}, "region": REGION})
    with patch.object(
        datazone, "_get_datazone_client", return_value=client
    ), patch.object(client, "get_domain", return_value={"name": "D"}), patch(
        "smus_cicd.helpers.project_manager.get_datazone_project_info",
        return_value={"project_id": "proj-1", "status": "ACTIVE"},
    ), patch.object(
        pm, "_update_existing_project"
    ), patch.object(
        pm, "_ensure_manifest_connections"
    ):
        info = pm.ensure_project_exists("dev", target)
    assert info["project_id"] == "proj-1"
    client.list_domains.assert_not_called()


def test_target_uses_serverless_airflow_id_only_no_list_domains():
    client = _client()
    client.get_domain.return_value = {"name": "D"}
    manifest = SimpleNamespace(content=SimpleNamespace(workflows=[{"w": 1}]))
    target = SimpleNamespace(
        project=SimpleNamespace(name="p"),
        domain=SimpleNamespace(id=DOMAIN_ID, name=None, tags=None, region=REGION),
    )
    with patch.object(
        datazone, "_get_datazone_client", return_value=client
    ), patch.object(datazone, "get_project_id_by_name", return_value=None):
        datazone.target_uses_serverless_airflow(manifest, target)
    client.list_domains.assert_not_called()


def test_delete_project_uses_domain_id():
    client = _client()
    with patch.object(
        datazone, "_get_datazone_client", return_value=client
    ), patch.object(
        datazone, "delete_project_environments", return_value=[]
    ) as envs, patch.object(
        datazone, "delete_project_data_sources", return_value=[]
    ), patch.object(
        datazone, "delete_project_custom_form_types", return_value=[]
    ):
        assert datazone.delete_project(None, "proj-1", REGION, domain_id=DOMAIN_ID)
    client.delete_project.assert_called_once()
    assert client.delete_project.call_args.kwargs["domainIdentifier"] == DOMAIN_ID
    assert envs.call_args.kwargs["domain_id"] == DOMAIN_ID
    client.list_domains.assert_not_called()


def test_run_config_includes_domain_id():
    from smus_cicd.commands.run import _prepare_config

    target = SimpleNamespace(
        domain=SimpleNamespace(id=DOMAIN_ID, name=None, tags=None, region=REGION)
    )
    with patch("smus_cicd.commands.run.load_config", return_value={}):
        cfg = _prepare_config(target)
    assert cfg["domain"]["id"] == DOMAIN_ID
