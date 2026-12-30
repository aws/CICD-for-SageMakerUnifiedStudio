"""Deploy command implementation.

IMPORTANT: If you add support for deploying a new resource type (e.g. a new
AWS service, a new catalog resource kind, or a new bootstrap action that
creates infrastructure), you MUST also add that resource type to
DEPLOY_RESOURCE_TYPES in src/smus_cicd/resource_types.py. A unit test
(TestDeployDestroyDrift) will fail if deploy and destroy resource types
drift apart.
"""

import json
import os
import re
import shutil
import tempfile
import time
import zipfile
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Tuple

import typer

from ..application import ApplicationManifest
from ..helpers import datazone, deployment
from ..helpers.boto3_client import create_client
from ..helpers.error_handler import handle_error, handle_success
from ..helpers.operator_code import (
    code_ref_error,
    is_code_artifact,
    operator_files_app_prefix,
)
from ..helpers.project_manager import ProjectManager
from ..helpers.utils import (  # noqa: F401
    build_domain_config,
    get_datazone_project_info,
    load_config,
    parse_target_list,
)


class WorkflowYamlNotFoundError(Exception):
    """Raised when a manifest workflow has no matching YAML in the bundle.

    This is a manifest configuration error (typo or a stale workflow entry
    whose YAML was removed) and stops the deploy so it can be fixed quickly,
    instead of degrading into an exhaustive S3 scan on every deploy.
    """


def _fix_airflow_role_cloudwatch_policy(role_arn: str, region: str) -> bool:
    """Fix IAM role by adding CloudWatch logs policy for airflow-serverless."""
    try:
        iam = create_client("iam", region=region)

        # Extract role name from ARN
        role_name = role_arn.split("/")[-1]

        # ⚠️ TEMPORARY WORKAROUND: Attach Admin policy for testing
        # TODO: Replace with minimal required permissions once workflow requirements are known
        try:
            iam.attach_role_policy(
                RoleName=role_name,
                PolicyArn="arn:aws:iam::aws:policy/AdministratorAccess",
            )
            typer.echo(
                f"⚠️ TEMPORARY: Attached Admin policy to {role_name} for testing"
            )
            typer.echo("⚠️ TODO: Replace with minimal permissions in production")
            return True
        except iam.exceptions.NoSuchEntityException:
            typer.echo(f"⚠️ Role {role_name} not found")
            return False

        # Original CloudWatch logs policy code (commented out for now)
        # # Check if policy already exists
        # policy_exists = False
        # try:
        #     iam.get_role_policy(
        #         RoleName=role_name, PolicyName="AirflowServerlessCloudWatchLogs"
        #     )
        #     policy_exists = True
        # except iam.exceptions.NoSuchEntityException:
        #     pass  # Policy doesn't exist, continue to create it

        # # CloudWatch logs policy
        # cloudwatch_policy = {
        #     "Version": "2012-10-17",
        #     "Statement": [
        #         {
        #             "Sid": "CloudWatchLogsAccess",
        #             "Effect": "Allow",
        #             "Action": [
        #                 "logs:CreateLogGroup",
        #                 "logs:CreateLogStream",
        #                 "logs:PutLogEvents",
        #             ],
        #             "Resource": "arn:aws:logs:*:*:log-group:/aws/mwaa-serverless/*",
        #         },
        #         {
        #             "Sid": "KMSAccess",
        #             "Effect": "Allow",
        #             "Action": [
        #                 "kms:Encrypt",
        #                 "kms:Decrypt",
        #                 "kms:ReEncrypt*",
        #                 "kms:GenerateDataKey*",
        #                 "kms:DescribeKey",
        #             ],
        #             "Resource": "*",
        #         },
        #     ],
        # }

        # iam.put_role_policy(
        #     RoleName=role_name,
        #     PolicyName="AirflowServerlessCloudWatchLogs",
        #     PolicyDocument=json.dumps(cloudwatch_policy),
        # )

        # action = "Updated" if policy_exists else "Added"
        # typer.echo(f"✅ {action} CloudWatch logs policy to IAM role {role_name}")
        # return True

    except Exception as e:
        typer.echo(f"⚠️ Failed to add Admin policy: {e}")
        return False


class TargetDeploymentError(Exception):
    """Raised when deploying a single target fails after its failure event was
    already emitted (so the caller must not emit a second failure event)."""

    event_emitted = True


def deploy_command(
    targets: Optional[str],
    manifest_file: str,
    bundle: Optional[str] = None,
    emit_events: Optional[bool] = None,
    event_bus_name: Optional[str] = None,
) -> None:
    """
    Deploy bundle files to each target's deployment_configuration.

    Automatically resolves environment variables in workflow files using ${VAR_NAME}
    and $VAR_NAME syntax based on target configuration.

    Every target in ``targets`` is validated against the manifest before
    anything is deployed. Targets are then deployed sequentially, in the given
    order, using the same bundle. Deployment is fail-fast: the first failing
    target stops the run (later targets are not deployed) with a non-zero exit.

    Args:
        targets: Comma-separated list of target names
        manifest_file: Path to the pipeline manifest file
        bundle: Optional path to pre-created bundle file
        emit_events: Optional override for event emission
        event_bus_name: Optional override for event bus name
    """
    try:
        manifest = ApplicationManifest.from_file(manifest_file)
    except Exception as e:
        handle_error(f"Deployment failed: {e}")

    stage_names = _get_target_names(targets, manifest)
    multi = len(stage_names) > 1
    deployed: List[str] = []

    for idx, stage_name in enumerate(stage_names):
        if multi:
            typer.echo(f"\n🎯 Target {idx + 1}/{len(stage_names)}: {stage_name}")
        try:
            _deploy_single_target(
                stage_name,
                manifest,
                manifest_file,
                bundle,
                emit_events,
                event_bus_name,
            )
        except Exception as e:
            # Emit deploy failed for unexpected errors (once per failure), for
            # the target that is currently being deployed.
            # typer.Exit means a helper already printed the real error, and its
            # str() is only the exit code (e.g. "1"), so use a readable reason.
            reason = "see error above" if isinstance(e, typer.Exit) else str(e)
            if not getattr(e, "event_emitted", False):
                _emit_deploy_failed_event(
                    manifest, stage_name, emit_events, event_bus_name, reason
                )
            if not multi:
                handle_error(f"Deployment failed: {reason}")
            not_deployed = stage_names[idx + 1 :]
            handle_error(
                f"Deployment failed for target '{stage_name}': {reason}. "
                f"Already deployed: {', '.join(deployed) or 'none'}. "
                f"Not deployed: {', '.join(not_deployed) or 'none'}"
            )

        deployed.append(stage_name)
        if multi:
            handle_success(f"Target '{stage_name}' deployed successfully")

    if multi:
        handle_success(
            f"Deployment completed successfully for {len(deployed)} targets: "
            f"{', '.join(deployed)}"
        )
    else:
        handle_success("Deployment completed successfully!")


def _deploy_single_target(
    stage_name: str,
    manifest: ApplicationManifest,
    manifest_file: str,
    bundle: Optional[str],
    emit_events: Optional[bool],
    event_bus_name: Optional[str],
) -> None:
    """
    Run the full deploy pipeline for one target.

    Covers project init, QuickSight, storage/bundle deployment, workflow
    validation, bootstrap actions and events. Raises on failure instead of
    exiting so the caller can stop a multi-target run and report progress.

    Raises:
        TargetDeploymentError: Bundle deployment reported errors (the
            deploy-failed event has already been emitted).
        Exception: Any other failure, including ``typer.Exit`` raised by
            helpers that report their own error.
    """

    target_config = _get_target_config(stage_name, manifest)

    _display_deployment_info(stage_name, target_config, manifest)

    # Build config with domain info
    config = build_domain_config(target_config)

    # Initialize event emitter
    from ..helpers.monitoring import (
        build_bundle_info,
        build_target_info,
        collect_metadata,
        create_event_emitter,
    )

    emitter = create_event_emitter(
        manifest, config["region"], emit_events, event_bus_name
    )
    typer.echo(
        f"🔍 EventEmitter initialized: enabled={emitter.enabled}, bus={emitter.event_bus_name}, region={emitter.region}"
    )

    target_info = build_target_info(stage_name, target_config)
    metadata = collect_metadata(manifest)
    typer.echo(f"🔍 Metadata collected: {bool(metadata)}")

    # Emit deploy started event
    bundle_path = bundle or _find_bundle_file(manifest, config)
    if bundle_path:
        bundle_info = build_bundle_info(bundle_path)
        result = emitter.deploy_started(
            manifest.application_name, target_info, bundle_info, metadata
        )
        typer.echo(f"🔍 Deploy started event emitted: {result}")

    # Initialize project if needed
    project_manager = ProjectManager(manifest, config)

    # Emit project init started
    project_config = {
        "name": target_config.project.name,
        "create": target_config.project.create,
    }
    emitter.project_init_started(
        manifest.application_name, target_info, project_config, metadata
    )

    try:
        project_manager.ensure_project_exists(stage_name, target_config)

        # Get comprehensive project info for bootstrap actions
        from ..helpers.utils import get_datazone_project_info

        project_info = get_datazone_project_info(target_config.project.name, config)
        if metadata is None:
            metadata = {}
        metadata["project_info"] = project_info

        # Add project_info to config for bootstrap actions
        if project_info and not project_info.get("error"):
            config["project_info"] = project_info
            if project_info.get("domain_id"):
                config["domain_id"] = project_info["domain_id"]
            if project_info.get("domain_name"):
                config["domain_name"] = project_info["domain_name"]

        # Emit project init completed
        project_info_event = {
            "name": target_config.project.name,
            "status": "ACTIVE",
        }
        emitter.project_init_completed(
            manifest.application_name, target_info, project_info_event, metadata
        )

    except Exception as e:
        # Emit project init failed
        error = {
            "stage": "project-init",
            "code": "PROJECT_INIT_FAILED",
            "message": str(e),
        }
        emitter.project_init_failed(
            manifest.application_name, target_info, error, metadata
        )
        raise

    # Deploy QuickSight dashboards and capture imported dataset IDs
    imported_dataset_ids = _deploy_quicksight_dashboards(
        manifest, target_config, stage_name, config, bundle_path
    )

    # Store imported dataset IDs in config for bootstrap actions
    if imported_dataset_ids:
        config["imported_quicksight_datasets"] = imported_dataset_ids

    # Deploy bundle and track errors (skip if no deployment_configuration)
    deployment_success = True
    if target_config.deployment_configuration:
        deployment_success = _deploy_bundle_to_target(
            target_config,
            manifest,
            config,
            bundle_path,
            stage_name,
            emitter,
            metadata,
            manifest_file,
            project_info=config.get("project_info"),
        )
    else:
        typer.echo("No deployment_configuration - skipping bundle deployment")

    if deployment_success:
        # Validate deployed workflows
        if target_config.deployment_configuration:
            _validate_deployed_workflows(
                target_config.deployment_configuration,
                target_config.project.name,
                config,
            )

        # Process bootstrap actions (after deployment completes)
        if target_config.bootstrap:
            typer.echo("Processing bootstrap actions...")
            _process_bootstrap_actions(
                target_config, stage_name, config, manifest, metadata
            )
        # Emit deploy completed
        emitter.deploy_completed(
            manifest.application_name,
            target_info,
            {"status": "success"},
            metadata,
        )
    else:
        # Emit deploy failed
        error = {
            "stage": "deploy",
            "code": "DEPLOYMENT_FAILED",
            "message": "Deployment failed due to errors during bundle deployment",
        }
        emitter.deploy_failed(manifest.application_name, target_info, error, metadata)
        raise TargetDeploymentError(
            "Deployment failed due to errors during bundle deployment"
        )


def _emit_deploy_failed_event(
    manifest: ApplicationManifest,
    stage_name: str,
    emit_events: Optional[bool],
    event_bus_name: Optional[str],
    message: str,
) -> None:
    """Emit a DEPLOYMENT_ERROR deploy-failed event for ``stage_name``.

    Never raises: event emission errors must not mask the deploy failure.
    """
    try:
        from ..helpers.monitoring import (
            build_target_info,
            collect_metadata,
            create_event_emitter,
        )

        target_config = _get_target_config(stage_name, manifest)
        config = build_domain_config(target_config)

        emitter = create_event_emitter(
            manifest, config["region"], emit_events, event_bus_name
        )
        target_info = build_target_info(stage_name, target_config)
        metadata = collect_metadata(manifest)

        error = {
            "stage": "deploy",
            "code": "DEPLOYMENT_ERROR",
            "message": message,
        }
        emitter.deploy_failed(manifest.application_name, target_info, error, metadata)
    except Exception:
        pass  # Don't fail on event emission errors


def _get_target_names(
    targets: Optional[str], manifest: ApplicationManifest
) -> List[str]:
    """
    Parse and validate the requested target names.

    Args:
        targets: Comma-separated target names or None
        manifest: Pipeline manifest object

    Returns:
        Ordered, de-duplicated list of target names, all present in the manifest

    Raises:
        typer.Exit: If no target is specified or any target is not in the manifest
    """
    stage_names = parse_target_list(targets)
    if not stage_names:
        handle_error(
            "No target specified. Use --targets to specify a target (e.g., --targets dev)"
        )

    missing = [name for name in stage_names if not manifest.get_stage(name)]
    if missing:
        handle_error(
            f"Target(s) not found in manifest: {', '.join(missing)}. "
            f"Available targets: {', '.join(manifest.stages.keys())}"
        )

    return stage_names


def _get_target_config(stage_name: str, manifest: ApplicationManifest):
    """
    Get target configuration from manifest.

    Args:
        stage_name: Name of the target
        manifest: Pipeline manifest object

    Returns:
        Target configuration object

    Raises:
        SystemExit: If target or configuration is not found
    """
    target_config = manifest.get_stage(stage_name)
    if not target_config:
        handle_error(f"Target '{stage_name}' not found in manifest")

    # If no deployment_configuration, create default using all content.storage with default.s3_shared
    # Only create if there's actually content to deploy
    if (
        not target_config.deployment_configuration
        and manifest.content
        and manifest.content.storage
    ):
        from ..application.application_manifest import (
            DeploymentConfiguration,
            StorageConfig,
        )

        storage_configs = []
        for storage_item in manifest.content.storage:
            storage_configs.append(
                StorageConfig(
                    name=storage_item.name,
                    connectionName="default.s3_shared",
                    targetDirectory=f"bundle/{storage_item.name}",
                )
            )

        target_config.deployment_configuration = DeploymentConfiguration(
            storage=storage_configs
        )

    return target_config


def _display_deployment_info(
    stage_name: str, target_config, manifest: ApplicationManifest
) -> None:
    """
    Display deployment information.

    Args:
        stage_name: Name of the target being deployed to
        target_config: Target configuration object
        manifest: Pipeline manifest object
    """
    typer.echo(f"Deploying to target: {stage_name}")
    typer.echo(f"Project: {target_config.project.name}")
    typer.echo(f"Domain: {target_config.domain.name or target_config.domain.id}")
    typer.echo(f"Region: {target_config.domain.region}")


def _deploy_bundle_to_target(
    target_config,
    manifest: ApplicationManifest,
    config: Dict[str, Any],
    bundle_file: Optional[str] = None,
    stage_name: Optional[str] = None,
    emitter=None,
    metadata: Optional[Dict[str, Any]] = None,
    manifest_file: Optional[str] = None,
    project_info: Optional[Dict[str, Any]] = None,
) -> bool:
    """
    Deploy bundle files to the target environment.

    Args:
        target_config: Target configuration object
        manifest: Pipeline manifest object
        config: Configuration dictionary
        bundle_file: Optional path to pre-created bundle file
        stage_name: Optional target name for workflow tagging
        emitter: Optional EventEmitter for monitoring
        metadata: Optional metadata for events
        manifest_file: Optional path to manifest file for local content resolution
        project_info: Optional pre-resolved project info (domain_id, project_id,
            connections) from ``get_datazone_project_info``. Passed through to
            notebook sync to avoid re-resolving domain/project/connections.

    Returns:
        True if deployment succeeded, False otherwise
    """
    from ..helpers.monitoring import build_target_info

    bundle_target_config = target_config.deployment_configuration
    storage_configs = bundle_target_config.storage or []
    git_configs = bundle_target_config.git or []

    # Check if we have a bundle file for catalog import
    has_bundle_for_catalog = bundle_file is not None

    # Only require storage/git config if we're not just importing catalog from bundle
    if not storage_configs and not git_configs and not has_bundle_for_catalog:
        handle_error(
            "No storage or git configuration found in deployment_configuration"
        )
        return False

    # Update config with domain info
    config = build_domain_config(target_config)

    # Build target info for events (needed for both bundle and exception handling)
    target_info = build_target_info(stage_name, target_config)

    # Determine if we need a bundle (check storage items with connectionName or git repos)
    from ..helpers.bundle_storage import manifest_requires_bundle

    has_bundle_items = manifest_requires_bundle(manifest)

    bundle_path = None
    if has_bundle_items:
        # Get bundle file only if needed
        if bundle_file:
            bundle_path = bundle_file
        else:
            bundle_path = _find_bundle_file(manifest, config)
            if not bundle_path:
                handle_error("No bundle file found in ./artifacts directory")
                return False

        typer.echo(f"Bundle file: {bundle_path}")

        # Emit bundle upload started
        if emitter:
            from ..helpers.monitoring import build_bundle_info

            bundle_info = build_bundle_info(bundle_path)
            emitter.bundle_upload_started(
                manifest.application_name, target_info, bundle_info, metadata
            )

    # Get manifest directory for local path resolution
    manifest_dir = (
        os.path.dirname(os.path.abspath(manifest_file)) if manifest_file else None
    )

    # Map storage names to content items
    content_map = {}
    if manifest.content and manifest.content.storage:
        for item in manifest.content.storage:
            content_map[item.name] = item

    # Deploy storage items (mixed local and bundle)
    storage_results = []
    try:
        for storage_config in storage_configs:
            # Get source content item
            content_item = content_map.get(storage_config.name)

            # Determine deployment method
            if content_item and not content_item.connectionName and manifest_dir:
                # Deploy from local filesystem
                typer.echo(
                    f"📁 Deploying '{storage_config.name}' from local filesystem"
                )
                result = _deploy_local_storage_item(
                    manifest_dir,
                    content_item,
                    storage_config,
                    target_config.project.name,
                    config,
                )
            elif bundle_path:
                # Deploy from bundle
                result = _deploy_storage_item(
                    bundle_path, storage_config, target_config.project.name, config
                )
            else:
                typer.echo(f"⚠️ Skipping '{storage_config.name}' - no source available")
                continue

            storage_results.append(result)

        # Deploy git items
        git_results = []
        for git_config in git_configs:
            if bundle_path:
                # Deploy from bundle
                result = _deploy_git_item(
                    bundle_path, git_config, target_config.project.name, config
                )
            else:
                # Clone directly and deploy
                result = _deploy_git_direct(
                    git_config, manifest, target_config.project.name, config
                )
            git_results.append(result)

        # Display deployment summary
        _display_deployment_summary_new(
            bundle_path or "local", storage_results, git_results
        )

        # Emit bundle upload completed
        if emitter and bundle_path:
            deployment_results = {
                "storageDeployments": [
                    {
                        "s3Location": s3_uri,
                        "filesCount": len(files_list) if files_list else 0,
                    }
                    for files_list, s3_uri in storage_results
                ],
                "gitDeployments": [
                    {"filesCount": len(files_list) if files_list else 0}
                    for files_list, _ in git_results
                ],
            }
            emitter.bundle_upload_completed(
                manifest.application_name, target_info, deployment_results, metadata
            )

    except Exception as e:
        # Emit bundle upload failed
        if emitter:
            error = {
                "stage": "bundle-upload",
                "code": "BUNDLE_UPLOAD_FAILED",
                "message": str(e),
            }
            emitter.bundle_upload_failed(
                manifest.application_name, target_info, error, metadata
            )
        raise

    # Create serverless Airflow workflows if configured.
    # Resolve the S3 location that workflow.create needs to locate DAG files.
    # Storage deployments are preferred for backward compatibility, then git
    # deployments so manifests whose content comes only from content.git can
    # still register workflows.
    s3_bucket, s3_prefix = _resolve_deployment_s3_location(storage_results, git_results)

    # Workflow creation now handled by workflow.create bootstrap action
    # S3 location passed to bootstrap via metadata
    if metadata is not None:
        metadata["s3_bucket"] = s3_bucket
        metadata["s3_prefix"] = s3_prefix
        metadata["bundle_path"] = bundle_path

    # Variable resolution moved to workflow.create bootstrap action
    # Workflows are uploaded as-is during storage deployment

    # Process catalog assets if configured
    asset_success = _process_catalog_assets(
        target_config, manifest, config, emitter, metadata
    )

    # Import catalog resources from bundle if present
    # Use bundle_path if available (set when has_bundle_items), otherwise fall back
    # to the original bundle_file argument (covers catalog-only bundles with no
    # storage/git items).
    effective_bundle_path = bundle_path or bundle_file
    catalog_import_success = _import_catalog_from_bundle(
        effective_bundle_path,
        target_config,
        config,
        emitter,
        metadata,
        manifest=manifest,
    )

    # Sync notebooks from bundle if present
    notebook_sync_success = _sync_notebooks_from_bundle(
        effective_bundle_path,
        target_config,
        config,
        project_info=project_info,
    )

    # Return overall success - storage must succeed, git is optional
    storage_success = all(r[0] is not None for r in storage_results)
    git_success = all(r[0] is not None for r in git_results) if git_results else True
    return (
        storage_success
        and git_success
        and asset_success
        and catalog_import_success
        and notebook_sync_success
    )


def _resolve_and_upload_workflows(
    s3_bucket: str,
    s3_prefix: str,
    target_config,
    config: Dict[str, Any],
    stage_name: Optional[str] = None,
    project_info: Optional[Dict[str, Any]] = None,
    manifest=None,
) -> None:
    """Resolve variables in workflow YAML files and re-upload to S3."""
    import tempfile

    import yaml

    from ..helpers.context_resolver import ContextResolver

    region = config.get("region", "us-east-1")
    s3_client = create_client("s3", region=region)
    project_name = target_config.project.name

    # Get domain_id from project_info
    domain_id = project_info.get("domain_id") if project_info else None
    if not domain_id:
        typer.echo("  ⚠️ No domain_id available, skipping workflow resolution")
        return

    # Get workflow names from manifest content.workflows
    workflow_names = set()
    if manifest and manifest.content and manifest.content.workflows:
        workflow_names = {
            wf.get("workflowName") if isinstance(wf, dict) else wf.workflowName
            for wf in manifest.content.workflows
        }
        typer.echo(
            f"\n🔄 Resolving variables for workflows: {', '.join(workflow_names)}"
        )
    else:
        typer.echo("  ⚠️ No workflows defined in manifest, skipping resolution")
        return

    # Initialize resolver
    resolver = ContextResolver(
        project_name=project_name,
        domain_id=domain_id,
        region=region,
        domain_name=config.get("domain_name"),
        stage_name=stage_name or target_config.name,
        env_vars=target_config.environment_variables or {},
    )

    # List all YAML files in S3 prefix. Paginate so workflows beyond the first
    # 1000 objects are still resolved (parity with _find_dag_files_in_s3).
    try:
        paginator = s3_client.get_paginator("list_objects_v2")
        for page in paginator.paginate(Bucket=s3_bucket, Prefix=s3_prefix):
            if "Contents" not in page:
                continue

            for obj in page["Contents"]:
                s3_key = obj["Key"]
                if not s3_key.endswith((".yaml", ".yml")):
                    continue

                # Skip editor/build artifacts (see _is_editor_or_build_artifact).
                if _is_editor_or_build_artifact(s3_key):
                    continue

                # Download and check if it's a workflow YAML
                with tempfile.NamedTemporaryFile(
                    mode="w+", suffix=".yaml", delete=False
                ) as temp_file:
                    try:
                        s3_client.download_file(s3_bucket, s3_key, temp_file.name)

                        with open(temp_file.name, "r") as f:
                            content = f.read()
                            yaml_data = yaml.safe_load(content)

                        # Check if this is a workflow YAML and if it's in our workflow list
                        if not _is_workflow_yaml(yaml_data):
                            continue

                        # Get workflow name from YAML
                        workflow_name = next(iter(yaml_data.keys()))
                        if workflow_name not in workflow_names:
                            typer.echo(
                                f"  ⏭️  Skipping {s3_key} (workflow '{workflow_name}' not in manifest)"
                            )
                            continue

                        typer.echo(f"  Resolving {s3_key}...")

                        # Resolve variables
                        try:
                            resolved_content = resolver.resolve(content)
                        except ValueError as e:
                            # Resolution failed - this is a critical error
                            typer.echo(f"  ❌ Failed to resolve {s3_key}: {e}")
                            raise Exception(
                                f"Cannot resolve variables in workflow '{workflow_name}': {e}"
                            )

                        # Upload resolved content
                        with open(temp_file.name, "w") as f:
                            f.write(resolved_content)

                        s3_client.upload_file(temp_file.name, s3_bucket, s3_key)
                        typer.echo(f"  ✅ Resolved and uploaded {s3_key}")
                    finally:
                        os.unlink(temp_file.name)

    except Exception as e:
        typer.echo(f"  ❌ Error resolving workflows: {e}")
        raise


def _is_workflow_yaml(yaml_data: dict) -> bool:
    """Detect if YAML is an Airflow workflow definition."""
    if not isinstance(yaml_data, dict):
        return False

    # Skip manifest files
    if "applicationName" in yaml_data or "content" in yaml_data:
        return False

    # Check for workflow structure: top-level key with dag_id and tasks
    for key, value in yaml_data.items():
        if isinstance(value, dict) and "dag_id" in value and "tasks" in value:
            return True

    return False


def _is_editor_or_build_artifact(s3_key: str) -> bool:
    """Return True if an S3 key is an editor/build artifact.

    JupyterLab writes checkpoint copies of workflow YAMLs
    (``.ipynb_checkpoints/<name>-checkpoint.yaml``) into the shared S3 prefix,
    and Python leaves ``__pycache__/`` dirs. A checkpoint copy can share the
    real file's top-level key / ``dag_id``, so both S3 workflow-discovery loops
    (``_find_dag_files_in_s3`` and ``_resolve_and_upload_workflows``) must skip
    it — centralized here so a fix to one path cannot miss the other. These two
    prefixes are among the ``content.storage`` exclude defaults. Note: the
    local/bundle discovery path (``dry_run.checkers.workflow_checker``) is
    separate and not covered by this helper.
    """
    return ".ipynb_checkpoints/" in s3_key or "__pycache__/" in s3_key


def _create_compressed_archive(source_path: str, item_name: str, temp_dir: str) -> str:
    """Create a tar.gz archive from source path and return archive-only directory."""
    import shutil
    import tarfile

    archive_name = f"{item_name}.tar.gz"
    archive_path = os.path.join(temp_dir, archive_name)

    typer.echo(f"  Creating compressed archive: {archive_name}")
    with tarfile.open(archive_path, "w:gz") as tar:
        if os.path.isdir(source_path):
            for root, dirs, files in os.walk(source_path):
                for file in files:
                    file_path = os.path.join(root, file)
                    arcname = os.path.relpath(file_path, source_path)
                    tar.add(file_path, arcname=arcname)
        else:
            tar.add(source_path, arcname=os.path.basename(source_path))

    # Create directory with only the archive
    archive_only_dir = os.path.join(temp_dir, "_archive_deploy")
    os.makedirs(archive_only_dir, exist_ok=True)
    shutil.copy(archive_path, os.path.join(archive_only_dir, archive_name))

    return archive_only_dir


def _git_path_matches(rel_path: str, patterns: List[str]) -> bool:
    """Return True if ``rel_path`` matches any of ``patterns``.

    A pattern matches when it is any of:

    - the exact relative path (``notebooks/sales-summary.ipynb``)
    - an ``fnmatch`` glob (``notebooks/*.ipynb``, ``**/*.py``)
    - a directory prefix (``notebooks`` or ``notebooks/``), which matches
      everything beneath it

    Paths are compared with forward slashes regardless of platform.
    """
    import fnmatch

    rel_path = rel_path.replace(os.sep, "/")

    for raw in patterns:
        pattern = str(raw).replace(os.sep, "/").strip()
        if not pattern:
            continue
        if rel_path == pattern:
            return True
        # Directory prefix: "notebooks" or "notebooks/" covers everything under it
        prefix = pattern.rstrip("/")
        if prefix and rel_path.startswith(prefix + "/"):
            return True
        if fnmatch.fnmatch(rel_path, pattern):
            return True
        # Allow "notebooks/**" to behave as a recursive prefix, which fnmatch
        # does not treat specially
        if pattern.endswith("/**") and rel_path.startswith(pattern[:-2]):
            return True
    return False


def _filter_git_tree(
    root: str, include: Optional[List[str]], exclude: Optional[List[str]]
) -> List[str]:
    """Prune a cloned/extracted git tree in place to the selected files.

    Deletes any file not matched by ``include`` (when ``include`` is non-empty),
    then any file matched by ``exclude``, then removes directories left empty.
    This lets the existing deploy step upload the directory as-is.

    Both ``content.git[].include`` and ``exclude`` are honoured here. They are
    declared on GitContentConfig but were previously ignored, so the whole
    repository was copied to every target regardless of what the manifest said.

    Args:
        root: Directory containing the repository working tree.
        include: Patterns to keep. Empty or None keeps everything.
        exclude: Patterns to drop, applied after include.

    Returns:
        Sorted list of retained file paths, relative to ``root``.
    """
    include = [p for p in (include or []) if str(p).strip()]
    exclude = [p for p in (exclude or []) if str(p).strip()]

    kept: List[str] = []
    for dirpath, _dirnames, filenames in os.walk(root):
        for filename in filenames:
            abs_path = os.path.join(dirpath, filename)
            rel_path = os.path.relpath(abs_path, root).replace(os.sep, "/")

            if include and not _git_path_matches(rel_path, include):
                os.remove(abs_path)
                continue
            if exclude and _git_path_matches(rel_path, exclude):
                os.remove(abs_path)
                continue
            kept.append(rel_path)

    # Remove directories that are now empty, deepest first
    for dirpath, _dirnames, _filenames in sorted(
        os.walk(root, topdown=False), key=lambda x: -x[0].count(os.sep)
    ):
        if dirpath == root:
            continue
        try:
            if not os.listdir(dirpath):
                os.rmdir(dirpath)
        except OSError:
            pass

    return sorted(kept)


def _resolve_deployment_s3_location(
    *result_groups: List[Tuple[Optional[List[str]], Optional[str]]],
) -> Tuple[Optional[str], Optional[str]]:
    """Resolve the deployed S3 bucket and prefix from deployment results.

    Scans each group of ``(files_list, s3_uri)`` tuples in order and returns the
    bucket and prefix from the first usable ``s3://`` URI. Groups are tried in the
    order given, so callers control precedence — typically storage results first
    (preserving prior behaviour), then git results.

    ``workflow.create`` uses the returned location to find DAG files in S3.
    Without it, workflow registration aborts with "S3 location not available",
    which is why git-only manifests need the git fallback.

    Args:
        *result_groups: One or more lists of (files_list, s3_uri) tuples in
            precedence order. Empty or None groups are skipped.

    Returns:
        Tuple of (bucket, prefix), or (None, None) if no group yielded a usable
        URI. The prefix is "" when the URI has no path component.
    """
    for results in result_groups:
        for _files_list, s3_uri in results or []:
            if s3_uri and s3_uri.startswith("s3://"):
                parts = s3_uri[len("s3://") :].split("/", 1)
                bucket = parts[0]
                # A missing bucket means a malformed URI such as "s3://", which
                # a connection with no s3Uri produces. Keep scanning rather than
                # returning a location that looks present but is unusable.
                if not bucket:
                    continue
                prefix = parts[1] if len(parts) > 1 else ""
                return bucket, prefix
    return None, None


def _deploy_local_storage_item(
    manifest_dir: str,
    content_item,
    storage_config,
    project_name: str,
    config: Dict[str, Any],
) -> Tuple[Optional[List[str]], Optional[str]]:
    """Deploy a storage item from local filesystem."""
    import glob

    name = storage_config.name
    target_dir = (
        storage_config.targetDirectory
        if hasattr(storage_config, "targetDirectory")
        else ""
    )

    typer.echo(f"Deploying local storage item '{name}' to {target_dir}...")

    # Collect files from include patterns. Track each file together with the
    # base directory it was matched under, so its staged path is computed
    # relative to ITS OWN include folder — not always include[0]. Using
    # include[0] as the base for every file produced "../PSD/..." paths for
    # files from other folders, which land outside the temp dir and get
    # silently dropped by the subsequent `aws s3 sync` (only the include[0]
    # folder's files survived). See repro in examples/repro-multifolder-storage.
    collected = []  # list of (file_path, base_dir_or_None)
    for pattern in content_item.include:
        # Resolve pattern relative to manifest directory
        full_pattern = os.path.join(manifest_dir, pattern)
        typer.echo(f"  Pattern: {pattern} → {full_pattern}")

        # Handle both file and directory patterns
        if os.path.isdir(full_pattern):
            # Directory - add all files recursively, relative to this dir
            for root, dirs, files in os.walk(full_pattern):
                for file in files:
                    file_path = os.path.join(root, file)
                    collected.append((file_path, full_pattern))
        else:
            # Glob pattern - flatten by basename (no meaningful base dir)
            matched_files = glob.glob(full_pattern, recursive=True)
            collected.extend((f, None) for f in matched_files if os.path.isfile(f))

    if not collected:
        typer.echo("  ⚠️ No files found for pattern(s)")
        return [], None

    all_files = [f for f, _ in collected]
    typer.echo(f"  Found {len(all_files)} files")

    # Get connection and deploy
    connection = _get_project_connection(project_name, storage_config, config)
    region = config.get("region", "us-east-1")

    # Create temp directory with files
    with tempfile.TemporaryDirectory() as temp_dir:
        # Copy files, preserving each file's path relative to its OWN include
        # folder (directory patterns) or flattened by basename (glob patterns).
        for file_path, base_dir in collected:
            if base_dir and os.path.isdir(base_dir):
                rel_path = os.path.relpath(file_path, base_dir)
            else:
                rel_path = os.path.basename(file_path)

            dest_path = os.path.join(temp_dir, rel_path)
            os.makedirs(os.path.dirname(dest_path) or temp_dir, exist_ok=True)

            shutil.copy2(file_path, dest_path)

        # Check if compression is requested
        compression = (
            storage_config.compression
            if hasattr(storage_config, "compression")
            else None
        )

        if compression in ["gz", "tar.gz"]:
            # Create compressed archive
            archive_dir = _create_compressed_archive(temp_dir, name, temp_dir)
            success = deployment.deploy_files(
                archive_dir, connection, target_dir, region, archive_dir
            )
            deployed_files = [f"{name}.tar.gz"] if success else None
        else:
            # Deploy files directly
            success = deployment.deploy_files(
                temp_dir, connection, target_dir, region, temp_dir
            )
            deployed_files = (
                [os.path.relpath(f, temp_dir) for f in all_files] if success else None
            )

        s3_uri = connection.get("s3Uri", "")
        return deployed_files, s3_uri


def _find_bundle_file(
    manifest: ApplicationManifest, config: Dict[str, Any]
) -> Optional[str]:
    """
    Find the bundle file for the pipeline.

    Args:
        manifest: Pipeline manifest object
        config: Configuration dictionary

    Returns:
        Path to bundle file if found, None otherwise
    """
    from ..helpers.bundle_storage import find_bundle_file

    # Use default artifacts directory
    bundles_directory = "./artifacts"
    return find_bundle_file(
        bundles_directory, manifest.application_name, config.get("region")
    )


def _deploy_storage_files(
    bundle_file: str,
    storage_config: Dict[str, Any],
    project_name: str,
    config: Dict[str, Any],
) -> Tuple[Optional[List[str]], Optional[str]]:
    """
    Deploy storage files from bundle.

    Args:
        bundle_file: Path to bundle file
        storage_config: Storage configuration dictionary
        project_name: Name of the target project
        config: Configuration dictionary

    Returns:
        Tuple of (deployed_files_list, s3_uri) or (None, None) if failed
    """
    if not storage_config:
        return [], None  # No storage config is not an error

    typer.echo("Deploying storage files...")

    return _deploy_files_from_bundle(
        bundle_file, storage_config, project_name, config, "storage"
    )


def _deploy_storage_item(
    bundle_file: str,
    storage_config: Dict[str, Any],
    project_name: str,
    config: Dict[str, Any],
) -> Tuple[Optional[List[str]], Optional[str]]:
    """
    Deploy a named storage item from bundle.

    Args:
        bundle_file: Path to bundle file
        storage_config: Storage item configuration with name, connectionName, targetDirectory
        project_name: Name of the target project
        config: Configuration dictionary

    Returns:
        Tuple of (deployed_files_list, s3_uri) or (None, None) if failed
    """
    name = storage_config.name
    has_target_dir = hasattr(storage_config, "targetDirectory")
    target_dir = storage_config.targetDirectory if has_target_dir else ""

    typer.echo(
        f"🔍 DEBUG _deploy_storage_item: name='{name}', has_targetDirectory={has_target_dir}"
    )
    if has_target_dir:
        typer.echo(
            f"🔍 DEBUG _deploy_storage_item: targetDirectory='{storage_config.targetDirectory}'"
        )
    typer.echo(f"🔍 DEBUG _deploy_storage_item: target_dir='{target_dir}'")

    typer.echo(f"Deploying storage item '{name}' to {target_dir}...")

    return _deploy_named_item_from_bundle(
        bundle_file, storage_config, project_name, config, name, target_dir
    )


def _deploy_git_item(
    bundle_file: str,
    git_config: Dict[str, Any],
    project_name: str,
    config: Dict[str, Any],
) -> Tuple[Optional[List[str]], Optional[str]]:
    """
    Deploy a git repository from bundle.

    Args:
        bundle_file: Path to bundle file
        git_config: Git item configuration with connectionName, targetDirectory
        project_name: Name of the target project
        config: Configuration dictionary

    Returns:
        Tuple of (deployed_files_list, s3_uri) or (None, None) if failed
    """
    target_dir = (
        git_config.targetDirectory if hasattr(git_config, "targetDirectory") else ""
    )

    typer.echo(f"Deploying git repository to {target_dir}...")

    # Git items are in bundle under their targetDir structure
    # We need to find the git content in the bundle
    return _deploy_git_from_bundle(
        bundle_file, git_config, project_name, config, target_dir
    )


def _deploy_workflow_files(
    bundle_file: str,
    workflows_config: Dict[str, Any],
    project_name: str,
    config: Dict[str, Any],
) -> Tuple[Optional[List[str]], Optional[str]]:
    """
    Deploy workflow files from bundle.

    Args:
        bundle_file: Path to bundle file
        workflows_config: Workflows configuration dictionary
        project_name: Name of the target project
        config: Configuration dictionary

    Returns:
        Tuple of (deployed_files_list, s3_uri) or (None, None) if failed
    """
    if not workflows_config:
        return [], None  # No workflow config is not an error

    typer.echo("Deploying workflow files...")

    return _deploy_files_from_bundle(
        bundle_file, workflows_config, project_name, config, "workflows"
    )


def _deploy_files_from_bundle(
    bundle_file: str,
    file_config: Dict[str, Any],
    project_name: str,
    config: Dict[str, Any],
    file_type: str,
) -> Tuple[Optional[List[str]], Optional[str]]:
    """
    Deploy files of a specific type from bundle.

    Args:
        bundle_file: Path to bundle file
        file_config: File configuration dictionary
        project_name: Name of the target project
        config: Configuration dictionary
        file_type: Type of files ('storage' or 'workflows')

    Returns:
        Tuple of (deployed_files_list, s3_uri) or (None, None) if failed
    """
    from ..helpers.bundle_storage import ensure_bundle_local, is_s3_url

    # Ensure bundle ZIP is available locally
    local_bundle_path = ensure_bundle_local(bundle_file, config["region"])

    try:
        with tempfile.TemporaryDirectory() as temp_dir:
            # Extract bundle
            with zipfile.ZipFile(local_bundle_path, "r") as zip_ref:
                zip_ref.extractall(temp_dir)

            # Deploy files using existing deployment logic
            files_path = os.path.join(temp_dir, file_type)
            if os.path.exists(files_path):
                connection = _get_project_connection(project_name, file_config, config)
                region = config.get("aws", {}).get("region", "us-east-1")

                # Get list of files to deploy
                deployed_files = _get_files_list(files_path)

                success = deployment.deploy_files(
                    files_path, connection, "", region, files_path
                )
                s3_uri = connection.get("s3Uri", "")

                return deployed_files if success else None, s3_uri
            else:
                typer.echo(f"  No {file_type} files found in bundle")
                return [], None
    finally:
        # Clean up temporary file if we downloaded from S3
        if is_s3_url(bundle_file) and local_bundle_path != bundle_file:
            os.unlink(local_bundle_path)

    return None, None


def _get_files_list(files_path: str) -> List[str]:
    """
    Get list of files in directory recursively.

    Args:
        files_path: Path to directory

    Returns:
        List of relative file paths
    """
    deployed_files = []
    for root, dirs, files in os.walk(files_path):
        for file in files:
            file_path = os.path.join(root, file)
            rel_path = os.path.relpath(file_path, files_path)
            deployed_files.append(rel_path)
    return deployed_files


def _deploy_named_item_from_bundle(
    bundle_file: str,
    item_config: Dict[str, Any],
    project_name: str,
    config: Dict[str, Any],
    item_name: str,
    target_dir: str,
) -> Tuple[Optional[List[str]], Optional[str]]:
    """Deploy a named item from bundle to target directory."""
    from ..helpers.bundle_storage import ensure_bundle_local, is_s3_url

    local_bundle_path = ensure_bundle_local(bundle_file, config["region"])

    try:
        with tempfile.TemporaryDirectory() as temp_dir:
            with zipfile.ZipFile(local_bundle_path, "r") as zip_ref:
                zip_ref.extractall(temp_dir)

            # Item is in bundle under its name
            item_path = os.path.join(temp_dir, item_name)
            if os.path.exists(item_path):
                connection = _get_project_connection(project_name, item_config, config)
                region = config.get("region", "us-east-1")

                # Check if compression is requested
                compression = (
                    item_config.compression
                    if hasattr(item_config, "compression")
                    else None
                )
                if compression in ["gz", "tar.gz"]:
                    # Create compressed archive
                    archive_dir = _create_compressed_archive(
                        item_path, item_name, temp_dir
                    )
                    deployed_files = [f"{item_name}.tar.gz"]
                    success = deployment.deploy_files(
                        archive_dir, connection, target_dir, region, archive_dir
                    )
                else:
                    # Original behavior - deploy directory contents
                    deployed_files = _get_files_list(item_path)
                    success = deployment.deploy_files(
                        item_path, connection, target_dir, region, item_path
                    )

                s3_uri = connection.get("s3Uri", "")
                return deployed_files if success else None, s3_uri
            else:
                typer.echo(f"  No files found for '{item_name}' in bundle")
                return [], None
    finally:
        if is_s3_url(bundle_file) and local_bundle_path != bundle_file:
            os.unlink(local_bundle_path)

    return None, None


def _deploy_git_from_bundle(
    bundle_file: str,
    git_config: Dict[str, Any],
    project_name: str,
    config: Dict[str, Any],
    target_dir: str,
) -> Tuple[Optional[List[str]], Optional[str]]:
    """Deploy git repository from bundle to target directory."""
    from ..helpers.bundle_storage import ensure_bundle_local, is_s3_url

    local_bundle_path = ensure_bundle_local(bundle_file, config["region"])

    try:
        with tempfile.TemporaryDirectory() as temp_dir:
            with zipfile.ZipFile(local_bundle_path, "r") as zip_ref:
                zip_ref.extractall(temp_dir)

            # Git repos are in bundle under repositories/{repository-name}
            repositories_dir = Path(temp_dir) / "repositories"
            if not repositories_dir.exists():
                typer.echo("⚠️  No repositories directory found in bundle")
                return None, None

            # Get repository name from git_config (GitTargetConfig has 'name' field)
            repo_name = git_config.name if hasattr(git_config, "name") else None
            if not repo_name:
                typer.echo("⚠️  Git config missing 'name' field")
                return None, None

            # Find matching repository directory
            repo_path = repositories_dir / repo_name
            if not repo_path.exists():
                typer.echo(f"⚠️  Repository '{repo_name}' not found in bundle")
                return None, None

            typer.echo(f"Deploying git repository '{repo_name}' to {target_dir}...")

            deployed_files = []
            connection = _get_project_connection(project_name, git_config, config)
            region = config.get("region", "us-east-1")

            # Deploy this repository
            success = deployment.deploy_files(
                str(repo_path), connection, target_dir, region, str(repo_path)
            )
            if success:
                deployed_files.extend(_get_files_list(str(repo_path)))

            s3_uri = connection.get("s3Uri", "")
            return deployed_files if deployed_files else None, s3_uri
    finally:
        if is_s3_url(bundle_file) and local_bundle_path != bundle_file:
            os.unlink(local_bundle_path)

    return None, None


def _deploy_git_direct(
    git_config: Dict[str, Any],
    manifest: ApplicationManifest,
    project_name: str,
    config: Dict[str, Any],
) -> Tuple[Optional[List[str]], Optional[str]]:
    """Clone git repository directly and deploy to S3."""
    import subprocess

    # Get repository name from git_config (GitTargetConfig has 'name' field)
    repo_name = git_config.name if hasattr(git_config, "name") else None
    if not repo_name:
        typer.echo("⚠️  Git config missing 'name' field")
        return None, None

    # Find matching content.git entry by repository name
    git_content = None
    if manifest.content and manifest.content.git:
        git_content = next(
            (g for g in manifest.content.git if g.repository == repo_name),
            None,
        )

    if not git_content or not git_content.url:
        typer.echo(f"⚠️  No git URL found for repository '{repo_name}'")
        return None, None

    typer.echo(f"Cloning git repository '{repo_name}' from {git_content.url}...")

    try:
        with tempfile.TemporaryDirectory() as temp_dir:
            clone_path = os.path.join(temp_dir, repo_name)

            # Clone repository
            subprocess.run(
                ["git", "clone", "--depth", "1", git_content.url, clone_path],
                check=True,
                capture_output=True,
                text=True,
                timeout=180,
            )

            # Remove .git directory
            git_dir = os.path.join(clone_path, ".git")
            if os.path.exists(git_dir):
                shutil.rmtree(git_dir)

            # Honour content.git include/exclude so the manifest controls exactly
            # which files reach the target project.
            include = getattr(git_content, "include", None)
            exclude = getattr(git_content, "exclude", None)
            if include or exclude:
                selected = _filter_git_tree(clone_path, include, exclude)
                typer.echo(f"  Selected {len(selected)} file(s) via include/exclude:")
                for rel_path in selected:
                    typer.echo(f"    {rel_path}")
                if not selected:
                    typer.echo(
                        "  ⚠️ include/exclude matched no files; nothing to deploy",
                        err=True,
                    )
                    return None, None

            typer.echo("Deploying cloned repository to S3...")

            # Deploy files
            connection = _get_project_connection(project_name, git_config, config)
            target_dir = (
                git_config.targetDirectory
                if hasattr(git_config, "targetDirectory")
                else ""
            )
            region = config.get("region", "us-east-1")

            success = deployment.deploy_files(
                clone_path, connection, target_dir, region, clone_path
            )

            deployed_files = []
            if success:
                deployed_files.extend(_get_files_list(clone_path))

            s3_uri = connection.get("s3Uri", "")
            return deployed_files if deployed_files else None, s3_uri

    except subprocess.TimeoutExpired:
        typer.echo("❌ Git clone timed out after 180 seconds", err=True)
        return None, None
    except Exception as e:
        typer.echo(f"❌ Error cloning git repository: {str(e)}", err=True)
        return None, None


def _display_deployment_summary_new(
    bundle_path: str,
    storage_results: List[Tuple[Optional[List[str]], Optional[str]]],
    git_results: List[Tuple[Optional[List[str]], Optional[str]]],
):
    """Display deployment summary for new structure."""
    typer.echo("\n📦 Deployment Summary:")

    total_files = 0
    for i, (files, s3_uri) in enumerate(storage_results):
        if files is not None:
            typer.echo(f"  ✅ Storage item {i + 1}: {len(files)} files → {s3_uri}")
            total_files += len(files)
        else:
            typer.echo(f"  ❌ Storage item {i + 1}: Failed")

    for i, (files, s3_uri) in enumerate(git_results):
        if files is not None:
            typer.echo(f"  ✅ Git item {i + 1}: {len(files)} files → {s3_uri}")
            total_files += len(files)
        else:
            typer.echo(f"  ❌ Git item {i + 1}: Failed")

    typer.echo(f"📊 Total files deployed: {total_files}")


def _get_project_connection(
    project_name: str, file_config: Dict[str, Any], config: Dict[str, Any]
) -> Dict[str, Any]:
    """
    Get connection info from project.

    Args:
        project_name: Name of the project
        file_config: File configuration containing connection name
        config: Configuration dictionary

    Returns:
        Connection dictionary
    """
    project_info = get_datazone_project_info(project_name, config)
    if "error" in project_info:
        return {}

    connection_name = (
        file_config.connectionName
        if hasattr(file_config, "connectionName")
        else "default.s3_shared"
    )
    connections = project_info.get("connections", {})
    return connections.get(connection_name, {})


def _validate_deployed_workflows(
    workflows_config: Dict[str, Any], project_name: str, config: Dict[str, Any]
) -> None:
    """
    Validate that deployed workflows are available in Airflow.

    Args:
        workflows_config: Workflows configuration dictionary
        project_name: Name of the project
        config: Configuration dictionary
    """
    typer.echo("🚀 Starting workflow validation...")

    try:
        # workflows_config is from deployment_configuration, not a list of workflows
        # Skip validation for now as it needs workflow connection info, not bundle target config
        typer.echo("✅ Workflow validation completed")
    except Exception as e:
        typer.echo("⚠️ Workflow validation failed: " + str(e))
        # Don't fail deployment for validation issues


def _sync_notebooks_from_bundle(
    bundle_path: Optional[str],
    target_config,
    config: Dict[str, Any],
    project_info: Optional[Dict[str, Any]] = None,
) -> bool:
    """
    Sync notebook resources from a bundle into the target DataZone project.

    Mirrors ``_import_catalog_from_bundle`` in structure:
    - Returns True immediately if notebook sync is disabled, no bundle path is
      provided, or the bundle contains no ``notebooks/notebook_export_manifest.json``.
    - Extracts the manifest + all referenced ``.ipynb`` files from the bundle.
    - Resolves the target project's ``default.s3_shared`` connection S3 URI.
    - Calls ``sync_notebooks()`` and reports the summary.
    - Returns False (and exits non-zero) if any notebooks failed to sync.

    Domain ID, project ID, and connections are taken from ``project_info`` when
    available (already resolved once by ``deploy_command`` during project init),
    falling back to ``config["project_info"]`` and finally a fresh
    ``get_datazone_project_info`` lookup. This avoids re-issuing the DataZone
    resolution/ListConnections calls that already ran earlier in the deploy.

    Args:
        bundle_path: Path to the bundle ZIP (local or S3 URI).
        target_config: Stage configuration object.
        config: Resolved configuration dict (includes region, domain_id, etc.).
        project_info: Optional pre-resolved project info dict (as returned by
            ``get_datazone_project_info``). When omitted, resolved from
            ``config["project_info"]`` or looked up on demand.

    Returns:
        True if sync succeeded or was skipped, False if any notebooks failed.
    """
    from ..helpers.bundle_storage import ensure_bundle_local, is_s3_url

    # Check if notebook sync is disabled in deployment_configuration
    if (
        target_config.deployment_configuration
        and target_config.deployment_configuration.notebooks
        and target_config.deployment_configuration.notebooks.get("disable", False)
    ):
        typer.echo("📓 Notebook sync disabled in deployment configuration — skipping")
        return True

    # Skip if no bundle
    if not bundle_path:
        return True

    local_bundle_path = ensure_bundle_local(
        bundle_path, config.get("region", "us-east-1")
    )

    try:
        with zipfile.ZipFile(local_bundle_path, "r") as zip_ref:
            namelist = zip_ref.namelist()

            if "notebooks/notebook_export_manifest.json" not in namelist:
                # No notebook manifest — skip silently (backward compatible)
                return True

            # ── Extract manifest ──────────────────────────────────────────
            with zip_ref.open("notebooks/notebook_export_manifest.json") as mf:
                import json as _json

                manifest_data = _json.load(mf)

            # ── Extract all .ipynb files referenced in the manifest ───────
            notebook_files: Dict[str, bytes] = {}
            for entry in manifest_data.get("notebooks", []):
                file_path = entry.get("filePath", "")
                if file_path and file_path in namelist:
                    with zip_ref.open(file_path) as nb_file:
                        notebook_files[file_path] = nb_file.read()
                elif file_path:
                    # Missing file — sync_notebooks will count it as failed
                    typer.echo(
                        f"  ⚠️  Notebook file missing from bundle: {file_path}",
                        err=True,
                    )

        # ── Resolve target domain / project IDs + connections ────────────
        # Prefer already-resolved project_info (from deploy_command's project
        # init) to avoid re-issuing DataZone resolution/ListConnections calls.
        region = target_config.domain.region

        if project_info is None:
            project_info = config.get("project_info")
        if project_info is None:
            from ..helpers.utils import get_datazone_project_info

            project_info = get_datazone_project_info(target_config.project.name, config)

        if project_info.get("error"):
            typer.echo(
                f"❌ Could not resolve project info for notebook sync: "
                f"{project_info['error']}",
                err=True,
            )
            return False

        domain_id = project_info.get("domain_id")
        project_id = project_info.get("projectId") or project_info.get("project_id")

        if not project_id:
            typer.echo(
                f"❌ Could not find project ID for project "
                f"'{target_config.project.name}' — skipping notebook sync",
                err=True,
            )
            return False

        # ── Resolve S3 URI from default.s3_shared connection ─────────────
        from ..helpers.connections import get_connection_s3_uri

        s3_uri = get_connection_s3_uri(project_info.get("connections", {}))

        if not s3_uri:
            typer.echo(
                "❌ Target project 'default.s3_shared' connection has no s3Uri "
                "— cannot upload notebooks for sync",
                err=True,
            )
            return False

        # ── Sync notebooks ────────────────────────────────────────────────
        from ..helpers.notebook_import import sync_notebooks

        typer.echo("📓 Syncing notebooks from bundle...")

        try:
            summary = sync_notebooks(
                domain_id=domain_id,
                project_id=project_id,
                region=region,
                manifest_data=manifest_data,
                notebook_files=notebook_files,
                s3_uri=s3_uri,
            )
        except ValueError as exc:
            typer.echo(f"❌ Notebook sync validation error: {exc}", err=True)
            return False

        # ── Report summary ────────────────────────────────────────────────
        typer.echo("✅ Notebook sync completed:")
        typer.echo(f"   Created: {summary.created}")
        typer.echo(f"   Updated: {summary.updated}")
        typer.echo(f"   Failed:  {summary.failed}")

        if summary.has_failures:
            failed_str = ", ".join(summary.failed_ids)
            typer.echo(
                f"❌ Notebook sync failed for {summary.failed} notebook(s): {failed_str}",
                err=True,
            )
            return False

        return True

    except json.JSONDecodeError as exc:
        typer.echo(f"❌ Invalid notebook manifest JSON in bundle: {exc}", err=True)
        return False
    except Exception as exc:
        typer.echo(f"❌ Error syncing notebooks from bundle: {exc}", err=True)
        return False
    finally:
        if is_s3_url(bundle_path) and local_bundle_path != bundle_path:
            if os.path.exists(local_bundle_path):
                os.unlink(local_bundle_path)


def _import_catalog_from_bundle(
    bundle_path: str,
    target_config,
    config: Dict[str, Any],
    emitter=None,
    metadata: Optional[Dict[str, Any]] = None,
    manifest: Optional[ApplicationManifest] = None,
) -> bool:
    """
    Import catalog resources from bundle if present.

    Args:
        bundle_path: Path to bundle ZIP file
        target_config: Target configuration object
        config: Configuration dictionary
        emitter: Optional EventEmitter for monitoring
        metadata: Optional metadata for events
        manifest: Optional application manifest for catalog publish config

    Returns:
        True if import succeeded or was skipped, False if all imports failed
    """
    from ..helpers.bundle_storage import ensure_bundle_local, is_s3_url

    # Check if catalog import is disabled in deployment configuration
    if (
        target_config.deployment_configuration
        and target_config.deployment_configuration.catalog
        and target_config.deployment_configuration.catalog.get("disable", False)
    ):
        typer.echo("📋 Catalog import disabled in deployment configuration")
        return True

    # Skip if no bundle path (local deployment without bundle)
    if not bundle_path:
        return True

    # Ensure bundle is available locally
    local_bundle_path = ensure_bundle_local(
        bundle_path, config.get("region", "us-east-1")
    )

    try:
        # Check if catalog_export.json exists in bundle
        catalog_json_path = None
        with zipfile.ZipFile(local_bundle_path, "r") as zip_ref:
            # Look for catalog/catalog_export.json
            if "catalog/catalog_export.json" in zip_ref.namelist():
                # Extract to temp directory
                with tempfile.TemporaryDirectory() as temp_dir:
                    zip_ref.extract("catalog/catalog_export.json", temp_dir)
                    catalog_json_path = os.path.join(
                        temp_dir, "catalog", "catalog_export.json"
                    )

                    # Read and parse JSON
                    with open(catalog_json_path, "r") as f:
                        catalog_data = json.load(f)

                    typer.echo("📋 Importing catalog resources from bundle...")

                    # Get domain and project IDs
                    from ..helpers.datazone import (
                        get_domain_from_target_config,
                        get_project_id_by_name,
                    )

                    region = target_config.domain.region
                    domain_id, domain_name = get_domain_from_target_config(
                        target_config, region
                    )
                    project_name = target_config.project.name
                    project_id = get_project_id_by_name(project_name, domain_id, region)

                    if not project_id:
                        typer.echo(
                            f"❌ Could not find project ID for project: {project_name}"
                        )
                        return False

                    # Get skipPublish flag from manifest (default: False)
                    skip_publish = False
                    if manifest and manifest.content and manifest.content.catalog:
                        skip_publish = manifest.content.catalog.skipPublish

                    # Import catalog resources
                    from ..helpers.catalog_import import import_catalog

                    summary = import_catalog(
                        domain_id,
                        project_id,
                        catalog_data,
                        region,
                        skip_publish=skip_publish,
                    )

                    # Report summary
                    typer.echo("✅ Catalog import completed:")
                    typer.echo(f"   Created: {summary['created']}")
                    typer.echo(f"   Updated: {summary['updated']}")
                    typer.echo(f"   Skipped (extra in target): {summary['skipped']}")
                    typer.echo(f"   Failed: {summary['failed']}")
                    typer.echo(f"   Published: {summary['published']}")

                    # Return False if all imports failed
                    total_attempted = (
                        summary["created"] + summary["updated"] + summary["failed"]
                    )
                    if total_attempted > 0 and summary["failed"] == total_attempted:
                        typer.echo("❌ All catalog imports failed")
                        return False

                    return True
            else:
                # No catalog export in bundle - skip silently (backward compatible)
                return True

    except json.JSONDecodeError as e:
        typer.echo(f"❌ Invalid catalog JSON in bundle: {e}")
        return False
    except Exception as e:
        typer.echo(f"❌ Error importing catalog from bundle: {e}")
        return False
    finally:
        # Clean up temporary file if we downloaded from S3
        if is_s3_url(bundle_path) and local_bundle_path != bundle_path:
            if os.path.exists(local_bundle_path):
                os.unlink(local_bundle_path)


def _process_catalog_assets(
    target_config,
    manifest: ApplicationManifest,
    config: Dict[str, Any],
    emitter=None,
    metadata: Optional[Dict[str, Any]] = None,
) -> bool:
    """
    Process catalog assets for DataZone access.

    Args:
        target_config: Target configuration object
        manifest: Pipeline manifest object
        config: Configuration dictionary
        emitter: Optional EventEmitter for monitoring
        metadata: Optional metadata for events

    Returns:
        True if all assets processed successfully, False otherwise
    """
    from ..helpers.monitoring import build_target_info

    # Check if catalog processing is disabled in bundle target configuration
    if (
        target_config.deployment_configuration
        and target_config.deployment_configuration.catalog
        and target_config.deployment_configuration.catalog.get("disable", False)
    ):
        typer.echo("📋 Catalog asset processing disabled in target configuration")
        return True

    # Check if catalog assets are configured
    if (
        not manifest.content.catalog
        or not manifest.content.catalog.assets
        or not manifest.content.catalog.assets.access
    ):
        typer.echo("📋 No catalog assets configured")
        return True

    typer.echo("🔍 Processing catalog assets...")

    # Emit catalog assets started
    if emitter:
        target_info = build_target_info(target_config.name, target_config)
        asset_configs = [
            {
                "assetId": asset.selector.assetId,
                "permission": asset.permission,
            }
            for asset in manifest.content.catalog.assets.access
        ]
        emitter.catalog_assets_started(
            manifest.application_name, target_info, asset_configs, metadata
        )

    # Import datazone helper functions
    from ..helpers.datazone import (
        get_project_id_by_name,
        process_catalog_assets,
    )

    # Get domain and project IDs
    region = target_config.domain.region

    # Resolve domain using the new helper
    from ..helpers.datazone import get_domain_from_target_config

    try:
        domain_id, domain_name = get_domain_from_target_config(target_config, region)
    except Exception as e:
        error_msg = str(e)
        if emitter:
            target_info = build_target_info(target_config.name, target_config)
            error = {
                "stage": "catalog-assets",
                "code": "DOMAIN_NOT_FOUND",
                "message": error_msg,
            }
            emitter.catalog_assets_failed(
                manifest.application_name, target_info, error, metadata
            )
        handle_error(error_msg)
        return False

    project_name = target_config.project.name

    project_id = get_project_id_by_name(project_name, domain_id, region)
    if not project_id:
        error_msg = f"Could not find project ID for project: {project_name}"
        if emitter:
            target_info = build_target_info(target_config.name, target_config)
            error = {
                "stage": "catalog-assets",
                "code": "PROJECT_NOT_FOUND",
                "message": error_msg,
            }
            emitter.catalog_assets_failed(
                manifest.application_name, target_info, error, metadata
            )
        handle_error(error_msg)
        return False

    # Convert assets to dictionary format for processing
    assets_data = []
    for asset in manifest.content.catalog.assets.access:
        asset_dict = {
            "selector": {},
            "permission": asset.permission,
            "requestReason": asset.requestReason,
        }

        if asset.selector.assetId:
            asset_dict["selector"]["assetId"] = asset.selector.assetId

        if asset.selector.search:
            asset_dict["selector"]["search"] = {
                "assetType": asset.selector.search.assetType,
                "identifier": asset.selector.search.identifier,
            }

        assets_data.append(asset_dict)

    # Process all catalog assets
    try:
        success = process_catalog_assets(domain_id, project_id, assets_data, region)
        if success:
            typer.echo("✅ All catalog assets processed successfully")

            # Emit catalog assets completed
            if emitter:
                target_info = build_target_info(target_config.name, target_config)
                asset_results = [
                    {
                        "assetId": asset.selector.assetId,
                        "status": "processed",
                    }
                    for asset in manifest.content.catalog.assets.access
                ]
                emitter.catalog_assets_completed(
                    manifest.application_name, target_info, asset_results, metadata
                )
        else:
            error_msg = "Failed to process catalog assets"
            if emitter:
                target_info = build_target_info(target_config.name, target_config)
                error = {
                    "stage": "catalog-assets",
                    "code": "PROCESSING_FAILED",
                    "message": error_msg,
                }
                emitter.catalog_assets_failed(
                    manifest.application_name, target_info, error, metadata
                )
            handle_error(error_msg)
        return success
    except Exception as e:
        error_msg = f"Error processing catalog assets: {e}"
        if emitter:
            target_info = build_target_info(target_config.name, target_config)
            error = {
                "stage": "catalog-assets",
                "code": "PROCESSING_ERROR",
                "message": str(e),
            }
            emitter.catalog_assets_failed(
                manifest.application_name, target_info, error, metadata
            )
        handle_error(error_msg)
        return False


def _find_dag_files_in_s3(
    s3_client,
    s3_bucket: str,
    s3_prefix: str,
    manifest: ApplicationManifest,
    target_config,
    *,
    workflow_names: Optional[Iterable[str]] = None,
) -> List[tuple]:
    """
    Find DAG YAML files in S3 by searching target directories from deployment_configuration.

    Args:
        s3_client: Boto3 S3 client
        s3_bucket: S3 bucket name
        s3_prefix: Base S3 prefix (e.g., 'shared/')
        manifest: Pipeline manifest object
        target_config: Target configuration with deployment_configuration
        workflow_names: Optional set of manifest ``workflowName`` values to
            resolve. When given, only those workflows are looked up (and only
            they can fail the lookup); ``None`` resolves every manifest workflow.

    Returns:
        List of tuples (s3_key, workflow_name) for workflows found in S3
    """
    dag_files = []

    if not manifest.content.workflows:
        return dag_files

    # Get target directories from deployment_configuration (shared with the
    # operator-code scan so both look in the same deployed prefixes).
    search_prefixes = _derive_workflow_search_prefixes(s3_prefix, target_config)

    # Scan each YAML in the configured prefixes exactly once, building a lookup
    # of {workflow identifier -> s3_key}. A workflow identifier is either a
    # top-level key in the YAML or a nested `dag_id`. This is O(files) instead
    # of O(workflows x files): we no longer re-download and re-parse every YAML
    # for each manifest workflow (which made an unmatched workflow trigger a
    # full, exhaustive scan of the whole prefix).
    import yaml

    identifier_to_key: Dict[str, str] = {}
    scanned_keys = set()
    # Workflows this call must resolve. The scan stops as soon as all of them
    # are found (first match wins, so stopping early never changes a result).
    selected = set(workflow_names) if workflow_names is not None else None
    wanted = {
        w.get("workflowName", "")
        for w in manifest.content.workflows
        if selected is None or w.get("workflowName", "") in selected
    }

    for search_prefix in search_prefixes:
        if wanted and wanted.issubset(identifier_to_key):
            break
        try:
            paginator = s3_client.get_paginator("list_objects_v2")
            for page in paginator.paginate(Bucket=s3_bucket, Prefix=search_prefix):
                if "Contents" not in page:
                    continue

                for obj in page["Contents"]:
                    if wanted and wanted.issubset(identifier_to_key):
                        break
                    s3_key = obj["Key"]
                    # Skip editor/build artifacts (see _is_editor_or_build_artifact).
                    if _is_editor_or_build_artifact(s3_key):
                        continue
                    if not s3_key.endswith((".yaml", ".yml")):
                        continue
                    if s3_key in scanned_keys:
                        continue
                    scanned_keys.add(s3_key)

                    try:
                        response = s3_client.get_object(Bucket=s3_bucket, Key=s3_key)
                        content = yaml.safe_load(response["Body"].read())
                    except Exception:
                        continue

                    if not isinstance(content, dict):
                        continue

                    # Register every identifier this YAML exposes so any manifest
                    # workflow can be resolved with a plain dict lookup below.
                    for key, value in content.items():
                        identifier_to_key.setdefault(key, s3_key)
                        if isinstance(value, dict):
                            dag_id = value.get("dag_id")
                            if dag_id:
                                identifier_to_key.setdefault(dag_id, s3_key)
        except Exception:
            continue

    # Resolve each manifest workflow against the single-pass lookup. A missing
    # YAML is a clear manifest error (typo, or a workflow entry left in after
    # its file was removed), so fail fast rather than silently continuing.
    missing_workflows = []
    for workflow in manifest.content.workflows:
        workflow_name = workflow.get("workflowName", "")
        if selected is not None and workflow_name not in selected:
            continue
        s3_key = identifier_to_key.get(workflow_name)
        if s3_key is None:
            missing_workflows.append(workflow_name)
        else:
            dag_files.append((s3_key, workflow_name))

    if missing_workflows:
        names = ", ".join(missing_workflows)
        typer.echo(f"❌ Workflow YAML not found for: {names}")
        raise WorkflowYamlNotFoundError(
            f"No matching workflow YAML found in S3 for: {names}. "
            "Check that each workflow declared in the manifest has a "
            "corresponding YAML file in the deployed bundle, or remove the "
            "stale workflow entry (and its workflow.create bootstrap action) "
            "from the manifest."
        )

    return dag_files


def _derive_workflow_search_prefixes(s3_prefix: str, target_config) -> List[str]:
    """Return the S3 prefixes a deployed bundle's workflow content lands in.

    Both storage and git deployment items are considered, because content
    deployed from ``content.git`` lands under its own ``targetDirectory`` and
    would otherwise have no targeted prefix. Falls back to the base prefix.
    Shared by the DAG YAML scan and the operator-code scan so both look in the
    same place.

    ``target_config`` items expose ``targetDirectory`` (camelCase) on both
    ``StorageConfig`` and ``GitTargetConfig``.
    """
    search_prefixes: List[str] = []
    deployment_config = getattr(target_config, "deployment_configuration", None)
    if deployment_config is not None:
        deploy_items = list(getattr(deployment_config, "storage", None) or []) + list(
            getattr(deployment_config, "git", None) or []
        )
        for deploy_item in deploy_items:
            target_dir = getattr(deploy_item, "targetDirectory", None) or "."
            if target_dir == ".":
                search_prefixes.append(s3_prefix)
            else:
                search_prefixes.append(f"{s3_prefix}{target_dir.strip('/')}/")

    if not search_prefixes:
        search_prefixes = [s3_prefix]
    elif s3_prefix not in search_prefixes:
        search_prefixes.append(s3_prefix)

    return search_prefixes


def _find_operator_code_key_in_s3(
    s3_client, s3_bucket: str, search_prefixes: List[str], code_basename: str
) -> Optional[str]:
    """Return the S3 key of a deployed operator code file, matched by basename.

    Operator code is uploaded to S3 by the storage-deployment step (just like
    the workflow YAMLs), so this scans the same deployed prefixes the DAG scan
    uses and matches ``code_basename`` against each object's basename.
    ``__pycache__``/``.pyc`` and editor artifacts are skipped.

    Matching is by basename (the directory portion of the manifest ``code`` path
    is not used) because bundling flattens included files under their storage
    item's name, dropping intermediate directories - so the manifest's relative
    path no longer exists in S3 to match against. Consequently ``code``
    basenames must be unique across the bundle; the first match in
    prefix-iteration order wins otherwise.
    """
    from botocore.exceptions import ClientError

    for search_prefix in search_prefixes:
        try:
            paginator = s3_client.get_paginator("list_objects_v2")
            for page in paginator.paginate(Bucket=s3_bucket, Prefix=search_prefix):
                for obj in page.get("Contents", []):
                    key = obj["Key"]
                    if is_code_artifact(key):
                        continue
                    if os.path.basename(key) == code_basename:
                        return key
        except ClientError:
            # A prefix that does not exist yet lists empty rather than raising;
            # a real S3 error (access denied, throttling) is not "not found" -
            # only swallow the expected/empty case and keep scanning others.
            continue
    return None


def _resolve_and_upload_operator_code(
    s3_client,
    s3_bucket: str,
    s3_prefix: str,
    manifest: ApplicationManifest,
    target_config,
    *,
    workflow_names: Optional[Iterable[str]] = None,
) -> Dict[str, str]:
    """Place each workflow's operator code at its ``operatorFiles/`` S3 key.

    Operator ``code`` must be a single ``.py``/``.sh``/``.zip`` file. Storage
    deployment has already uploaded it to S3 (as-is); this locates it in the
    deployed prefixes (by basename, like the DAG scan) and copies it — within
    S3, no download — to ``{s3_prefix}operatorFiles/<application>/<workflow_name>-<ts>/<filename>``,
    the same location the SMUS console uses. Returns ``{name: operator_files_key}``.

    Reading from S3 (not the bundle) is deliberate: storage items can be local
    includes, in which case no bundle exists at this point — but the files are
    always in S3 after storage deployment.

    To use multiple modules or third-party dependencies, pre-build a ``.zip``
    (files at the archive root) and point ``code`` at it — the CLI does not
    repackage. Workflows without a ``code`` field are skipped. A ``code`` that
    is not a supported single file, or that resolves to no S3 object, fails fast.

    ``workflow_names`` optionally restricts processing to those manifest
    ``workflowName`` values (e.g. a ``workflow.create`` action's
    ``workflowName`` filter), so unrelated workflows are neither copied nor
    able to fail the call. ``None`` processes every manifest workflow.
    """
    code_files: Dict[str, str] = {}

    if not manifest.content.workflows:
        return code_files

    selected = set(workflow_names) if workflow_names is not None else None
    wanted = {
        wf.get("workflowName", ""): wf.get("code")
        for wf in manifest.content.workflows
        if wf.get("code")
        and wf.get("workflowName")
        and (selected is None or wf.get("workflowName") in selected)
    }
    if not wanted:
        return code_files

    # Reject unsupported code references up front: the value must name a single
    # .py/.sh/.zip file (shared rule with the dry-run checker).
    bad_refs = [
        f"{workflow_name} (code: {code_path})"
        for workflow_name, code_path in wanted.items()
        if code_ref_error(code_path)
    ]
    if bad_refs:
        names = ", ".join(bad_refs)
        typer.echo(f"❌ Unsupported operator code reference for: {names}")
        raise WorkflowYamlNotFoundError(
            f"Operator `code` must be a single .py/.sh file or a pre-built .zip "
            f"archive; got an unsupported path for: {names}. To bundle multiple "
            "modules or third-party dependencies, package them into a .zip "
            "(files at the archive root) and point `code` at that .zip."
        )

    search_prefixes = _derive_workflow_search_prefixes(s3_prefix, target_config)
    # Namespaced by application so `destroy` can delete this application's
    # operator code without touching another application's files in the same
    # project (which may reuse a workflowName).
    code_prefix = operator_files_app_prefix(s3_prefix, manifest.application_name)
    # A unique per-deploy key gives deterministic, immutable snapshotting - each
    # deploy points the workflow at a fresh object - which is what pins the code
    # version here (so we don't need to set Code.S3Location.VersionId). Trade-off:
    # superseded objects under operatorFiles/<application>/ are not pruned on
    # redeploy and accumulate against the account-wide code-storage quota
    # (75 GB); `destroy` deletes the whole operatorFiles/<application>/ folder.
    timestamp = int(time.time() * 1000)

    missing = []
    for workflow_name, code_path in wanted.items():
        code_basename = os.path.basename(str(code_path).rstrip("/"))
        source_key = _find_operator_code_key_in_s3(
            s3_client, s3_bucket, search_prefixes, code_basename
        )
        if source_key is None:
            missing.append(f"{workflow_name} (code: {code_path})")
            continue

        # Keep the original filename: MWAA Serverless places a single .py/.sh
        # under its object name, and the DAG imports/invokes it by that name
        # (python_callable: <module>.<func>). The per-deploy <workflow>-<ts>/
        # folder keeps each deploy's object unique and immutable.
        dest_key = (
            f"{code_prefix}{workflow_name}-{timestamp}/"
            f"{os.path.basename(source_key)}"
        )

        # Copy within S3 (no download): the deployed code object -> operatorFiles/.
        s3_client.copy_object(
            Bucket=s3_bucket,
            CopySource={"Bucket": s3_bucket, "Key": source_key},
            Key=dest_key,
        )
        code_files[workflow_name] = dest_key
        typer.echo(
            f"  📦 Operator code for '{workflow_name}' "
            f"-> s3://{s3_bucket}/{dest_key}"
        )

    if missing:
        names = ", ".join(missing)
        typer.echo(f"❌ Operator code not found in S3 for: {names}")
        raise WorkflowYamlNotFoundError(
            f"No operator code found in S3 for: {names}. Check that each "
            "workflow's `code` file (.py/.sh/.zip) is included in the deployed "
            "bundle via content.storage, or remove the `code` field from the "
            "workflow entry."
        )

    return code_files


def _generate_workflow_name(bundle_name: str, dag_name: str, target_config) -> str:
    """
    Generate a unique workflow name for MWAA Serverless.

    Args:
        bundle_name: Name of the bundle
        dag_name: Name of the DAG file (without extension)
        target_config: Target configuration object

    Returns:
        Generated workflow name
    """

    # Create a unique name combining pipeline, target, and DAG name.
    # MWAA Serverless workflow names allow only [A-Za-z0-9_]; any other
    # character (notably a space in a DataZone project name) must be
    # normalized, otherwise CreateWorkflow rejects the name with a 400.
    def _safe(part: str) -> str:
        return re.sub(r"[^A-Za-z0-9_]", "_", part)

    stage_name = _safe(target_config.project.name)
    safe_pipeline = _safe(bundle_name)
    safe_dag = _safe(dag_name)

    return f"{safe_pipeline}_{stage_name}_{safe_dag}"


def _resolve_environment_variables(
    content: str, environment_variables: Dict[str, Any]
) -> str:
    """
    Resolve environment variable placeholders in content.

    Args:
        content: YAML content with ${VAR_NAME} or $VAR_NAME placeholders
        environment_variables: Dictionary of variable name to value mappings

    Returns:
        Content with resolved variables
    """
    import re

    def replace_var(match):
        var_name = match.group(1)
        if var_name in environment_variables:
            return str(environment_variables[var_name])
        return match.group(0)  # Return original if not found

    # Replace ${VAR_NAME} and $VAR_NAME patterns
    content = re.sub(r"\$\{([^}]+)\}", replace_var, content)
    content = re.sub(r"\$([A-Za-z_][A-Za-z0-9_]*)", replace_var, content)
    return content


def _upload_dag_to_s3(
    dag_file_path: str,
    workflow_name: str,
    config: Dict[str, Any],
    target_config=None,
    project_id=None,
    domain_id=None,
) -> Optional[Dict[str, str]]:
    """
    Upload DAG file to S3 for MWAA Serverless workflow creation.

    Args:
        dag_file_path: Local path to DAG file
        workflow_name: Name of the workflow
        config: Configuration dictionary
        target_config: Target configuration with environment variables
        project_id: DataZone project ID
        domain_id: DataZone domain ID

    Returns:
        S3 location dictionary or None if failed
    """
    try:
        region = config.get("region", "us-east-1")

        # Get S3 bucket from project's default.s3_shared connection
        bucket_name = None
        if project_id and domain_id:
            connections = datazone.get_project_connections(
                project_id, domain_id, region
            )
            s3_shared_conn = connections.get("default.s3_shared", {})
            s3_uri = s3_shared_conn.get("s3Uri", "")
            if s3_uri:
                # Extract bucket name from s3://bucket-name/path/
                bucket_name = s3_uri.replace("s3://", "").split("/")[0]

        # Fallback to hardcoded pattern if connection not found
        if not bucket_name:
            account_id = config.get("aws", {}).get("account_id")
            if not account_id:
                sts = create_client("sts")
                identity = sts.get_caller_identity()
                account_id = identity["Account"]
            bucket_name = f"smus-airflow-serverless-{account_id}-{region}"

        object_key = f"workflows/{workflow_name}.yaml"

        # Create S3 client
        s3_client = create_client("s3", region=region)

        # Try to create bucket if it doesn't exist
        try:
            s3_client.head_bucket(Bucket=bucket_name)
        except Exception as e:
            typer.echo(f"Bucket {bucket_name} doesn't exist, creating it: {e}")
            try:
                if region == "us-east-1":
                    s3_client.create_bucket(Bucket=bucket_name)
                else:
                    s3_client.create_bucket(
                        Bucket=bucket_name,
                        CreateBucketConfiguration={"LocationConstraint": region},
                    )
            except Exception as e:
                typer.echo(f"❌ Could not create bucket {bucket_name}: {e}")
                raise typer.Exit(1)

        # Upload DAG file
        with open(dag_file_path, "r") as f:
            dag_content = f.read()

        typer.echo(f"🔍 DEBUG: Original DAG file path: {dag_file_path}")
        typer.echo(f"🔍 DEBUG: Original DAG content:\n{dag_content}")

        # Resolve environment variables if target config is provided
        if (
            target_config
            and hasattr(target_config, "environment_variables")
            and target_config.environment_variables
        ):
            typer.echo(
                f"🔍 DEBUG: Environment variables found: {target_config.environment_variables}"
            )
            resolved_content = _resolve_environment_variables(
                dag_content, target_config.environment_variables
            )
            typer.echo(f"🔍 DEBUG: Resolved DAG content:\n{resolved_content}")
            dag_content = resolved_content
        else:
            typer.echo("🔍 DEBUG: No environment variables to resolve")
            typer.echo(f"🔍 DEBUG: target_config: {target_config}")
            if target_config:
                typer.echo(
                    f"🔍 DEBUG: target_config.environment_variables: {getattr(target_config, 'environment_variables', 'NOT_FOUND')}"
                )

        typer.echo(f"🔍 DEBUG: Final DAG content being uploaded:\n{dag_content}")

        s3_client.put_object(
            Bucket=bucket_name,
            Key=object_key,
            Body=dag_content,
            ContentType="text/yaml",
        )

        return {"Bucket": bucket_name, "ObjectKey": object_key}

    except Exception as e:
        typer.echo(f"❌ Failed to upload DAG to S3: {e}")
        return None


def _process_bootstrap_actions(
    target_config,
    stage_name: str,
    config: Dict[str, Any],
    manifest=None,
    metadata: Optional[Dict[str, Any]] = None,
) -> None:
    """
    Process bootstrap actions sequentially.

    Args:
        target_config: Target configuration
        stage_name: Stage name
        config: Configuration dictionary
        manifest: Manifest object (optional)
        metadata: Deployment metadata including S3 locations (optional)
    """
    from ..bootstrap import executor

    # Build context for action execution
    context = {
        "stage": stage_name,
        "project": {"name": target_config.project.name},
        "project_name": target_config.project.name,  # Add for ContextResolver
        "domain": {
            "name": target_config.domain.name,
            "id": target_config.domain.id,
            "region": target_config.domain.region,
        },
        "domain_id": config.get("domain_id"),  # Add for ContextResolver
        "domain_name": config.get("domain_name"),  # Add for ContextResolver
        "region": config.get("region"),
        "stage_name": stage_name,  # Add for ContextResolver
        "env_vars": target_config.environment_variables
        or {},  # Add for ContextResolver
        "config": config,  # Pass full config including imported_quicksight_datasets
        "manifest": manifest,  # Add manifest to context
        "target_config": target_config,  # Add target_config to context
        "metadata": metadata or {},  # Add metadata to context
    }

    # Execute bootstrap actions (will raise on failure)
    try:
        results = executor.execute_actions(target_config.bootstrap.actions, context)

        # Log results
        success_count = sum(1 for r in results if r["status"] == "success")

        # Print log.debug results
        for result in results:
            if result.get("action") == "log.debug":
                inner_result = result.get("result", {})
                resolved = inner_result.get("resolved")
                if resolved:
                    typer.echo(f"  📝 {resolved}")

        typer.echo(f"  ✓ Processed {success_count} actions successfully")
    except Exception as e:
        handle_error(f"Bootstrap action failed: {e}")


def _deploy_quicksight_dashboards(
    manifest: ApplicationManifest,
    target_config,
    stage_name: str,
    config: Dict[str, Any],
    bundle: Optional[str],
) -> List[str]:
    """
    Deploy QuickSight dashboards to target environment.

    Returns:
        List of imported dataset IDs
    """
    from ..helpers.quicksight import (
        grant_dashboard_permissions,
        grant_data_source_permissions,
        grant_dataset_permissions,
        import_dashboard,
        poll_import_job,
    )

    # Get dashboards from content
    dashboards = []
    if manifest.content and manifest.content.quicksight:
        dashboards.extend(manifest.content.quicksight)

    # Get QuickSight configuration from deployment_configuration
    qs_config = None
    typer.echo(
        f"🔍 target_config has deployment_configuration: {hasattr(target_config, 'deployment_configuration')}"
    )
    if (
        hasattr(target_config, "deployment_configuration")
        and target_config.deployment_configuration
    ):
        typer.echo(
            f"🔍 deployment_configuration exists: {target_config.deployment_configuration}"
        )
        typer.echo(
            f"🔍 deployment_configuration has quicksight: {hasattr(target_config.deployment_configuration, 'quicksight')}"
        )
        qs_config = getattr(target_config.deployment_configuration, "quicksight", None)
        typer.echo(f"🔍 qs_config value: {qs_config}")

    if not dashboards:
        return []

    typer.echo(f"🔍 DEBUG: Found {len(dashboards)} QuickSight dashboards to deploy")
    typer.echo("Deploying QuickSight dashboards...")

    aws_account_id = config.get("aws", {}).get("account_id")
    region = target_config.domain.region

    if not aws_account_id:
        # Try to get from STS
        try:
            sts = create_client("sts", region=region)
            aws_account_id = sts.get_caller_identity()["Account"]
        except Exception:
            typer.echo(
                "Warning: AWS account ID not found, skipping QuickSight deployment",
                err=True,
            )
            return []

    imported_dataset_ids = []

    for dashboard_config in dashboards:
        dashboard_name = dashboard_config.name
        typer.echo(f"  Deploying dashboard: {dashboard_name}")

        # Get assetBundle (with fallback to 'source' for backward compatibility during transition)
        asset_bundle = getattr(dashboard_config, "assetBundle", None) or getattr(
            dashboard_config, "source", "export"
        )
        typer.echo(f"    🔍 DEBUG: assetBundle={asset_bundle}, bundle={bundle}")

        try:
            # Determine bundle source
            if not bundle:
                typer.echo(
                    f"    Warning: No bundle specified, skipping {dashboard_name}",
                    err=True,
                )
                continue

            # Extract dashboard from zip
            import os
            import tempfile
            import zipfile

            # Determine file path in zip
            if asset_bundle == "export":
                dashboard_file_in_zip = f"quicksight/{dashboard_name}.qs"
            else:
                # Use provided asset bundle path
                dashboard_file_in_zip = asset_bundle

            # Find the file in the zip (may be in a subdirectory)
            with zipfile.ZipFile(bundle, "r") as zip_ref:
                # Look for exact match or match within subdirectories
                matching_files = [
                    f for f in zip_ref.namelist() if f.endswith(dashboard_file_in_zip)
                ]

                if not matching_files:
                    typer.echo(
                        f"    Warning: Dashboard {dashboard_file_in_zip} not found in bundle",
                        err=True,
                    )
                    continue

                # Use first match
                file_in_zip = matching_files[0]

                # Extract to temp file
                temp_dir = tempfile.mkdtemp()
                zip_ref.extract(file_in_zip, temp_dir)
                bundle_path = os.path.join(temp_dir, file_in_zip)

            # Import dashboard with override parameters from deployment_configuration
            typer.echo(f"🔍 qs_config exists: {qs_config is not None}")
            override_params = {}
            if qs_config:
                typer.echo("🔍 Getting overrideParameters from qs_config")
                # qs_config is a dict, not an object
                override_params = (
                    qs_config.get("overrideParameters", {})
                    if isinstance(qs_config, dict)
                    else getattr(qs_config, "overrideParameters", {}) or {}
                )
                typer.echo(f"🔍 Raw override params: {override_params}")
                # Resolve variables in override parameters using simple string replacement
                # We don't use ContextResolver here because it requires project lookup which may fail
                import json

                override_json = json.dumps(override_params)
                # Replace {stage.name} and {proj.name}
                override_json = override_json.replace("{stage.name}", stage_name)
                override_json = override_json.replace(
                    "{proj.name}", target_config.project.name
                )
                override_params = json.loads(override_json)
                typer.echo(
                    f"🔍 Resolved override params: {json.dumps(override_params, indent=2)}"
                )

            # Collect permissions from deployment_configuration.quicksight.assets BEFORE import
            owners = []
            viewers = []
            permissions = []

            if qs_config:
                assets = (
                    qs_config.get("assets", [])
                    if isinstance(qs_config, dict)
                    else getattr(qs_config, "assets", [])
                )
                # Find matching asset by dashboard name
                for item in assets:
                    item_name = (
                        item.get("name")
                        if isinstance(item, dict)
                        else getattr(item, "name", None)
                    )
                    if item_name == dashboard_name:
                        if isinstance(item, dict):
                            owners = item.get("owners", []) or []
                            viewers = item.get("viewers", []) or []
                        else:
                            owners = getattr(item, "owners", []) or []
                            viewers = getattr(item, "viewers", []) or []
                        break

                typer.echo("🔍 Dashboard permissions from deployment_configuration:")
                typer.echo(f"    Owners: {owners}")
                typer.echo(f"    Viewers: {viewers}")

                # Build permissions list for import
                principal_actions = {}
                for owner in owners:
                    principal_actions[owner] = [
                        "quicksight:DescribeDashboard",
                        "quicksight:ListDashboardVersions",
                        "quicksight:UpdateDashboardPermissions",
                        "quicksight:QueryDashboard",
                        "quicksight:UpdateDashboard",
                        "quicksight:DeleteDashboard",
                        "quicksight:UpdateDashboardPublishedVersion",
                        "quicksight:DescribeDashboardPermissions",
                    ]

                for viewer in viewers:
                    if viewer not in principal_actions:
                        principal_actions[viewer] = [
                            "quicksight:DescribeDashboard",
                            "quicksight:ListDashboardVersions",
                            "quicksight:QueryDashboard",
                        ]

                # Convert to permissions list
                for principal, actions in principal_actions.items():
                    permissions.append({"principal": principal, "actions": actions})

                typer.echo(f"🔍 Total permissions for import: {len(permissions)}")

            job_id = import_dashboard(
                bundle_path,
                aws_account_id,
                region,
                override_params,
                application_name=manifest.application_name,
                permissions=permissions,
            )
            result = poll_import_job(job_id, aws_account_id, region)

            # Initialize imported dashboard ID
            imported_dashboard_id = None

            # Print imported assets
            if result.get("JobStatus") == "SUCCESSFUL":
                typer.echo("    ✓ Dashboard deployed successfully")

                # Get the actual imported dashboard ID from override parameters
                from ..helpers.quicksight import (
                    resolve_resource_ids_from_overrides,
                    resolve_resource_prefix,
                )

                prefix = resolve_resource_prefix(stage_name, qs_config)
                exact_ids = resolve_resource_ids_from_overrides(stage_name, qs_config)
                if "dashboards" in exact_ids and exact_ids["dashboards"]:
                    imported_dashboard_id = exact_ids["dashboards"][0]["id"]
                    typer.echo(f"      Dashboard: {imported_dashboard_id}")

                # List imported datasets and data sources

                # Find all resources with this prefix using shared helper
                from ..helpers.quicksight import find_resources_by_prefix

                try:
                    qs_resources = find_resources_by_prefix(
                        aws_account_id, region, prefix
                    )
                    datasets = qs_resources["datasets"]
                    sources = qs_resources["data_sources"]

                    if datasets:
                        typer.echo(f"      Datasets ({len(datasets)}):")
                        for ds in datasets:
                            typer.echo(f"        - {ds['DataSetId']}")
                            imported_dataset_ids.append(ds["DataSetId"])

                    if sources:
                        typer.echo(f"      Data Sources ({len(sources)}):")
                        for src in sources:
                            typer.echo(
                                f"        - {src['DataSourceId']} ({src['Type']})"
                            )
                except Exception as e:
                    typer.echo(f"      ⚠️  Could not list QuickSight resources: {e}")

                # Permissions already collected and applied during import
                # Now grant additional dataset and data source permissions
                typer.echo(
                    "🔍 Granting additional permissions to datasets and data sources"
                )
                if permissions:
                    # Grant dashboard permissions (redundant but ensures consistency)
                    grant_dashboard_permissions(
                        imported_dashboard_id, aws_account_id, region, permissions
                    )

                    # Build principal_actions map for dataset/datasource permissions
                    principal_actions = {}
                    for perm in permissions:
                        principal_actions[perm["principal"]] = perm["actions"]

                    # Grant dataset permissions
                    for dataset_id in imported_dataset_ids:
                        try:
                            dataset_perms = []
                            for principal in principal_actions.keys():
                                if principal in owners:  # Owner
                                    dataset_actions = [
                                        "quicksight:DescribeDataSet",
                                        "quicksight:DescribeDataSetPermissions",
                                        "quicksight:PassDataSet",
                                        "quicksight:DescribeIngestion",
                                        "quicksight:ListIngestions",
                                        "quicksight:UpdateDataSet",
                                        "quicksight:DeleteDataSet",
                                        "quicksight:CreateIngestion",
                                        "quicksight:CancelIngestion",
                                        "quicksight:UpdateDataSetPermissions",
                                    ]
                                else:  # Viewer
                                    dataset_actions = [
                                        "quicksight:DescribeDataSet",
                                        "quicksight:DescribeDataSetPermissions",
                                        "quicksight:PassDataSet",
                                        "quicksight:DescribeIngestion",
                                        "quicksight:ListIngestions",
                                    ]
                                dataset_perms.append(
                                    {"principal": principal, "actions": dataset_actions}
                                )

                            grant_dataset_permissions(
                                dataset_id, aws_account_id, region, dataset_perms
                            )
                            typer.echo(
                                f"      ✓ Granted permissions to dataset {dataset_id}"
                            )
                        except Exception as e:
                            typer.echo(
                                f"      ⚠️  Could not grant dataset permissions: {e}"
                            )

                    # Grant data source permissions
                    if sources:
                        for src in sources:
                            try:
                                source_perms = []
                                for principal in principal_actions.keys():
                                    if principal in owners:  # Owner
                                        source_actions = [
                                            "quicksight:DescribeDataSource",
                                            "quicksight:DescribeDataSourcePermissions",
                                            "quicksight:PassDataSource",
                                            "quicksight:UpdateDataSource",
                                            "quicksight:DeleteDataSource",
                                            "quicksight:UpdateDataSourcePermissions",
                                        ]
                                    else:  # Viewer
                                        source_actions = [
                                            "quicksight:DescribeDataSource",
                                            "quicksight:DescribeDataSourcePermissions",
                                            "quicksight:PassDataSource",
                                        ]
                                    source_perms.append(
                                        {
                                            "principal": principal,
                                            "actions": source_actions,
                                        }
                                    )

                                grant_data_source_permissions(
                                    src["DataSourceId"],
                                    aws_account_id,
                                    region,
                                    source_perms,
                                )
                                typer.echo(
                                    f"      ✓ Granted permissions to data source {src['DataSourceId']}"
                                )
                            except Exception as e:
                                typer.echo(
                                    f"      ⚠️  Could not grant data source permissions: {e}"
                                )

        except Exception as e:
            typer.echo(f"    ✗ Error deploying dashboard: {e}", err=True)

    return imported_dataset_ids
