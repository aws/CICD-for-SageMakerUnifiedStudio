"""Bootstrap handler for creating MWAA Serverless workflows."""

import os
import tempfile
from typing import Any, Dict

import typer

from ...helpers import airflow_serverless, datazone
from ...helpers.boto3_client import create_client
from ...helpers.bundle_storage import ensure_bundle_local
from ..models import BootstrapAction

# Tags that SMUS CI/CD manages on every workflow it creates. Custom tags
# supplied via the workflow.create action must not collide with these - the
# DataZone tags in particular carry functional meaning (project/domain
# association), so a collision is treated as a manifest error.
RESERVED_WORKFLOW_TAG_KEYS = frozenset(
    {
        "Pipeline",
        "Target",
        "STAGE",
        "CreatedBy",
        "AmazonDataZoneDomain",
        "AmazonDataZoneProject",
    }
)


def handle_workflow_create(
    action: BootstrapAction,
    context: Dict[str, Any],
) -> bool:
    """
    Create MWAA Serverless workflows from workflows section in manifest.

    Properties:
    - workflowName (optional): Specific workflow to create, omit to create all
    - tags (optional): Custom {key: value} tags applied to every workflow this
      action creates, in addition to the SMUS-managed tags. Keys must not
      collide with the reserved SMUS tag keys (see RESERVED_WORKFLOW_TAG_KEYS);
      a collision fails the deploy with a clear error.

    Args:
        action: Bootstrap action configuration (BootstrapAction object)
        context: Execution context containing target_config, config, manifest, metadata

    Returns:
        True if successful, False otherwise
    """
    # Extract from context
    target_config = context["target_config"]
    config = context["config"]
    manifest = context["manifest"]
    metadata = context.get("metadata", {})

    workflow_name_filter = action.parameters.get("workflowName")

    # Custom tags for the workflows this action creates. Reject up front (before
    # creating anything) if any key collides with a reserved SMUS-managed tag.
    custom_tags = action.parameters.get("tags") or {}
    if custom_tags:
        if not isinstance(custom_tags, dict):
            typer.echo(
                "❌ workflow.create 'tags' must be a mapping of string keys to "
                "string values"
            )
            return False
        reserved_collisions = sorted(set(custom_tags) & RESERVED_WORKFLOW_TAG_KEYS)
        if reserved_collisions:
            typer.echo(
                "❌ Custom workflow tag key(s) "
                f"{reserved_collisions} are reserved by SMUS CI/CD and cannot be "
                "overridden. Please rename or remove them in the workflow.create "
                "action's 'tags'."
            )
            return False

    # Get workflows from manifest
    if not hasattr(manifest.content, "workflows") or not manifest.content.workflows:
        typer.echo("📋 No workflows configured in manifest")
        return True

    workflows_to_create = manifest.content.workflows
    if workflow_name_filter:
        workflows_to_create = [
            wf
            for wf in workflows_to_create
            if wf.get("workflowName") == workflow_name_filter
        ]
        if not workflows_to_create:
            typer.echo(f"❌ Workflow '{workflow_name_filter}' not found in manifest")
            return False

    # Restrict the S3 DAG lookup and operator-code upload to the filtered
    # workflow so unrelated manifest workflows are neither touched nor able to
    # fail this action. workflowName is a single string (see the manifest
    # schema); None means "all workflows".
    workflow_names = {workflow_name_filter} if workflow_name_filter else None

    typer.echo(f"🚀 Creating {len(workflows_to_create)} MWAA Serverless workflow(s)...")

    # Get required info from context
    project_name = target_config.project.name
    region = config["region"]
    # Prefer the explicit "stage" field from the manifest (e.g. "TEST"), fall back to
    # the target key name (e.g. "test-idc") which is stored in context as "stage_name"/"stage"
    stage_name = (
        getattr(target_config, "stage", None)
        or context.get("stage_name")
        or context.get("stage", "unknown")
    )

    # Get project info from metadata (resolved once in deploy)
    project_info = metadata.get("project_info", {})
    project_id = project_info.get("project_id")
    domain_id = project_info.get("domain_id")

    if not project_id:
        typer.echo("❌ Project info not available in context")
        return False

    # Get S3 location from metadata (set by deploy)
    s3_bucket = metadata.get("s3_bucket")
    s3_prefix = metadata.get("s3_prefix")
    bundle_path = metadata.get("bundle_path")

    if not s3_bucket or s3_prefix is None:
        typer.echo(
            "❌ S3 location not available. Workflows must be deployed before creation."
        )
        return False

    # Ensure bundle is local if needed
    if bundle_path:
        ensure_bundle_local(bundle_path, region)

    # Resolve domain ID and name
    # Prefer domain_id from project_info if available, otherwise resolve from target_config
    if domain_id:
        # Domain ID available from project_info, resolve name if needed
        domain_name = target_config.domain.name
        if not domain_name:
            # Resolve domain_name from domain_id
            from ...helpers.datazone import _get_datazone_client

            dz_client = _get_datazone_client(region)
            domain_response = dz_client.get_domain(identifier=domain_id)
            domain_name = domain_response.get("name")
    else:
        # Domain ID not in project_info, resolve both from target_config
        try:
            target_domain_id, target_domain_name = (
                datazone.get_domain_from_target_config(target_config, region)
            )
            domain_id = target_domain_id
            domain_name = target_domain_name
        except Exception as e:
            typer.echo(f"❌ Failed to resolve domain: {e}")
            return False

    role_arn = datazone.get_project_user_role_arn(
        project_name, domain_name, region, domain_id=domain_id
    )
    if not role_arn:
        typer.echo("❌ No project user role found")
        return False

    typer.echo(f"🔍 Using execution role for workflows: {role_arn}")

    # Resolve the network (VPC subnets + security groups) and encryption (CMK)
    # configuration from the target project's Tooling blueprint so that
    # CI/CD-created workflows inherit the same settings as workflows created
    # through the SMUS UI. Any value left unset means "use the default", so we
    # simply omit it from the create call.
    tooling_config = datazone.get_tooling_network_and_encryption_config(
        project_name, domain_id, region
    )
    subnet_ids = tooling_config.get("subnet_ids") or None
    security_group_ids = tooling_config.get("security_group_ids") or None
    kms_key_id = tooling_config.get("kms_key_id")

    if subnet_ids and security_group_ids:
        typer.echo(
            f"🔒 Workflows will use Tooling VPC config: subnets={subnet_ids}, "
            f"security_groups={security_group_ids}"
        )
    else:
        typer.echo(
            "🔒 No custom VPC config on Tooling blueprint; using default worker VPC"
        )
    if kms_key_id:
        # Encryption is applied only when a workflow is first created; it is
        # immutable afterwards (UpdateWorkflow has no EncryptionConfiguration).
        # Avoid implying that already-existing workflows will be re-encrypted.
        typer.echo(
            f"🔑 Newly created workflows will use Tooling CMK: {kms_key_id} "
            f"(existing workflows keep the encryption set at creation)"
        )
    else:
        typer.echo(
            "🔑 No custom CMK on Tooling blueprint; using default encryption key"
        )

    # IdC-based domains namespace the workflow CloudWatch log group under
    # "<domain-id>-<project-id>". IAM-based domains use the service default
    # naming, so we only set an explicit log group for IdC domains.
    is_idc = datazone.is_idc_domain(domain_id, region)
    if is_idc:
        typer.echo(
            f"📝 IdC-based domain detected; log groups will be namespaced under "
            f"{domain_id}-{project_id}"
        )
    else:
        typer.echo("📝 IAM-based domain; using default log group naming")

    s3_client = create_client("s3", region=region)
    workflows_created = []

    # Find DAG files in S3
    from ...commands.deploy import (
        _find_dag_files_in_s3,
        _generate_workflow_name,
        _resolve_and_upload_operator_code,
    )

    dag_files_in_s3 = _find_dag_files_in_s3(
        s3_client,
        s3_bucket,
        s3_prefix,
        manifest,
        target_config,
        workflow_names=workflow_names,
    )

    if not dag_files_in_s3:
        typer.echo("⚠️ No DAG files found in S3")
        return True

    # Upload operator code (PythonOperator/BashOperator) for the subset of
    # workflows that declare a `code` path. A single .py/.sh/.zip is copied
    # as-is to operatorFiles/<application>/<workflow>-<ts>/<filename>, keeping its original
    # filename. Keyed by the manifest
    # workflowName, the same identifier the DAG loop yields below. Limited to
    # the workflowName filter (if any) so only the selected workflow's code is
    # copied.
    code_files_in_s3 = _resolve_and_upload_operator_code(
        s3_client,
        s3_bucket,
        s3_prefix,
        manifest,
        target_config,
        workflow_names=workflow_names,
    )
    if code_files_in_s3:
        typer.echo(
            f"📦 Operator code uploaded for: {', '.join(sorted(code_files_in_s3))}"
        )

    # Filter by workflow name if specified (cheap guard; the lookup above is
    # already restricted to workflow_names)
    if workflow_name_filter:
        dag_files_in_s3 = [
            (s3_key, wf_name)
            for s3_key, wf_name in dag_files_in_s3
            if wf_name == workflow_name_filter
        ]

    for s3_key, workflow_name_from_yaml in dag_files_in_s3:
        workflow_name = _generate_workflow_name(
            manifest.application_name,
            workflow_name_from_yaml,
            target_config,
        )

        # Download original workflow YAML from S3
        s3_location = f"s3://{s3_bucket}/{s3_key}"
        typer.echo(f"🔍 Reading workflow from S3: {s3_location}")

        with tempfile.NamedTemporaryFile(
            mode="w+", suffix=".yaml", delete=False
        ) as temp_file:
            temp_path = temp_file.name

        try:
            # Download original
            s3_client.download_file(s3_bucket, s3_key, temp_path)

            # Resolve variables
            from ...helpers.context_resolver import ContextResolver

            resolver = ContextResolver(
                project_name=project_name,
                domain_id=domain_id,
                region=region,
                domain_name=domain_name,
                stage_name=stage_name,
                env_vars=target_config.environment_variables or {},
            )

            typer.echo(f"🔄 Resolving variables in {workflow_name}")
            with open(temp_path, "r") as f:
                original_content = f.read()

            resolved_content = resolver.resolve(original_content)

            # Overwrite original file with resolved version
            s3_client.put_object(
                Bucket=s3_bucket,
                Key=s3_key,
                Body=resolved_content.encode("utf-8"),
            )

            resolved_location = f"s3://{s3_bucket}/{s3_key}"
            typer.echo(f"✅ Resolved workflow uploaded to: {resolved_location}")

        finally:
            if os.path.exists(temp_path):
                os.unlink(temp_path)

        # Operator code package for this workflow, if it declared one. The code
        # object was uploaded with the bundle content; pass its S3 URI so
        # create_workflow sends the MWAA Serverless Code parameter.
        code_s3_key = code_files_in_s3.get(workflow_name_from_yaml)
        code_s3_location = None
        if code_s3_key:
            code_s3_location = f"s3://{s3_bucket}/{code_s3_key}"
            typer.echo(f"📦 Using operator code package: {code_s3_location}")

        # Build the canonical tag set for this workflow - used for both creation
        # and recovery. Custom tags go first; SMUS-managed tags are applied on
        # top so they always win (collisions were already rejected above).
        workflow_tags = dict(custom_tags)
        workflow_tags.update(
            {
                "Pipeline": manifest.application_name,
                "Target": target_config.project.name,
                "STAGE": stage_name.upper(),
                "CreatedBy": "SMUS-CICD",
                "AmazonDataZoneDomain": domain_id,
                "AmazonDataZoneProject": project_id,
            }
        )

        # For IdC-based domains, build the domain/project-namespaced log group.
        log_group_name = None
        if is_idc:
            log_group_name = airflow_serverless.build_idc_log_group_name(
                domain_id, project_id, workflow_name
            )

        # Create workflow using resolved YAML
        typer.echo(f"🔧 Creating workflow '{workflow_name}' with role: {role_arn}")
        result = airflow_serverless.create_workflow(
            workflow_name=workflow_name,
            dag_s3_location=resolved_location,
            role_arn=role_arn,
            description=f"SMUS CI/CD workflow for {manifest.application_name}",
            tags=workflow_tags,
            region=region,
            security_group_ids=security_group_ids,
            subnet_ids=subnet_ids,
            kms_key_id=kms_key_id,
            log_group_name=log_group_name,
            code_s3_location=code_s3_location,
        )

        if result.get("success"):
            workflow_arn = result["workflow_arn"]
            already_existed = result.get("already_exists", False)
            workflows_created.append({"name": workflow_name, "arn": workflow_arn})
            if already_existed:
                typer.echo(f"♻️  Workflow already existed, updated: {workflow_name}")
            else:
                typer.echo(f"✅ Created workflow: {workflow_name}")
            typer.echo(f"   ARN: {workflow_arn}")

            # Apply the canonical tag set (handles both new and pre-existing workflows)
            _apply_workflow_tags(workflow_arn, workflow_tags, region)

            # Validate status
            workflow_status = airflow_serverless.get_workflow_status(
                workflow_arn, region=region
            )
            if workflow_status.get("success"):
                status = workflow_status.get("status")
                typer.echo(f"   Status: {status}")
                if status == "FAILED":
                    typer.echo(f"❌ Workflow {workflow_name} is in FAILED state")
                    return False
        else:
            typer.echo(
                f"❌ Failed to create workflow {workflow_name}: {result.get('error')}"
            )
            return False

    if workflows_created:
        typer.echo(f"\n🎉 Successfully created {len(workflows_created)} workflow(s)")
        return True
    else:
        typer.echo("⚠️ No workflows were created")
        return True


def _apply_workflow_tags(
    workflow_arn: str,
    desired_tags: Dict[str, str],
    region: str,
) -> None:
    """
    Apply the manifest-derived tag set to a workflow, overwriting existing values.

    The tags in `desired_tags` are always applied verbatim without inspecting
    the workflow's current tags. `tag_resource` overwrites by key, so any tag
    whose key appears in the manifest is set to the manifest value regardless of
    what it was before. Reserved SMUS-managed tags are protected upstream:
    customers cannot override them (their keys are rejected in
    `handle_workflow_create` before we ever get here), and their canonical
    values are layered on top of the custom tags in `workflow_tags`, so this
    call always writes the correct reserved values too.

    Tags present on the workflow but absent from `desired_tags` are left
    untouched — we never delete out-of-band tags on deploy.

    Args:
        workflow_arn: ARN of the MWAA Serverless workflow
        desired_tags: Full set of tags to apply to the workflow
        region: AWS region
    """
    if not desired_tags:
        return

    client = airflow_serverless.create_airflow_serverless_client(region=region)

    try:
        client.tag_resource(ResourceArn=workflow_arn, Tags=dict(desired_tags))
        typer.echo(f"   🏷️  Applied tags: {sorted(desired_tags)}")
    except Exception as e:
        typer.echo(f"   ⚠️  Could not apply tags on {workflow_arn}: {e}")
