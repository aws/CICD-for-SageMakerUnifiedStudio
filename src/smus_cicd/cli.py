#!/usr/bin/env python3
"""
SMUS CI/CD CLI - Command Line Interface for SageMaker Unified Studio CI/CD Pipeline Management
"""

import logging
import sys
from typing import List, Optional

import typer
from rich.console import Console

from . import __version__
from .commands.bundle import bundle_command
from .commands.create import create_command_with_output
from .commands.deploy import deploy_command

# Import command functions
from .commands.describe import describe_command
from .commands.destroy import destroy_command
from .commands.dry_run.engine import DryRunEngine
from .commands.integrate import integrate_qcli
from .commands.logs import logs_command
from .commands.monitor import monitor_command
from .commands.run import run_command
from .commands.test import test_command
from .helpers.logger import setup_logger

logger = logging.getLogger(__name__)

console = Console()


def configure_logging(output_format: str = "TEXT", log_level: str = None):
    """Configure logging based on output format and log level."""
    import os

    # Set log level: CLI option > environment > default
    if log_level is None:
        log_level = os.environ.get("SMUS_LOG_LEVEL", "INFO")

    # For JSON output, send logs to stderr to keep stdout clean
    json_output = output_format.upper() == "JSON"

    # Configure root logger for the application
    setup_logger("smus_cicd", log_level.upper(), json_output)


def show_help_suggestion():
    """Show helpful suggestions for common mistakes."""
    console.print("\n[yellow]💡 Common usage patterns:[/yellow]")
    console.print(
        "   [cyan]aws-smus-cicd-cli describe --manifest my-pipeline.yaml --targets dev[/cyan]"
    )
    console.print(
        "   [cyan]aws-smus-cicd-cli monitor --manifest my-pipeline.yaml --output JSON[/cyan]"
    )
    console.print(
        "   [cyan]aws-smus-cicd-cli deploy --manifest my-pipeline.yaml --targets prod[/cyan]"
    )

    console.print("\n[yellow]🔧 Universal switches (work on all commands):[/yellow]")
    console.print("   [green]--manifest/-m[/green]   - Path to bundle manifest")
    console.print("   [green]--targets/-t[/green]    - Target environment(s)")
    console.print("   [green]--output[/green]        - Output format (TEXT/JSON)")
    console.print(
        "   [green]--log-level[/green]     - Logging level (DEBUG/INFO/WARNING/ERROR)"
    )

    console.print("\n[yellow]📖 For detailed help:[/yellow]")
    console.print("   [cyan]aws-smus-cicd-cli --help[/cyan]")
    console.print("   [cyan]aws-smus-cicd-cli <command> --help[/cyan]")


app = typer.Typer(
    help="SMUS CI/CD CLI - Manage SageMaker Unified Studio CI/CD pipelines",
    no_args_is_help=True,
    add_completion=False,
    epilog="💡 Use 'aws-smus-cicd-cli <command> --help' for command-specific help",
)


# Global log level option
LOG_LEVEL = None


def _version_callback(value: bool):
    if value:
        console.print(f"aws-smus-cicd-cli {__version__}")
        raise typer.Exit()


@app.callback()
def main(
    ctx: typer.Context,
    log_level: str = typer.Option(
        None,
        "--log-level",
        help="Set logging level (DEBUG, INFO, WARNING, ERROR, CRITICAL)",
        case_sensitive=False,
    ),
    show_version: bool = typer.Option(
        None,
        "--version",
        "-v",
        help="Show the CLI version and exit.",
        is_eager=True,
        callback=_version_callback,
    ),
):
    """SMUS CI/CD CLI - Manage SageMaker Unified Studio CI/CD pipelines."""
    global LOG_LEVEL
    LOG_LEVEL = log_level


@app.command(
    "version", help="Show the CLI version.", rich_help_panel="Pipeline Commands"
)
def version():
    """Show the installed version of aws-smus-cicd-cli."""
    console.print(f"aws-smus-cicd-cli {__version__}")


# Register commands with proper ordering
@app.command(
    "describe",
    help="Describe and validate pipeline manifest file. Example: aws-smus-cicd-cli describe --manifest pipeline.yaml --targets dev",
    rich_help_panel="Pipeline Commands",
)
def describe(
    targets: str = typer.Option(
        None,
        "--targets",
        "-t",
        help="Target name(s) - single target or comma-separated list (optional, defaults to all targets)",
    ),
    output: str = typer.Option(
        "TEXT", "--output", "-o", help="Output format: TEXT (default) or JSON"
    ),
    connections: bool = typer.Option(
        False, "--connections", "-c", help="Show connection information"
    ),
    connect: bool = typer.Option(
        False,
        "--connect",
        help="Connect to AWS account and pull additional information",
    ),
    workflows: bool = typer.Option(
        False,
        "--workflows",
        help="Show workflow information (for backward compatibility)",
    ),
    file_path: str = typer.Option(
        "manifest.yaml", "--manifest", "-m", help="Path to application manifest file"
    ),
):
    """Describe and validate pipeline manifest file."""
    configure_logging(output, LOG_LEVEL)
    describe_command(file_path, targets, output, connections, connect)


@app.command(
    "bundle",
    help="Create bundle zip files. Bundles from dev target by default. Example: aws-smus-cicd-cli bundle --targets test",
    rich_help_panel="Pipeline Commands",
)
def bundle(
    manifest_file: str = typer.Option(
        "manifest.yaml", "--manifest", "-m", help="Path to application manifest file"
    ),
    output_dir: str = typer.Option(
        "./artifacts", "--output-dir", "-d", help="Output directory for bundle files"
    ),
    output: str = typer.Option(
        "TEXT", "--output", "-o", help="Output format: TEXT (default) or JSON"
    ),
    targets: str = typer.Option(
        None,
        "--targets",
        "-t",
        help="Target name(s) - single target or comma-separated list (bundles FROM dev by default)",
    ),
    local: bool = typer.Option(
        False,
        "--local",
        help="Bundle from local filesystem instead of dev target",
    ),
    target_positional: str = typer.Argument(
        None, help="Target name (positional argument for backward compatibility)"
    ),
):
    """Create bundle zip files. By default bundles FROM dev target for deployment to specified target."""
    # Use positional argument if provided, otherwise use --targets flag
    final_targets = target_positional if target_positional else targets

    """Create bundle zip files. By default bundles FROM dev target for deployment to specified target."""
    configure_logging(output, LOG_LEVEL)

    # Determine bundle source
    if local:
        bundle_source = final_targets or "default"
        console.print(f"📦 Bundling from local filesystem for target: {bundle_source}")
    else:
        bundle_source = final_targets or "dev"
        console.print(f"🔍 Bundle source: {bundle_source} target")
        console.print(f"📦 Bundle destination: {final_targets or 'default'}")

    bundle_command(bundle_source, manifest_file, output_dir, output)


@app.command(
    "deploy",
    help="Deploy bundle files to target (auto-initializes if needed). Example: aws-smus-cicd-cli deploy --manifest pipeline.yaml --targets prod",
    rich_help_panel="Pipeline Commands",
)
def deploy(
    manifest_file: str = typer.Option(
        "manifest.yaml", "--manifest", "-m", help="Path to application manifest file"
    ),
    targets: Optional[List[str]] = typer.Option(
        None,
        "--targets",
        "-t",
        help=(
            "Target name(s) - single target, comma-separated list, and/or "
            "repeated -t (required). Targets deploy sequentially in the given "
            "order and stop at the first failure"
        ),
    ),
    bundle: str = typer.Option(
        None,
        "--bundle-archive-path",
        help="Path to pre-created bundle file",
    ),
    emit_events: bool = typer.Option(
        None,
        "--emit-events/--no-events",
        help="Enable/disable EventBridge event emission (overrides manifest config)",
    ),
    event_bus_name: str = typer.Option(
        None,
        "--event-bus-name",
        help="EventBridge event bus name or ARN (overrides manifest config)",
    ),
    dry_run: bool = typer.Option(
        False,
        "--dry-run",
        help="Run deployment validation without making any changes (best-effort check)",
    ),
    output_format: str = typer.Option(
        "text",
        "--output",
        help="Output format for dry-run report: text (default) or json",
    ),
    skip_validation: bool = typer.Option(
        False,
        "--skip-validation",
        help="Skip automatic pre-deployment validation and proceed directly to deployment",
    ),
    target_positional: str = typer.Argument(
        None, help="Target name (positional argument for backward compatibility)"
    ),
):
    """Deploy bundle files to target's deployment_configuration (auto-initializes infrastructure if needed)."""
    configure_logging("TEXT", LOG_LEVEL)

    # Use positional argument if provided, otherwise use --targets flag.
    # Repeated -t values are joined into one comma-separated list.
    joined_targets = ",".join(targets) if targets else None
    final_targets = target_positional if target_positional else joined_targets

    if dry_run:
        # Path 1: Standalone dry-run — EventBridge events are suppressed
        engine = DryRunEngine(manifest_file, final_targets, bundle, output_format)
        report = engine.run()
        print(report.render(output_format))
        sys.exit(0 if report.error_count == 0 else 1)
    elif not skip_validation:
        # Path 2: Normal deploy with pre-deployment validation
        logger.info("Running pre-deployment validation...")
        engine = DryRunEngine(manifest_file, final_targets, bundle, "text")
        report = engine.run()
        if report.error_count > 0:
            logger.error("Pre-deployment validation failed. Deployment aborted.")
            print(report.render("text"))
            sys.exit(1)
        logger.info(
            "Pre-deployment validation passed. %d warning(s). Proceeding with deployment.",
            report.warning_count,
        )
        deploy_command(
            final_targets, manifest_file, bundle, emit_events, event_bus_name
        )
    else:
        # Path 3: Normal deploy without validation (--skip-validation)
        deploy_command(
            final_targets, manifest_file, bundle, emit_events, event_bus_name
        )


@app.command(
    "monitor",
    help="Monitor workflow status. Example: aws-smus-cicd-cli monitor --manifest pipeline.yaml --targets dev",
    rich_help_panel="Pipeline Commands",
)
def monitor(
    manifest_file: str = typer.Option(
        "manifest.yaml", "--manifest", "-m", help="Path to application manifest file"
    ),
    output: str = typer.Option(
        "TEXT", "--output", "-o", help="Output format: TEXT (default) or JSON"
    ),
    targets: str = typer.Option(
        None,
        "--targets",
        "-t",
        help="Target name(s) - single target or comma-separated list (shows all targets if not specified)",
    ),
    live: bool = typer.Option(
        False,
        "--live",
        "-l",
        help="Keep monitoring until all workflows complete",
    ),
):
    """Monitor workflow status across target environments."""
    configure_logging(output, LOG_LEVEL)
    monitor_command(targets, manifest_file, output, live)


@app.command(
    "create",
    help="Create new pipeline manifest. Example: aws-smus-cicd-cli create --output pipeline.yaml --name 'MyPipeline'",
    rich_help_panel="Pipeline Commands",
)
def create(
    output: str = typer.Option(
        "pipeline.yaml",
        "--output",
        "-o",
        help="Output file path for the pipeline manifest",
    ),
    name: str = typer.Option(
        None,
        "--name",
        "-n",
        help="Pipeline name (optional, defaults to 'YourPipelineName')",
    ),
    domain_id: str = typer.Option(
        None, "--domain-id", help="SageMaker Unified Studio domain ID"
    ),
    dev_project_id: str = typer.Option(
        None, "--dev-project-id", help="Development project ID to base other targets on"
    ),
    stages: str = typer.Option(
        "dev,test,prod",
        "--targets",
        help="Comma-separated list of target stages to create in the manifest",
    ),
    region: str = typer.Option("us-east-1", "--region", help="AWS region"),
):
    """Create a new pipeline manifest with all required fields and commented optional fields."""
    """Create a new pipeline manifest file with specified configuration."""
    configure_logging("TEXT", LOG_LEVEL)

    # If no name provided, use default expected by tests
    if not name:
        name = "YourPipelineName"

    stages_list = [s.strip() for s in stages.split(",")]

    # Update create_command to accept output parameter
    create_command_with_output(
        name, output, domain_id, dev_project_id, stages_list, region
    )


@app.command(
    "logs",
    help="Fetch workflow logs from CloudWatch. Example: aws-smus-cicd-cli logs --workflow arn:aws:airflow-serverless:us-east-2:123456789012:workflow/my-workflow",
    rich_help_panel="Pipeline Commands",
)
def logs(
    workflow: str = typer.Option(
        None, "--workflow", "-w", help="Workflow ARN to fetch logs for (required)"
    ),
    live: bool = typer.Option(
        False, "--live", "-l", help="Keep fetching logs until workflow terminates"
    ),
    output: str = typer.Option(
        "TEXT", "--output", "-o", help="Output format: TEXT (default) or JSON"
    ),
    lines: int = typer.Option(
        100, "--lines", "-n", help="Number of log lines to fetch (default: 100)"
    ),
):
    """Fetch and display workflow logs from CloudWatch."""
    configure_logging(output, LOG_LEVEL)
    logs_command(workflow, live, output, lines)


@app.command(
    "run",
    help="Run Airflow CLI commands in target environment. Example: aws-smus-cicd-cli run --workflow my_dag --manifest pipeline.yaml",
    rich_help_panel="Pipeline Commands",
)
def run(
    workflow: str = typer.Option(
        None, "--workflow", "-w", help="Workflow name to run (required)"
    ),
    command: str = typer.Option(
        None, "--command", "-c", help="Airflow CLI command to execute (optional)"
    ),
    targets: str = typer.Option(
        None,
        "--targets",
        "-t",
        help="Target name(s) - single target or comma-separated list (optional, defaults to first available)",
    ),
    manifest_file: str = typer.Option(
        "manifest.yaml", "--manifest", "-m", help="Path to application manifest file"
    ),
    output: str = typer.Option(
        "TEXT", "--output", "-o", help="Output format: TEXT (default) or JSON"
    ),
):
    """Run Airflow CLI commands in target environment."""
    configure_logging(output, LOG_LEVEL)
    run_command(manifest_file, workflow, command, targets, output)


@app.command(
    "test",
    help="Run tests for pipeline targets. Example: aws-smus-cicd-cli test --targets marketing-test-stage",
    rich_help_panel="Pipeline Commands",
)
def test(
    targets: str = typer.Option(
        None,
        "--targets",
        "-t",
        help="Target name(s) - single target or comma-separated list (optional, defaults to all targets)",
    ),
    output: str = typer.Option(
        "TEXT", "--output", "-o", help="Output format: TEXT (default) or JSON"
    ),
    verbose: bool = typer.Option(
        False, "--verbose", "-v", help="Show detailed test output"
    ),
    test_output: str = typer.Option(
        None,
        "--test-output",
        help="Test output mode: console (stream test output directly)",
    ),
    file_path: str = typer.Option(
        "manifest.yaml", "--manifest", "-m", help="Path to application manifest file"
    ),
):
    """Run tests for pipeline targets."""
    configure_logging(output, LOG_LEVEL)
    test_command(targets, output, verbose, test_output, file_path)


@app.command(
    "destroy",
    help="Destroy all resources deployed by the manifest. Example: aws-smus-cicd-cli destroy --manifest manifest.yaml --targets dev --force",
    rich_help_panel="Pipeline Commands",
)
def destroy(
    manifest: str = typer.Option(
        "manifest.yaml", "--manifest", "-m", help="Path to application manifest file"
    ),
    targets: str = typer.Option(
        ...,
        "--targets",
        "-t",
        help="Target name(s) - single target or comma-separated list (required)",
    ),
    force: bool = typer.Option(False, "--force", "-f", help="Skip confirmation prompt"),
    output: str = typer.Option(
        "TEXT", "--output", "-o", help="Output format: TEXT (default) or JSON"
    ),
):
    """Destroy all resources deployed by the manifest."""
    configure_logging(output, LOG_LEVEL)
    destroy_command(manifest, targets, force, output)


@app.command(
    "integrate",
    help="Integrate SMUS CI/CD CLI with other tools (Q CLI). Example: aws-smus-cicd-cli integrate qcli",
    rich_help_panel="Pipeline Commands",
)
def integrate(
    tool: str = typer.Argument(..., help="Tool to integrate with (qcli)"),
    status: bool = typer.Option(False, "--status", help="Show integration status"),
    uninstall: bool = typer.Option(False, "--uninstall", help="Uninstall integration"),
    configure: str = typer.Option(
        None, "--configure", help="Path to custom MCP configuration file"
    ),
):
    """
    Integrate SMUS CI/CD CLI with external tools.

    Currently supports:
    - qcli: Amazon Q CLI integration via MCP (Model Context Protocol)

    Examples:
      aws-smus-cicd-cli integrate qcli                           # Setup with default config
      aws-smus-cicd-cli integrate qcli --configure custom.yaml   # Setup with custom config
      aws-smus-cicd-cli integrate qcli --status                  # Check integration status
      aws-smus-cicd-cli integrate qcli --uninstall               # Remove integration
    """
    configure_logging("TEXT", LOG_LEVEL)
    if tool.lower() == "qcli":
        sys.exit(
            integrate_qcli(status=status, uninstall=uninstall, configure=configure)
        )
    else:
        typer.echo(f"❌ Unknown tool: {tool}")
        typer.echo("Available: qcli")
        raise typer.Exit(1)


def cli_error_handler():
    """Handle CLI errors and provide helpful suggestions."""
    try:
        app()
    except typer.Exit as e:
        if e.exit_code != 0:
            # Check if JSON output was requested
            import sys

            is_json_output = "--output" in sys.argv and "JSON" in sys.argv
            if not is_json_output:
                console.print(f"[dim]SMUS CI/CD CLI v{__version__}[/dim]")
                show_help_suggestion()
        raise
    except Exception as e:
        # Check if JSON output was requested
        import sys

        is_json_output = "--output" in sys.argv and "JSON" in sys.argv
        if not is_json_output:
            console.print(f"[dim]SMUS CI/CD CLI v{__version__}[/dim]")
            console.print(f"\n[red]❌ Error: {e}[/red]")
            show_help_suggestion()
        raise typer.Exit(1)


if __name__ == "__main__":
    cli_error_handler()
