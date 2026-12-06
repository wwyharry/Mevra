"""CLI entry point for `agent-memory` (cross-platform, loopback-first).

Commands:
- `serve`                 : Run FastAPI + startup checks + graceful shutdown.
- `worker`                : Run background worker pool and scheduler.
- `mcp`                   : Run zero-dependency local stdio MCP server.
- `db init|migrate|status`: Provision DB/roles, run Alembic migrations, inspect status.
- `stop`                  : Trigger graceful shutdown via loopback endpoint or DB flag.
- `capability`            : Render honest Capability Matrix.
- `config show`           : Print redacted effective configuration.
"""

from __future__ import annotations

from pathlib import Path
from typing import Annotated

import typer

from agent_memory.cli import (
    commands_admin,
    commands_db,
    commands_maintenance,
    commands_serve,
    commands_worker,
)
from agent_memory.platform.process import configure_console_utf8

app = typer.Typer(
    name="mevra",
    help="Mevra CLI: verifiable, replayable, and governed epistemic memory engine for AI agents.",
    no_args_is_help=True,
)
db_app = typer.Typer(help="Database provisioning, migrations, and status.", no_args_is_help=True)
config_app = typer.Typer(help="Inspect redacted configuration.", no_args_is_help=True)
app.add_typer(db_app, name="db")
app.add_typer(config_app, name="config")

DataRootOpt = Annotated[Path | None, typer.Option("--data-root", help="Local data root directory")]
SkipChecksOpt = Annotated[
    bool, typer.Option("--skip-checks", help="Skip startup checks (debug only)")
]


@app.command("serve")
def serve(
    host: Annotated[str | None, typer.Option("--host", help="Bind host (default loopback)")] = None,
    port: Annotated[int | None, typer.Option("--port", help="Bind port")] = None,
    data_root: DataRootOpt = None,
    skip_checks: SkipChecksOpt = False,
    check_only: Annotated[
        bool, typer.Option("--check-only", help="Run startup checks and exit")
    ] = False,
    with_worker: Annotated[
        bool,
        typer.Option(
            "--with-worker/--no-worker",
            help="Run embedded background projection/deletion worker (default enabled)",
        ),
    ] = True,
) -> None:
    """Start the local API server, embedded worker, and minimal governance console."""
    raise typer.Exit(
        commands_serve.serve(
            host=host,
            port=port,
            data_root=data_root,
            skip_checks=skip_checks,
            check_only=check_only,
            with_worker=with_worker,
        )
    )


@app.command("worker")
def worker(
    job_types: Annotated[
        list[str] | None,
        typer.Option("--type", help="Job type filter (repeatable; default runs all)"),
    ] = None,
    data_root: DataRootOpt = None,
    skip_checks: SkipChecksOpt = False,
) -> None:
    """Start background workers (projections, extraction, evolution, deletion)."""
    raise typer.Exit(
        commands_worker.run_worker(
            job_types=tuple(job_types or ()), data_root=data_root, skip_checks=skip_checks
        )
    )


@app.command("stop")
def stop(
    host: Annotated[str | None, typer.Option("--host", help="Server bind host")] = None,
    port: Annotated[int | None, typer.Option("--port", help="Server bind port")] = None,
    use_db_flag: Annotated[
        bool, typer.Option("--db-flag", help="Signal shutdown via DB control flag")
    ] = False,
) -> None:
    """Trigger graceful shutdown via loopback admin endpoint or DB control flag."""
    raise typer.Exit(commands_admin.request_stop(host=host, port=port, use_db_flag=use_db_flag))


@app.command("capability")
def capability(
    output: Annotated[Path | None, typer.Option("--output", help="Write Markdown report to file")] = None,
    run_checks: Annotated[
        bool, typer.Option("--checks", help="Run live startup checks before rendering")
    ] = False,
) -> None:
    """Print the Capability Matrix (verified / unverified / degraded / unavailable)."""
    raise typer.Exit(commands_admin.print_capability(output=output, run_checks=run_checks))


@db_app.command("init")
def db_init(
    admin_dsn: Annotated[
        str | None, typer.Option("--admin-dsn", help="Admin PostgreSQL DSN (defaults to postgres db)")
    ] = None,
    db_name: Annotated[str, typer.Option("--db-name", help="Target database name")] = "agent_memory_dev",
    role: Annotated[str, typer.Option("--role", help="Least-privilege runtime role")] = "agent_memory",
    password: Annotated[
        str | None, typer.Option("--password", help="Runtime role password (or env var)")
    ] = None,
) -> None:
    """Provision database, runtime role, extensions, migrations, and bootstrap identity."""
    raise typer.Exit(
        commands_db.db_init(
            admin_dsn=admin_dsn, db_name=db_name, role=role, password=password
        )
    )


@db_app.command("migrate")
def db_migrate() -> None:
    """Apply Alembic migrations to head."""
    raise typer.Exit(commands_db.db_migrate())


@db_app.command("status")
def db_status() -> None:
    """Show current migration revision and core table counts."""
    raise typer.Exit(commands_db.db_status())


@app.command("artifact-orphan-sweep")
def artifact_orphan_sweep(
    data_root: DataRootOpt = None,
    grace_seconds: Annotated[
        int | None,
        typer.Option("--grace-seconds", help="Grace period in seconds before purging orphans"),
    ] = None,
    dry_run: Annotated[bool, typer.Option("--dry-run", help="Report counts without deleting")] = False,
) -> None:
    """Sweep unreferenced local artifact blobs outside the grace period."""
    raise typer.Exit(
        commands_maintenance.sweep_orphans(
            data_root=data_root, grace_seconds=grace_seconds, dry_run=dry_run
        )
    )


@config_app.command("show")
def config_show() -> None:
    """Print redacted effective configuration (secrets omitted)."""
    raise typer.Exit(commands_admin.show_config())


@app.command("mcp")
def mcp_stdio(
    api_url: Annotated[
        str,
        typer.Option(
            "--api-url",
            envvar="AGENT_MEMORY_API_URL",
            help="Local loopback AgentMemory API base URL (default http://127.0.0.1:8760)",
        ),
    ] = "http://127.0.0.1:8760",
    workspace: Annotated[
        str,
        typer.Option("--workspace", envvar="AGENT_MEMORY_WORKSPACE", help="Default workspace scope name"),
    ] = "default",
    actor_name: Annotated[
        str,
        typer.Option("--actor-name", envvar="AGENT_MEMORY_ACTOR_NAME", help="Default actor display name"),
    ] = "mcp-user",
) -> None:
    """Start the zero-dependency local stdio MCP server (Claude Code / Cursor / Claude Desktop)."""
    from agent_memory.client import AgentMemoryClient
    from agent_memory.mcp import StdioMCPServer

    with AgentMemoryClient.from_http(api_url, workspace=workspace, actor_name=actor_name) as client:
        server = StdioMCPServer(client)
        raise typer.Exit(server.serve_forever())


def main() -> None:
    """Console script entry point declared in pyproject.toml."""
    configure_console_utf8()
    app()


if __name__ == "__main__":  # pragma: no cover
    main()
