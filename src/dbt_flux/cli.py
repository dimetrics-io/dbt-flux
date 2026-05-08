"""Command-line interface for dbt-flux.

Usage::

    dbt-flux transfer \\
        --profile my_project \\
        --source-instance customer_csv \\
        --target-instance datahub \\
        --target-table dbo.customers \\
        --mode overwrite

Or via a JSON config file (preferred when invoked from dbt materializations,
since it avoids argument-length limits and shell-quoting issues)::

    dbt-flux transfer --config-file plan.json
    cat plan.json | dbt-flux transfer --config-stdin
"""
from __future__ import annotations

import json
import logging
import sys
from pathlib import Path
from typing import Any

import click
from rich.console import Console
from rich.logging import RichHandler

from dbt_flux import __version__
from dbt_flux.apply import apply_pending, discover_pending
from dbt_flux.core.base import InstanceConfig, ReadOptions, WriteMode, WriteOptions
from dbt_flux.core.profile import get_instance, load_external_instances
from dbt_flux.core.registry import list_sources, list_targets
from dbt_flux.core.transfer import transfer

console = Console()
# On Windows legacy cp1252 console, rich crashes when piping non-ASCII.
# Force UTF-8 stdout where supported.
try:
    sys.stdout.reconfigure(encoding="utf-8")  # type: ignore[attr-defined]
    sys.stderr.reconfigure(encoding="utf-8")  # type: ignore[attr-defined]
except (AttributeError, ValueError):
    pass


def _setup_logging(verbose: bool) -> None:
    logging.basicConfig(
        level=logging.DEBUG if verbose else logging.INFO,
        format="%(message)s",
        datefmt="[%X]",
        handlers=[RichHandler(console=console, rich_tracebacks=True, show_path=False)],
    )


@click.group()
@click.version_option(__version__, prog_name="dbt-flux")
@click.option("-v", "--verbose", is_flag=True, help="Enable debug logging.")
@click.pass_context
def cli(ctx: click.Context, verbose: bool) -> None:
    """Cross-instance data transfer engine for dbt."""
    _setup_logging(verbose)
    ctx.ensure_object(dict)


@cli.command("list-adapters")
def list_adapters() -> None:
    """List installed source and target adapters."""
    console.print("[bold]Sources:[/bold]")
    for name in list_sources():
        console.print(f"  â€¢ {name}")
    console.print("\n[bold]Targets:[/bold]")
    for name in list_targets():
        console.print(f"  â€¢ {name}")


@cli.command("list-instances")
@click.option("--profile", default=None, help="dbt profile name (default: read from dbt_project.yml).")
@click.option(
    "--profiles-dir",
    type=click.Path(path_type=Path, exists=True),
    help="Override DBT_PROFILES_DIR.",
)
@click.option(
    "--project-dir",
    type=click.Path(path_type=Path, exists=True, file_okay=False),
    default=Path("."),
    show_default=True,
)
def list_instances(profile: str | None, profiles_dir: Path | None, project_dir: Path) -> None:
    """Show external_instances configured in profiles.yml."""
    import yaml

    if not profile:
        dbt_project = project_dir / "dbt_project.yml"
        if dbt_project.is_file():
            profile = (yaml.safe_load(dbt_project.read_text(encoding="utf-8")) or {}).get("profile")
    if not profile:
        raise click.UsageError("--profile not specified and not found in dbt_project.yml.")
    profiles_path = profiles_dir / "profiles.yml" if profiles_dir else None
    instances = load_external_instances(profile, profiles_path)
    if not instances:
        console.print(f"[yellow]No external_instances in profile '{profile}'.[/yellow]")
        return
    for name, cfg in instances.items():
        console.print(f"[bold cyan]{name}[/bold cyan]  type={cfg.type}")


def _resolve_config_payload(
    config_file: Path | None,
    config_stdin: bool,
) -> dict[str, Any] | None:
    if config_file:
        return json.loads(config_file.read_text(encoding="utf-8"))
    if config_stdin:
        return json.loads(sys.stdin.read())
    return None


@cli.command("transfer")
@click.option("--profile", help="dbt profile name (required unless --config-file/--config-stdin).")
@click.option("--profiles-dir", type=click.Path(path_type=Path), help="Override DBT_PROFILES_DIR.")
@click.option("--source-instance", help="Name of the configured source instance.")
@click.option("--target-instance", help="Name of the configured target instance.")
@click.option("--source-table", help="Source table name (alternative to --source-query).")
@click.option("--source-query", help="SQL query for the source.")
@click.option("--target-table", help="Target table name.")
@click.option("--target-schema", help="Target schema name.")
@click.option(
    "--mode",
    type=click.Choice([m.value for m in WriteMode]),
    default=WriteMode.APPEND.value,
    show_default=True,
)
@click.option("--merge-key", "merge_keys", multiple=True, help="Merge key column (repeatable).")
@click.option("--batch-size", type=int, default=50_000, show_default=True)
@click.option(
    "--config-file",
    type=click.Path(path_type=Path, exists=True, dir_okay=False),
    help="JSON file with the full transfer plan (overrides individual flags).",
)
@click.option(
    "--config-stdin",
    is_flag=True,
    help="Read the JSON transfer plan from stdin.",
)
def transfer_cmd(
    profile: str | None,
    profiles_dir: Path | None,
    source_instance: str | None,
    target_instance: str | None,
    source_table: str | None,
    source_query: str | None,
    target_table: str | None,
    target_schema: str | None,
    mode: str,
    merge_keys: tuple[str, ...],
    batch_size: int,
    config_file: Path | None,
    config_stdin: bool,
) -> None:
    """Run a source â†’ target transfer."""

    payload = _resolve_config_payload(config_file, config_stdin)

    if payload:
        # JSON-driven invocation (used by dbt materializations).
        profile = profile or payload.get("profile")
        source_instance = source_instance or payload.get("source_instance")
        target_instance = target_instance or payload.get("target_instance")
        read_opts_raw = payload.get("read_options", {})
        write_opts_raw = payload.get("write_options", {})
    else:
        read_opts_raw = {}
        write_opts_raw = {}

    if not profile:
        raise click.UsageError("--profile is required (or set in config payload).")
    if not source_instance or not target_instance:
        raise click.UsageError("--source-instance and --target-instance are required.")

    profiles_path = profiles_dir / "profiles.yml" if profiles_dir else None

    src_cfg = get_instance(profile, source_instance, profiles_path)
    tgt_cfg = get_instance(profile, target_instance, profiles_path)

    read_options = ReadOptions(
        query=source_query or read_opts_raw.get("query"),
        table=source_table or read_opts_raw.get("table"),
        schema=read_opts_raw.get("schema"),
        batch_size=read_opts_raw.get("batch_size", batch_size),
        extra=read_opts_raw.get("extra", {}),
    )
    write_options = WriteOptions(
        table=target_table or write_opts_raw.get("table") or "",
        schema=target_schema or write_opts_raw.get("schema"),
        mode=WriteMode(write_opts_raw.get("mode", mode)),
        merge_keys=list(merge_keys) or list(write_opts_raw.get("merge_keys", [])),
        batch_size=write_opts_raw.get("batch_size", batch_size),
        create_if_not_exists=bool(write_opts_raw.get("create_if_not_exists", True)),
    )

    if not write_options.table:
        raise click.UsageError("--target-table is required.")

    result = transfer(
        source_cfg=src_cfg,
        target_cfg=tgt_cfg,
        read_options=read_options,
        write_options=write_options,
    )

    console.print(
        f"[green]âœ“[/green] transferred [bold]{result.rows_written:,}[/bold] rows "
        f"in [bold]{result.duration_seconds:.2f}s[/bold] "
        f"([dim]{result.rows_per_second:,.0f} rows/s[/dim])"
    )


def main() -> None:
    cli(obj={})


@cli.command("apply")
@click.option(
    "--project-dir",
    type=click.Path(path_type=Path, exists=True, file_okay=False),
    default=Path("."),
    show_default=True,
    help="dbt project directory (containing target/manifest.json).",
)
@click.option("--profile", help="dbt profile name. Default: read from dbt_project.yml.")
@click.option("--target", "target_name", help="dbt target. Default: 'dev'.")
@click.option(
    "--profiles-dir",
    type=click.Path(path_type=Path, exists=True),
    help="Override DBT_PROFILES_DIR.",
)
@click.option(
    "--select",
    "select_models",
    multiple=True,
    help="Limit to specific model names (repeatable).",
)
@click.option(
    "--direction",
    type=click.Choice(["push", "pull", "both"]),
    default="both",
    show_default=True,
)
@click.option("--dry-run", is_flag=True, help="List pending transfers without executing.")
def apply_cmd(
    project_dir: Path,
    profile: str | None,
    target_name: str | None,
    profiles_dir: Path | None,
    select_models: tuple[str, ...],
    direction: str,
    dry_run: bool,
) -> None:
    """Execute pending transfers from a dbt project's manifest.json."""
    import yaml

    manifest_path = project_dir / "target" / "manifest.json"
    if not manifest_path.is_file():
        raise click.UsageError(
            f"manifest.json not found at {manifest_path}. Run `dbt compile` or `dbt run` first."
        )

    # Resolve profile + target from dbt_project.yml when not provided.
    if not profile or not target_name:
        dbt_project = project_dir / "dbt_project.yml"
        if dbt_project.is_file():
            project_cfg = yaml.safe_load(dbt_project.read_text(encoding="utf-8")) or {}
            profile = profile or project_cfg.get("profile")
        target_name = target_name or "dev"

    if not profile:
        raise click.UsageError("--profile not specified and not found in dbt_project.yml.")

    profiles_path = profiles_dir / "profiles.yml" if profiles_dir else None

    pending = discover_pending(manifest_path)
    if select_models:
        pending = [p for p in pending if p.model_name in set(select_models)]
    if direction != "both":
        pending = [p for p in pending if p.direction == direction]

    if not pending:
        console.print("[yellow]No pending dbt-flux transfers found.[/yellow]")
        return

    console.print(f"[bold]Pending transfers ({len(pending)}):[/bold]")
    for p in pending:
        target_str = (
            p.config.get("target_instance") if p.direction == "push" else p.config.get("source_instance")
        )
        console.print(f"  â€¢ [{p.direction.upper()}] {p.model_name} â†” {target_str}")

    if dry_run:
        console.print("[dim](--dry-run set; nothing executed)[/dim]")
        return

    results = apply_pending(pending, profile, target_name, profiles_path)
    total_rows = sum(r.rows_written for r in results)
    total_time = sum(r.duration_seconds for r in results)
    console.print(
        f"\n[green]âœ“[/green] {len(results)} transfers complete: "
        f"[bold]{total_rows:,}[/bold] rows in [bold]{total_time:.2f}s[/bold]"
    )


@cli.command(
    "run",
    context_settings={"ignore_unknown_options": True, "allow_extra_args": True},
)
@click.option(
    "--project-dir",
    type=click.Path(path_type=Path, exists=True, file_okay=False),
    default=Path("."),
    show_default=True,
)
@click.option("--profile", help="dbt profile name. Default: read from dbt_project.yml.")
@click.option("--target", "-t", "target_name", help="dbt target. Default: 'dev'.")
@click.option(
    "--profiles-dir",
    type=click.Path(path_type=Path, exists=True),
    help="Override DBT_PROFILES_DIR.",
)
@click.option(
    "--cache-schema",
    default="flux_cache",
    show_default=True,
    help="Schema where external_source cache tables live.",
)
@click.option(
    "--select",
    "-s",
    "select_models",
    multiple=True,
    help="Limit to specific models (passed through to dbt run).",
)
@click.pass_context
def run_cmd(
    ctx: click.Context,
    project_dir: Path,
    profile: str | None,
    target_name: str | None,
    profiles_dir: Path | None,
    cache_schema: str,
    select_models: tuple[str, ...],
) -> None:
    """Drop-in replacement for ``dbt run`` with automatic data transfers.

    Workflow:

    1. ``dbt parse`` to refresh manifest.json
    2. PULL: populate cache tables for ``external_source`` models
    3. ``dbt run`` (with all extra args passed through)
    4. PUSH: transfer ``remote_table`` models to remote targets

    Any unknown args are forwarded to ``dbt run`` (e.g. ``--full-refresh``,
    ``--vars '{...}'``, ``--exclude`` ...).
    """
    import subprocess
    import yaml

    extra_args: list[str] = list(ctx.args)

    # Resolve profile + target from dbt_project.yml when not provided.
    if not profile:
        dbt_project = project_dir / "dbt_project.yml"
        if dbt_project.is_file():
            project_cfg = yaml.safe_load(dbt_project.read_text(encoding="utf-8")) or {}
            profile = project_cfg.get("profile")
    if not profile:
        raise click.UsageError("--profile not specified and not found in dbt_project.yml.")
    target_name = target_name or "dev"
    profiles_path = profiles_dir / "profiles.yml" if profiles_dir else None

    # Common dbt CLI args.
    base_args: list[str] = ["--project-dir", str(project_dir), "--profile", profile, "--target", target_name]
    if profiles_dir:
        base_args += ["--profiles-dir", str(profiles_dir)]

    # Inject cache schema into dbt vars so the {{ external_source() }} macro
    # resolves to the same location on both sides.
    select_args: list[str] = []
    for m in select_models:
        select_args += ["--select", m]

    vars_arg = ["--vars", json.dumps({"flux_cache_schema": cache_schema})]

    # ---- 1. dbt parse ----
    console.print("[bold]â†’[/bold] dbt parse")
    parse_cmd = ["dbt", "parse", *base_args, *vars_arg]
    rc = subprocess.run(parse_cmd, check=False).returncode
    if rc != 0:
        raise click.ClickException(f"dbt parse failed (exit {rc})")

    # ---- 2. Discover pending transfers ----
    manifest_path = project_dir / "target" / "manifest.json"
    pending = discover_pending(manifest_path, cache_schema=cache_schema)
    if select_models:
        wanted = set(select_models)
        pending = [p for p in pending if p.model_name in wanted]

    pulls = [p for p in pending if p.direction == "pull"]
    pushes = [p for p in pending if p.direction == "push"]

    # ---- 3. PULL phase: populate caches ----
    if pulls:
        console.print(f"[bold]â†’[/bold] dbt-flux PULL ({len(pulls)} models) â†’ cache schema '{cache_schema}'")
        for p in pulls:
            console.print(
                f"   â€¢ {p.model_name}  â†  {p.config.get('source_instance')}"
            )
        apply_pending(pulls, profile, target_name, profiles_path)
    else:
        console.print("[dim]â†’ no PULL transfers[/dim]")

    # ---- 4. dbt run ----
    console.print("[bold]â†’[/bold] dbt run")
    run_cmd_args = ["dbt", "run", *base_args, *vars_arg, *select_args, *extra_args]
    rc = subprocess.run(run_cmd_args, check=False).returncode
    if rc != 0:
        raise click.ClickException(f"dbt run failed (exit {rc})")

    # ---- 5. PUSH phase: ship local tables to remote ----
    if pushes:
        console.print(f"[bold]â†’[/bold] dbt-flux PUSH ({len(pushes)} models)")
        for p in pushes:
            console.print(
                f"   â€¢ {p.model_name}  â†’  {p.config.get('target_instance')}"
            )
        apply_pending(pushes, profile, target_name, profiles_path)
    else:
        console.print("[dim]â†’ no PUSH transfers[/dim]")

    console.print("[green]âœ“[/green] dbt-flux run complete")


if __name__ == "__main__":
    main()
