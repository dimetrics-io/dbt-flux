"""Apply pending transfers found in a dbt project's manifest.json.

This is the bridge between dbt's compile output and the dbt-flux transfer
engine. Models materialized as ``remote_table`` (PUSH) or ``external_source``
(PULL) carry their transfer plan in ``manifest.json`` under ``config``;
this module discovers them and runs each transfer.
"""
from __future__ import annotations

import json
import logging
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from dbt_flux.core.base import (
    InstanceConfig,
    ReadOptions,
    WriteMode,
    WriteOptions,
)
from dbt_flux.core.profile import default_profiles_path, get_instance
from dbt_flux.core.registry import get_source, get_target
from dbt_flux.core.transfer import TransferResult, transfer

log = logging.getLogger(__name__)

PUSH_MAT = "remote_table"
PULL_MAT = "external_source"


@dataclass
class PendingTransfer:
    model_id: str           # unique_id from manifest
    model_name: str
    direction: str          # 'push' | 'pull'
    config: dict[str, Any]
    relation: dict[str, str]  # database/schema/identifier of the dbt relation


def _iter_models(manifest: dict[str, Any]) -> Iterator[tuple[str, dict[str, Any]]]:
    nodes = manifest.get("nodes") or {}
    for unique_id, node in nodes.items():
        if node.get("resource_type") == "model":
            yield unique_id, node


def discover_pending(
    manifest_path: Path,
    cache_schema: str = "flux_cache",
) -> list[PendingTransfer]:
    """Find all dbt-flux models in manifest.json.

    For PULL (external_source) models, ``relation`` points to the **cache**
    table (``<database>.<cache_schema>.<model_name>``) — NOT the model's own
    output relation. The model itself is materialized normally by dbt and
    reads from the cache via the ``{{ external_source() }}`` macro.

    For PUSH (remote_table) models, ``relation`` points to the local table
    that dbt has just built and which we then transfer to the remote target.
    """
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    # Project vars may override the default cache schema.
    project_vars = (manifest.get("metadata") or {}).get("vars") or {}
    cache_schema = project_vars.get("flux_cache_schema", cache_schema)

    pending: list[PendingTransfer] = []

    for unique_id, node in _iter_models(manifest):
        cfg = (node.get("config") or {})
        materialized = cfg.get("materialized")
        model_name = node.get("alias") or node.get("name")
        if materialized == PUSH_MAT:
            direction = "push"
            relation = {
                "database": node.get("database"),
                "schema": node.get("schema"),
                "identifier": model_name,
            }
        elif materialized == PULL_MAT:
            direction = "pull"
            # Cache lives in <database>.<cache_schema>.<model_name>
            relation = {
                "database": node.get("database"),
                "schema": cache_schema,
                "identifier": model_name,
            }
        else:
            continue

        pending.append(
            PendingTransfer(
                model_id=unique_id,
                model_name=node.get("name", unique_id),
                direction=direction,
                config=cfg,
                relation=relation,
            )
        )

    return pending


# ---------------------------------------------------------------------------
# Local-instance synthesis: dbt's profile target acts as one end of every
# transfer, but it's not declared in `external_instances:`. We translate the
# active profile output into an InstanceConfig on the fly.
# ---------------------------------------------------------------------------

_DBT_TYPE_TO_FLUX = {
    "sqlserver": "mssql",
    "synapse": "mssql",
    "fabric": "mssql",
    # postgres → 'postgres' once that adapter exists
}


def synthesize_local_instance(
    profile_name: str,
    target_name: str,
    profiles_path: Path | None,
) -> InstanceConfig:
    """Build an InstanceConfig from the active dbt profile target.

    Used for the local end of remote_table (source) and external_source
    (target) transfers.
    """
    import yaml

    path = profiles_path or default_profiles_path()
    raw = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    profile = raw.get(profile_name) or {}
    outputs = profile.get("outputs") or {}
    output = outputs.get(target_name)
    if output is None:
        raise RuntimeError(
            f"Profile '{profile_name}' has no target '{target_name}' in {path}"
        )

    dbt_type = output.get("type")
    flux_type = _DBT_TYPE_TO_FLUX.get(dbt_type)
    if not flux_type:
        raise RuntimeError(
            f"dbt profile type '{dbt_type}' has no dbt-flux equivalent yet."
        )

    # Common option mapping (sqlserver-family):
    options: dict[str, Any] = {
        "server": output.get("server") or output.get("host"),
        "database": output.get("database"),
        "port": output.get("port"),
        "driver": output.get("driver", "ODBC Driver 17 for SQL Server"),
        "encrypt": output.get("encrypt", True),
        "trust_server_certificate": output.get("trust_server_certificate") or output.get("trust_cert", False),
    }
    auth = (output.get("authentication") or "sql").lower()
    # dbt-sqlserver uses windows_login: true instead of authentication: windows
    if output.get("windows_login") is True:
        auth = "windows"
    if auth in ("cli", "azure_cli", "activedirectoryinteractive"):
        options["authentication"] = "azure_cli"
    elif auth in ("windows", "trusted"):
        options["authentication"] = "windows"
    elif "user" in output or "username" in output:
        options["authentication"] = "sql"
        options["username"] = output.get("user") or output.get("username")
        options["password"] = output.get("password")
    else:
        options["authentication"] = auth

    return InstanceConfig(name="__local__", type=flux_type, options=options)


# ---------------------------------------------------------------------------
# Plan execution
# ---------------------------------------------------------------------------

def _coalesce_int(value: Any, default: int) -> int:
    """Return value if it is a positive int, otherwise default."""
    return int(value) if value is not None and int(value) > 0 else default


def _build_read_options(plan_cfg: dict[str, Any], pending: PendingTransfer) -> ReadOptions:
    if pending.direction == "push":
        rel = pending.relation
        # Source = the local staging table dbt just built.
        return ReadOptions(
            table=rel["identifier"],
            schema=rel["schema"],
            batch_size=_coalesce_int(plan_cfg.get("batch_size"), 50_000),
        )
    # pull: read options come from the model config
    return ReadOptions(
        query=plan_cfg.get("source_query") or None,
        table=plan_cfg.get("source_table") or None,
        schema=plan_cfg.get("source_schema") or None,
        batch_size=_coalesce_int(plan_cfg.get("batch_size"), 50_000),
        extra=plan_cfg.get("source_options") or {},
    )


def _build_write_options(plan_cfg: dict[str, Any], pending: PendingTransfer) -> WriteOptions:
    if pending.direction == "pull":
        rel = pending.relation
        return WriteOptions(
            table=rel["identifier"],
            schema=rel["schema"],
            database=rel.get("database") or None,
            mode=WriteMode(plan_cfg.get("write_mode") or "overwrite"),
            batch_size=_coalesce_int(plan_cfg.get("batch_size"), 50_000),
            create_if_not_exists=True,
        )
    # push: write options come from the model config
    return WriteOptions(
        table=plan_cfg.get("target_table") or pending.model_name,
        schema=plan_cfg.get("target_schema") or None,
        mode=WriteMode(plan_cfg.get("write_mode") or "append"),
        merge_keys=list(plan_cfg.get("merge_keys") or []),
        batch_size=_coalesce_int(plan_cfg.get("batch_size"), 50_000),
        create_if_not_exists=bool(plan_cfg.get("create_if_not_exists", True)),
    )


def apply_pending(
    pending: list[PendingTransfer],
    profile_name: str,
    target_name: str,
    profiles_path: Path | None = None,
) -> list[TransferResult]:
    """Execute each pending transfer; return per-model results."""
    results: list[TransferResult] = []
    local_cfg = synthesize_local_instance(profile_name, target_name, profiles_path)

    for p in pending:
        log.info("[%s] %s '%s'", p.direction.upper(), p.model_id, p.model_name)
        plan_cfg = p.config

        if p.direction == "push":
            target_instance = plan_cfg.get("target_instance")
            if not target_instance:
                raise RuntimeError(
                    f"Model {p.model_id} missing 'target_instance' in config"
                )
            src_cfg = local_cfg
            tgt_cfg = get_instance(profile_name, target_instance, profiles_path)
        else:  # pull
            source_instance = plan_cfg.get("source_instance")
            if not source_instance:
                raise RuntimeError(
                    f"Model {p.model_id} missing 'source_instance' in config"
                )
            src_cfg = get_instance(profile_name, source_instance, profiles_path)
            tgt_cfg = local_cfg

        result = transfer(
            source_cfg=src_cfg,
            target_cfg=tgt_cfg,
            read_options=_build_read_options(plan_cfg, p),
            write_options=_build_write_options(plan_cfg, p),
            source=get_source(src_cfg),
            target=get_target(tgt_cfg),
        )
        results.append(result)

    return results
