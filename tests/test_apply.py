import json
from pathlib import Path

import pyarrow as pa
import pytest

from dbt_flux.apply import discover_pending


def write_manifest(tmp_path: Path, nodes: dict) -> Path:
    manifest = {"nodes": nodes, "metadata": {}}
    path = tmp_path / "manifest.json"
    path.write_text(json.dumps(manifest), encoding="utf-8")
    return path


def _model_node(name: str, materialized: str, extra_cfg: dict | None = None) -> dict:
    cfg = {"materialized": materialized}
    if extra_cfg:
        cfg.update(extra_cfg)
    return {
        "name": name,
        "alias": name,
        "resource_type": "model",
        "database": "dev",
        "schema": "dbo",
        "config": cfg,
    }


def test_discover_finds_remote_table_models(tmp_path: Path) -> None:
    manifest_path = write_manifest(
        tmp_path,
        {
            "model.proj.dim_auftrag": _model_node(
                "dim_auftrag",
                "remote_table",
                {"target_instance": "datahub", "target_table": "dim_auftrag"},
            ),
            "model.proj.fct_sales": _model_node("fct_sales", "table"),
            "model.proj.customer_csv": _model_node(
                "customer_csv",
                "external_source",
                {"source_instance": "customer_csv"},
            ),
        },
    )

    pending = discover_pending(manifest_path)
    by_name = {p.model_name: p for p in pending}

    assert set(by_name) == {"dim_auftrag", "customer_csv"}
    assert by_name["dim_auftrag"].direction == "push"
    assert by_name["dim_auftrag"].config["target_instance"] == "datahub"
    assert by_name["customer_csv"].direction == "pull"
    assert by_name["customer_csv"].config["source_instance"] == "customer_csv"


def test_discover_skips_non_flux_models(tmp_path: Path) -> None:
    manifest_path = write_manifest(
        tmp_path,
        {
            "model.proj.a": _model_node("a", "table"),
            "model.proj.b": _model_node("b", "view"),
            "model.proj.c": _model_node("c", "incremental"),
        },
    )
    assert discover_pending(manifest_path) == []


def test_pending_carries_relation(tmp_path: Path) -> None:
    manifest_path = write_manifest(
        tmp_path,
        {
            "model.proj.dim_x": _model_node(
                "dim_x",
                "remote_table",
                {"target_instance": "tgt"},
            ),
        },
    )
    p = discover_pending(manifest_path)[0]
    assert p.relation == {"database": "dev", "schema": "dbo", "identifier": "dim_x"}
