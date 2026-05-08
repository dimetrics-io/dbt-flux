"""End-to-end test: manifest.json discovery → apply loop with dummy adapters.

Bypasses the actual MSSQL connection by registering test-only dummy
instances in a fake profiles.yml, which is wired into the apply machinery.
"""
from __future__ import annotations

import json
from pathlib import Path
from unittest.mock import patch

import pyarrow as pa
import pytest

from dbt_flux.adapters.dummy import DummySource, DummyTarget
from dbt_flux.apply import apply_pending, discover_pending
from dbt_flux.core.base import InstanceConfig


@pytest.fixture
def sample_table() -> pa.Table:
    return pa.table({"id": [1, 2, 3], "name": ["a", "b", "c"]})


def test_apply_pull_invokes_dummy_source(tmp_path: Path, sample_table: pa.Table) -> None:
    # Manifest with one PULL model
    manifest = {
        "nodes": {
            "model.proj.customers": {
                "name": "customers",
                "alias": "customers",
                "resource_type": "model",
                "database": "dev",
                "schema": "dbo",
                "config": {
                    "materialized": "external_source",
                    "source_instance": "csv_dummy",
                    "write_mode": "overwrite",
                },
            }
        }
    }
    (tmp_path / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")

    profiles = tmp_path / "profiles.yml"
    profiles.write_text(
        """
proj:
  outputs:
    dev:
      type: sqlserver
      server: localhost
      database: dev
  external_instances:
    csv_dummy:
      type: dummy
""",
        encoding="utf-8",
    )

    pending = discover_pending(tmp_path / "manifest.json")
    assert len(pending) == 1

    # Patch DummySource to return our sample_table when constructed.
    captured: dict[str, object] = {}

    def _capture_source(cfg: InstanceConfig) -> DummySource:
        cfg_with_data = InstanceConfig(
            name=cfg.name, type=cfg.type, options={"table": sample_table}
        )
        return DummySource(cfg_with_data)

    target = DummyTarget(InstanceConfig(name="t", type="dummy", options={}))
    with (
        patch("dbt_flux.apply.get_source", side_effect=_capture_source),
        patch("dbt_flux.apply.get_target", return_value=target),
        patch(
            "dbt_flux.apply.synthesize_local_instance",
            return_value=InstanceConfig(name="__local__", type="dummy", options={}),
        ),
    ):
        results = apply_pending(pending, "proj", "dev", profiles)

    assert len(results) == 1
    assert results[0].rows_written == 3
    assert target.received is not None
    assert target.received.equals(sample_table)
    captured["target_table"] = target.last_options.table  # type: ignore[union-attr]
    assert captured["target_table"] == "customers"
