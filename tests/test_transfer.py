import pyarrow as pa
import pytest

from dbt_flux.adapters.dummy import DummySource, DummyTarget
from dbt_flux.core.base import (
    InstanceConfig,
    ReadOptions,
    WriteMode,
    WriteOptions,
)
from dbt_flux.core.transfer import transfer


@pytest.fixture
def sample_table() -> pa.Table:
    return pa.table(
        {
            "id": [1, 2, 3, 4, 5],
            "name": ["a", "b", "c", "d", "e"],
            "active": [True, False, True, True, False],
        }
    )


def test_dummy_roundtrip_preserves_rows(sample_table: pa.Table) -> None:
    src_cfg = InstanceConfig(name="src", type="dummy", options={"table": sample_table})
    tgt_cfg = InstanceConfig(name="tgt", type="dummy", options={})

    target = DummyTarget(tgt_cfg)
    result = transfer(
        source_cfg=src_cfg,
        target_cfg=tgt_cfg,
        read_options=ReadOptions(batch_size=2),
        write_options=WriteOptions(table="x", mode=WriteMode.APPEND),
        source=DummySource(src_cfg),
        target=target,
    )

    assert result.rows_written == 5
    assert target.received is not None
    assert target.received.equals(sample_table)


def test_dummy_chunks_into_multiple_batches(sample_table: pa.Table) -> None:
    src = DummySource(
        InstanceConfig(name="src", type="dummy", options={"table": sample_table})
    )
    reader = src.read_arrow(ReadOptions(batch_size=2))
    batches = list(reader)
    # 5 rows / chunk size 2 → ceil(5/2) = 3 batches
    assert len(batches) == 3
    assert sum(b.num_rows for b in batches) == 5


def test_transfer_result_metrics(sample_table: pa.Table) -> None:
    src_cfg = InstanceConfig(name="src", type="dummy", options={"table": sample_table})
    tgt_cfg = InstanceConfig(name="tgt", type="dummy", options={})

    result = transfer(
        source_cfg=src_cfg,
        target_cfg=tgt_cfg,
        read_options=ReadOptions(),
        write_options=WriteOptions(table="x"),
        source=DummySource(src_cfg),
        target=DummyTarget(tgt_cfg),
    )
    assert result.rows_written == 5
    assert result.duration_seconds >= 0.0
    assert result.source_type == "dummy"
    assert result.target_type == "dummy"
