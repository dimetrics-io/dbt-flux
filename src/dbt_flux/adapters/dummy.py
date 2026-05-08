"""In-memory dummy source/target — reference implementation for tests."""
from __future__ import annotations

import pyarrow as pa

from dbt_flux.core.base import (
    ReadOptions,
    SourceAdapter,
    TargetAdapter,
    WriteOptions,
)


class DummySource(SourceAdapter):
    """Source that yields a preset Arrow Table.

    The table is read from ``config.options['table']`` (must be a
    :class:`pa.Table`) — useful for tests with handcrafted data.
    """

    type_name = "dummy"

    def read_arrow(self, options: ReadOptions) -> pa.RecordBatchReader:
        table = self.config.options.get("table")
        if not isinstance(table, pa.Table):
            raise ValueError(
                "DummySource requires a pyarrow.Table under config.options['table']"
            )
        batches = table.to_batches(max_chunksize=options.batch_size)
        return pa.RecordBatchReader.from_batches(table.schema, iter(batches))


class DummyTarget(TargetAdapter):
    """Target that accumulates batches into ``self.received`` (a Table)."""

    type_name = "dummy"

    def __init__(self, config) -> None:  # type: ignore[no-untyped-def]
        super().__init__(config)
        self.received: pa.Table | None = None
        self.last_options: WriteOptions | None = None

    def write_arrow(
        self,
        reader: pa.RecordBatchReader,
        options: WriteOptions,
    ) -> int:
        self.last_options = options
        batches = list(reader)
        if not batches:
            self.received = pa.Table.from_batches([], schema=reader.schema)
            return 0
        self.received = pa.Table.from_batches(batches)
        return self.received.num_rows
