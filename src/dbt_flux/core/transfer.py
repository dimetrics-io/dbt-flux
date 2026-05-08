"""Transfer orchestrator: source.read_arrow() → target.write_arrow()."""
from __future__ import annotations

import logging
import time
from dataclasses import dataclass

from dbt_flux.core.base import (
    InstanceConfig,
    ReadOptions,
    SourceAdapter,
    TargetAdapter,
    WriteOptions,
)
from dbt_flux.core.registry import get_source, get_target

log = logging.getLogger(__name__)


@dataclass
class TransferResult:
    rows_written: int
    duration_seconds: float
    source_type: str
    target_type: str

    @property
    def rows_per_second(self) -> float:
        return self.rows_written / self.duration_seconds if self.duration_seconds else 0.0


def transfer(
    source_cfg: InstanceConfig,
    target_cfg: InstanceConfig,
    read_options: ReadOptions,
    write_options: WriteOptions,
    *,
    source: SourceAdapter | None = None,
    target: TargetAdapter | None = None,
) -> TransferResult:
    """Run a source → target transfer.

    The optional ``source`` / ``target`` parameters allow dependency
    injection in tests. In normal use, adapters are resolved from the
    entry-point registry.
    """
    src = source or get_source(source_cfg)
    tgt = target or get_target(target_cfg)

    log.info(
        "transfer start: %s(%s) -> %s(%s) table=%s mode=%s",
        src.type_name or source_cfg.type,
        source_cfg.name,
        tgt.type_name or target_cfg.type,
        target_cfg.name,
        write_options.table,
        write_options.mode.value,
    )

    start = time.perf_counter()
    try:
        reader = src.read_arrow(read_options)
        rows = tgt.write_arrow(reader, write_options)
    finally:
        src.close()
        tgt.close()
    duration = time.perf_counter() - start

    log.info(
        "transfer done: %d rows in %.2fs (%.0f rows/s)",
        rows,
        duration,
        rows / duration if duration else 0.0,
    )

    return TransferResult(
        rows_written=rows,
        duration_seconds=duration,
        source_type=source_cfg.type,
        target_type=target_cfg.type,
    )
