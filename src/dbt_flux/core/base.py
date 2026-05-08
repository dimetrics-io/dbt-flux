"""Core abstractions: Source/Target adapter interfaces and shared types.

All adapters implement these ABCs and are discovered via Python entry points
under the `dbt_flux.sources` / `dbt_flux.targets` groups.

Streaming contract
------------------
Sources expose data as :class:`pyarrow.RecordBatchReader` (lazy, chunked).
Targets consume the reader iteratively. This keeps memory usage bounded and
allows transfers of arbitrarily large datasets.
"""
from __future__ import annotations

import abc
from collections.abc import Mapping
from dataclasses import dataclass, field
from enum import Enum
from typing import Any

import pyarrow as pa


class WriteMode(str, Enum):
    """How a target adapter combines new data with what already exists."""

    OVERWRITE = "overwrite"
    """Drop and recreate the target object before writing."""

    APPEND = "append"
    """Insert new rows; do not touch existing data."""

    MERGE = "merge"
    """Upsert by ``merge_keys``. Adapter-specific implementation."""


@dataclass(frozen=True)
class InstanceConfig:
    """Validated, type-erased configuration for one external instance.

    The ``type`` field selects which adapter to instantiate; all remaining
    keys are passed verbatim to the adapter, which is responsible for its
    own schema validation (typically via Pydantic).
    """

    name: str
    type: str
    options: Mapping[str, Any] = field(default_factory=dict)


@dataclass
class WriteOptions:
    """Per-transfer options for the target adapter."""

    table: str
    schema: str | None = None
    database: str | None = None
    mode: WriteMode = WriteMode.APPEND
    merge_keys: list[str] = field(default_factory=list)
    batch_size: int = 50_000
    create_if_not_exists: bool = True


@dataclass
class ReadOptions:
    """Per-transfer options for the source adapter."""

    query: str | None = None
    """Adapter-specific query (SQL for databases, ignored for files)."""

    table: str | None = None
    """Source table — alternative to ``query`` for table-based reads."""

    schema: str | None = None
    batch_size: int = 50_000
    extra: Mapping[str, Any] = field(default_factory=dict)


class SourceAdapter(abc.ABC):
    """Reads data and yields it as an Arrow RecordBatch stream."""

    #: Public adapter type name (must match the entry-point key).
    type_name: str = ""

    def __init__(self, config: InstanceConfig) -> None:
        self.config = config

    @abc.abstractmethod
    def read_arrow(self, options: ReadOptions) -> pa.RecordBatchReader:
        """Open the source and return a streaming reader.

        The caller is responsible for iterating the reader to completion
        and closing the underlying resources via the reader's context.
        """

    def close(self) -> None:
        """Release any persistent resources. Called once after transfer."""


class TargetAdapter(abc.ABC):
    """Consumes an Arrow RecordBatch stream and writes to the target."""

    type_name: str = ""

    def __init__(self, config: InstanceConfig) -> None:
        self.config = config

    @abc.abstractmethod
    def write_arrow(
        self,
        reader: pa.RecordBatchReader,
        options: WriteOptions,
    ) -> int:
        """Write the stream to the target. Returns total rows written."""

    def close(self) -> None:
        """Release any persistent resources."""
