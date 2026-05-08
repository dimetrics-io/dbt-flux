"""JSON file source adapter (built on pyarrow.json + manual fallback).

Supports two formats:

- **JSON Lines** (default): one JSON object per line — streamed efficiently by
  ``pyarrow.json.read_json``.
- **JSON array**: a single ``[...]`` document — loaded fully, then converted to
  Arrow.

Configuration (``profiles.yml``)::

    customers_json:
      type: json
      options:
        path: /data/customers.jsonl
        format: jsonl                # 'jsonl' (default) or 'array'
        encoding: utf-8              # default
        record_path: null            # optional dotted key into nested array
"""
from __future__ import annotations

import json as _json
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.json as pajson

from dbt_flux.core.base import ReadOptions, SourceAdapter


def _drill(obj: Any, path: str) -> Any:
    """Walk a dotted ``a.b.c`` path into a parsed JSON document."""
    cur = obj
    for part in path.split("."):
        if not isinstance(cur, dict) or part not in cur:
            raise ValueError(f"record_path '{path}' not found in JSON document")
        cur = cur[part]
    return cur


class JsonSource(SourceAdapter):
    type_name = "json"

    def _resolve_path(self, options: ReadOptions) -> Path:
        path = options.extra.get("path") or self.config.options.get("path")
        if not path:
            raise ValueError(f"JSON instance '{self.config.name}' needs 'path'")
        return Path(path).expanduser()

    def read_arrow(self, options: ReadOptions) -> pa.RecordBatchReader:
        path = self._resolve_path(options)
        if not path.is_file():
            raise FileNotFoundError(f"JSON file not found: {path}")

        opts: dict[str, Any] = {**self.config.options, **options.extra}
        fmt = (opts.get("format") or "jsonl").lower()
        encoding = opts.get("encoding", "utf-8")
        record_path = opts.get("record_path")

        if fmt == "jsonl" and not record_path:
            # Stream NDJSON directly via pyarrow — most efficient path.
            table = pajson.read_json(str(path))
            return table.to_reader(max_chunksize=options.batch_size)

        # Fallback: parse the whole document, optionally drill in, then convert.
        with path.open(encoding=encoding) as f:
            doc = _json.load(f)
        if record_path:
            doc = _drill(doc, record_path)
        if not isinstance(doc, list):
            raise ValueError(
                f"JSON source expected an array of records (got {type(doc).__name__}). "
                "Use record_path to point at the array if it is nested."
            )
        if not doc:
            # Empty array → empty reader with empty schema.
            return pa.RecordBatchReader.from_batches(pa.schema([]), iter([]))
        table = pa.Table.from_pylist(doc)
        return table.to_reader(max_chunksize=options.batch_size)
