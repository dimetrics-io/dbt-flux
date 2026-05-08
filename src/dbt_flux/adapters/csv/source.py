"""CSV file source adapter (built on pyarrow.csv).

Configuration (``profiles.yml``)::

    customer_csv:
      type: csv
      path: /data/customers.csv
      delimiter: ","          # default
      encoding: utf-8         # default
      header: true            # default
      block_size: 1048576     # default 1 MiB read buffer
"""
from __future__ import annotations

from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.csv as pacsv

from dbt_flux.core.base import ReadOptions, SourceAdapter


class CsvSource(SourceAdapter):
    type_name = "csv"

    def _resolve_path(self, options: ReadOptions) -> Path:
        # Per-call override via options.extra wins over profile config.
        path = options.extra.get("path") or self.config.options.get("path")
        if not path:
            raise ValueError(f"CSV instance '{self.config.name}' needs 'path'")
        return Path(path).expanduser()

    def _build_options(self, options: ReadOptions) -> tuple[Any, Any, Any]:
        opts: dict[str, Any] = {**self.config.options, **options.extra}

        read_opts = pacsv.ReadOptions(
            encoding=opts.get("encoding", "utf-8"),
            block_size=opts.get("block_size", 1 << 20),
            skip_rows=opts.get("skip_rows", 0),
            autogenerate_column_names=not opts.get("header", True),
        )
        parse_opts = pacsv.ParseOptions(
            delimiter=opts.get("delimiter", ","),
            quote_char=opts.get("quote_char", '"'),
            escape_char=opts.get("escape_char", False),
            newlines_in_values=opts.get("newlines_in_values", False),
        )
        convert_opts = pacsv.ConvertOptions(
            null_values=opts.get("null_values", ["", "NULL", "null"]),
            strings_can_be_null=True,
        )
        return read_opts, parse_opts, convert_opts

    def read_arrow(self, options: ReadOptions) -> pa.RecordBatchReader:
        path = self._resolve_path(options)
        if not path.is_file():
            raise FileNotFoundError(f"CSV file not found: {path}")
        read_opts, parse_opts, convert_opts = self._build_options(options)

        # open_csv returns a CSVStreamingReader which exposes RecordBatches.
        # We wrap it into a RecordBatchReader for a uniform target API.
        stream = pacsv.open_csv(
            str(path),
            read_options=read_opts,
            parse_options=parse_opts,
            convert_options=convert_opts,
        )

        def _iter_batches():  # type: ignore[no-untyped-def]
            try:
                while True:
                    try:
                        yield stream.read_next_batch()
                    except StopIteration:
                        return
            finally:
                stream.close()

        return pa.RecordBatchReader.from_batches(stream.schema, _iter_batches())
