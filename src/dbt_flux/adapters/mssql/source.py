"""MSSQL source adapter — reads via pyodbc and yields Arrow batches.

We use pyodbc's ``cursor.fetchmany`` and convert each chunk into a
:class:`pa.RecordBatch`. This keeps the Phase-1 dependency surface minimal
(no ADBC required); an ADBC-based fast path can be added in Phase D.
"""
from __future__ import annotations

import logging
from collections.abc import Iterator

import pyarrow as pa

from dbt_flux.core.base import ReadOptions, SourceAdapter

from ._common import build_pyodbc_conn_str

log = logging.getLogger(__name__)


def _resolve_query(options: ReadOptions) -> str:
    if options.query:
        return options.query
    if options.table:
        ident = f"[{options.schema}].[{options.table}]" if options.schema else f"[{options.table}]"
        return f"SELECT * FROM {ident}"
    raise ValueError("MssqlSource needs either ReadOptions.query or ReadOptions.table")


def _rows_to_columns(
    rows: list[tuple],
    column_names: list[str],
) -> dict[str, list]:
    cols: dict[str, list] = {name: [] for name in column_names}
    for row in rows:
        for name, value in zip(column_names, row, strict=True):
            cols[name].append(value)
    return cols


class MssqlSource(SourceAdapter):
    type_name = "mssql"

    def __init__(self, config) -> None:  # type: ignore[no-untyped-def]
        super().__init__(config)
        self._conn = None  # lazy

    def _connect(self):  # type: ignore[no-untyped-def]
        try:
            import pyodbc
        except ImportError as exc:  # pragma: no cover - import guard
            raise RuntimeError(
                "MSSQL adapter requires `pyodbc`. Install with: pip install dbt-flux[mssql]"
            ) from exc
        if self._conn is None:
            conn_str = build_pyodbc_conn_str(self.config.options)
            self._conn = pyodbc.connect(conn_str, autocommit=True)
        return self._conn

    def read_arrow(self, options: ReadOptions) -> pa.RecordBatchReader:
        conn = self._connect()
        cursor = conn.cursor()
        query = _resolve_query(options)
        log.debug("MssqlSource executing: %s", query)
        cursor.execute(query)

        column_names = [c[0] for c in cursor.description]
        # First batch decides the schema (Arrow infers from Python values).
        first_rows = cursor.fetchmany(options.batch_size)
        if not first_rows:
            schema = pa.schema([(name, pa.null()) for name in column_names])
            cursor.close()
            return pa.RecordBatchReader.from_batches(schema, iter(()))

        first_batch = pa.RecordBatch.from_pydict(_rows_to_columns(first_rows, column_names))
        schema = first_batch.schema

        def _iter() -> Iterator[pa.RecordBatch]:
            try:
                yield first_batch
                while True:
                    rows = cursor.fetchmany(options.batch_size)
                    if not rows:
                        return
                    cols = _rows_to_columns(rows, column_names)
                    yield pa.RecordBatch.from_pydict(cols, schema=schema)
            finally:
                cursor.close()

        return pa.RecordBatchReader.from_batches(schema, _iter())

    def close(self) -> None:
        if self._conn is not None:
            self._conn.close()
            self._conn = None
