"""MSSQL target adapter — bulk-writes Arrow batches via pyodbc.fast_executemany."""
from __future__ import annotations

import logging

import pyarrow as pa

from dbt_flux.core.base import TargetAdapter, WriteMode, WriteOptions

from ._common import arrow_to_tsql, build_pyodbc_conn_str

log = logging.getLogger(__name__)


def _qualified(schema: str | None, table: str, database: str | None = None) -> str:
    if database and schema:
        return f"[{database}].[{schema}].[{table}]"
    return f"[{schema}].[{table}]" if schema else f"[{table}]"


def _ddl_create(schema: str | None, table: str, arrow_schema: pa.Schema, database: str | None = None) -> str:
    cols = [
        f"  [{field.name}] {arrow_to_tsql(field.type)} NULL"
        for field in arrow_schema
    ]
    return f"CREATE TABLE {_qualified(schema, table, database)} (\n" + ",\n".join(cols) + "\n);"


def _row_iter(batch: pa.RecordBatch) -> list[tuple]:
    """Convert an Arrow RecordBatch to a list of tuples for executemany.

    pyarrow ``to_pylist`` gives dicts; we need positional tuples in the
    column order of the batch's schema.
    """
    cols = [batch.column(i).to_pylist() for i in range(batch.num_columns)]
    return list(zip(*cols, strict=True))


class MssqlTarget(TargetAdapter):
    type_name = "mssql"

    def __init__(self, config) -> None:  # type: ignore[no-untyped-def]
        super().__init__(config)
        self._conn = None  # lazy

    def _connect(self):  # type: ignore[no-untyped-def]
        try:
            import pyodbc
        except ImportError as exc:  # pragma: no cover
            raise RuntimeError(
                "MSSQL adapter requires `pyodbc`. Install with: pip install dbt-flux[mssql]"
            ) from exc
        if self._conn is None:
            conn_str = build_pyodbc_conn_str(self.config.options)
            self._conn = pyodbc.connect(conn_str, autocommit=False)
        return self._conn

    # ------------------------------------------------------------------
    # DDL helpers
    # ------------------------------------------------------------------
    def _table_exists(self, cursor, schema: str | None, table: str, database: str | None = None) -> bool:  # type: ignore[no-untyped-def]
        if database and schema:
            cursor.execute(
                f"SELECT 1 FROM [{database}].sys.tables t "
                f"JOIN [{database}].sys.schemas s ON t.schema_id = s.schema_id "
                "WHERE s.name = ? AND t.name = ?",
                (schema, table),
            )
        elif schema:
            cursor.execute(
                "SELECT 1 FROM sys.tables t JOIN sys.schemas s ON t.schema_id = s.schema_id "
                "WHERE s.name = ? AND t.name = ?",
                (schema, table),
            )
        else:
            cursor.execute("SELECT 1 FROM sys.tables WHERE name = ?", (table,))
        return cursor.fetchone() is not None

    def _ensure_schema(self, cursor, schema: str | None, database: str | None = None) -> None:  # type: ignore[no-untyped-def]
        """Create database and schema if they don't exist."""
        if database:
            cursor.execute(
                f"IF NOT EXISTS (SELECT 1 FROM sys.databases WHERE name = N'{database}') "
                f"CREATE DATABASE [{database}]"
            )
        if schema:
            if database:
                cursor.execute(
                    f"IF NOT EXISTS (SELECT 1 FROM [{database}].sys.schemas WHERE name = N'{schema}') "
                    f"EXEC [{database}]..sp_executesql N'CREATE SCHEMA [{schema}]'"
                )
            else:
                cursor.execute(
                    f"IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name = N'{schema}') "
                    f"EXEC sp_executesql N'CREATE SCHEMA [{schema}]'"
                )

    def _prepare_target(
        self,
        cursor,  # type: ignore[no-untyped-def]
        options: WriteOptions,
        arrow_schema: pa.Schema,
    ) -> None:
        db = options.database or None
        self._ensure_schema(cursor, options.schema, db)
        qualified = _qualified(options.schema, options.table, db)
        exists = self._table_exists(cursor, options.schema, options.table, db)

        if options.mode is WriteMode.OVERWRITE:
            if exists:
                cursor.execute(f"DROP TABLE {qualified}")
            cursor.execute(_ddl_create(options.schema, options.table, arrow_schema, db))
        elif not exists:
            if not options.create_if_not_exists:
                raise RuntimeError(
                    f"Target table {qualified} does not exist and "
                    "create_if_not_exists=False"
                )
            cursor.execute(_ddl_create(options.schema, options.table, arrow_schema, db))

    # ------------------------------------------------------------------
    # Write
    # ------------------------------------------------------------------
    def write_arrow(
        self,
        reader: pa.RecordBatchReader,
        options: WriteOptions,
    ) -> int:
        if options.mode is WriteMode.MERGE:
            # Phase D will add MERGE; emulate via stage-table + MERGE statement.
            raise NotImplementedError("MERGE mode not yet implemented for MSSQL target.")

        conn = self._connect()
        cursor = conn.cursor()
        cursor.fast_executemany = True

        total = 0
        try:
            schema_initialized = False
            qualified = _qualified(options.schema, options.table, options.database)

            for batch in reader:
                if not schema_initialized:
                    self._prepare_target(cursor, options, batch.schema)
                    placeholders = ",".join("?" * batch.num_columns)
                    columns = ",".join(f"[{f.name}]" for f in batch.schema)
                    insert_sql = f"INSERT INTO {qualified} ({columns}) VALUES ({placeholders})"
                    schema_initialized = True

                rows = _row_iter(batch)
                if rows:
                    cursor.executemany(insert_sql, rows)
                    total += len(rows)

            if not schema_initialized:
                # Empty source: still ensure target exists per options.
                self._prepare_target(cursor, options, reader.schema)

            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            cursor.close()

        log.info("MssqlTarget wrote %d rows to %s", total, _qualified(options.schema, options.table))
        return total

    def close(self) -> None:
        if self._conn is not None:
            self._conn.close()
            self._conn = None
