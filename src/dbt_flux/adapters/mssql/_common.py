"""MSSQL adapter — shared connection helpers (pyodbc-based)."""
from __future__ import annotations

from collections.abc import Mapping
from typing import Any


def build_pyodbc_conn_str(opts: Mapping[str, Any]) -> str:
    """Translate profile options into a pyodbc connection string.

    Supported keys (mirrors dbt-sqlserver where possible):
      server, port, database, driver
      authentication: 'sql' | 'windows' | 'azure_cli' | 'azure_msi'
      username, password   (when authentication='sql')
      encrypt, trust_server_certificate
    """
    driver = opts.get("driver", "ODBC Driver 17 for SQL Server")
    server = opts["server"]
    port = opts.get("port")
    database = opts["database"]
    auth = (opts.get("authentication") or "sql").lower()

    parts = [
        f"DRIVER={{{driver}}}",
        f"SERVER={server},{port}" if port else f"SERVER={server}",
        f"DATABASE={database}",
    ]

    if auth in ("windows", "trusted"):
        parts.append("Trusted_Connection=yes")
    elif auth == "azure_cli":
        parts.append("Authentication=ActiveDirectoryInteractive")
    elif auth == "azure_msi":
        parts.append("Authentication=ActiveDirectoryMsi")
    else:  # sql
        if "username" not in opts or "password" not in opts:
            raise ValueError("MSSQL 'sql' authentication requires username + password")
        parts.append(f"UID={opts['username']}")
        parts.append(f"PWD={opts['password']}")

    if opts.get("encrypt", True):
        parts.append("Encrypt=yes")
    if opts.get("trust_server_certificate", False):
        parts.append("TrustServerCertificate=yes")

    return ";".join(parts) + ";"


# ---------- Arrow ↔ T-SQL type mapping (used for DDL generation) ----------

import pyarrow as pa  # noqa: E402  (kept here to keep the module self-contained)


def arrow_to_tsql(arrow_type: pa.DataType) -> str:
    """Map an Arrow type to a reasonable T-SQL column type for DDL.

    Conservative defaults for Phase 1; configurable type hints come in Phase D.
    """
    if pa.types.is_boolean(arrow_type):
        return "BIT"
    if pa.types.is_integer(arrow_type):
        if arrow_type.bit_width <= 16:
            return "SMALLINT"
        if arrow_type.bit_width <= 32:
            return "INT"
        return "BIGINT"
    if pa.types.is_floating(arrow_type):
        return "FLOAT"
    if pa.types.is_decimal(arrow_type):
        return f"DECIMAL({arrow_type.precision},{arrow_type.scale})"
    if pa.types.is_date(arrow_type):
        return "DATE"
    if pa.types.is_timestamp(arrow_type):
        return "DATETIME2(7)"
    if pa.types.is_time(arrow_type):
        return "TIME"
    if pa.types.is_binary(arrow_type) or pa.types.is_fixed_size_binary(arrow_type):
        return "VARBINARY(MAX)"
    if pa.types.is_string(arrow_type) or pa.types.is_large_string(arrow_type):
        return "NVARCHAR(MAX)"
    # Fallback for nested / unknown types — store as JSON text.
    return "NVARCHAR(MAX)"
