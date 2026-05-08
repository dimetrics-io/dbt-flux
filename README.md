# dbt-flux

> **Move data in and out of dbt models — across instances, formats, and clouds.**
> Streaming, plugin-based, and powered by [Apache Arrow](https://arrow.apache.org).

[![License: Apache 2.0](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](LICENSE)
[![Status: Alpha](https://img.shields.io/badge/status-alpha-orange.svg)]()
[![Python: 3.10+](https://img.shields.io/badge/python-3.10%2B-blue.svg)]()

---

## Why dbt-flux?

Out of the box, dbt is great at transforming data **inside one warehouse**. But real projects often need to:

- **Pull** raw data from a CSV, REST API, or another database into your warehouse — without an extra ETL tool.
- **Push** dbt models to operational systems (Reverse ETL) — CRMs, internal apps, data marts.
- **Move** data between warehouses with a single command.

dbt-flux solves this with a small, focused tool that integrates cleanly into your dbt workflow:

- A **CLI** (`dbt-flux run`) that wraps `dbt run` and handles cross-instance transfers automatically.
- Two custom **dbt materializations**: `external_source` (PULL) and `remote_table` (PUSH).
- A simple **plugin API** — add new sources/targets with a few lines of Python.

Data flows as **Apache Arrow streams**, so it scales from tiny CSVs to hundreds of millions of rows without buffering everything in memory.

---

## Built-in adapters

| Type | Source | Target | Notes |
|------|:-----:|:-----:|------|
| `mssql` | ✅ | ✅ | SQL Server / Azure SQL via `pyodbc` |
| `csv` | ✅ |  | Streaming via `pyarrow.csv` |
| `json` | ✅ |  | JSON Lines + JSON arrays, optional `record_path` |
| `http` | ✅ |  | REST endpoints, JSON / NDJSON, headers, env-var tokens |
| `dummy` | ✅ | ✅ | In-memory, for tests |

PostgreSQL, BigQuery, Snowflake, S3, GCS, Azure Blob, Kafka — all welcome as community plugins. See [Plugin development](#plugin-development).

---

## Installation

```bash
pip install dbt-flux                  # core (csv, json, http, dummy)
pip install "dbt-flux[mssql]"         # add SQL Server support
pip install "dbt-flux[all]"           # everything supported
```

> Currently install from source (PyPI release coming):
> ```bash
> pip install git+https://github.com/dimetrics-io/dbt-flux.git
> ```

The companion **dbt package** lives in [`dbt_package/`](dbt_package). Add it to your dbt project's `packages.yml`:

```yaml
packages:
  - git: "https://github.com/dimetrics-io/dbt-flux.git"
    subdirectory: "dbt_package"
    revision: main
```

Then `dbt deps`.

---

## 60-second quickstart — pull JSON from a REST API into your warehouse

**1. Register an external instance** in `~/.dbt/profiles.yml`:

```yaml
my_project:
  target: dev
  outputs:
    dev:
      type: sqlserver
      server: localhost
      database: ANALYTICS
      # ...

  external_instances:
    users_api:
      type: http
      options:
        url: https://jsonplaceholder.typicode.com/users
        format: json
```

**2. Write a dbt model** that uses the external source:

```sql
-- models/dim_users.sql
{{
  config(
    materialized='external_source',
    source_instance='users_api'
  )
}}

SELECT
    id          AS user_id,
    name,
    email,
    JSON_VALUE(CAST(address AS NVARCHAR(MAX)), '$.city') AS city
FROM {{ dbt_flux.external_source() }}
```

**3. Run it:**

```bash
dbt-flux run --select dim_users
```

That's it. dbt-flux:
1. Fetches the API response and lands it in a cache table (`flux_cache.dim_users`)
2. Runs your dbt SQL on top of it, materializing the final `dim_users` table
3. Re-pulls fresh data on the next run

---

## How it works

```
┌──────────────────────────── dbt-flux run ─────────────────────────────┐
│                                                                        │
│   1. dbt parse              → discover models with external_source     │
│                                                                        │
│   2. PULL phase                                                        │
│      ┌─ Source Adapter ──────┐                                         │
│      │ read_arrow() → Arrow  │  ──► flux_cache.<model_name>            │
│      └───────────────────────┘                                         │
│                                                                        │
│   3. dbt run                → user SQL turns cache into final table    │
│                                                                        │
│   4. PUSH phase (for remote_table models)                              │
│                              → ships final table to external target    │
└────────────────────────────────────────────────────────────────────────┘
```

The `external_source()` Jinja helper resolves to a fully-qualified reference to the cache table, so your model SQL stays a normal `SELECT ... FROM <table>`.

---

## CLI

```bash
dbt-flux list-adapters             # show registered sources/targets
dbt-flux list-instances            # show configured external instances
dbt-flux run [dbt-args...]         # PULL → dbt run → PUSH (recommended)
dbt-flux apply --select <model>    # only the PULL/PUSH phase
dbt-flux transfer \                # one-shot ad-hoc transfer
    --source-instance users_api \
    --target-instance my_db \
    --target-table public.users
```

`dbt-flux run` forwards any extra args to `dbt run`, so `--select`, `--vars`, `--target` etc. all work as you'd expect.

---

## Materializations

### `external_source` — PULL

Lands data from any source adapter into a cache table, then materializes a final table from your `SELECT`. Use it when you want external data **inside** your warehouse so dbt can transform it.

```sql
{{ config(materialized='external_source', source_instance='customer_csv') }}

SELECT * FROM {{ dbt_flux.external_source() }} WHERE active = 1
```

### `remote_table` — PUSH (Reverse ETL)

Builds a normal dbt table, then ships it to an external target.

```sql
{{ config(
    materialized='remote_table',
    target_instance='crm_db',
    target_table='dbo.dim_customer',
    write_mode='overwrite'
) }}

SELECT * FROM {{ ref('stg_customers') }}
```

Write modes: `overwrite` (default), `append`, `merge`.

---

## Configuration reference

External instances are declared under `external_instances:` in `profiles.yml`. Each entry has a `type` (the adapter name) and `options:` (everything the adapter needs).

### `mssql`

```yaml
warehouse:
  type: mssql
  options:
    server: sqlbi01
    database: DATAHUB
    authentication: windows        # or 'sql' (with username/password)
    encrypt: false
    trust_server_certificate: true
```

### `csv`

```yaml
products_csv:
  type: csv
  options:
    path: /data/products.csv
    delimiter: ','
    encoding: utf-8
    header: true
```

### `json`

```yaml
orders_json:
  type: json
  options:
    path: /data/orders.jsonl
    format: jsonl                  # 'jsonl' (default) or 'array'
    record_path: data.items        # optional: drill into nested arrays
```

### `http`

```yaml
users_api:
  type: http
  options:
    url: https://api.example.com/v1/users
    method: GET                    # default GET
    format: auto                   # 'auto' | 'json' | 'jsonl'
    headers:
      Authorization: "Bearer ${API_TOKEN}"
      Accept: application/json
    params:
      limit: 1000
    timeout: 30
    record_path: data              # optional, for nested JSON
    flatten_nested: true           # nested objects → JSON strings (default true)
```

`${ENV_VAR}` placeholders in headers/options are expanded from `os.environ`.

---

## Plugin development

Adding a new adapter is a small Python class plus an entry point — **no fork required**.

```python
# my_plugin/postgres_source.py
import pyarrow as pa
from dbt_flux.core.base import ReadOptions, SourceAdapter

class PostgresSource(SourceAdapter):
    type_name = "postgres"

    def read_arrow(self, options: ReadOptions) -> pa.RecordBatchReader:
        # ... your streaming read here
        ...
```

```toml
# my_plugin/pyproject.toml
[project.entry-points."dbt_flux.sources"]
postgres = "my_plugin.postgres_source:PostgresSource"
```

`pip install` your package in the same environment as dbt-flux and it shows up automatically in `dbt-flux list-adapters`.

The full ABC lives in [`src/dbt_flux/core/base.py`](src/dbt_flux/core/base.py). Look at [`adapters/csv/source.py`](src/dbt_flux/adapters/csv/source.py) and [`adapters/http/source.py`](src/dbt_flux/adapters/http/source.py) for compact, copy-pasteable templates.

---

## Project layout

```
dbt-flux/
├── src/dbt_flux/
│   ├── core/             # ABCs, registry, transfer engine
│   ├── adapters/         # Built-in adapters (mssql, csv, json, http, dummy)
│   ├── apply.py          # Manifest → transfer plan
│   └── cli.py            # Click CLI
├── dbt_package/          # Companion dbt package
│   ├── dbt_project.yml
│   └── macros/           # Materializations + helpers
├── tests/
├── pyproject.toml
└── README.md
```

---

## Roadmap

- ☐ PostgreSQL adapter (source + target)
- ☐ S3 / Azure Blob / GCS adapters
- ☐ Parquet & Delta sources
- ☐ Schema evolution for `merge`
- ☐ Type mapping registry (Arrow ↔ warehouse-specific)
- ☐ Snowflake & BigQuery targets
- ☐ Detailed plugin guide (`docs/ADAPTER_DEVELOPMENT.md`)

---

## Contributing

Bug reports, feature ideas, and pull requests are very welcome. Please:

1. Open an issue first for non-trivial changes — happy to discuss design.
2. `pip install -e ".[dev]"` and run `pytest` before submitting.
3. Keep adapters tight: a clean `read_arrow` / `write_arrow` is worth more than 200 lines of "framework".

---

## License

[Apache 2.0](LICENSE) — use it freely in commercial and open-source projects.
