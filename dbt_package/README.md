# dbt-flux dbt package

dbt macros + materializations that integrate the
[dbt-flux](https://pypi.org/project/dbt-flux/) cross-instance transfer
engine into a dbt project.

## Two-step execution model

dbt's Jinja sandbox cannot run shell commands or open network connections
to non-warehouse systems. dbt-flux therefore splits transfer execution
in two:

1. **`dbt run`** — Custom materializations build local staging tables and
   record the transfer plan in each model's config, persisted in
   `target/manifest.json`.
2. **`dbt-flux apply`** — A standalone CLI reads `manifest.json`,
   discovers all `remote_table` / `external_source` models, and executes
   the transfers.

```
┌──────────────┐    ┌──────────────────┐    ┌────────────────────┐
│  dbt compile │ -> │  dbt run         │ -> │  dbt-flux apply    │
│              │    │  (local stage +  │    │  (real transfers   │
│              │    │   plan in cfg)   │    │   via Arrow)       │
└──────────────┘    └──────────────────┘    └────────────────────┘
```

## Installation

In your project's `packages.yml`:

```yaml
packages:
  - local: ../dbt-flux/dbt_package        # adjust path
```

Then install the Python plugin:

```bash
pip install dbt-flux
```

Declare external instances in `profiles.yml`:

```yaml
my_project:
  outputs:
    dev: { type: sqlserver, server: ..., database: Vault }
  external_instances:
    datahub_prod:
      type: mssql
      options:
        server: sqlbi01
        database: DATAHUB
        authentication: windows
    customer_csv:
      type: csv
      options:
        path: ./data/customers.csv
```

## Materializations

### `remote_table` — push to external instance

Use when a dbt model should both materialize locally **and** be pushed to
a remote system.

```sql
{{ config(
    materialized='remote_table',
    target_instance='datahub_prod',
    target_schema='dbo',
    target_table='dim_auftrag',
    write_mode='append',         -- 'overwrite' | 'append' | 'merge'
    merge_keys=['auftrag_id'],   -- only for write_mode='merge'
    batch_size=50000
) }}

SELECT auftrag_id, customer_id, amount
FROM {{ ref('stg_orders') }}
```

After `dbt run`:

```bash
dbt-flux apply --project-dir .
```

### `external_source` — pull from external instance

Use when a dbt model represents data sourced from a non-warehouse system
(CSV, remote MSSQL, etc.). The model body is **ignored** — supply a stub.

```sql
{{ config(
    materialized='external_source',
    source_instance='customer_csv',
    source_table='customers'
) }}

-- body is ignored; the table is loaded by `dbt-flux apply`
SELECT 1 AS dummy WHERE 1=0
```

```bash
dbt-flux apply --project-dir .
```

## CLI flags

```bash
dbt-flux apply [OPTIONS]

  --project-dir PATH      dbt project dir (default: .)
  --profile TEXT          dbt profile (default: from dbt_project.yml)
  --target TEXT           dbt target (default: dev)
  --select TEXT           limit to specific model names (repeatable)
  --direction [push|pull|both]
  --dry-run               list pending transfers without executing
```

## Variables

| Var | Default | Description |
|-----|---------|-------------|
| `dbt_flux_default_batch_size` | `50000` | Default batch size for transfers. |
| `dbt_flux_pass_profiles_dir` | `true` | (Reserved for future use.) |
