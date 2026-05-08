{#
    Materialization: remote_table  (PUSH / Reverse-ETL)

    Behavior:
      1. Builds a local table from the model's SELECT — same as the standard
         `table` materialization. This gives us a deterministic staging
         relation that the dbt-flux CLI can stream from.
      2. Inserts a SQL comment marker so the model's compiled artifact in
         target/compiled/ carries the transfer plan (for debugging).
      3. Relies on `target/manifest.json` (which always contains the model's
         config) to drive the actual transfer when the user runs:

             dbt-flux apply --project-dir .

         This separation is intentional: dbt's Jinja sandbox cannot run
         shell commands, so a post-`dbt run` step performs the cross-instance
         data movement.

    Required config:
      - target_instance:  external_instances key in profiles.yml
      - target_table:     remote table name (defaults to model identifier)

    Optional config:
      - target_schema, target_database
      - write_mode: 'overwrite' | 'append' | 'merge'   (default: append)
      - merge_keys: list of column names                (default: [])
      - batch_size: int                                  (default: 50000)
      - create_if_not_exists: bool                       (default: true)
#}

{% materialization remote_table, default %}

    {%- set target_instance = dbt_flux.require_config('target_instance', 'remote_table') -%}
    {%- set target_table = config.get('target_table', this.identifier) -%}

    {# --- 1. Build the local staging relation exactly like a normal table --- #}
    {%- set existing_relation = load_cached_relation(this) -%}
    {%- set target_relation = this.incorporate(type='table') -%}

    {{ run_hooks(pre_hooks, inside_transaction=False) }}
    -- `BEGIN` happens here:
    {{ run_hooks(pre_hooks, inside_transaction=True) }}

    {% set plan = {
        "model": this.identifier,
        "direction": "push",
        "source_relation": {
            "database": this.database,
            "schema": this.schema,
            "identifier": this.identifier
        },
        "target_instance": target_instance,
        "write_options": {
            "table": target_table,
            "schema": config.get('target_schema'),
            "database": config.get('target_database'),
            "mode": config.get('write_mode', 'append'),
            "merge_keys": config.get('merge_keys', []),
            "batch_size": config.get('batch_size', 50000),
            "create_if_not_exists": config.get('create_if_not_exists', true)
        }
    } %}

    {%- set marker = dbt_flux.plan_marker('push', plan) -%}
    {%- set sql_with_marker = marker ~ '\n' ~ sql -%}

    {% call statement('main') -%}
        {{ get_create_table_as_sql(False, target_relation, sql_with_marker) }}
    {%- endcall %}

    {{ run_hooks(post_hooks, inside_transaction=True) }}
    {{ adapter.commit() }}
    {{ run_hooks(post_hooks, inside_transaction=False) }}

    {%- do log("[dbt-flux] " ~ this.identifier ~ " ready for PUSH to '" ~ target_instance ~ "'. Run: dbt-flux apply", info=True) -%}

    {{ return({'relations': [target_relation]}) }}

{% endmaterialization %}
