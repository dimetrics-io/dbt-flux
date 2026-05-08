{#
    Materialization: external_source  (PULL)

    Behaves like a `table` materialization for the user's SQL body.
    The model body is expected to reference {{ external_source() }} which
    resolves to a cache relation populated by `dbt-flux run` BEFORE this
    runs. Therefore by the time the SQL executes, the cache table exists.

    Required config:
      - source_instance: external_instances key in profiles.yml

    Optional config:
      - source_table | source_query
      - source_options: dict (passed to source adapter's read options)
      - write_mode: 'overwrite' | 'append'  (cache write mode, default: overwrite)
      - batch_size: int                     (default: 50000)
#}

{% materialization external_source, default %}

    {%- set _ = dbt_flux.require_config('source_instance', 'external_source') -%}

    {%- set existing_relation = load_cached_relation(this) -%}
    {%- set target_relation = this.incorporate(type='table') -%}

    {{ run_hooks(pre_hooks, inside_transaction=False) }}

    {# Drop existing relation (table or view) before recreating. #}
    {% if existing_relation is not none %}
        {{ adapter.drop_relation(existing_relation) }}
    {% endif %}

    {{ run_hooks(pre_hooks, inside_transaction=True) }}

    {# Build the target table from the user's SQL — it references the
       cache relation via {{ external_source() }}. #}
    {% call statement('main') -%}
        {{ create_table_as(False, target_relation, sql) }}
    {%- endcall %}

    {{ run_hooks(post_hooks, inside_transaction=True) }}
    {{ adapter.commit() }}
    {{ run_hooks(post_hooks, inside_transaction=False) }}

    {{ return({'relations': [target_relation]}) }}

{% endmaterialization %}
