{#
    external_source() — reference the cache relation populated by dbt-flux.

    Usage in a model body::

        {{ config(
            materialized='external_source',
            source_instance='datahub_prod',
            source_query='SELECT ... FROM remote.tbl'
        ) }}

        SELECT col1, col2 FROM {{ external_source() }}

    The cache table lives in `<target.database>.<flux_cache_schema>.<model_name>`.
    `flux_cache_schema` defaults to 'flux_cache' and can be overridden via the
    `flux_cache_schema` project variable or the `--cache-schema` CLI flag.

    `dbt-flux run` populates the cache BEFORE invoking dbt run, so by the
    time the model SQL executes the relation already exists.
#}

{% macro external_source(model_name=none) %}
    {%- set name = model_name if model_name else model.name -%}
    {%- set cache_schema = var('flux_cache_schema', 'flux_cache') -%}
    {#- Use the same database the model itself materializes into so the cache
        always sits next to the model (matters when +database is overridden in
        dbt_project.yml, e.g. for the mart layer). -#}
    {%- set cache_db = this.database -%}
    {{ adapter.quote(cache_db) }}.{{ adapter.quote(cache_schema) }}.{{ adapter.quote(name) }}
{% endmacro %}
