{#
    Helpers shared between materializations.
    All shell-out / file I/O happens in the dbt-flux Python CLI.
    This package's job is purely to:
      1) build the local staging table (using existing dbt machinery)
      2) annotate the model so the CLI can find it in manifest.json
#}

{% macro require_config(key, ctx) %}
    {%- set val = config.get(key) -%}
    {%- if val is none -%}
        {%- do exceptions.raise_compiler_error(
            "[dbt-flux] config '" ~ key ~ "' is required for materialization '" ~ ctx ~ "'."
        ) -%}
    {%- endif -%}
    {{ return(val) }}
{% endmacro %}


{#
    Emits a SQL comment marker into the compiled model output. The CLI
    reads target/manifest.json (preferred) and uses these markers as a
    debugging fallback.
#}
{% macro plan_marker(direction, plan) %}
    {%- set body = '/* dbt-flux:' ~ direction ~ ' ' ~ tojson(plan) ~ ' */' -%}
    {{ return(body) }}
{% endmacro %}
