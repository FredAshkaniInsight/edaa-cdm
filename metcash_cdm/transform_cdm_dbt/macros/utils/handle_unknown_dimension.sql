{% macro handle_unknown_dimension(
    dim_table,
    id_column='id',
    id_value='-1',
    columns=dict(), 
    columns_list=None,
    values_list=None
) %}
    {%- if columns_list is not none and values_list is not none -%}
      {%- set extra_col_names = columns_list -%}
      {%- set extra_col_values = values_list -%}
    {%- else -%}
      {%- set extra_col_names = columns.keys() | list -%}
      {%- set extra_col_values = columns.values() | list -%}
    {%- endif -%}

    {%- if extra_col_names | length != extra_col_values | length -%}
      {% do exceptions.raise_compiler_error("handle_unknown_dimension: columns and values length mismatch") %}
    {%- endif -%}
    {%- for v in extra_col_values -%}
      {%- if v is string and v | trim == '' -%}
        {% do exceptions.raise_compiler_error("handle_unknown_dimension: one of the values is an empty Jinja string; use \"'value'\" or \"''\" for empty SQL string") %}
      {%- endif -%}
    {%- endfor -%}

    {%- set col_names = [id_column] + extra_col_names -%}
    {%- set col_values = [id_value] + extra_col_values -%}

    insert into {{ dim_table }} (
      {{ col_names | join(', ') }}
    )
    select
      {{ col_values | join(', ') }}
    where not exists (
      select 1
      from {{ dim_table }}
      where {{ id_column }} = {{ id_value }}
    )
{% endmacro %}
