{%- macro generate_hash_key(field_list) -%}
{%- set default_null_value = '_null' -%}
{%- set fields = [] -%}

{%- for field in field_list -%}
    {%- do fields.append(
        "COALESCE(CAST(" ~ field ~ " AS STRING), '" ~ default_null_value  ~ "')"
    ) -%}
{%- endfor -%}

SHA2(CONCAT({{ fields | join(", '||', ") }}), 256)
{%- endmacro -%}