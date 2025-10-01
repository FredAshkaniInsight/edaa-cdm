{%- macro generate_date_surrogate_key(date_column) -%}
    CASE 
        WHEN {{ date_column }} IS NULL THEN 19000101
        ELSE CAST(DATE_FORMAT({{ date_column }}, 'yyyyMMdd') AS INT)
    END
{%- endmacro -%}