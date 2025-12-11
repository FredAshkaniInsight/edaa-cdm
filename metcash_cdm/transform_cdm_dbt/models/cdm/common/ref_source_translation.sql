{{
    config(
        materialized = 'table'
    )
}}

WITH mtd_source_translation AS (
    SELECT *
    FROM {{ source('lh_cdm_stg', 'MTD_SOURCE_TRANSLATION')}}
)

SELECT
    SOURCE_SYSTEM as source_system,
    COLUMN_NAME_1 as column_name_1,
    SOURCE_VALUE_1 as source_value_1,
    COLUMN_NAME_2 as column_name_2,
    SOURCE_VALUE_2 as source_value_2,
    COLUMN_NAME_3 as column_name_3,
    SOURCE_VALUE_3 as source_value_3,
    COLUMN_NAME_4 as column_name_4,
    SOURCE_VALUE_4 as source_value_4,
    COLUMN_NAME_5 as column_name_5,
    SOURCE_VALUE_5 as source_value_5,
    TARGET_COLUMN_NAME_1 as target_column_name_1,
    TARGET_VALUE_1 as target_value_1,
    TARGET_COLUMN_NAME_2 as target_column_name_2,
    TARGET_VALUE_2 as target_value_2,
    TARGET_COLUMN_NAME_3 as target_column_name_3,
    TARGET_VALUE_3 as target_value_3,
    TARGET_SYSTEM as target_system
FROM mtd_source_translation