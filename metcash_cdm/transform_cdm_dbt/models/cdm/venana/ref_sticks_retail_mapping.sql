{{
    config(
        materialized='table'
    )
}}

SELECT
    CATEGORY,
    PRODUCT_CD,
    TYPE_OF_PRODUCT,
    PRODUCT_DESC,
    MANUFACTURER,
    PACKSIZE,
    STICKS,
    SRC_FILE_NM,
    CREATED_DT,
    CREATED_BY
FROM {{ source('lh_cdm_stg', 'MAN_STICKS_RETAIL_MAPPING') }}