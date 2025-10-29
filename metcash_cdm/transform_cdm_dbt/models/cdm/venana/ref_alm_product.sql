{{
    config(
        materialized='table'
    )
}}

SELECT
    PRODUCT_CD,
    RETAIL_PRODUCT_CD,
    ALM_PRODUCT_CD,
    CREATED_DT,
    CREATED_BY
FROM {{ source('lh_cdm_stg', 'MAN_ALM_PRODUCT') }}