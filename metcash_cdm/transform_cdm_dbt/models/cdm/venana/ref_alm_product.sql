{{
    config(
        materialized='table'
    )
}}

SELECT
    PRODUCT_CD AS product_cd,
    RETAIL_PRODUCT_CD AS retail_product_cd,
    ALM_PRODUCT_CD AS alm_product_cd,
    CREATED_DT AS created_dt,
    CREATED_BY AS created_by
FROM {{ source('lh_cdm_stg', 'MAN_ALM_PRODUCT') }}