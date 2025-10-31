{{
    config(
        materialized='table'
    )
}}

SELECT
    VENDOR_NO,
    CATEGORY_MANAGER_CD,
    CATEGORY_MANAGER_TYPE,
    CATEGORY_SPLIT_PERCENTAGE,
    VENDOR_TYPE,
    CREATED_DT,
    CREATED_BY,
    UPDATED_DT,
    UPDATED_BY
FROM {{ source('lh_cdm_stg', 'MAN_REF_CATEGORY_SPLIT') }}