{{
    config(
        materialized='table',
        alias = 'ref_category_split'
    )
}}

SELECT
    VENDOR_NO,
    CATEGORY_MANAGER_CD,
    CATEGORY_MANAGER_TYPE, 
    CATEGORY_SPLIT_PERCENTAGE,
    VENDOR_TYPE
FROM {{ source('lh_cdm_stg', 'HANA_REF_CATEGORY_SPLIT') }}