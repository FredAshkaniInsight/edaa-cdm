{{
    config(
        materialized = 'table'
    )
}}

WITH man_ref_category_split AS (
    SELECT *
    FROM {{ source('lh_cdm_stg', 'MAN_REF_CATEGORY_SPLIT')}}
)

SELECT
    vendor_no,
    category_manager_cd,
    category_manager_type,
    category_split_percentage,
    vendor_type,
    created_dt,
    created_by,
    updated_dt,
    updated_by
FROM man_ref_category_split