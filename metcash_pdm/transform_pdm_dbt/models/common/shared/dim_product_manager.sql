{{
    config(
        materialized = 'table'
    )
}}

WITH dim_product_manager AS (
    SELECT *
    FROM {{ source('lh_cdm_cmn', 'dim_product_manager')}}
)

SELECT 
    product_manager_sk,
    product_manager_group_cd,
    product_manager_cd,
    product_manager_nm,
    head_of_merchandise_cd,
    head_of_merchandise_nm,
    general_manager_cd,
    general_manager_nm,
    manager_typ,
    extract_day_num,
    created_batch_no,
    updated_batch_no,
    created_dt,
    uploaded_dt,
    created_by,
    uploaded_by
FROM dim_product_manager