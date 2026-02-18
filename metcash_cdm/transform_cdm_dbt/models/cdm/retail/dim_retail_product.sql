{{
    config(
        materialized='table'
    )
}}

WITH dim_retail_product AS (
    SELECT *
    FROM {{ source('lh_cdm_stg', 'HANA_DIM_RETAIL_PRODUCT')}}
)

SELECT
    retail_product_sk,
    pk_hash_key,
    retail_product_cd,
    retail_product_desc,
    retail_product_lt,
    retail_master_group_cd,
    retail_master_group_nm,
    retail_group_cd,
    retail_group_nm,
    primary_supplier_cd,
    primary_supplier_desc,
    product_family_cd,
    product_family_nm,
    TRY_CAST(source_system_cd AS INT) AS source_system_cd,
    rec_hash_key,
    country_cd,
    comp_cd,
    mn_comp_cd,
    bus_pillar_cd,
    pillar_state_cd,
    created_batch_no,
    upd_batch_no,
    created_dt,
    updated_dt,
    created_by,
    updated_by
FROM dim_retail_product