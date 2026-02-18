{{
    config(
        materialized='table'
    )
}}

WITH dim_retail_location AS (
    SELECT *
    FROM {{ source('lh_cdm_stg', 'HANA_DIM_RETAIL_LOCATION')}}
)

SELECT
    retail_location_sk,
    pk_hash_key,
    retail_location_cd,
    retail_location_nm,
    retail_pillar_state_cd,
    retail_location_type_cd,
    retail_location_type_desc,
    store_location_cd,
    store_channel_cd,
    store_type_cd,
    store_retail_m2_range_cd,
    competition_list_nm,
    retail_sales_range_group_cd,
    store_benchmark_group_cd,
    store_id,
    TRY_CAST(source_system_cd AS INT) AS source_system_cd,
    extract_dtm,
    rec_hash_key,
    country_cd,
    comp_cd,
    mn_comp_cd,
    bus_pillar_cd,
    created_batch_no,
    upd_batch_no,
    created_dt,
    updated_dt,
    created_by,
    updated_by
FROM dim_retail_location