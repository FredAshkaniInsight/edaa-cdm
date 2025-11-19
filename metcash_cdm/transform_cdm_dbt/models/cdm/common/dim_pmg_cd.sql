{{
    config(
        materialized = 'table'
    )
}}

WITH HANA_DIM_PMG_CD AS (
    SELECT *
    FROM {{ source('lh_cdm_stg', 'HANA_DIM_PMG_CD')}}
)

SELECT
    PRODUCT_MANAGER_GROUP_CD AS product_manager_group_cd,
    SEGMENT_GM AS segment_gm,
    GENERAL_MANAGER AS general_manager,
    SEGMENT_HOM AS segment_hom,
    HOM AS hom,
    FRESH_FLAG AS fresh_flag,
    TOBACCO_FLAG AS tobacco_flag
FROM HANA_DIM_PMG_CD
