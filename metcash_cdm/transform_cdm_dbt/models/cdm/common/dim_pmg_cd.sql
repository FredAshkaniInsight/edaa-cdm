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
    PRODUCT_MANAGER_GROUP_CD,
    SEGMENT_GM,
    GENERAL_MANAGER,
    SEGMENT_HOM,
    HOM,
    FRESH_FLAG,
    TOBACCO_FLAG
FROM HANA_DIM_PMG_CD
