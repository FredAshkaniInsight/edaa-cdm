{{
    config(
        materialized = 'table'
    )
}}

WITH HANA_REF_MSO AS (
    SELECT *
    FROM {{ source('lh_cdm_stg', 'HANA_REF_MSO')}}
)

SELECT
    MSO_CD,
    MSO_NM,
    MSO_EXCLUSION_IND,
    CREATED_BATCH_NO,
    UPDATED_BATCH_NO,
    CREATED_DT,
    UPDATED_DT,
    CREATED_BY,
    UPDATED_BY,
    SOURCE_SYSTEM
FROM HANA_REF_MSO