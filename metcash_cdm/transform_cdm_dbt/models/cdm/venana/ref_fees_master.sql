{{
    config(
        materialized='table'
    )
}}

SELECT
    FEE_CD,
    FEE_CD_DESC,
    FEE_TYP_CD,
    CREATED_DT,
    CREATED_BY,
    UPDATED_DT,
    SOURCE_SYSTEM_CD
FROM {{ source('lh_cdm_stg', 'HANA_REF_FEES_MASTER') }}