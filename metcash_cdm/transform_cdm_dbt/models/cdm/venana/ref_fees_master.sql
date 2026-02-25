{{
    config(
        materialized='table'
    )
}}

SELECT
    FEE_CD AS fee_cd,
    FEE_CD_DESC AS fee_cd_desc,
    FEE_TYP_CD AS fee_typ_cd,
    CREATED_DT AS created_dt,
    CREATED_BY AS created_by,
    UPDATED_DT AS updated_dt,
    TRY_CAST(SOURCE_SYSTEM_CD AS INT) AS source_system_cd
FROM {{ source('lh_cdm_stg', 'HANA_REF_FEES_MASTER') }}
