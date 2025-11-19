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
    MSO_CD AS mso_cd,
    MSO_NM AS mso_nm,
    MSO_EXCLUSION_IND AS mso_exclusion_ind,
    CREATED_BATCH_NO AS created_batch_no,
    UPDATED_BATCH_NO AS updated_batch_no,
    CREATED_DT AS created_dt,
    UPDATED_DT AS updated_dt,
    CREATED_BY AS created_by,
    UPDATED_BY AS updated_by,
    SOURCE_SYSTEM AS source_system
FROM HANA_REF_MSO