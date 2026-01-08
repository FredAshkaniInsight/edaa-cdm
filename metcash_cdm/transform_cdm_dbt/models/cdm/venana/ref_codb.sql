{{
    config(
        materialized='table'
    )
}}

WITH ref_codb AS (
    SELECT * FROM {{ source('lh_cdm_stg', 'MAN_CODB') }}
)

SELECT
    rc.CODE AS code,
    rc.CODE_DESCRIPTION AS code_description,
    rc.CODB_LINE AS codb_line,
    rc.CODB_SUMMARY AS codb_summary,
    rc.CREATED_DT AS created_dt,
    rc.CREATED_BY AS created_by
FROM ref_codb AS rc