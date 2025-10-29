{{
    config(
        materialized='table'
    )
}}

SELECT
    CODE,
    CODE_DESCRIPTION,
    CODB_LINE,
    CODB_SUMMARY,
    CREATED_DT,
    CREATED_BY
FROM {{ source('lh_cdm_stg', 'MAN_CODB') }}