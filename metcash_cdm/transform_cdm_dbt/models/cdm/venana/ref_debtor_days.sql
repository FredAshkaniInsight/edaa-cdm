{{
    config(
        materialized='table'
    )
}}

SELECT
    FISCAL_YEAR_MON_END_DATE,
    BUS_PILLAR_CD,
    DAYS,
    CREATED_DT,
    CREATED_BY
FROM {{ source('lh_cdm_stg', 'MAN_DEBTOR_DAYS') }}