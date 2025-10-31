{{
    config(
        materialized='table'
    )
}}

SELECT
    SUPPLIER_CODE_PAY_TO,
    SUPPLIER_NAME_PAY_TO,
    FISCAL_YEAR,
    FISCAL_PERIOD,
    FISC_MONTH_END_DT_NUM,
    BUS_PILLAR_CD,
    BRANCH_NUM,
    VALUE_AMT,
    VOLUME,
    AVG_NET_VALUE_AMT,
    AVG_DAYS_PAID,
    CREATED_DT,
    CREATED_BY,
    UPDATED_DT,
    UPDATED_BY
FROM {{ source('lh_cdm_stg', 'MAN_CREDITOR_DAYS') }}