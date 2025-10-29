{{
    config(
        materialized='table'
    )
}}

SELECT
    SUPPLIER_CODE_PAY_TO,
    SUPPLIER_NAME_PAY_TO,
    BUS_PILLAR_CD,
    BRANCH_NUM,
    EVENT_CD,
    EVENT_DESC,
    FISCAL_YEAR,
    FISCAL_PERIOD,
    FISC_MONTH_END_DT_NUM,
    CODB_TYPE,
    CODB_AMT,
    PACKAGE_CNT,
    PACKAGE_TIER,
    CREATED_DT,
    CREATED_BY,
    UPDATED_DT,
    UPDATED_BY
FROM {{ source('lh_cdm_stg', 'MAN_DEFERRED_CODB') }}