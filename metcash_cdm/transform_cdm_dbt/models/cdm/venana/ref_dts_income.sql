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
    FISCAL_YEAR,
    FISCAL_PERIOD,
    FISC_MONTH_END_DT_NUM,
    INCOME_TYPE,
    REBATE_CD,
    REBATE_AMT,
    CREATED_DT,
    CREATED_BY,
    UPDATED_DT,
    UPDATED_BY
FROM {{ source('lh_cdm_stg', 'MAN_DTS_INCOME') }}