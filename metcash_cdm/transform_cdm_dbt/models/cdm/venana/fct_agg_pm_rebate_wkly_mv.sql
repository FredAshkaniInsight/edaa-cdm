{{
    config(
        materialized='table'
    )
}}

SELECT
    SUPP_CODE_PAY_TO,
    SUPP_CODE_BUY_FROM,
    SUPP_BUS_PILLAR_CODE,
    SUPP_PILLAR_STATE_CODE,
    PROD_MSC_CATEGORY_CODE,
    BRANCH_CODE,
    BRANCH_BUS_PILLAR_CODE,
    FISC_WK_END_DT,
    FEES_CD,
    FEES_AMOUNT,
    cb
FROM {{ source('lh_cdm_stg', 'FCT_AGG_PM_REBATE_WKLY_MV') }}