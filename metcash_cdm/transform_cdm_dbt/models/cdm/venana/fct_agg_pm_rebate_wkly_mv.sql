{{
    config(
        materialized='table',
        pre_hook = [
            '{{ handle_unknown_dimension(
             "`lh_cdm_cmn`.`dim_location`",
             id_column="location_sk",
             id_value=-1,
             columns_list=["branch_long_nm", "created_dt", "updated_dt"],
             values_list=["\'unknown\'", "current_timestamp()", "current_timestamp()"]    
            ) }}',

            '{{ handle_unknown_dimension(
             "`lh_cdm_cmn`.`dim_vendor`",
             id_column="vendor_sk",
             id_value=-1,
             columns_list=["supplier_nm", "created_dt", "updated_dt"],
             values_list=["\'unknown\'", "current_timestamp()", "current_timestamp()"]    
            ) }}'

        ]
    )
}}

/* The source contains duplicate records that are valid. Adding a row number to each record to allow for differentiation. */
WITH fct_agg_pm_rebate_wkly_mv AS (
    SELECT ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS row_num, * FROM {{ source('lh_cdm_stg', 'FCT_AGG_PM_REBATE_WKLY_MV') }}
),

dim_location AS (
    SELECT * FROM {{ ref('dim_location') }}
    WHERE active_flag = 'Y'
),

dim_vendor AS (
    SELECT * FROM {{ ref('dim_vendor') }}
    WHERE active_flag = 'Y'
),

dim_date AS (
    SELECT * FROM {{ ref('dim_date') }}
)

SELECT
    faprwv.row_num AS row_num,
    COALESCE(dl.location_sk, -1) AS location_sk,
    COALESCE(dv.vendor_sk, -1) AS vendor_sk,
    COALESCE(dd.date_sk, -1) AS date_sk,
    faprwv.SUPP_CODE_PAY_TO AS supp_code_pay_to,
    faprwv.SUPP_CODE_BUY_FROM AS supp_code_buy_from,
    faprwv.SUPP_BUS_PILLAR_CODE AS supp_bus_pillar_code,
    faprwv.SUPP_PILLAR_STATE_CODE AS supp_pillar_state_code,
    faprwv.PROD_MSC_CATEGORY_CODE AS prod_msc_category_code,
    faprwv.BRANCH_CODE AS branch_code,
    faprwv.BRANCH_BUS_PILLAR_CODE AS branch_bus_pillar_code,
    faprwv.FISC_WK_END_DT AS fisc_wk_end_dt,
    faprwv.FEES_CD AS fees_cd,
    faprwv.FEES_AMOUNT AS fees_amount,
    faprwv.cb AS cb
FROM fct_agg_pm_rebate_wkly_mv AS faprwv
LEFT JOIN dim_location AS dl
    ON dl.branch_num = TRIM(faprwv.BRANCH_CODE)
LEFT JOIN dim_vendor AS dv
    ON substring(dv.supplier_cd, 3) = substring(faprwv.SUPP_CODE_BUY_FROM, 3)
    AND dv.sa_cd = TRIM(faprwv.SUPP_CODE_BUY_FROM)
    AND dv.assigned_wh = TRIM(faprwv.BRANCH_CODE)
LEFT JOIN dim_date AS dd
    ON dd.date_sk = faprwv.FISC_WK_END_DT