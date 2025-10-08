{{
    config(
        materialized='table'
    )
}}
WITH fct_daily_budget_alloc AS (
    SELECT *
    FROM {{ source('lh_cdm_stg', 'ALM_DW_FCT_DAILY_BUDGET_ALLOC')}}
)

SELECT 
    state,
    branch_code,
    fiscal_year,
    fiscal_period,
    fiscal_week,
    customer_grp_cd,
    transtype,
    plantype,
    valuetype,
    version,
    fiscal_wk_end_dt,
    dayofwk,
    cal_dt,
    weekly_bud_amt,
    percent_of_wkly_budget,
    daily_bud_amt,
    cccflag,
    created_dt
FROM fct_daily_budget_alloc