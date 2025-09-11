{{
    config(
        materialized='table'
    )
}}
WITH fct_agg_budget_food AS (
    SELECT *
    FROM {{ source('lh_cdm_stg', 'FCT_AGG_BUDGET_FOOD')}}
)

SELECT 
    category_manager_code,
    msc_category_cd,
    branch_sk,
    branch_code,
    branch_bus_pillar_code,
    source_system_cd,
    internal_sales_ind,
    fresh_flag,
    tobacco_flag,
    budget_plan_typ,
    privatelabel_type,
    pdm_cd,
    fisc_wk_end_dt,
    budget_amt,
    cb
FROM fct_agg_budget_food