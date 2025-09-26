
WITH fct_daily_budget_alloc AS (
    SELECT *
    FROM {{ source('lh_cdm_margin', 'fct_daily_budget_alloc') }}
),

dim_location AS (
    SELECT *
    FROM {{ source('lh_cdm_cmn', 'dim_location') }}
)
SELECT
    b.location_sk,
    a.cal_dt AS date_sk,
    a.state,
    a.branch_code,
    a.fiscal_year,
    a.fiscal_period,
    a.fiscal_week,
    a.customer_grp_cd,
    a.transtype,
    a.plantype,
    a.valuetype,
    a.version,
    a.fiscal_wk_end_dt,
    a.dayofwk,
    a.weekly_bud_amt,
    a.percent_of_wkly_budget,
    a.daily_bud_amt,
    a.cccflag
FROM  fct_daily_budget_alloc a
LEFT JOIN dim_location b
    ON a.branch_code = b.branch_num
WHERE b.bus_pillar_cd ='ALM' and b.active_flag='Y'