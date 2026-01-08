{{
    config(
        materialized='table'
    )
}}

/* The source contains duplicate records that are valid. Adding a row number to each record to allow for differentiation. */
WITH ref_shared_services_admin_costs_charge_through AS (
    SELECT ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS row_num, * FROM {{ source('lh_cdm_stg', 'MAN_SHARED_SERVICES_ADMIN_COSTS_CHARGE_THROUGH') }}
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
    rssacct.row_num AS row_num,
    COALESCE(dl.location_sk, -1) AS location_sk,
    COALESCE(dv.vendor_sk, -1) AS vendor_sk,
    COALESCE(dd.date_sk, -1) AS date_sk,
    rssacct.SUPPLIER_CODE_PAY_TO AS supplier_code_pay_to,
    rssacct.SUPPLIER_NAME_PAY_TO AS supplier_name_pay_to,
    rssacct.BUS_PILLAR_CD AS bus_pillar_cd,
    rssacct.BRANCH_NUM AS branch_num,
    rssacct.FISCAL_YEAR AS fiscal_year,
    rssacct.FISCAL_PERIOD AS fiscal_period,
    rssacct.FISC_MONTH_END_DT_NUM AS fisc_month_end_dt_num,
    rssacct.NET_SALES_INCL_FEES_AMT AS net_sales_incl_fees_amt,
    rssacct.OVERHEAD_COSTS_PCT AS overhead_costs_pct,
    rssacct.OVERHEAD_COSTS_AMT AS overhead_costs_amt,
    rssacct.CREATED_DT AS created_dt,
    rssacct.CREATED_BY AS created_by,
    rssacct.UPDATED_DT AS updated_dt,
    rssacct.UPDATED_BY AS updated_by
FROM ref_shared_services_admin_costs_charge_through as rssacct
LEFT JOIN dim_location AS dl
    ON dl.branch_num = TRIM(rssacct.BRANCH_NUM)
LEFT JOIN dim_vendor AS dv
    ON SUBSTRING(dv.supplier_cd, 3) = SUBSTRING(rssacct.SUPPLIER_CODE_PAY_TO, 3)
    AND dv.sa_cd = rssacct.SUPPLIER_CODE_PAY_TO
    AND dv.assigned_wh = TRIM(rssacct.BRANCH_NUM)
LEFT JOIN dim_date AS dd
    ON dd.date_sk = rssacct.FISC_MONTH_END_DT_NUM