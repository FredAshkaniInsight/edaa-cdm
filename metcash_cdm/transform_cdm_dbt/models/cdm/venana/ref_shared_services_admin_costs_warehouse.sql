{{
    config(
        materialized='table'
    )
}}

/* The source contains duplicate records that are valid. Adding a row number to each record to allow for differentiation. */
WITH ref_shared_services_admin_costs_warehouse AS (
    SELECT ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS row_num, * FROM {{ source('lh_cdm_stg', 'MAN_SHARED_SERVICES_ADMIN_COSTS_WAREHOUSE') }}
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
    rssacw.row_num AS row_num,
    COALESCE(dl.location_sk, -1) AS location_sk,
    COALESCE(dv.vendor_sk, -1) AS vendor_sk,
    COALESCE(dd.date_sk, -1) AS date_sk,
    rssacw.SUPPLIER_CODE_PAY_TO AS supplier_code_pay_to,
    rssacw.SUPPLIER_NAME_PAY_TO AS supplier_name_pay_to,
    rssacw.BUS_PILLAR_CD AS bus_pillar_cd,
    rssacw.BRANCH_NUM AS branch_num,
    rssacw.FISCAL_YEAR AS fiscal_year,
    rssacw.FISCAL_PERIOD AS fiscal_period,
    rssacw.FISC_MONTH_END_DT_NUM AS fisc_month_end_dt_num,
    rssacw.NET_SALES_INCL_FEES_AMT AS net_sales_incl_fees_amt,
    rssacw.OVERHEAD_COSTS_PCT AS overhead_costs_pct,
    rssacw.OVERHEAD_COSTS_AMT AS overhead_costs_amt,
    rssacw.CREATED_DT AS created_dt,
    rssacw.CREATED_BY AS created_by,
    rssacw.UPDATED_DT AS updated_dt,
    rssacw.UPDATED_BY AS updated_by
FROM ref_shared_services_admin_costs_warehouse AS rssacw
LEFT JOIN dim_location AS dl
    ON dl.branch_num = TRIM(rssacw.BRANCH_NUM)
LEFT JOIN dim_vendor AS dv
    ON SUBSTRING(dv.supplier_cd, 3) = SUBSTRING(rssacw.SUPPLIER_CODE_PAY_TO, 3)
    AND dv.sa_cd = rssacw.SUPPLIER_CODE_PAY_TO
    AND dv.assigned_wh = TRIM(rssacw.BRANCH_NUM)
LEFT JOIN dim_date AS dd
    ON dd.date_sk = rssacw.FISC_MONTH_END_DT_NUM