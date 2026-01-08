{{
    config(
        materialized='table'
    )
}}

/* The source contains duplicate records that are valid. Adding a row number to each record to allow for differentiation. */
WITH ref_shared_services_cross_dock_costs AS (
    SELECT ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS row_num, * FROM {{ source('lh_cdm_stg', 'MAN_SHARED_SERVICES_CROSS_DOCK_COSTS') }}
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
    rsscdc.row_num AS row_num,
    COALESCE(dl.location_sk, -1) AS location_sk,
    COALESCE(dv.vendor_sk, -1) AS vendor_sk,
    COALESCE(dd.date_sk, -1) AS date_sk,
    rsscdc.SUPPLIER_CODE_PAY_TO AS supplier_code_pay_to,
    rsscdc.SUPPLIER_NAME_PAY_TO AS supplier_name_pay_to,
    rsscdc.BUS_PILLAR_CD AS bus_pillar_cd,
    rsscdc.BRANCH_NUM AS branch_num,
    rsscdc.FISCAL_YEAR AS fiscal_year,
    rsscdc.FISCAL_PERIOD AS fiscal_period,
    rsscdc.FISC_MONTH_END_DT_NUM AS fisc_month_end_dt_num,
    rsscdc.CHARGE_THROUGH_SALES_AMT AS charge_through_sales_amt,
    rsscdc.CASES_AMT AS cases_amt,
    rsscdc.AVG_SALES_PER_CASE_AMT AS avg_sales_per_case_amt,
    rsscdc.CROSS_DOCK_COST_AMT AS cross_dock_cost_amt,
    rsscdc.CREATED_DT AS created_dt,
    rsscdc.CREATED_BY AS created_by,
    rsscdc.UPDATED_DT AS updated_dt,
    rsscdc.UPDATED_BY AS updated_by
FROM ref_shared_services_cross_dock_costs AS rsscdc
LEFT JOIN dim_location AS dl
    ON dl.branch_num = TRIM(rsscdc.BRANCH_NUM)
LEFT JOIN dim_vendor AS dv
    ON SUBSTRING(dv.supplier_cd, 3) = SUBSTRING(rsscdc.SUPPLIER_CODE_PAY_TO, 3)
    AND dv.sa_cd = rsscdc.SUPPLIER_CODE_PAY_TO
    AND dv.assigned_wh = TRIM(rsscdc.BRANCH_NUM)
LEFT JOIN dim_date AS dd
    ON dd.date_sk = rsscdc.FISC_MONTH_END_DT_NUM