{{
    config(
        materialized='table'
    )
}}

/* The source contains duplicate records that are valid. Adding a row number to each record to allow for differentiation. */
WITH ref_retail_path_marketing_activity AS (
    SELECT ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS row_num, * FROM {{ source('lh_cdm_stg', 'MAN_RETAIL_PATH_MARKETING_ACTIVITY') }}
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
    rrpma.row_num AS row_num,
    COALESCE(dl.location_sk, -1) AS location_sk,
    COALESCE(dv.vendor_sk, -1) AS vendor_sk,
    COALESCE(dd.date_sk, -1) AS date_sk,
    rrpma.SUPPLIER_CODE_PAY_TO AS supplier_code_pay_to,
    rrpma.SUPPLIER_NAME_PAY_TO AS supplier_name_pay_to,
    rrpma.BUS_PILLAR_CD AS bus_pillar_cd,
    rrpma.BRANCH_NUM AS branch_num,
    rrpma.FISCAL_YEAR AS fiscal_year,
    rrpma.FISCAL_HALF AS fiscal_half,
    rrpma.FISCAL_QTR AS fiscal_qtr,
    rrpma.FISCAL_PERIOD AS fiscal_period,
    rrpma.FISC_MONTH_END_DT_NUM AS fisc_month_end_dt_num,
    rrpma.MEDIA_PLACEMENT_CD AS media_placement_cd,
    rrpma.SEGMENT_NAME AS segment_name,
    rrpma.LIST_DESC AS list_desc,
    rrpma.ITEM_COUNT AS item_count,
    rrpma.SUM_MEDIA_COST_AMT AS sum_media_cost_amt,
    rrpma.CREATED_DT AS created_dt,
    rrpma.CREATED_BY AS created_by,
    rrpma.UPDATED_DT AS updated_dt,
    rrpma.UPDATED_BY AS updated_by
FROM ref_retail_path_marketing_activity AS rrpma 
LEFT JOIN dim_location AS dl
    ON dl.branch_num = TRIM(rrpma.BRANCH_NUM)
LEFT JOIN dim_vendor AS dv
    ON SUBSTRING(dv.supplier_cd, 3) = SUBSTRING(rrpma.SUPPLIER_CODE_PAY_TO, 3)
    AND dv.sa_cd = rrpma.SUPPLIER_CODE_PAY_TO
    AND dv.assigned_wh = TRIM(rrpma.BRANCH_NUM)
LEFT JOIN dim_date AS dd
    ON dd.date_sk = rrpma.FISC_MONTH_END_DT_NUM