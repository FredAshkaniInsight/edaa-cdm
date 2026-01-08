{{
    config(
        materialized='table'
    )
}}

/* The source contains duplicate records that are valid. Adding a row number to each record to allow for differentiation. */
WITH ref_private_label_rebates AS (
    SELECT ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS row_num, * FROM {{ source('lh_cdm_stg', 'PE_REPORT_G63') }}
),

dim_location AS (
    SELECT * FROM {{ ref('dim_location') }}
    WHERE active_flag = 'Y'
),

dim_item AS (
    SELECT * FROM {{ ref('dim_item') }}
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
    rplr.row_num AS row_num,
    COALESCE(dl.location_sk, -1) AS location_sk,
    COALESCE(di.item_sk, -1) AS item_sk,
    COALESCE(dv.vendor_sk, -1) AS vendor_sk,
    COALESCE(dd.date_sk, -1) AS date_sk,
    rplr.SRC_FILE_NM AS src_file_nm,
    rplr.DIVISION_CD AS division_cd,
    rplr.DEPARTMENT_NO AS department_no,
    rplr.LOCATION_NAME AS location_name,
    rplr.FISC_YEAR AS fisc_year,
    rplr.FISC_PERIOD AS fisc_period,
    rplr.BRANCH_CD AS branch_cd,
    rplr.BRANCH_NM AS branch_nm,
    rplr.STATE_CD AS state_cd,
    rplr.ITEM_EXCLUSION AS item_exclusion,
    rplr.VENDOR_NO AS vendor_no,
    rplr.VENDOR_NM AS vendor_nm,
    rplr.ITEM_NO AS item_no,
    rplr.ITEM_DESC AS item_desc,
    rplr.VTTG_TYPE_CD AS vttg_type_cd,
    rplr.VTTG_CD AS vttg_cd,
    rplr.VTTG_TYPE_DESC AS vttg_type_desc,
    rplr.REBATE_RATE AS rebate_rate,
    rplr.DOLLAR_OR_PERCENT AS dollar_or_percent,
    rplr.EXT_CATCH_WEIGHT AS ext_catch_weight,
    rplr.CASES AS cases,
    rplr.PURCHASE_VALUE AS purchase_value,
    rplr.REBATE_AMOUNT AS rebate_amount,
    rplr.GST AS gst,
    rplr.EXTENDED_TOTAL AS extended_total,
    rplr.CLAIM_NO AS claim_no,
    rplr.GENERIC_FLG AS generic_flg,
    rplr.METCASH_ITEM_TYPE AS metcash_item_type,
    rplr.ITEM_TYPE_DESC AS item_type_desc,
    rplr.CLASS_CD AS class_cd,
    rplr.ITEM_CLASS_DESC AS item_class_desc,
    rplr.REC_COUNTER AS rec_counter,
    rplr.P_YEAR AS p_year,
    rplr.P_MONTH AS p_month,
    rplr.CREATED_DT AS created_dt,
    rplr.CREATED_BY AS created_by,
    rplr.UPDATED_DT AS updated_dt,
    rplr.UPDATED_BY AS updated_by
FROM ref_private_label_rebates AS rplr
LEFT JOIN dim_location AS dl
    ON dl.branch_num = TRIM(rplr.BRANCH_CD)
LEFT JOIN dim_item AS di
    ON di.product_cd = TRIM(rplr.ITEM_NO)
    AND di.brch_num = TRIM(rplr.BRANCH_CD)
    AND di.source_system_cd IN (1, 20)
LEFT JOIN dim_vendor AS dv
    ON SUBSTRING(dv.supplier_cd, 3) = SUBSTRING(rplr.VENDOR_NO, 3)
    AND dv.sa_cd = rplr.VENDOR_NO
    AND dv.assigned_wh = TRIM(rplr.BRANCH_CD)
LEFT JOIN dim_date AS dd
    ON LAST_DAY(TO_DATE(CONCAT(rplr.FISC_YEAR, '-', rplr.FISC_PERIOD))) = dd.greg_date