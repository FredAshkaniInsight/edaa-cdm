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
            ) }}',

           '{{ handle_unknown_dimension(
             "`lh_cdm_cmn`.`dim_item`",
             id_column="item_sk",
             id_value=-1,
             columns_list=["product_cd", "created_dt", "updated_dt"],
             values_list=["\'unknown\'", "current_timestamp()", "current_timestamp()"]    
            )  }}'

        ]
    )
}}

/* The source contains duplicate records that are valid. Adding a row number to each record to allow for differentiation. */
WITH ref_volumetric_rebates AS (
    SELECT ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS row_num, * FROM {{ source('lh_cdm_stg', 'PE_REPORT_G34') }}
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
    SELECT ROW_NUMBER() OVER (PARTITION BY SUBSTRING(supplier_cd, 3) ORDER BY updated_dt DESC) AS row_num, * FROM {{ ref('dim_vendor') }}
    WHERE active_flag = 'Y'
),

dim_date AS (
    SELECT * FROM {{ ref('dim_date') }}
)

SELECT
    rvr.row_num AS row_num,
    COALESCE(dl.location_sk, -1) AS location_sk,
    COALESCE(di.item_sk, -1) AS item_sk,
    COALESCE(dv.vendor_sk, -1) AS vendor_sk,
    COALESCE(dd.date_sk, -1) AS date_sk,
    rvr.SRC_FILE_NM AS src_file_nm,
    rvr.DIVISION_CD AS division_cd,
    rvr.DEPARTMENT_NO AS department_no,
    rvr.LOCATION_NAME AS location_name,
    rvr.FISC_YEAR AS fisc_year,
    rvr.FISC_PERIOD AS fisc_period,
    rvr.BRANCH_CD AS branch_cd,
    rvr.BRANCH_NM AS branch_nm,
    rvr.STATE_CD AS state_cd,
    rvr.ITEM_EXCLUSION AS item_exclusion,
    rvr.VENDOR_NO AS vendor_no,
    rvr.VENDOR_NM AS vendor_nm,
    rvr.ITEM_NO AS item_no,
    rvr.ITEM_DESC AS item_desc,
    rvr.REBATE_NO AS rebate_no,
    rvr.REBATE_CD AS rebate_cd,
    rvr.REBATE_DESC AS rebate_desc,
    rvr.REBATE_RATE AS rebate_rate,
    rvr.DOLLAR_OR_PERCENT AS dollar_or_percent,
    rvr.EXT_CATCH_WEIGHT AS ext_catch_weight,
    rvr.CASES AS cases,
    rvr.PURCHASE_VALUE AS purchase_value,
    rvr.REBATE_AMOUNT AS rebate_amount,
    rvr.GST AS gst,
    rvr.EXTENDED_TOTAL AS extended_total,
    rvr.CLAIM_NO AS claim_no,
    rvr.GENERIC_FLG AS generic_flg,
    rvr.METCASH_ITEM_TYPE AS metcash_item_type,
    rvr.ITEM_TYPE_DESC AS item_type_desc,
    rvr.CLASS_CD AS class_cd,
    rvr.ITEM_CLASS_DESC AS item_class_desc,
    rvr.rec_counter AS rec_counter,
    rvr.P_YEAR AS p_year,
    rvr.P_MONTH AS p_month,
    rvr.CREATED_DT AS created_dt,
    rvr.CREATED_BY AS created_by,
    rvr.UPDATED_DT AS updated_dt,
    rvr.UPDATED_BY AS updated_by
FROM ref_volumetric_rebates AS rvr
LEFT JOIN dim_location AS dl
    ON dl.branch_num = TRIM(rvr.BRANCH_CD)
LEFT JOIN dim_item AS di
    ON di.product_cd = TRIM(rvr.ITEM_NO)
    AND di.brch_num = TRIM(rvr.BRANCH_CD)
    AND di.source_system_cd IN (1, 20)
LEFT JOIN dim_vendor AS dv
    ON SUBSTRING(dv.supplier_cd, 3) = SUBSTRING(rvr.VENDOR_NO, 3)
    AND dv.sa_cd = rvr.VENDOR_NO
    AND dv.assigned_wh = TRIM(rvr.BRANCH_CD)
    AND dv.row_num = 1 --any vendor will suffice for this model
LEFT JOIN dim_date AS dd
    ON LAST_DAY(TO_DATE(CONCAT(rvr.FISC_YEAR, '-', rvr.FISC_PERIOD))) = dd.greg_date