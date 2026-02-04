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
WITH ref_deferred_codb AS (
    SELECT ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS row_num, * FROM {{ source('lh_cdm_stg', 'MAN_DEFERRED_CODB') }}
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
    rdc.row_num AS row_num,
    COALESCE(dl.location_sk, -1) AS location_sk,
    COALESCE(dv.vendor_sk, -1) AS vendor_sk,
    COALESCE(dd.date_sk, -1) AS date_sk,
    rdc.SUPPLIER_CODE_PAY_TO AS supplier_code_pay_to,
    rdc.SUPPLIER_NAME_PAY_TO AS supplier_name_pay_to,
    rdc.BUS_PILLAR_CD AS bus_pillar_cd,
    rdc.BRANCH_NUM AS branch_num,
    rdc.EVENT_CD AS event_cd,
    rdc.EVENT_DESC AS event_desc,
    rdc.FISCAL_YEAR AS fiscal_year,
    rdc.FISCAL_PERIOD AS fiscal_period,
    rdc.FISC_MONTH_END_DT_NUM AS fisc_month_end_dt_num,
    rdc.CODB_TYPE AS codb_type,
    rdc.CODB_AMT AS codb_amt,
    rdc.PACKAGE_CNT AS package_cnt,
    rdc.PACKAGE_TIER AS package_tier,
    rdc.CREATED_DT AS created_dt,
    rdc.CREATED_BY AS created_by,
    rdc.UPDATED_DT AS updated_dt,
    rdc.UPDATED_BY AS updated_by
FROM ref_deferred_codb AS rdc
LEFT JOIN dim_location AS dl
    ON dl.branch_num = TRIM(rdc.BRANCH_NUM)
LEFT JOIN dim_vendor AS dv
    ON SUBSTRING(dv.supplier_cd, 3) = SUBSTRING(rdc.SUPPLIER_CODE_PAY_TO, 3)
    AND dv.assigned_wh = TRIM(rdc.BRANCH_NUM)
LEFT JOIN dim_date AS dd
    ON dd.date_sk = rdc.FISC_MONTH_END_DT_NUM