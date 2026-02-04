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
WITH ref_creditor_days AS (
    SELECT ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS row_num, * FROM {{ source('lh_cdm_stg', 'MAN_CREDITOR_DAYS') }}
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
    rcd.row_num AS row_num,
    COALESCE(dl.location_sk, -1) AS location_sk,
    COALESCE(dv.vendor_sk, -1) AS vendor_sk,
    COALESCE(dd.date_sk, -1) AS date_sk,
    rcd.SUPPLIER_CODE_PAY_TO AS supplier_code_pay_to,
    rcd.SUPPLIER_NAME_PAY_TO AS supplier_name_pay_to,
    rcd.FISCAL_YEAR AS fiscal_year,
    rcd.FISCAL_PERIOD AS fiscal_period,
    rcd.FISC_MONTH_END_DT_NUM AS fisc_month_end_dt_num,
    rcd.BUS_PILLAR_CD AS bus_pillar_cd,
    rcd.BRANCH_NUM AS branch_num,
    rcd.VALUE_AMT AS value_amt,
    rcd.VOLUME AS volume,
    rcd.AVG_NET_VALUE_AMT AS avg_net_value_amt,
    rcd.AVG_DAYS_PAID AS avg_days_paid,
    rcd.CREATED_DT AS created_dt,
    rcd.CREATED_BY AS created_by,
    rcd.UPDATED_DT AS updated_dt,
    rcd.UPDATED_BY AS updated_by
FROM ref_creditor_days AS rcd
LEFT JOIN dim_location AS dl
    ON dl.branch_num = TRIM(rcd.BRANCH_NUM)
LEFT JOIN dim_vendor AS dv
    ON SUBSTRING(dv.supplier_cd, 3) = SUBSTRING(rcd.SUPPLIER_CODE_PAY_TO, 3)
    AND dv.sa_cd = rcd.SUPPLIER_CODE_PAY_TO
    AND dv.assigned_wh = TRIM(rcd.BRANCH_NUM)
LEFT JOIN dim_date AS dd
    ON dd.date_sk = rcd.FISC_MONTH_END_DT_NUM