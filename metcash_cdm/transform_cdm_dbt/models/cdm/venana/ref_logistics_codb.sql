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
WITH ref_logistics_codb AS (
    SELECT ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS row_num, * FROM {{ source('lh_cdm_stg', 'MAN_LOGISTICS_CODB') }}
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
    rlc.row_num AS row_num,
    COALESCE(dl.location_sk, -1) AS location_sk,
    COALESCE(dv.vendor_sk, -1) AS vendor_sk,
    COALESCE(dd.date_sk, -1) AS date_sk,
    rlc.SUPPLIER_CODE_PAY_TO AS supplier_code_pay_to,
    rlc.SUPPLIER_NAME_PAY_TO AS supplier_name_pay_to,
    rlc.FISCAL_YEAR AS fiscal_year,
    rlc.FISCAL_PERIOD AS fiscal_period,
    rlc.FISC_MONTH_END_DT_NUM AS fisc_month_end_dt_num,
    rlc.BUS_PILLAR_CD AS bus_pillar_cd,
    rlc.BRANCH_NUM AS branch_num,
    rlc.SUM_OF_NET_CASES_SOLD_AMT AS sum_of_net_cases_sold_amt,
    rlc.SUM_OF_NET_SALES_INCL_FEES_AMT AS sum_of_net_sales_incl_fees_amt,
    rlc.SUM_OF_INBOUND_COST_AMT AS sum_of_inbound_cost_amt,
    rlc.SUM_OF_OUTBOUND_COST_AMT AS sum_of_outbound_cost_amt,
    rlc.SUM_OF_FIXED_COST_AMT AS sum_of_fixed_cost_amt,
    rlc.SUM_OF_LINEHAUL_COST_AMT AS sum_of_linehaul_cost_amt,
    rlc.SUM_OF_CODB_AMT AS sum_of_codb_amt,
    rlc.CREATED_DT AS created_dt,
    rlc.CREATED_BY AS created_by,
    rlc.UPDATED_DT AS updated_dt,
    rlc.UPDATED_BY AS updated_by
FROM ref_logistics_codb AS rlc
LEFT JOIN dim_location AS dl
    ON dl.branch_num = TRIM(rlc.BRANCH_NUM)
LEFT JOIN dim_vendor AS dv
    ON SUBSTRING(dv.supplier_cd, 3) = SUBSTRING(rlc.SUPPLIER_CODE_PAY_TO, 3)
    AND dv.sa_cd = rlc.SUPPLIER_CODE_PAY_TO
    AND dv.assigned_wh = TRIM(rlc.BRANCH_NUM)
LEFT JOIN dim_date AS dd
    ON dd.date_sk = rlc.FISC_MONTH_END_DT_NUM