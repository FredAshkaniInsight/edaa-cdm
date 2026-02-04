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
WITH fct_agg_pcond_fin_mthly AS (
    SELECT ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS row_num, * FROM {{ source('lh_cdm_stg', 'FCT_AGG_PCOND_FIN_MTHLY') }}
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
    fapfm.row_num AS row_num,
    COALESCE(dl.location_sk, -1) AS location_sk,
    COALESCE(dv.vendor_sk, -1) AS vendor_sk,
    COALESCE(dd.date_sk, -1) AS date_sk,
    fapfm.BRANCH_NO AS branch_no,
    fapfm.SA_CODE AS sa_code,
    fapfm.VENDORACCOUNT_GROUP AS vendoraccount_group,
    fapfm.REBATE_CODE AS rebate_code,
    fapfm.CONDITION_ITEMNUM AS condition_itemnum,
    fapfm.PURCHASE_GROUP AS purchase_group,
    fapfm.COSTCENTER_CODE AS costcenter_code,
    fapfm.PROFITCENTER_CODE AS profitcenter_code,
    fapfm.GLACCOUNT_NUMBER AS glaccount_number,
    fapfm.SUPPLIER_TYPE AS supplier_type,
    fapfm.CATEGORY_MANAGER_CODE AS category_manager_code,
    fapfm.PDM_MANAGER_CODE AS pdm_manager_code,
    fapfm.SOURCE_SYSTEM_CODE AS source_system_code,
    fapfm.COMPANY_CODE AS company_code,
    fapfm.CURRENCY AS currency,
    fapfm.Amount AS amount,
    fapfm.Discount_Amount AS discount_amount,
    fapfm.Rate AS rate,
    fapfm.ALLOC_RATE AS alloc_rate,
    fapfm.Inv_Amount AS inv_amount,
    fapfm.Allocated_INV_AMT AS allocated_inv_amt
FROM fct_agg_pcond_fin_mthly AS fapfm
LEFT JOIN dim_location AS dl
    ON dl.branch_num = TRIM(fapfm.BRANCH_NO)
LEFT JOIN dim_vendor AS dv
    ON dv.sa_cd = TRIM(fapfm.SA_CODE)
    AND substring(dv.supplier_cd, 3) = substring(fapfm.SA_CODE, 3)
    AND dv.assigned_wh = TRIM(fapfm.BRANCH_NO)
LEFT JOIN dim_date AS dd
    ON dd.date_sk = fapfm.date_sk
