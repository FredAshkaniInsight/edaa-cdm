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
WITH ref_vendor_claims AS (
    SELECT ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS row_num, * FROM {{ source('lh_cdm_stg', 'PE_REPORT_V70') }}
),

dim_location AS (
    SELECT * FROM {{ ref('dim_location') }}
    WHERE active_flag = 'Y'
),

dim_vendor AS (
    SELECT ROW_NUMBER() OVER (PARTITION BY SUBSTRING(supplier_cd, 3) ORDER BY updated_dt DESC) AS row_num, * FROM {{ ref('dim_vendor') }}
    WHERE active_flag = 'Y'
),

dim_item AS (
    SELECT * FROM {{ ref('dim_item') }}
    WHERE active_flag = 'Y'
),

dim_date AS (
    SELECT * FROM {{ ref('dim_date') }}
)

SELECT
    rvc.row_num AS row_num,
    COALESCE(dl.location_sk, -1) AS location_sk,
    COALESCE(dv.vendor_sk, -1) AS vendor_sk,
    COALESCE(di.item_sk, -1) AS item_sk,
    COALESCE(dd.date_sk, -1) AS date_sk,
    rvc.FISC_WK_END_DT_SK AS fisc_wk_end_dt_sk,
    rvc.PROMO_START_DT_SK AS promo_start_dt_sk,
    rvc.PROMO_END_DT_SK AS promo_end_dt_sk,
    rvc.SRC_FILE_NM AS src_file_nm,
    rvc.BUS_PILLAR_CD AS bus_pillar_cd,
    rvc.BRANCH_CODE AS branch_code,
    rvc.FISC_YEAR AS fisc_year,
    rvc.FISC_PERIOD AS fisc_period,
    rvc.FISC_WEEK AS fisc_week,
    rvc.VENDOR_NO AS vendor_no,
    rvc.VENDOR_NM AS vendor_nm,
    rvc.ITEM_NO AS item_no,
    rvc.ITEM_DESC AS item_desc,
    rvc.ITEM_PACK AS item_pack,
    rvc.ITEM_SIZE AS item_size,
    rvc.QTY_RECEIVED AS qty_received,
    rvc.DEAL_AMOUNT AS deal_amount,
    rvc.EXT_DEAL_AMOUNT AS ext_deal_amount,
    rvc.PAD_PROMOTION_CD AS pad_promotion_cd,
    rvc.DSI_DEAL_SHEET_INCOME AS dsi_deal_sheet_income,
    rvc.VENDOR_RETURN AS vendor_return,
    rvc.GCAC AS gcac,
    rvc.MANUAL_DEAL_REASON_CD AS manual_deal_reason_cd,
    rvc.BILLING_DESC_1 AS billing_desc_1,
    rvc.BILLING_DESC_2 AS billing_desc_2,
    rvc.DEAL_TYPE_CD AS deal_type_cd,
    rvc.ALLOWANCE_TYPE_CD AS allowance_type_cd,
    rvc.CLAIM_NO AS claim_no,
    rvc.RPG_PROGRAM_NAME AS rpg_program_name,
    rvc.ACCOUNT_NO_SALES AS account_no_sales,
    rvc.SUB_ACCOUNT_NO AS sub_account_no,
    rvc.MINOR_SUB_ACC_SALES AS minor_sub_acc_sales,
    rvc.PROMO_PLAN_CD AS promo_plan_cd,
    rvc.PROMOTION_NO AS promotion_no,
    rvc.CUSTOMER_GROUP_CD AS customer_group_cd,
    rvc.GST_AMT AS gst_amt,
    rvc.CASE_ADMN_FEE_PERC AS case_admn_fee_perc,
    rvc.ADMN_FEE_AMOUNT AS admn_fee_amount,
    rvc.ADMN_FEE_GST AS admn_fee_gst,
    rvc.STATE_CD AS state_cd,
    rvc.PAD_DESC AS pad_desc,
    rvc.CLAIM_DATE AS claim_date,
    rvc.PROMO_TYPE_CODE AS promo_type_code,
    rvc.PROMO_TYPE_CODE_DESC AS promo_type_code_desc,
    rvc.MEDIA_PLACEMENT_CODE AS media_placement_code,
    rvc.MEDIA_PLACEMENT_DESC AS media_placement_desc,
    rvc.rec_counter AS rec_counter,
    rvc.P_YEAR AS p_year,
    rvc.P_MONTH AS p_month,
    rvc.CREATED_DT AS created_dt,
    rvc.CREATED_BY AS created_by,
    rvc.UPDATED_DT AS updated_dt,
    rvc.UPDATED_BY AS updated_by
FROM ref_vendor_claims AS rvc
LEFT JOIN dim_location AS dl
    ON dl.branch_num = TRIM(rvc.BRANCH_CODE)
LEFT JOIN dim_item AS di
    ON di.product_cd = TRIM(rvc.ITEM_NO)
    AND di.brch_num = TRIM(rvc.BRANCH_CODE)
    AND di.source_system_cd IN (1, 20)
LEFT JOIN dim_vendor AS dv
    ON SUBSTRING(dv.supplier_cd, 3) = SUBSTRING(rvc.VENDOR_NO, 3)
    AND dv.sa_cd = rvc.VENDOR_NO
    AND dv.assigned_wh = TRIM(rvc.BRANCH_CODE)
    AND dv.row_num = 1 --any vendor will suffice for this model
LEFT JOIN dim_date AS dd
    ON dd.date_sk = rvc.FISC_WK_END_DT_SK