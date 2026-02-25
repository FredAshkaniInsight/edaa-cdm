{{ 
    config(
<<<<<<< HEAD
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
=======
        materialized='incremental',
        partition_by='created_dt',
        incremental_strategy='insert_overwrite'
>>>>>>> upstream/main
    )
}}

WITH fct_vendor_claims_history_ext AS (
    SELECT * FROM {{ source('lh_cdm_stg', 'PE_REPORT_V71') }}
    WHERE CREATED_DT >= COALESCE((SELECT DATE_SUB(MAX(created_dt), {{ var('fiscal_month_days') }}) FROM {{ this }}), '1900-01-01')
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
),

final as (
    SELECT
        COALESCE(dl.location_sk, -1) AS location_sk,
        COALESCE(dv.vendor_sk, -1) AS vendor_sk,
        COALESCE(di.item_sk, -1) AS item_sk,
        COALESCE(dd.date_sk, -1) AS date_sk,
        rvce.DIVISION_CD AS division_cd,
        rvce.LOCATION AS location,
        rvce.FISC_YEAR AS fisc_year,
        rvce.FISC_PERIOD AS fisc_period,
        rvce.FISC_WEEK AS fisc_week,
        rvce.FISC_WK_END_DT AS fisc_wk_end_dt,
        rvce.VENDOR_NO AS vendor_no,
        rvce.VENDOR_NM AS vendor_nm,
        rvce.ITEM_NO AS item_no,
        rvce.ITEM_DESC AS item_desc,
        rvce.ITEM_PACK AS item_pack,
        rvce.ITEM_SIZE AS item_size,
        rvce.QTY_RECEIVED AS qty_received,
        rvce.DEAL_AMOUNT AS deal_amount,
        rvce.EXT_DEAL_AMOUNT AS ext_deal_amount,
        rvce.PAD_PROMOTION_CD AS pad_promotion_cd,
        rvce.DSI_DEAL_SHEET_INCOME AS dsi_deal_sheet_income,
        rvce.VENDOR_RETURN AS vendor_return,
        rvce.GCAC AS gcac,
        rvce.MANUAL_DEAL_REASON_CD AS manual_deal_reason_cd,
        rvce.BILLING_DESC_1 AS billing_desc_1,
        rvce.BILLING_DESC_2 AS billing_desc_2,
        rvce.DEAL_TYPE_CD AS deal_type_cd,
        rvce.ALLOWANCE_TYPE_CD AS allowance_type_cd,
        rvce.CLAIM_NO AS claim_no,
        rvce.RPG_PROGRAM_NAME AS rpg_program_name,
        rvce.ACCOUNT_NO_SALES AS account_no_sales,
        rvce.SUB_ACCOUNT_NO AS sub_account_no,
        rvce.MINOR_SUB_ACC_SALES AS minor_sub_acc_sales,
        rvce.PROMO_PLAN_CD AS promo_plan_cd,
        rvce.PROMOTION_NO AS promotion_no,
        rvce.PROMO_START_DT AS promo_start_dt,
        rvce.PROMO_END_DT AS promo_end_dt,
        rvce.CUSTOMER_GROUP_CD AS customer_group_cd,
        rvce.GST_AMT AS gst_amt,
        rvce.CASE_ADMN_FEE_PERC AS case_admn_fee_perc,
        rvce.ADMN_FEE_AMOUNT AS admn_fee_amount,
        rvce.ADMN_FEE_GST AS admn_fee_gst,
        rvce.STATE_CD AS state_cd,
        rvce.PAD_DESC AS pad_desc,
        rvce.CLAIM_DATE AS claim_date,
        rvce.PROMO_TYPE_CODE AS promo_type_code,
        rvce.PROMO_TYPE_CODE_DESC AS promo_type_code_desc,
        rvce.MEDIA_PLACEMENT_CODE AS media_placement_code,
        rvce.MEDIA_PLACEMENT_DESC AS media_placement_desc,
        rvce.CATMAN_CODE AS catman_code,
        rvce.DSI_TYPE_CODE AS dsi_type_code,
        rvce.DSI_DESCRIPTION AS dsi_description,
        rvce.BUYER_NUMBER AS buyer_number,
        rvce.PROMO_PLAN_HDR_MSG AS promo_plan_hdr_msg,
        rvce.PSOFT_USER AS psoft_user,
        rvce.TRANS_USER AS trans_user,
        rvce.PSOFT_HISTORY_CODE AS psoft_history_code,
        rvce.VENDOR_REFERENCE AS vendor_reference,
        rvce.CUSTOMER_NUMBER AS customer_number,
        rvce.CUSTOMER_NAME AS customer_name,
        rvce.CUSTOMER_INVOICE_NUMBER AS customer_invoice_number,
        rvce.BROKEN_CASE_CODE AS broken_case_code,
        rvce.NORMAL_PRICE AS normal_price,
        rvce.AMNT_PER_CASE AS amnt_per_case,
        rvce.SELLING_PRICE AS selling_price,
        rvce.KKB_GST_AMOUNT AS kkb_gst_amount,
        rvce.SPECIAL_INSTRUCTIONS AS special_instructions,
        rvce.ALLOWANCE_TYPE_DESCRIPTION AS allowance_type_description,
        rvce.VENDOR_INVOICE AS vendor_invoice,
        rvce.SUPPLIER_LODGE_NBR1 AS supplier_lodge_nbr1,
        rvce.STATISTICAL_CODE1 AS statistical_code1,
        rvce.RECEIVE_VFD AS receive_vfd,
        rvce.CURRENT_VFD AS current_vfd,
        rvce.VARIANCE AS variance,
        rvce.VARIANCE_AMOUNT AS variance_amount,
        rvce.ADVALOREM_RATE AS advalorem_rate,
        rvce.RECON_REASON_CODE AS recon_reason_code,
        rvce.RECON_REASON_DESC AS recon_reason_desc,
        rvce.RECON_RSNCD_COMMENT AS recon_rsncd_comment,
        rvce.RECON_VARI_INDICATOR AS recon_vari_indicator,
        rvce.RECEIPT_DATE AS receipt_date,
        rvce.DEAL_TYPE_DESC AS deal_type_desc,
        rvce.PO_NUM AS po_num,
        rvce.PROMO_PLAN_DESC AS promo_plan_desc,
        rvce.EXT_CATCH_WEIGHT AS ext_catch_weight,
        rvce.VND_RTN_CR_NOTE AS vnd_rtn_cr_note,
        rvce.HANDLING_CHARGE_FLAG AS handling_charge_flag,
        rvce.INVOICE_DATE AS invoice_date,
        rvce.EXTENDED_DESC AS extended_desc,
        rvce.SRC_FILE_NM AS src_file_nm,
        rvce.P_YEAR AS p_year,
        rvce.FROM_DATE AS from_date,
        rvce.TO_DATE AS to_date,
        rvce.P_MONTH AS p_month,
        rvce.CREATED_DT AS created_dt,
        rvce.CREATED_BY AS created_by
    FROM fct_vendor_claims_history_ext AS rvce
    LEFT JOIN dim_location AS dl
        ON dl.branch_num = TRIM(rvce.LOCATION)
    LEFT JOIN dim_item AS di
        ON di.product_cd = TRIM(rvce.ITEM_NO)
        AND di.brch_num = TRIM(rvce.LOCATION)
        AND di.source_system_cd IN (1, 20)
    LEFT JOIN dim_vendor AS dv
        ON SUBSTRING(dv.supplier_cd, 3) = SUBSTRING(rvce.VENDOR_NO, 3)
        AND dv.sa_cd = rvce.VENDOR_NO
        AND dv.assigned_wh = TRIM(rvce.LOCATION)
        AND dv.row_num = 1 --any vendor will suffice for this model
    LEFT JOIN dim_date AS dd
        ON LAST_DAY(TO_DATE(CONCAT(rvce.FISC_YEAR, '-', rvce.FISC_PERIOD))) = dd.greg_date
)

SELECT * FROM final