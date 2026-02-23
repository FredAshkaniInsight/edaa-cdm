{{
    config(
        materialized = 'table'
    )
}}

WITH PE_COOP_REF AS (
    SELECT *
    FROM {{ source('lh_sc_raw_pe', 'pe_coop_ref') }}
)

SELECT
    JOURNAL_ID AS journal_id,
    VOUCHER AS voucher,
    CLAIM_NUMBER AS claim_number,
    CLAIM_STATUS AS claim_status,
    GST_AMOUNT AS gst_amount,
    GROSS_AMOUNT AS gross_amount,
    OFFSET_ACCOUNT AS offset_account,
    P_A_D_CODE AS p_a_d_code,
    PAD_DESCRIPTION AS pad_description,
    PAD_DATE_RECORD_CREATED AS pad_date_record_created,
    IN_STORE_START_DATE AS in_store_start_date,
    IN_STORE_END_DATE AS in_store_end_date,
    P_A_D_COOP_AMOUNT AS p_a_d_coop_amount,
    PROMOTION_NUMBER AS promotion_number,
    PROMO_PLAN_CODE AS promo_plan_code,
    PROMO_PLAN_DESC AS promo_plan_desc,
    PROMO_PLAN_HDR_MSG AS promo_plan_hdr_msg,
    VENDOR_NUMBER AS vendor_number,
    VENDOR_NAME AS vendor_name,
    NATIONAL_STATE AS national_state,
    ALLOWANCE_TYPE_CODE AS allowance_type_code,
    ALLOWANCE_TYPE_DESC AS allowance_type_desc,
    DEAL_TYPE_CODE AS deal_type_code,
    DEAL_TYPE_DESC AS deal_type_desc,
    CUSTOMER_GROUP AS customer_group,
    CUSTOMER_GROUP_DESCR AS customer_group_descr,
    DIVISION_NUMBER AS division_number,
    BRANCH_CODE AS branch_code,
    STATE AS state,
    ITEM_NO AS item_no,
    ITEM_DESCRIPTION AS item_description,
    BILLING_DESCRIPTION AS billing_description,
    CALENDAR_YEAR AS calendar_year,
    WEEK_NUMBER AS week_number,
    CATEGORY_MANAGER_NAME AS category_manager_name,
    CATEGORY_MANAGER_CODE AS category_manager_code
FROM PE_COOP_REF