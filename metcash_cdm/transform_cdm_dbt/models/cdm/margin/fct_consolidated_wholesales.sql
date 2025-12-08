{{
    config(
        materialized='table'
    )
}}
WITH fct_consolidated_wholesales AS 
(
    SELECT *
    FROM {{ source('lh_cdm_stg', 'FCT_CONSOLIDATED_WHOLESALES') }}
)
SELECT
  DATE_SK                           AS date_sk,
  BRANCH_SK                         AS branch_sk,
  BRANCH_NUM                        AS branch_num,
  CUSTOMER_SK                       AS customer_sk,
  CUSTOMER_CD                       AS customer_cd,
  PRODUCT_SK                        AS product_sk,
  PRODUCT_CD                        AS product_cd,
  SUPPLIER_SK                       AS supplier_sk,
  SUPPLIER_CD                       AS supplier_cd,
  SA_CD                             AS sa_cd,
  BANNER_GROUP_CD                   AS banner_group_cd,
  DOC_NUM                           AS doc_num,
  ALLOWANCE_TYPE                    AS allowance_type,
  FEES_TYPE                         AS fees_type,
  FEES_DESC                         AS fees_desc,
  TRANS_TYPE                        AS trans_type,
  EXTERNAL_SALES_IND                AS external_sales_ind,
  DIRECT_QUERY_FLAG                 AS direct_query_flag,
  UPDATED_DATE                      AS updated_date,
  WAREHOUSE_SALE_INCL_FEES          AS warehouse_sale_incl_fees,
  WAREHOUSE_SALES_EXCL_FEES         AS warehouse_sales_excl_fees,
  GST_XMT                           AS gst_xmt,
  WET_XMT                           AS wet_xmt,
  CUSTOMER_ALLOWANCE_Amount         AS customer_allowance_amount,
  FEE_AMT                           AS fee_amt,
  COGS_AMT                          AS cogs_amt,
  LE_AMT                            AS le_amt,
  WAREHOUSE_SALE_STICKS_SOLD        AS warehouse_sale_sticks_sold,
  WAREHOUSE_SALE_FUNDED_SUBSIDY     AS warehouse_sale_funded_subsidy,
  BROKEN_LOAD_AMOUNT                AS broken_load_amount,
  STANDARD_SALES_UNIT_QTY           AS standard_sales_unit_qty,
  STANDARD_SALES_CASE_QTY           AS standard_sales_case_qty,
  EXTENDED_LITREAGE_QTY             AS extended_litreage_qty,
  CLAIM_GST_AMT                     AS claim_gst_amt,
  CLAIM_WET_AMT                     AS claim_wet_amt,
  Vendor_Allowance_Amount           AS vendor_allowance_amount,
  CLAIM_AMOUNT_INCL_FEES            AS claim_amount_incl_fees,
  CLAIM_CASE_QTY                    AS claim_case_qty,
  CLAIM_EXTENDED_LITERAGE           AS claim_extended_literage,
  CLAIM_DELIVERY_FEE                AS claim_delivery_fee,
  CLAIM_OTHER_FEE                   AS claim_other_fee,
  CLAIM_BROKEN_LOAD                 AS claim_broken_load,
  DELIVERY_FEE                      AS delivery_fee,
  OTHER_FEE                         AS other_fee,
  CKF_MIN_DELIVERY_FEE              AS ckf_min_delivery_fee,
  STANDARD_UNIT_CLAIM_QTY           AS standard_unit_claim_qty,
  FUNDED_CLAIM_XMT                  AS funded_claim_xmt,
  UNFUNDED_CLAIM_XMT                AS unfunded_claim_xmt
FROM fct_consolidated_wholesales