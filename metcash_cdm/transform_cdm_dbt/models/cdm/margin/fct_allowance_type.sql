{{
    config(
        materialized = 'table'
    )
}}

WITH fct_allowance_type AS 
(
    SELECT *
    FROM {{ source('lh_cdm_stg', 'HANA_FCT_ALLOWANCE_TYPE') }}
)
SELECT
    PK_HASH_SK              AS pk_hash_sk,
    DATE_SK                 AS date_sk,
    BRANCH_SK               AS branch_sk,
    CUSTOMER_SK             AS customer_sk,
    SUPPLIER_SK             AS supplier_sk,
    PRODUCT_SK              AS product_sk,
    INVOICE_NUM             AS invoice_num,
    INVOICE_PAGE_NUM        AS invoice_page_num,
    INVOICE_LINE_NUM        AS invoice_line_num,
    LINE_SEQUENCE_NUM       AS line_sequence_num,
    ORDER_NUM               AS order_num,
    INTER_BRANCH_TYP        AS inter_branch_typ,
    ALLOWANCE_CD            AS allowance_cd,
    ALLOWANCE_DSC           AS allowance_dsc,
    ALLOWANCE_TYPE          AS allowance_type,
    CUSTOMER_ALLOWANCE_XMT  AS customer_allowance_xmt,
    VENDOR_ALLOWANCE_XMT    AS vendor_allowance_xmt,
    CLAIM_IND               AS claim_ind,
    BRANCH_NUM              AS branch_num,
    CUSTOMER_CD             AS customer_cd,
    SUPPLIER_CD             AS supplier_cd,
    PRODUCT_CD              AS product_cd,
    INTERNAL_SALES_IND      AS internal_sales_ind,
    TRY_CAST(SOURCE_SYSTEM_CD AS INT) AS source_system_cd,
    EXTRACT_DAY_NUM         AS extract_day_num,
    CREATED_BY              AS created_by,
    CREATED_DT              AS created_dt,
    CREATED_BATCH_NO        AS created_batch_no
FROM fct_allowance_type