{{
    config(
        materialized = 'incremental',
        incremental_strategy = 'merge',
        unique_key = ['pk_hash_sk']
    )
}}
SELECT
    DATE_SK          AS date_sk,
    BRANCH_SK        AS branch_sk,
    CHECKLIST_SK     AS checklist_sk,
    EMPLOYEE_SK      AS employee_sk,
    SUPPLIER_SK      AS supplier_sk,
    APPOINTMENT_NUM  AS appointment_num,
    PO_NUM           AS po_num,
    PO_CREATED_DT    AS po_created_dt,
    LINE_SEQ_NUM     AS line_seq_num,
    PRODUCT_CD       AS product_cd,
    UPC_CD           AS upc_cd,
    SSCC_CD          AS sscc_cd,
    FREE_TXT         AS free_txt,
    CREATED_BATCH_NO AS created_batch_no,
    UPDATED_BATCH_NO AS updated_batch_no,
    CREATED_DT       AS created_dt,
    UPDATED_DT       AS updated_dt,
    CREATED_BY       AS created_by,
    UPDATED_BY       AS updated_by,
    SOURCE_SYSTEM_CD AS source_system_cd,
    PRODUCT_SK       AS product_sk,
    PK_HASH_SK       AS pk_hash_sk,
    HASH_KEY         AS hash_key,
    UDF1             AS udf1,
    UDF2             AS udf2,
    UDF3             AS udf3,
    UDF4             AS udf4,
    UDF5             AS udf5,
    UDF6             AS udf6,
    UDF7             AS udf7,
    UDF8             AS udf8
FROM {{ source('lh_cdm_stg', 'HANA_FCT_RECEIPT_COMPLIANCE') }};
