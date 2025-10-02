{{
    config(
        materialized = 'incremental',
        incremental_strategy = 'merge',
        unique_key = ['pk_hash_key']
    )
}}

SELECT
    DATE_SK                  AS date_sk,
    BRANCH_SK                AS branch_sk,
    SUPPLIER_SK              AS supplier_sk,
    SUB_VENDOR_SK            AS sub_vendor_sk,
    TIME_SK                  AS time_sk,
    PO_NUM                   AS po_num,
    PO_CREATED_DT            AS po_created_dt,
    FREIGHT_ENTRY_DTM        AS freight_entry_dtm,
    FREIGHT_EXIT_DTM         AS freight_exit_dtm,
    FREIGHT_DURATION_TIM     AS freight_duration_tim,
    APPOINTMENT_ID           AS appointment_id,
    ORIGINAL_APPOINTMENT_DT  AS original_appointment_dt,
    NEW_APPOINTMENT_DTM      AS new_appointment_dtm,
    FREIGHT_NM               AS freight_nm,
    FREIGHT_REGO_NUM         AS freight_rego_num,
    RECEIPT_DTM              AS receipt_dtm,
    VERIFY_DTM               AS verify_dtm,
    ARRIVAL_DTM              AS arrival_dtm,
    DEPARTURE_DTM            AS departure_dtm,
    ESTIMATED_DURATION       AS estimated_duration,
    ESTIMATED_PALLETS        AS estimated_pallets,
    REASON_CD                AS reason_cd,
    REASON_DSC               AS reason_dsc,
    SOURCE_CHANGE_DTM        AS source_change_dtm,
    SOURCE_EXTRACT_DT        AS source_extract_dt,
    PK_HASH_KEY              AS pk_hash_key,
    REC_HASH_KEY             AS rec_hash_key,
    DATE_KEY                 AS date_key,
    CREATED_DT               AS created_dt,
    CREATED_BY               AS created_by,
    CREATED_BATCH_NO         AS created_batch_no,
    UPDATED_DT               AS updated_dt,
    UPDATED_BY               AS updated_by,
    UPDATED_BATCH_NO         AS updated_batch_no,
    SOURCE_SYSTEM_CD         AS source_system_cd,
    BRANCH_NUM               AS branch_num,
    SUPPLIER_CD              AS supplier_cd,
    SUB_VENDOR_CD            AS sub_vendor_cd,
    ORIGINAL_APPOINTMENT_DTM AS original_appointment_dtm
FROM {{ source('lh_cdm_stg', 'HANA_FCT_YARD_APPOINTMENT') }};
