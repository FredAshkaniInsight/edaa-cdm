{{
    config(
        materialized = 'incremental',
        incremental_strategy = 'merge',
        unique_key = ['pk_hash_sk']
    )
}}

SELECT
    SUB_VENDOR_SK            AS sub_vendor_sk,
    PK_HASH_SK               AS pk_hash_sk,
    BRANCH_NUM               AS branch_num,
    SUB_VENDOR_CD            AS sub_vendor_cd,
    SUB_VENDOR_NM            AS sub_vendor_nm,
    BUS_PILLAR_CD            AS bus_pillar_cd,
    MAIN_ADDRESS_LINE_1      AS main_address_line_1,
    MAIN_ADDRESS_LINE_2      AS main_address_line_2,
    MAIN_ADDRESS_SUBURB      AS main_address_suburb,
    MAIN_ADDRESS_STATE_CD    AS main_address_state_cd,
    MAIN_ADDRESS_POST_CD     AS main_address_post_cd,
    PHONE_NUMBER             AS phone_number,
    FAX_NUMBER               AS fax_number,
    VENDOR_WAREHOUSE_CONTACT AS vendor_warehouse_contact,
    PURCHASING_LEAD_TIME     AS purchasing_lead_time,
    BUYER_NUMBER             AS buyer_number,
    EDI_FLAG                 AS edi_flag,
    CREATED_BATCH_NO         AS created_batch_no,
    UPDATED_BATCH_NO         AS updated_batch_no,
    CREATED_DT               AS created_dt,
    UPDATED_DT               AS updated_dt,
    CREATED_BY               AS created_by,
    UPDATED_BY               AS updated_by,
    SOURCE_SYSTEM_CD         AS source_system_cd
FROM {{ source('lh_cdm_stg', 'HANA_DIM_SUB_VENDOR') }};
