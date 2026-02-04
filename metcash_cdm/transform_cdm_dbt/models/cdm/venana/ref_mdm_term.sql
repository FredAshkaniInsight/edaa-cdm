{{
    config(
        materialized='table',
        pre_hook = [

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

WITH ref_mdm_term AS (
    SELECT ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS row_num, * FROM {{ source('lh_cdm_stg', 'HANA_REF_MDM_TERM') }}
),

dim_vendor AS (
    SELECT ROW_NUMBER() OVER (PARTITION BY SUBSTRING(supplier_cd, 3) ORDER BY updated_dt DESC) AS row_num, * FROM {{ ref('dim_vendor') }}
    WHERE active_flag = 'Y'
)

SELECT
    rmt.row_num AS row_num,
    COALESCE(dv.vendor_sk, -1) AS vendor_sk,
    rmt.REC_HASH_SK AS rec_hash_sk,
    rmt.AGREEMENT_ID AS agreement_id,
    rmt.SUPPLIER_PAY_TO_ID AS supplier_pay_to_id,
    rmt.SUPPLIER_BUY_FROM_ID AS supplier_buy_from_id,
    rmt.AGREEMENT_NUMBER AS agreement_number,
    rmt.TERM_SUPPLIER_TYPE AS term_supplier_type,
    rmt.PAY_TO_SUPPLIER_NUMBER AS pay_to_supplier_number,
    rmt.SUPPLIER_BUY_FROM_NUMBER AS supplier_buy_from_number,
    rmt.BUS_PILLAR_CD AS bus_pillar_cd,
    rmt.PILLAR_STATE_CD AS pillar_state_cd,
    rmt.DISTRIBUTION_METHOD AS distribution_method,
    rmt.PAYMENT_METHOD AS payment_method,
    rmt.DISCOUNT_TYPE AS discount_type,
    rmt.DOLLAR_OR_PERCENT_VALUE AS dollar_or_percent_value,
    rmt.DISCOUNT_VALUE_PERCENTAGE AS discount_value_percentage,
    rmt.DISCOUNT_VALUE_AMT AS discount_value_amt,
    rmt.METCASH_ITEM_TYPE AS metcash_item_type,
    rmt.ITEM_GROUPING AS item_grouping,
    rmt.PRODUCT_CATEGORY_MANUAL_TERMS AS product_category_manual_terms,
    rmt.UNIT_SHAPE AS unit_shape,
    rmt.REBATE_QUALIFIER AS rebate_qualifier,
    rmt.COMMENCEMENT_DATE AS commencement_date,
    rmt.MDM_UPDATE_DATE_TIME AS mdm_update_date_time,
    rmt.CREATED_BATCH_NO AS created_batch_no,
    rmt.UPDATED_BATCH_NO AS updated_batch_no,
    rmt.CREATED_DT AS created_dt,
    rmt.UPDATED_DT AS updated_dt,
    rmt.CREATED_BY AS created_by,
    rmt.UPDATED_BY AS updated_by,
    rmt.SOURCE_SYSTEM_CD AS source_system_cd
FROM ref_mdm_term AS rmt
LEFT JOIN dim_vendor AS dv
    ON SUBSTRING(dv.supplier_cd, 3) = SUBSTRING(
        CASE 
            WHEN rmt.SUPPLIER_BUY_FROM_ID IS NOT NULL THEN rmt.SUPPLIER_BUY_FROM_ID
            ELSE rmt.SUPPLIER_PAY_TO_ID
        END, 3)
    AND dv.row_num = 1 --any vendor will suffice for this model