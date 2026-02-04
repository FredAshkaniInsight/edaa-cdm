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

WITH ref_mdm_category_split AS (
    SELECT ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS row_num, * FROM {{ source('lh_cdm_stg', 'HANA_REF_MDM_CATEGORY_SPLIT') }}
),

dim_vendor AS (
    SELECT ROW_NUMBER() OVER (PARTITION BY SUBSTRING(supplier_cd, 3) ORDER BY updated_dt DESC) AS row_num, * FROM {{ ref('dim_vendor') }}
    WHERE active_flag = 'Y'
)

SELECT
    hrmdcs.row_num AS row_num,
    COALESCE(dv.vendor_sk, -1) AS vendor_sk,
    hrmdcs.REC_HASH_SK AS rec_hash_sk,
    hrmdcs.CATEGORY_SPLIT_ID AS category_split_id,
    hrmdcs.DISTRIBUTION_METHOD AS distribution_method,
    hrmdcs.BUS_PILLAR_CD AS bus_pillar_cd,
    hrmdcs.PILLAR_STATE_CD AS pillar_state_cd,
    hrmdcs.CATEGORY_MANAGER_CD AS category_manager_cd,
    hrmdcs.MSC_DEPARTMENT_CD AS msc_department_cd,
    hrmdcs.MSC_DEPARTMENT_NM AS msc_department_nm,
    hrmdcs.MSC_CATEGORY_CD AS msc_category_cd,
    hrmdcs.MSC_CATEGORY_NM AS msc_category_nm,
    hrmdcs.CATEGORY_SPLIT_PERCENTAGE AS category_split_percentage,
    hrmdcs.SUPPLIER_PAY_TO_ID AS supplier_pay_to_id,
    hrmdcs.SUPPLIER_PAY_TO_NUMBER AS supplier_pay_to_number,
    hrmdcs.AGREEMENT_ID AS agreement_id,
    hrmdcs.AGREEMENT_NUMBER AS agreement_number,
    hrmdcs.AGREEMENT_EFFECTIVE_DATE AS agreement_effective_date,
    hrmdcs.AGREEMENT_EXPIRY_DATE AS agreement_expiry_date,
    hrmdcs.AGREEMENT_STATUS AS agreement_status,
    hrmdcs.MDM_UPDATE_DATE_TIME AS mdm_update_date_time,
    hrmdcs.CREATED_BATCH_NO AS created_batch_no,
    hrmdcs.UPDATED_BATCH_NO AS updated_batch_no,
    hrmdcs.CREATED_DT AS created_dt,
    hrmdcs.UPDATED_DT AS updated_dt,
    hrmdcs.CREATED_BY AS created_by,
    hrmdcs.UPDATED_BY AS updated_by,
    hrmdcs.SOURCE_SYSTEM_CD AS source_system_cd
FROM ref_mdm_category_split AS hrmdcs
LEFT JOIN dim_vendor AS dv
    ON SUBSTRING(dv.supplier_cd, 3) = SUBSTRING(hrmdcs.SUPPLIER_PAY_TO_NUMBER, 3)
    AND dv.row_num = 1 --any vendor will suffice for this model