{{
    config(
        materialized = 'table'
    )
}}

WITH HANA_REF_PRODUCT_SCAN AS (
    SELECT *
    FROM {{ source('lh_cdm_stg', 'HANA_REF_PRODUCT_SCAN')}}
)

SELECT
    MN_COMP_CD as mn_comp_cd,
    COUNTRY_CD as country_cd,
    COMP_CD as comp_cd,
    BUS_PILLAR_CD as bus_pillar_cd,
    PILLAR_STATE_CD as pillar_state_cd,
    BRANCH_NUM as branch_num,
    DIVISION_CD as division_cd,
    GTI_NUM as gti_num,
    PRODUCT_SCAN_DSC as product_scan_dsc,
    PRODUCT_CD as product_cd,
    PRODUCT_DSC as product_dsc,
    MSC_CATEGORY_CD as msc_category_cd,
    MSC_COMMODITY_CD as msc_commodity_cd,
    MSC_SUB_COMMODITY_CD as msc_sub_commodity_cd,
    PRODUCT_ES_DT as product_es_dt,
    PRODUCT_EE_DT as product_ee_dt,
    METCASH_PRODUCT_IND as metcash_product_ind,
    RETAIL_PRODUCT_CD as retail_product_cd,
    EXTRACT_DTM as extract_dtm,
    ROW_CREATED_DTM as row_created_dtm,
    ROW_CREATED_BATCH as row_created_batch,
    ROW_MODIFIED_DTM as row_modified_dtm,
    ROW_MODIFIED_BATCH as row_modified_batch,
    LAST_PROCESS_DTM as last_process_dtm,
    LAST_PROCESS_BATCH as last_process_batch,
    RETAIL_DEPARTMENT_CD as retail_department_cd,
    GTI_IND as gti_ind,
    CREATED_BATCH_NO as created_batch_no,
    UPD_BATCH_NO as upd_batch_no,
    CREATED_DT as created_dt,
    UPDATED_DT as updated_dt,
    CREATED_BY as created_by,
    UPDATED_BY as updated_by,
    TRY_CAST(SOURCE_SYSTEM_CD AS INT) as source_system_cd
FROM HANA_REF_PRODUCT_SCAN