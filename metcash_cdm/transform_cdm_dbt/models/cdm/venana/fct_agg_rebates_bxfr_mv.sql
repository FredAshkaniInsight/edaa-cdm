{{
    config(
        materialized='table'
    )
}}

SELECT
    BRANCH_SK AS branch_sk,
    SUPPLIER_SK AS supplier_sk,
    DATE_SK AS date_sk,
    DIVISION_NUMBER AS division_number,
    BRANCH_CODE AS branch_code,
    FROM_BRANCH AS from_branch,
    TO_BRANCH AS to_branch,
    VENDOR_NUMBER AS vendor_number,
    VENDOR_NAME AS vendor_name,
    REBATE_CODE AS rebate_code,
    REBATE_DESCRIPTION AS rebate_description,
    CUSTOMER_GROUP_CODE AS customer_group_code,
    CUSTOMER_GROUP_DESCRIPTION AS customer_group_description,
    MSC_CATEGORY_CODE AS msc_category_code,
    QTY_TRANSFERED AS qty_transfered,
    WEIGHT_TRANSFERED AS weight_transfered,
    PROFORMA_COST AS proforma_cost,
    EXT_PROFORMA AS ext_proforma,
    REBATE_AMOUNT AS rebate_amount,
    CREATED_DT AS created_dt
FROM {{ source('lh_cdm_stg', 'FCT_AGG_REBATES_BXFR_MV') }}