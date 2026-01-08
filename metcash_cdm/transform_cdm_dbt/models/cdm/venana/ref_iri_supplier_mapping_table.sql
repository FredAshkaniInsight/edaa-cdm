{{
    config(
        materialized='table'
    )
}}

SELECT
    SUPPLIER_CODE_PAY_TO_LAST_5_DIGITS AS supplier_code_pay_to_last_5_digits,
    SUPER_VENDOR_CODE_1 AS super_vendor_code_1,
    SUPER_VENDOR_NAME_1 AS super_vendor_name_1,
    SUPPLIER_CODE_PAY_TO AS supplier_code_pay_to,
    SUPPLIER_NAME_PAY_TO AS supplier_name_pay_to,
    IN_A_SUPER_VENDOR AS in_a_super_vendor,
    SUPER_VENDOR_CODE_2 AS super_vendor_code_2,
    SUPER_VENDOR_NAME_2 AS super_vendor_name_2,
    IRI_VENDOR_NAME_FINAL AS iri_vendor_name_final,
    CROSS_DOCK_VENDOR AS cross_dock_vendor,
    CREATED_DT AS created_dt,
    CREATED_BY AS created_by,
    UPDATED_DT AS updated_dt,
    UPDATED_BY AS updated_by
FROM {{ source('lh_cdm_stg', 'MAN_IRI_SUPPLIER_MAPPING_TABLE') }}