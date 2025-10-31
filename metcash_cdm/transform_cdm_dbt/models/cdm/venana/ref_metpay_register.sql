{{
    config(
        materialized='table'
    )
}}

SELECT
    SUPPLIER_CODE,
    SUPPLIER_NAME,
    BUSINESS_NUMBER,
    VENDOR_NO_CHARGED,
    AGREEMENT_STARTDATE,
    AGREEMENT_PAYMENT_AMOUNT,
    METPAY_STATUS,
    CREATED_DT,
    CREATED_BY
FROM {{ source('lh_cdm_stg', 'MAN_METPAY_REGISTER') }}