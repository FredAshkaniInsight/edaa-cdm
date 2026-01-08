{{
    config(
        materialized='table'
    )
}}

WITH ref_metpay_register AS (
    SELECT ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS row_num, * FROM {{ source('lh_cdm_stg', 'MAN_METPAY_REGISTER') }}
),

dim_vendor AS (
    SELECT ROW_NUMBER() OVER (PARTITION BY SUBSTRING(supplier_cd, 3) ORDER BY updated_dt DESC) AS row_num, * FROM {{ ref('dim_vendor') }}
    WHERE active_flag = 'Y'
)

SELECT
    rmr.row_num AS row_num,
    COALESCE(dv.vendor_sk, -1) AS vendor_sk,
    rmr.SUPPLIER_CODE AS supplier_code,
    rmr.SUPPLIER_NAME AS supplier_name,
    rmr.BUSINESS_NUMBER AS business_number,
    rmr.VENDOR_NO_CHARGED AS vendor_no_charged,
    rmr.AGREEMENT_STARTDATE AS agreement_startdate,
    rmr.AGREEMENT_PAYMENT_AMOUNT AS agreement_payment_amount,
    rmr.METPAY_STATUS AS metpay_status,
    rmr.CREATED_DT AS created_dt,
    rmr.CREATED_BY AS created_by
FROM ref_metpay_register AS rmr
LEFT JOIN dim_vendor AS dv
    ON SUBSTRING(dv.supplier_cd, 3) = SUBSTRING(rmr.SUPPLIER_CODE, 3)
    AND dv.row_num = 1 --any vendor will suffice for this model