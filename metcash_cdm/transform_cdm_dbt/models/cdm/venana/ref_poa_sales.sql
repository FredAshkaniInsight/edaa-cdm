{{
    config(
        materialized='table'
    )
}}

SELECT
    FiscalPeriod,
    FiscalYear,
    PayToSupplierNumber,
    PayToSupplierName,
    Pillar,
    SalesAmount,
    CREATED_DT,
    CREATED_BY
FROM {{ source('lh_cdm_stg', 'MAN_POA_SALES') }}