{{
    config(
        materialized='table'
    )
}}

/* The source contains duplicate records that are valid. Adding a row number to each record to allow for differentiation. */
WITH ref_poa_sales AS (
    SELECT ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS row_num, * FROM {{ source('lh_cdm_stg', 'MAN_POA_SALES') }}
),

dim_location AS (
    SELECT * FROM {{ ref('dim_location') }}
    WHERE active_flag = 'Y'
),

dim_vendor AS (
    SELECT * FROM {{ ref('dim_vendor') }}
    WHERE active_flag = 'Y'
),

dim_date AS (
    SELECT * FROM {{ ref('dim_date') }}
)

SELECT
    rps.row_num AS row_num,
    COALESCE(dl.location_sk, -1) AS location_sk,
    COALESCE(dv.vendor_sk, -1) AS vendor_sk,
    COALESCE(dd.date_sk, -1) AS date_sk,
    rps.FiscalPeriod AS fiscalperiod,
    rps.FiscalYear AS fiscalyear,
    rps.PayToSupplierNumber AS paytosuppliernumber,
    rps.PayToSupplierName AS paytosuppliername,
    rps.Pillar AS pillar,
    rps.SalesAmount AS salesamount,
    rps.CREATED_DT AS created_dt,
    rps.CREATED_BY AS created_by
FROM ref_poa_sales AS rps
LEFT JOIN dim_location AS dl
    ON dl.branch_num = CASE
        WHEN rps.Pillar = 'IGA' THEN 001
        ELSE 007
    END
LEFT JOIN dim_vendor AS dv
    ON SUBSTRING(dv.supplier_cd, 3) = SUBSTRING(rps.PayToSupplierNumber, 3)
    AND dv.sa_cd = rps.PayToSupplierNumber
    AND dv.assigned_wh = CASE
        WHEN rps.Pillar = 'IGA' THEN 001
        ELSE 007
    END
LEFT JOIN dim_date AS dd
    ON LAST_DAY(TO_DATE(CONCAT(rps.FiscalYear, '-', rps.FiscalPeriod))) = dd.greg_date