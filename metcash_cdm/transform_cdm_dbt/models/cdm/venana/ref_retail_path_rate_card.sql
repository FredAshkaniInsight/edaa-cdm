{{
    config(
        materialized='table'
    )
}}

WITH ref_retail_path_rate_card AS (
    SELECT ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS row_num, * FROM {{ source('lh_cdm_stg', 'MAN_RETAIL_PATH_RATE_CARD') }}
),

dim_date AS (
    SELECT * FROM {{ ref('dim_date') }}
)

SELECT
    rrprc.row_num AS row_num,
    COALESCE(dd.date_sk, -1) AS date_sk,
    rrprc.FISCAL_YEAR AS fiscal_year,
    rrprc.FISCAL_PERIOD AS fiscal_period,
    rrprc.CATALOG_SLOT_EVENT AS catalog_slot_event,
    rrprc.TYPE AS type,
    rrprc.NATIONAL_FEE_AMT AS national_fee_amt,
    rrprc.DELI_AMT AS deli_amt,
    rrprc.MEAT_AMT AS meat_amt,
    rrprc.PRODUCE_AMT AS produce_amt,
    rrprc.BAKERY_AMT AS bakery_amt,
    rrprc.IMPULSE_AMT AS impulse_amt,
    rrprc.GROCERY_AMT AS grocery_amt,
    rrprc.NON_FOOD_AMT AS non_food_amt,
    rrprc.PERISHABLES_AMT AS perishables_amt,
    rrprc.TOBACCO_AMT AS tobacco_amt,
    rrprc.GENERAL_MERCHANDISE_AMT AS general_merchandise_amt,
    rrprc.EQUIPMENT_SERVICES_EXPO_AMT AS equipment_services_expo_amt,
    rrprc.NON_TRADE_EXPO_AMT AS non_trade_expo_amt,
    rrprc.IT_TECHNOLOGY_EXPO_AMT AS it_technology_expo_amt,
    rrprc.CONVENIENCE_FOOD_SERVICE_EXPO_AMT AS convenience_food_service_expo_amt,
    rrprc.AUTO_CT_EXPO_AMT AS auto_ct_expo_amt,
    rrprc.CREATED_DT AS created_dt,
    rrprc.CREATED_BY AS created_by,
    rrprc.UPDATED_DT AS updated_dt,
    rrprc.UPDATED_BY AS updated_by
FROM ref_retail_path_rate_card AS rrprc
LEFT JOIN dim_date AS dd
    ON LAST_DAY(TO_DATE(CONCAT(rrprc.FISCAL_YEAR, '-', rrprc.FISCAL_PERIOD))) = dd.greg_date