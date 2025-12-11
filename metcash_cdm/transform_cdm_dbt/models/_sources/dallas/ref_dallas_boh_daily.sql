{{
    config(
        materialized = 'table'
    )
}}

WITH ref_dallas_boh_daily AS (
    SELECT *
    FROM {{ source('lh_sc_raw_dallas', 'dallas_7010_daily') }}
),

splits AS (
    SELECT
        substring(SOURCE_TEXT, 1, 4) AS record_id,
        substring(SOURCE_TEXT, 5, 2) AS column_distribution_center,
        substring(SOURCE_TEXT, 7, 2) AS warehouse,
        substring(SOURCE_TEXT, 9, 10) AS date_created,
        substring(SOURCE_TEXT, 19, 8) AS time_created,
        substring(SOURCE_TEXT, 27, 18) AS product,
        substring(SOURCE_TEXT, 45, 2) AS product_status,
        substring(SOURCE_TEXT, 47, 9) AS total_balance_onhand,
        substring(SOURCE_TEXT, 56, 9) AS total_to_receive,
        substring(SOURCE_TEXT, 65, 9) AS total_to_ship,
        substring(SOURCE_TEXT, 74, 9) AS total_rush_to_ship,
        substring(SOURCE_TEXT, 83, 9) AS totoal_buyer_reserve,
        substring(SOURCE_TEXT, 92, 3) AS account_dept_code,
        substring(SOURCE_TEXT, 95, 9) AS totel_received_not_verified,
        substring(SOURCE_TEXT, 104, 9) AS totel_received_verified,
        substring(SOURCE_TEXT, 113, 9) AS totel_received_verified_putaway,
        substring(SOURCE_TEXT, 122, 9) AS total_not_picked,
        substring(SOURCE_TEXT, 131, 3) AS filler
    FROM ref_dallas_boh_daily
)

SELECT
    record_id,
    column_distribution_center,
    warehouse,
    date_created,
    time_created,
    product,
    product_status,
    total_balance_onhand,
    total_to_receive,
    total_to_ship,
    total_rush_to_ship,
    totoal_buyer_reserve,
    account_dept_code,
    totel_received_not_verified,
    totel_received_verified,
    totel_received_verified_putaway,
    total_not_picked,
    filler
FROM splits