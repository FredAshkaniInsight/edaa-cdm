{{
    config(
        materialized = 'table'
    )
}}

WITH PE_COST_CHANGE AS (
    SELECT *
    FROM {{ source('lh_sc_raw_pe', 'pe_cost_change') }}
)

SELECT
    DDADPTN AS location_id,
    DDAITMN AS item_id,
    DDADTEP AS price_change_date,
    DDACSTZ AS actual_cost,
    DDACSTM AS market_cost,
    DDACSPX AS last_po_cost,
    DDAAMSA AS actual_market_spread_calc_rate,
    DDAAMSC AS actual_market_spread_calc_code,
    DDAVTGC AS vttg_code,
    DDADSCP AS price_change_description,
    DDACDTE AS creation_date
FROM PE_COST_CHANGE