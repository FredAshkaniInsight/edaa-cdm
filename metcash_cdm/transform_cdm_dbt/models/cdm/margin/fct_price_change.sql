{{
    config(
        materialized='table'
    )
}}
WITH deduped_pe_cost_change_cte AS ( -- dedupe PE_COST_CHANGE due to true duplicates in source data
    SELECT *
     FROM (
           SELECT
            *,
            ROW_NUMBER() OVER (
            PARTITION BY 
                 TRIM(Location_ID),
                 TRIM(Item_number),
                 TRIM(Price_change_date)
            ORDER BY Creation_Date DESC
           ) AS rn
           FROM {{ source('lh_sc_perep', 'PE_COST_CHANGE') }}
) t
WHERE rn = 1
),
dim_item_cte AS (
    SELECT *
    FROM {{ ref('dim_item') }}
    WHERE active_flag = 'Y'
),
dim_location_cte AS (
    SELECT *
    FROM {{ ref('dim_location') }}
    WHERE active_flag = 'Y'
),
dim_date_cte AS (
    SELECT *
    FROM {{ ref('dim_date') }}
)
SELECT
    {{ generate_hash_key([
            'i.brch_num',
            'i.product_cd',
            'pe.Price_change_date'
        ]) }}                                        AS pk_hash_sk,
    d.date_sk                                        AS date_sk,
    l.location_sk                                    AS location_sk,
    i.item_sk                                        AS item_sk,
    i.brch_num                                       AS location_id,
    i.product_cd                                     AS item_id,
    TO_DATE(TRIM(CAST(pe.Price_change_date AS STRING)), 'yyyyMMdd')   AS price_change_date,               -- PRC-003
    CAST(pe.Actual_cost AS DECIMAL(18,4))            AS actual_cost,                     -- PRC-004
    CAST(pe.Market_cost AS DECIMAL(18,4))            AS market_cost,                     -- PRC-005
    CAST(pe.Last_p_o_cost AS DECIMAL(18,4))          AS last_po_cost,                    -- PRC-006
    CAST(pe.Act_Mkt_Sprd_Calc_Rate AS DECIMAL(18,4)) AS actual_market_spread_calc_rate,  -- PRC-007
    pe.Act_Mkt_Sprd_Calc_Code                        AS actual_market_spread_calc_code,  -- PRC-008
    pe.VTTG_Code                                     AS vttg_code,                       -- PRC-009
    pe.Price_change_description                      AS price_change_description,        -- PRC-010
    TO_DATE(TRIM(CAST(pe.Creation_Date AS STRING)), 'yyyyMMdd')       AS pe_create_date,                  -- PRC-011
    NULL                                             AS sink_modified_on,                -- NULL as the driving table is a PE Extract
    CURRENT_TIMESTAMP()                              AS created_dt,       
    CURRENT_TIMESTAMP()                              AS updated_dt,
    {{ var('platform_created_by_default')}}          AS created_by,
    {{ var('platform_created_by_default') }}         AS updated_by,
    {{ var('source_system_cd_pe') }}                 AS source_system_cd,
    NULL                                            AS is_deleted                      -- NULL as the driving table is a PE Extract
FROM deduped_pe_cost_change_cte pe
JOIN dim_item_cte i
  ON i.product_cd = TRIM(pe.Item_number)
 AND i.brch_num   = TRIM(pe.Location_ID)
LEFT JOIN dim_date_cte d
  ON d.greg_date = TO_DATE(TRIM(CAST(pe.Price_change_date AS STRING)), 'yyyyMMdd')
LEFT JOIN dim_location_cte l
  ON l.branch_num = TRIM(pe.Location_ID)