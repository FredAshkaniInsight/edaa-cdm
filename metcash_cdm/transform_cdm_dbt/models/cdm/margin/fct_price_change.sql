{{
    config(
        materialized='table',
        pre_hook=[
            '{{ handle_unknown_dimension(
                "`lh_cdm_cmn`.`dim_item`",
                id_column="item_sk",
                id_value=-1,
                columns_list=["product_cd", "created_dt", "updated_dt"],
                values_list=["\'unknown\'", "current_timestamp()", "current_timestamp()"]
            ) }}',
            '{{ handle_unknown_dimension(
                "`lh_cdm_cmn`.`dim_location`",
                id_column="location_sk",
                id_value=-1,
                columns_list=["branch_long_nm", "created_dt", "updated_dt"],
                values_list=["\'unknown\'", "current_timestamp()", "current_timestamp()"]
            ) }}'
        ]
    )
}}
WITH deduped_pe_cost_change_cte AS ( -- dedupe PE_COST_CHANGE due to true duplicates in source data
    SELECT *
     FROM (
           SELECT
            *,
            ROW_NUMBER() OVER (
            PARTITION BY 
                 TRIM(location_id),
                 TRIM(item_id),
                 TRIM(price_change_date)
            ORDER BY Creation_Date DESC
           ) AS rn
           FROM {{ ref('src_pe_cost_change') }}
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
            'pe.price_change_date'
        ]) }}                                        AS pk_hash_sk,
    COALESCE(d.date_sk , -1)                         AS date_sk,
    COALESCE(l.location_sk, -1)                      AS location_sk,
    COALESCE(i.item_sk, -1)                          AS item_sk,
    i.brch_num                                       AS location_id,
    i.product_cd                                     AS item_id,
    TO_DATE(TRIM(CAST(pe.price_change_date AS STRING)), 'yyyyMMdd')   AS price_change_date,               -- PRC-003
    CAST(pe.actual_cost AS DECIMAL(18,4))            AS actual_cost,                     -- PRC-004
    CAST(pe.market_cost AS DECIMAL(18,4))            AS market_cost,                     -- PRC-005
    CAST(pe.last_po_cost AS DECIMAL(18,4))          AS last_po_cost,                    -- PRC-006
    CAST(pe.actual_market_spread_calc_rate AS DECIMAL(18,4)) AS actual_market_spread_calc_rate,  -- PRC-007
    pe.actual_market_spread_calc_code                AS actual_market_spread_calc_code,  -- PRC-008
    pe.vttg_code                                     AS vttg_code,                       -- PRC-009
    pe.price_change_description                      AS price_change_description,        -- PRC-010
    TO_DATE(TRIM(CAST(pe.creation_date AS STRING)), 'yyyyMMdd')       AS pe_create_date,                  -- PRC-011
    NULL                                             AS sink_modified_on,                -- NULL as the driving table is a PE Extract
    CURRENT_TIMESTAMP()                              AS created_dt,       
    CURRENT_TIMESTAMP()                              AS updated_dt,
    {{ var('platform_created_by_default')}}          AS created_by,
    {{ var('platform_created_by_default') }}         AS updated_by,
    {{ var('source_system_cd_pe') }}                 AS source_system_cd,
    NULL                                             AS is_deleted                      -- NULL as the driving table is a PE Extract
FROM deduped_pe_cost_change_cte pe
JOIN dim_item_cte i
  ON i.product_cd = TRIM(pe.item_id)
  AND i.brch_num   = TRIM(pe.location_id)
  AND i.source_system_cd IN (1, 20) 
LEFT JOIN dim_date_cte d
  ON d.greg_date = TO_DATE(TRIM(CAST(pe.price_change_date AS STRING)), 'yyyyMMdd')
LEFT JOIN dim_location_cte l
  ON l.branch_num = TRIM(pe.location_id)