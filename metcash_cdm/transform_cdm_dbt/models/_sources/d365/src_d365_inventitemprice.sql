{{
    config(
        materialized = 'table'
    )
}}

WITH inventitemprice AS (    -- multiple rows exist in source (different inventory price with same activation date), so we dedupe here
    SELECT *,
    ROW_NUMBER () OVER (PARTITION BY itemid , unitid , dataareaid , pricetype, activationdate ORDER BY createddatetime DESC) as rownum
    FROM {{ source('lh_sc_d365', 'inventitemprice') }}
)
SELECT * FROM inventitemprice
WHERE rownum = 1