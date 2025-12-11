{{
    config(
        materialized = 'table'
    )
}}

WITH metindustrykeytable AS (    
    SELECT *,
    ROW_NUMBER () OVER (PARTITION BY industrykey, dataareaid ORDER BY createddatetime DESC) as rownum
    FROM {{ source('lh_sc_d365', 'metindustrykeytable') }}
)
SELECT * FROM metindustrykeytable
WHERE rownum = 1