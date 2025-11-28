{{
    config(
        materialized = 'table',
        pre_hook =[ 
          "SET spark.sql.legacy.parquet.datetimeRebaseModeInWrite = LEGACY",
          "SET spark.sql.legacy.parquet.datetimeRebaseModeInRead = LEGACY"
        ]          
    )
}}

WITH metinventitemordersetup AS (    -- multiple rows exist in source, so we dedupe here
    SELECT *,
    ROW_NUMBER () OVER (PARTITION BY itemid , siteid, dataareaid ORDER BY createddatetime DESC) as rownum
    FROM {{ source('lh_sc_d365', 'metinventitemordersetup') }}
)
SELECT * FROM metinventitemordersetup
WHERE rownum = 1