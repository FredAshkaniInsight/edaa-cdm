{{
    config(
    materialized = 'table',
    pre_hook=[
      "SET spark.sql.legacy.parquet.datetimeRebaseModeInWrite = LEGACY",
      "SET spark.sql.legacy.parquet.datetimeRebaseModeInRead = LEGACY"
    ]
    )
}}


SELECT 
    tc.*, 
    CASE 
        WHEN dc.CUSTOMER_CD IS NULL THEN 'INSERT'
        WHEN COALESCE(dc.CUSTOMER_HASH_KEY, '') <> COALESCE(tc.CUSTOMER_HASH_KEY, '') 
          --OR COALESCE(dc.CHANGE_HASH_KEY, '') <> COALESCE(tc.CHANGE_HASH_KEY, '') 
          AND dc.CUSTOMER_CD NOT LIKE('9%') AND dc.CUSTOMER_CD <>'-' and dc.CUSTOMER_CD NOT IN ('63996015','61082769','10766-695','61196885','62189001','64122122','63300727','64122130','72000050') 
          AND tc.CUSTOMER_CD IS NOT NULL THEN 'UPDATE'
        ELSE 'NOCHANGE'
    END AS action_type
FROM {{ source('lh_cdm_cmn', 'dim_customer_base') }} tc
LEFT JOIN {{ source('lh_cdm_cmn', 'dim_customer') }} dc
ON COALESCE(tc.CUSTOMER_CD,'') = COALESCE(dc.CUSTOMER_CD,'')
  AND COALESCE(dc.DATAAREAID,'')=COALESCE(tc.DATAAREAID,'')
  AND dc.ACTIVE_FLAG =tc.ACTIVE_FLAG  WHERE --tc.CUSTOMER_CD='72254798' AND
   dc.ACTIVE_FLAG='Y'

UNION

SELECT 
    tc.*, 
    'INSERT' AS action_type
FROM {{ source('lh_cdm_cmn', 'dim_customer_base') }} tc
LEFT JOIN {{ source('lh_cdm_cmn', 'dim_customer') }} dc 
ON COALESCE(tc.CUSTOMER_CD,'') = COALESCE(dc.CUSTOMER_CD,'')
  AND COALESCE(dc.DATAAREAID,'')=COALESCE(tc.DATAAREAID,'')
  WHERE dc.CUSTOMER_CD IS NULL AND tc.CUSTOMER_CD IS NOT NULL