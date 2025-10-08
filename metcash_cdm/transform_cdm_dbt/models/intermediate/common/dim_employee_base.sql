{{
    config(
        materialized = 'incremental',
        incremental_strategy = 'merge',
        unique_key = ['employee_cd', 'employee_hash_key','active_flag'],
    pre_hook=[
      "SET spark.sql.legacy.parquet.datetimeRebaseModeInWrite = LEGACY",
      "SET spark.sql.legacy.parquet.datetimeRebaseModeInRead = LEGACY"
    ]
    )
}}

WITH fabric_seq_start AS (
  SELECT 2000000000 AS FABRICSEQSTART
),
-- Get the current max ID from the target table
current_max_id AS (
  SELECT COALESCE(MAX(EMPLOYEE_SK), 0) AS CurrentMaxId FROM {{ this }}
),
new_max_id AS (
  SELECT 
    CASE 
      WHEN c.CurrentMaxId < f.FABRICSEQSTART THEN f.FABRICSEQSTART
      ELSE c.CurrentMaxId 
    END AS NewMaxId
  FROM current_max_id c
  CROSS JOIN fabric_seq_start f
),
CTE_D365 AS (
  SELECT DISTINCT
     NULL AS EMPLOYEE_SK,
    mvss.dataareaid AS DATAAREA_ID,
    CONCAT(
        miks.met_businesspillar,
        mvss.assignedwh,
        mvss.itembuyergroupid
    ) AS EMPLOYEE_CD,
    dpt.name AS FIRST_NAME,
    NULL AS MIDDLE_NAME,
    NULL AS LAST_NAME,
    NULL AS WAREHOUSE_NUM,
    NULL AS HIRE_DATE,
    NULL AS STOCK_CONTROLLER_FLG,
    NULL AS WAREHOUSE_EMPLOYEE_FLG,
    NULL AS ASSOCIATE_NUM,
    NULL AS ASSOCIATE_BIRTH_DATE,
    NULL AS SOCIAL_SECURITY_NUM,
    NULL AS EMPLOYMENT_TYP,
    NULL AS SUPERVISOR_FLG,
    NULL AS WORK_SCHEDULE_CD,
    NULL AS ASSOCIATE_STATUS_ID,
    NULL AS REPORTING_GROUP_CD,
    NULL AS EXTRACT_DTM,
    NULL AS PK_HASH_SK,
    CAST('1900-01-01' AS TIMESTAMP) AS EFF_START_DT,
    CAST('9999-12-31' AS TIMESTAMP) AS EFF_END_DT,
    'Y' AS ACTIVE_FLAG,
    NULL AS CREATED_BATCH_NO,
    NULL AS UPDATED_BATCH_NO,
    NULL AS CREATED_DT,
    NULL AS UPDATED_DT,
    NULL AS CREATED_BY,
    NULL AS UPDATED_BY,
    20 AS SOURCE_SYSTEM_CD
FROM {{ source('lh_sc_d365', 'metvendsitesettingssetup')}} mvss
LEFT JOIN {{ source('lh_sc_d365', 'inventbuyergroup')}}  ibg
    ON ibg.group = mvss.itembuyergroupid
    AND mvss.dataareaid = ibg.dataareaid
LEFT JOIN {{ source('lh_sc_d365', 'hcmworker')}} hcm
    ON ibg.metorderer = hcm.recid
LEFT JOIN {{ source('lh_sc_d365', 'dirpartytable')}} dpt
    ON dpt.recid = hcm.person
LEFT JOIN {{ source('lh_sc_d365', 'inventlocation')}} il
    ON il.inventlocationid = mvss.assignedwh
    AND mvss.dataareaid = il.dataareaid
LEFT JOIN {{ source('lh_sc_d365', 'met_industrykeysetup')}} miks
    ON miks.met_industrykey = il.metwhsubentity
WHERE mvss.dataareaid in (1000, 2000 )
    AND mvss.IsDelete IS NULL
), 
-- SELECT COUNT(*) FROM CTE_D365        -- 1253
CTE_HANA AS (
   SELECT EMPLOYEE_SK
      ,NULL AS DATAAREA_ID
      ,EMPLOYEE_CD
      ,FIRST_NAME
      ,MIDDLE_NAME
      ,LAST_NAME
      ,WAREHOUSE_NUM
      ,HIRE_DATE
      ,STOCK_CONTROLLER_FLG
      ,WAREHOUSE_EMPLOYEE_FLG
      ,ASSOCIATE_NUM
      ,ASSOCIATE_BIRTH_DATE
      ,SOCIAL_SECURITY_NUM
      ,EMPLOYMENT_TYP
      ,SUPERVISOR_FLG
      ,WORK_SCHEDULE_CD
      ,ASSOCIATE_STATUS_ID
      ,REPORTING_GROUP_CD
      ,EXTRACT_DTM
      ,PK_HASH_SK
      ,CAST('1900-01-01' AS TIMESTAMP) AS EFF_START_DT
      ,CAST('9999-12-31' AS TIMESTAMP) AS EFF_END_DT
      ,'Y' AS ACTIVE_FLAG
      ,CREATED_BATCH_NO
      ,UPDATED_BATCH_NO
      ,CREATED_DT
      ,UPDATED_DT
      ,CREATED_BY
      ,UPDATED_BY
      ,SOURCE_SYSTEM_CD
      ,ROW_NUMBER() OVER(PARTITION BY EMPLOYEE_CD ORDER BY EMPLOYEE_SK DESC) AS RN
      FROM {{ source('lh_cdm_stg', 'HANA_DIM_EMPLOYEE')}}
)
-- SELECT COUNT(*) FROM CTE_HANA       --32936
, 
CTE_FINAL AS (
    -- New Employees created in D365
    SELECT 
     ROW_NUMBER() OVER ( ORDER BY (SELECT NULL)) + (SELECT NewMaxId FROM new_max_id) AS EMPLOYEE_SK
     ,d.DATAAREA_ID
     ,d.EMPLOYEE_CD
     ,d.FIRST_NAME
     ,d.MIDDLE_NAME
     ,d.LAST_NAME
     ,d.WAREHOUSE_NUM
     ,d.HIRE_DATE
     ,d.STOCK_CONTROLLER_FLG
     ,d.WAREHOUSE_EMPLOYEE_FLG
     ,d.ASSOCIATE_NUM
     ,d.ASSOCIATE_BIRTH_DATE
     ,d.SOCIAL_SECURITY_NUM
     ,d.EMPLOYMENT_TYP
     ,d.SUPERVISOR_FLG
     ,d.WORK_SCHEDULE_CD
     ,d.ASSOCIATE_STATUS_ID
     ,d.REPORTING_GROUP_CD
     ,d.EXTRACT_DTM
     ,d.PK_HASH_SK
     ,d.EFF_START_DT
     ,d.EFF_END_DT
     ,d.ACTIVE_FLAG
     ,d.CREATED_BATCH_NO
     ,d.UPDATED_BATCH_NO
     ,d.CREATED_DT
     ,d.UPDATED_DT
     ,d.CREATED_BY
     ,d.UPDATED_BY
     ,d.SOURCE_SYSTEM_CD
    FROM CTE_D365 d
    LEFT JOIN CTE_HANA h 
    ON d.EMPLOYEE_CD = h.EMPLOYEE_CD
    LEFT JOIN {{ this }} dc 
    ON d.EMPLOYEE_CD = dc.EMPLOYEE_CD
    WHERE h.EMPLOYEE_CD is null AND dc.EMPLOYEE_CD is null

    UNION ALL
    -- Enriching data from D365
    SELECT 
      COALESCE(d1.EMPLOYEE_SK,h1.EMPLOYEE_SK) AS EMPLOYEE_SK
     ,COALESCE(d1.DATAAREA_ID,h1.DATAAREA_ID) AS DATAAREA_ID
     ,d1.EMPLOYEE_CD AS EMPLOYEE_CD
     ,COALESCE(d1.FIRST_NAME,h1.FIRST_NAME) AS FIRST_NAME
     ,h1.MIDDLE_NAME
     ,h1.LAST_NAME
     ,h1.WAREHOUSE_NUM
     ,h1.HIRE_DATE
     ,h1.STOCK_CONTROLLER_FLG
     ,h1.WAREHOUSE_EMPLOYEE_FLG
     ,h1.ASSOCIATE_NUM
     ,h1.ASSOCIATE_BIRTH_DATE
     ,h1.SOCIAL_SECURITY_NUM
     ,h1.EMPLOYMENT_TYP
     ,h1.SUPERVISOR_FLG
     ,h1.WORK_SCHEDULE_CD
     ,h1.ASSOCIATE_STATUS_ID
     ,h1.REPORTING_GROUP_CD
     ,h1.EXTRACT_DTM
     ,h1.PK_HASH_SK
     ,h1.EFF_START_DT
     ,h1.EFF_END_DT
     ,h1.ACTIVE_FLAG
     ,h1.CREATED_BATCH_NO
     ,h1.UPDATED_BATCH_NO
     ,h1.CREATED_DT
     ,h1.UPDATED_DT
     ,h1.CREATED_BY
     ,h1.UPDATED_BY
     ,h1.SOURCE_SYSTEM_CD
    FROM CTE_D365 d1
    INNER JOIN (SELECT * FROM CTE_HANA WHERE SOURCE_SYSTEM_CD = 1 and RN = 1) h1 
    ON IFNULL(d1.EMPLOYEE_CD,'') = IFNULL(h1.EMPLOYEE_CD,'')

    UNION ALL

    -- Employees exits ONLY in HANA
    SELECT 
       ch.EMPLOYEE_SK
      ,ch.DATAAREA_ID
      ,ch.EMPLOYEE_CD
      ,ch.FIRST_NAME
      ,ch.MIDDLE_NAME
      ,ch.LAST_NAME
      ,ch.WAREHOUSE_NUM
      ,ch.HIRE_DATE
      ,ch.STOCK_CONTROLLER_FLG
      ,ch.WAREHOUSE_EMPLOYEE_FLG
      ,ch.ASSOCIATE_NUM
      ,ch.ASSOCIATE_BIRTH_DATE
      ,ch.SOCIAL_SECURITY_NUM
      ,ch.EMPLOYMENT_TYP
      ,ch.SUPERVISOR_FLG
      ,ch.WORK_SCHEDULE_CD
      ,ch.ASSOCIATE_STATUS_ID
      ,ch.REPORTING_GROUP_CD
      ,ch.EXTRACT_DTM
      ,ch.PK_HASH_SK
      ,ch.EFF_START_DT
      ,ch.EFF_END_DT
      ,ch.ACTIVE_FLAG
      ,ch.CREATED_BATCH_NO
      ,ch.UPDATED_BATCH_NO
      ,ch.CREATED_DT
      ,ch.UPDATED_DT
      ,ch.CREATED_BY
      ,ch.UPDATED_BY
      ,ch.SOURCE_SYSTEM_CD
    FROM CTE_HANA ch
    left join CTE_D365 cd on cd.EMPLOYEE_CD = ch.EMPLOYEE_CD
    where cd.EMPLOYEE_CD is null
    and ch.RN = 1

)
-- Add HASH logic here in the final select

    SELECT DISTINCT
       EMPLOYEE_SK
      ,DATAAREA_ID
      ,EMPLOYEE_CD
      ,FIRST_NAME
      ,MIDDLE_NAME
      ,LAST_NAME
      ,WAREHOUSE_NUM
      ,HIRE_DATE
      ,STOCK_CONTROLLER_FLG
      ,WAREHOUSE_EMPLOYEE_FLG
      ,ASSOCIATE_NUM
      ,ASSOCIATE_BIRTH_DATE
      ,SOCIAL_SECURITY_NUM
      ,EMPLOYMENT_TYP
      ,SUPERVISOR_FLG
      ,WORK_SCHEDULE_CD
      ,ASSOCIATE_STATUS_ID
      ,REPORTING_GROUP_CD
      ,EXTRACT_DTM
      ,PK_HASH_SK
      ,sha2(
        concat_ws('||',
           COALESCE(trim(DATAAREA_ID),'<NULL>')
          ,COALESCE(trim(FIRST_NAME),'<NULL>')
          ,COALESCE(trim(MIDDLE_NAME),'<NULL>')
          ,COALESCE(trim(LAST_NAME),'<NULL>')
          ,COALESCE(trim(WAREHOUSE_NUM),'<NULL>')
          ,COALESCE(trim(HIRE_DATE),'<NULL>')
          ,COALESCE(trim(STOCK_CONTROLLER_FLG),'<NULL>')
          ,COALESCE(trim(WAREHOUSE_EMPLOYEE_FLG),'<NULL>')
          ,COALESCE(trim(ASSOCIATE_NUM),'<NULL>')
          ,COALESCE(trim(ASSOCIATE_BIRTH_DATE),'<NULL>')
          ,COALESCE(trim(SOCIAL_SECURITY_NUM),'<NULL>')
          ,COALESCE(trim(EMPLOYMENT_TYP),'<NULL>')
          ,COALESCE(trim(SUPERVISOR_FLG),'<NULL>')
          ,COALESCE(trim(WORK_SCHEDULE_CD),'<NULL>')
          ,COALESCE(trim(ASSOCIATE_STATUS_ID),'<NULL>')
          ,COALESCE(trim(REPORTING_GROUP_CD),'<NULL>')
          ,COALESCE(trim(EXTRACT_DTM),'<NULL>')
          ,COALESCE(trim(PK_HASH_SK),'<NULL>')
          ,COALESCE(trim(EMPLOYEE_CD),'<NULL>')
          ,COALESCE(trim(ACTIVE_FLAG),'<NULL>')
          ,COALESCE(trim(SOURCE_SYSTEM_CD),'<NULL>')
          ,COALESCE(trim(EFF_START_DT),'<NULL>')
          ,COALESCE(trim(EFF_END_DT),'<NULL>')
            ),
            256) AS EMPLOYEE_HASH_KEY
      ,EFF_START_DT
      ,EFF_END_DT
      ,ACTIVE_FLAG
      ,CREATED_BATCH_NO
      ,UPDATED_BATCH_NO
      ,CREATED_DT
      ,UPDATED_DT
      ,CREATED_BY
      ,UPDATED_BY
      ,SOURCE_SYSTEM_CD
    FROM CTE_FINAL
    where EMPLOYEE_CD is not null
    OR EMPLOYEE_CD <> ''
    -- new line else query wont run