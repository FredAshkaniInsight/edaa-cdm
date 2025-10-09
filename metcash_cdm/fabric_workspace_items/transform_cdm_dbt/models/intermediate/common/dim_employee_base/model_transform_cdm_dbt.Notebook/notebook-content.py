# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   }
# META }

# MARKDOWN ********************

# [comment]: # (Attach Default Lakehouse Markdown Cell)
# # 📌 Attach Default Lakehouse
# ❗**Note the code in the cell that follows is required to programatically attach the lakehouse and enable the running of spark.sql(). If this cell fails simply restart your session as this cell MUST be the first command executed on session start.**

# CELL ********************

# MAGIC %%configure
# MAGIC {
# MAGIC     "defaultLakehouse": {  
# MAGIC         "name": "lh_cdm_cmn",
# MAGIC     }
# MAGIC }

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# # 📦 Pip
# Pip installs reqired specifically for this template should occur here

# CELL ********************

# No pip installs needed for this notebook

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# # 🔗 Imports

# CELL ********************

from notebookutils import mssparkutils # type: ignore

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# # #️⃣ Functions

# CELL ********************

def pre_execute_notebook(notebook_file):

    try:
        mssparkutils.notebook.run(notebook_file, {{ notebook_timeout }})
        status = 'PreExecute Notebook Executed'
        error = None
    except Exception as e:
        status = 'No PreExecute Notebook Found'
        error = str(e)

    return status

def post_execute_notebook(notebook_file):

    try:
        mssparkutils.notebook.run(notebook_file, {{ notebook_timeout }})
        status = 'PostExecute Notebook Executed'
        error = None
    except Exception as e:
        status = 'No PostExecute Notebook Found'
        error = str(e)

    return status

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# # Pre-Execution Python Script

# MARKDOWN ********************

# # Declare and Execute Pre-Execution Notebook

# CELL ********************

#Read the context of the notebook
notebook_info = mssparkutils.runtime.context

# Extract the currentNotebookName from the dictionary
current_notebook_name = notebook_info.get("currentNotebookName")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Execute Pre-Execute Notebook
preexecute_notebook_name  = current_notebook_name+ ".preexecute"
pre_execute_notebook(preexecute_notebook_name)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# # Declare and Execute SQL Statements

# CELL ********************


sql = '''
        SET spark.sql.legacy.parquet.datetimeRebaseModeInWrite = LEGACY'''

for s in sql.split(';\n'):
    spark.sql(s)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


sql = '''
        SET spark.sql.legacy.parquet.datetimeRebaseModeInRead = LEGACY'''

for s in sql.split(';\n'):
    spark.sql(s)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


sql = '''
CREATE TABLE IF NOT EXISTS lh_cdm_int.dim_employee_base (
          employee_sk BIGINT,
          dataarea_id STRING,
          employee_cd STRING,
          first_name STRING,
          middle_name STRING,
          last_name STRING,
          warehouse_num INT,
          hire_date TIMESTAMP,
          stock_controller_flg STRING,
          warehouse_employee_flg STRING,
          associate_num INT,
          associate_birth_date TIMESTAMP,
          social_security_num STRING,
          employment_typ STRING,
          supervisor_flg STRING,
          work_schedule_cd STRING,
          associate_status_id STRING,
          reporting_group_cd STRING,
          extract_dtm TIMESTAMP,
          pk_hash_sk STRING,
          employee_hash_key STRING,
          eff_start_dt TIMESTAMP,
          eff_end_dt TIMESTAMP,
          active_flag STRING,
          created_batch_no INT,
          updated_batch_no INT,
          created_dt TIMESTAMP,
          updated_dt TIMESTAMP,
          created_by STRING,
          updated_by STRING,
          source_system_cd STRING
      )'''

for s in sql.split(';\n'):
    spark.sql(s)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


sql = '''
    create or replace temporary view dim_employee_base__dbt_tmp as
WITH fabric_seq_start AS (
  SELECT 2000000000 AS FABRICSEQSTART
),
-- Get the current max ID from the target table
current_max_id AS (
  SELECT COALESCE(MAX(EMPLOYEE_SK), 0) AS CurrentMaxId FROM lh_cdm_int.dim_employee_base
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
FROM lh_sc_d365.metvendsitesettingssetup mvss
LEFT JOIN lh_sc_d365.inventbuyergroup  ibg
    ON ibg.group = mvss.itembuyergroupid
    AND mvss.dataareaid = ibg.dataareaid
LEFT JOIN lh_sc_d365.hcmworker hcm
    ON ibg.metorderer = hcm.recid
LEFT JOIN lh_sc_d365.dirpartytable dpt
    ON dpt.recid = hcm.person
LEFT JOIN lh_sc_d365.inventlocation il
    ON il.inventlocationid = mvss.assignedwh
    AND mvss.dataareaid = il.dataareaid
LEFT JOIN lh_sc_d365.met_industrykeysetup miks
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
      FROM lh_cdm_stg.HANA_DIM_EMPLOYEE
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
    LEFT JOIN lh_cdm_int.dim_employee_base dc 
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
    -- new line else query wont run'''

for s in sql.split(';\n'):
    spark.sql(s)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


sql = '''
  merge into lh_cdm_int.dim_employee_base as DBT_INTERNAL_DEST
      using dim_employee_base__dbt_tmp as DBT_INTERNAL_SOURCE
      on 
                  DBT_INTERNAL_SOURCE.employee_cd = DBT_INTERNAL_DEST.employee_cd
               and 
                  DBT_INTERNAL_SOURCE.employee_hash_key = DBT_INTERNAL_DEST.employee_hash_key
               and 
                  DBT_INTERNAL_SOURCE.active_flag = DBT_INTERNAL_DEST.active_flag
      when matched then update set
            employee_sk = DBT_INTERNAL_SOURCE.employee_sk,
            dataarea_id = DBT_INTERNAL_SOURCE.dataarea_id,
            employee_cd = DBT_INTERNAL_SOURCE.employee_cd,
            first_name = DBT_INTERNAL_SOURCE.first_name,
            middle_name = DBT_INTERNAL_SOURCE.middle_name,
            last_name = DBT_INTERNAL_SOURCE.last_name,
            warehouse_num = DBT_INTERNAL_SOURCE.warehouse_num,
            hire_date = DBT_INTERNAL_SOURCE.hire_date,
            stock_controller_flg = DBT_INTERNAL_SOURCE.stock_controller_flg,
            warehouse_employee_flg = DBT_INTERNAL_SOURCE.warehouse_employee_flg,
            associate_num = DBT_INTERNAL_SOURCE.associate_num,
            associate_birth_date = DBT_INTERNAL_SOURCE.associate_birth_date,
            social_security_num = DBT_INTERNAL_SOURCE.social_security_num,
            employment_typ = DBT_INTERNAL_SOURCE.employment_typ,
            supervisor_flg = DBT_INTERNAL_SOURCE.supervisor_flg,
            work_schedule_cd = DBT_INTERNAL_SOURCE.work_schedule_cd,
            associate_status_id = DBT_INTERNAL_SOURCE.associate_status_id,
            reporting_group_cd = DBT_INTERNAL_SOURCE.reporting_group_cd,
            extract_dtm = DBT_INTERNAL_SOURCE.extract_dtm,
            pk_hash_sk = DBT_INTERNAL_SOURCE.pk_hash_sk,
            employee_hash_key = DBT_INTERNAL_SOURCE.employee_hash_key,
            eff_start_dt = DBT_INTERNAL_SOURCE.eff_start_dt,
            eff_end_dt = DBT_INTERNAL_SOURCE.eff_end_dt,
            active_flag = DBT_INTERNAL_SOURCE.active_flag,
            created_batch_no = DBT_INTERNAL_SOURCE.created_batch_no,
            updated_batch_no = DBT_INTERNAL_SOURCE.updated_batch_no,
            created_dt = DBT_INTERNAL_SOURCE.created_dt,
            updated_dt = DBT_INTERNAL_SOURCE.updated_dt,
            created_by = DBT_INTERNAL_SOURCE.created_by,
            updated_by = DBT_INTERNAL_SOURCE.updated_by,
            source_system_cd = DBT_INTERNAL_SOURCE.source_system_cd
      when not matched then insert (employee_sk, dataarea_id, employee_cd, first_name, middle_name, last_name, warehouse_num, hire_date, stock_controller_flg, warehouse_employee_flg, associate_num, associate_birth_date, social_security_num, employment_typ, supervisor_flg, work_schedule_cd, associate_status_id, reporting_group_cd, extract_dtm, pk_hash_sk, employee_hash_key, eff_start_dt, eff_end_dt, active_flag, created_batch_no, updated_batch_no, created_dt, updated_dt, created_by, updated_by, source_system_cd)
      values (DBT_INTERNAL_SOURCE.employee_sk, DBT_INTERNAL_SOURCE.dataarea_id, DBT_INTERNAL_SOURCE.employee_cd, DBT_INTERNAL_SOURCE.first_name, DBT_INTERNAL_SOURCE.middle_name, DBT_INTERNAL_SOURCE.last_name, DBT_INTERNAL_SOURCE.warehouse_num, DBT_INTERNAL_SOURCE.hire_date, DBT_INTERNAL_SOURCE.stock_controller_flg, DBT_INTERNAL_SOURCE.warehouse_employee_flg, DBT_INTERNAL_SOURCE.associate_num, DBT_INTERNAL_SOURCE.associate_birth_date, DBT_INTERNAL_SOURCE.social_security_num, DBT_INTERNAL_SOURCE.employment_typ, DBT_INTERNAL_SOURCE.supervisor_flg, DBT_INTERNAL_SOURCE.work_schedule_cd, DBT_INTERNAL_SOURCE.associate_status_id, DBT_INTERNAL_SOURCE.reporting_group_cd, DBT_INTERNAL_SOURCE.extract_dtm, DBT_INTERNAL_SOURCE.pk_hash_sk, DBT_INTERNAL_SOURCE.employee_hash_key, DBT_INTERNAL_SOURCE.eff_start_dt, DBT_INTERNAL_SOURCE.eff_end_dt, DBT_INTERNAL_SOURCE.active_flag, DBT_INTERNAL_SOURCE.created_batch_no, DBT_INTERNAL_SOURCE.updated_batch_no, DBT_INTERNAL_SOURCE.created_dt, DBT_INTERNAL_SOURCE.updated_dt, DBT_INTERNAL_SOURCE.created_by, DBT_INTERNAL_SOURCE.updated_by, DBT_INTERNAL_SOURCE.source_system_cd)'''

for s in sql.split(';\n'):
    spark.sql(s)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# # 🛑 Execution Stop

# CELL ********************

# Execute Post-Execute Notebook
postexecute_notebook_name  = current_notebook_name + ".postexecute"
post_execute_notebook(postexecute_notebook_name)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

#Exit to prevent spark sql debug cell running 
mssparkutils.notebook.exit("value string")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# # SPARK SQL Cells for Debugging

# CELL ********************

# MAGIC %%sql
# MAGIC         SET spark.sql.legacy.parquet.datetimeRebaseModeInWrite = LEGACY

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC         SET spark.sql.legacy.parquet.datetimeRebaseModeInRead = LEGACY

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC CREATE TABLE IF NOT EXISTS lh_cdm_int.dim_employee_base (
# MAGIC           employee_sk BIGINT,
# MAGIC           dataarea_id STRING,
# MAGIC           employee_cd STRING,
# MAGIC           first_name STRING,
# MAGIC           middle_name STRING,
# MAGIC           last_name STRING,
# MAGIC           warehouse_num INT,
# MAGIC           hire_date TIMESTAMP,
# MAGIC           stock_controller_flg STRING,
# MAGIC           warehouse_employee_flg STRING,
# MAGIC           associate_num INT,
# MAGIC           associate_birth_date TIMESTAMP,
# MAGIC           social_security_num STRING,
# MAGIC           employment_typ STRING,
# MAGIC           supervisor_flg STRING,
# MAGIC           work_schedule_cd STRING,
# MAGIC           associate_status_id STRING,
# MAGIC           reporting_group_cd STRING,
# MAGIC           extract_dtm TIMESTAMP,
# MAGIC           pk_hash_sk STRING,
# MAGIC           employee_hash_key STRING,
# MAGIC           eff_start_dt TIMESTAMP,
# MAGIC           eff_end_dt TIMESTAMP,
# MAGIC           active_flag STRING,
# MAGIC           created_batch_no INT,
# MAGIC           updated_batch_no INT,
# MAGIC           created_dt TIMESTAMP,
# MAGIC           updated_dt TIMESTAMP,
# MAGIC           created_by STRING,
# MAGIC           updated_by STRING,
# MAGIC           source_system_cd STRING
# MAGIC       )

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC     create or replace temporary view dim_employee_base__dbt_tmp as
# MAGIC WITH fabric_seq_start AS (
# MAGIC   SELECT 2000000000 AS FABRICSEQSTART
# MAGIC ),
# MAGIC -- Get the current max ID from the target table
# MAGIC current_max_id AS (
# MAGIC   SELECT COALESCE(MAX(EMPLOYEE_SK), 0) AS CurrentMaxId FROM lh_cdm_int.dim_employee_base
# MAGIC ),
# MAGIC new_max_id AS (
# MAGIC   SELECT 
# MAGIC     CASE 
# MAGIC       WHEN c.CurrentMaxId < f.FABRICSEQSTART THEN f.FABRICSEQSTART
# MAGIC       ELSE c.CurrentMaxId 
# MAGIC     END AS NewMaxId
# MAGIC   FROM current_max_id c
# MAGIC   CROSS JOIN fabric_seq_start f
# MAGIC ),
# MAGIC CTE_D365 AS (
# MAGIC   SELECT DISTINCT
# MAGIC      NULL AS EMPLOYEE_SK,
# MAGIC     mvss.dataareaid AS DATAAREA_ID,
# MAGIC     CONCAT(
# MAGIC         miks.met_businesspillar,
# MAGIC         mvss.assignedwh,
# MAGIC         mvss.itembuyergroupid
# MAGIC     ) AS EMPLOYEE_CD,
# MAGIC     dpt.name AS FIRST_NAME,
# MAGIC     NULL AS MIDDLE_NAME,
# MAGIC     NULL AS LAST_NAME,
# MAGIC     NULL AS WAREHOUSE_NUM,
# MAGIC     NULL AS HIRE_DATE,
# MAGIC     NULL AS STOCK_CONTROLLER_FLG,
# MAGIC     NULL AS WAREHOUSE_EMPLOYEE_FLG,
# MAGIC     NULL AS ASSOCIATE_NUM,
# MAGIC     NULL AS ASSOCIATE_BIRTH_DATE,
# MAGIC     NULL AS SOCIAL_SECURITY_NUM,
# MAGIC     NULL AS EMPLOYMENT_TYP,
# MAGIC     NULL AS SUPERVISOR_FLG,
# MAGIC     NULL AS WORK_SCHEDULE_CD,
# MAGIC     NULL AS ASSOCIATE_STATUS_ID,
# MAGIC     NULL AS REPORTING_GROUP_CD,
# MAGIC     NULL AS EXTRACT_DTM,
# MAGIC     NULL AS PK_HASH_SK,
# MAGIC     CAST('1900-01-01' AS TIMESTAMP) AS EFF_START_DT,
# MAGIC     CAST('9999-12-31' AS TIMESTAMP) AS EFF_END_DT,
# MAGIC     'Y' AS ACTIVE_FLAG,
# MAGIC     NULL AS CREATED_BATCH_NO,
# MAGIC     NULL AS UPDATED_BATCH_NO,
# MAGIC     NULL AS CREATED_DT,
# MAGIC     NULL AS UPDATED_DT,
# MAGIC     NULL AS CREATED_BY,
# MAGIC     NULL AS UPDATED_BY,
# MAGIC     20 AS SOURCE_SYSTEM_CD
# MAGIC FROM lh_sc_d365.metvendsitesettingssetup mvss
# MAGIC LEFT JOIN lh_sc_d365.inventbuyergroup  ibg
# MAGIC     ON ibg.group = mvss.itembuyergroupid
# MAGIC     AND mvss.dataareaid = ibg.dataareaid
# MAGIC LEFT JOIN lh_sc_d365.hcmworker hcm
# MAGIC     ON ibg.metorderer = hcm.recid
# MAGIC LEFT JOIN lh_sc_d365.dirpartytable dpt
# MAGIC     ON dpt.recid = hcm.person
# MAGIC LEFT JOIN lh_sc_d365.inventlocation il
# MAGIC     ON il.inventlocationid = mvss.assignedwh
# MAGIC     AND mvss.dataareaid = il.dataareaid
# MAGIC LEFT JOIN lh_sc_d365.met_industrykeysetup miks
# MAGIC     ON miks.met_industrykey = il.metwhsubentity
# MAGIC WHERE mvss.dataareaid in (1000, 2000 )
# MAGIC     AND mvss.IsDelete IS NULL
# MAGIC ), 
# MAGIC -- SELECT COUNT(*) FROM CTE_D365        -- 1253
# MAGIC CTE_HANA AS (
# MAGIC    SELECT EMPLOYEE_SK
# MAGIC       ,NULL AS DATAAREA_ID
# MAGIC       ,EMPLOYEE_CD
# MAGIC       ,FIRST_NAME
# MAGIC       ,MIDDLE_NAME
# MAGIC       ,LAST_NAME
# MAGIC       ,WAREHOUSE_NUM
# MAGIC       ,HIRE_DATE
# MAGIC       ,STOCK_CONTROLLER_FLG
# MAGIC       ,WAREHOUSE_EMPLOYEE_FLG
# MAGIC       ,ASSOCIATE_NUM
# MAGIC       ,ASSOCIATE_BIRTH_DATE
# MAGIC       ,SOCIAL_SECURITY_NUM
# MAGIC       ,EMPLOYMENT_TYP
# MAGIC       ,SUPERVISOR_FLG
# MAGIC       ,WORK_SCHEDULE_CD
# MAGIC       ,ASSOCIATE_STATUS_ID
# MAGIC       ,REPORTING_GROUP_CD
# MAGIC       ,EXTRACT_DTM
# MAGIC       ,PK_HASH_SK
# MAGIC       ,CAST('1900-01-01' AS TIMESTAMP) AS EFF_START_DT
# MAGIC       ,CAST('9999-12-31' AS TIMESTAMP) AS EFF_END_DT
# MAGIC       ,'Y' AS ACTIVE_FLAG
# MAGIC       ,CREATED_BATCH_NO
# MAGIC       ,UPDATED_BATCH_NO
# MAGIC       ,CREATED_DT
# MAGIC       ,UPDATED_DT
# MAGIC       ,CREATED_BY
# MAGIC       ,UPDATED_BY
# MAGIC       ,SOURCE_SYSTEM_CD
# MAGIC       ,ROW_NUMBER() OVER(PARTITION BY EMPLOYEE_CD ORDER BY EMPLOYEE_SK DESC) AS RN
# MAGIC       FROM lh_cdm_stg.HANA_DIM_EMPLOYEE
# MAGIC )
# MAGIC -- SELECT COUNT(*) FROM CTE_HANA       --32936
# MAGIC , 
# MAGIC CTE_FINAL AS (
# MAGIC     -- New Employees created in D365
# MAGIC     SELECT 
# MAGIC      ROW_NUMBER() OVER ( ORDER BY (SELECT NULL)) + (SELECT NewMaxId FROM new_max_id) AS EMPLOYEE_SK
# MAGIC      ,d.DATAAREA_ID
# MAGIC      ,d.EMPLOYEE_CD
# MAGIC      ,d.FIRST_NAME
# MAGIC      ,d.MIDDLE_NAME
# MAGIC      ,d.LAST_NAME
# MAGIC      ,d.WAREHOUSE_NUM
# MAGIC      ,d.HIRE_DATE
# MAGIC      ,d.STOCK_CONTROLLER_FLG
# MAGIC      ,d.WAREHOUSE_EMPLOYEE_FLG
# MAGIC      ,d.ASSOCIATE_NUM
# MAGIC      ,d.ASSOCIATE_BIRTH_DATE
# MAGIC      ,d.SOCIAL_SECURITY_NUM
# MAGIC      ,d.EMPLOYMENT_TYP
# MAGIC      ,d.SUPERVISOR_FLG
# MAGIC      ,d.WORK_SCHEDULE_CD
# MAGIC      ,d.ASSOCIATE_STATUS_ID
# MAGIC      ,d.REPORTING_GROUP_CD
# MAGIC      ,d.EXTRACT_DTM
# MAGIC      ,d.PK_HASH_SK
# MAGIC      ,d.EFF_START_DT
# MAGIC      ,d.EFF_END_DT
# MAGIC      ,d.ACTIVE_FLAG
# MAGIC      ,d.CREATED_BATCH_NO
# MAGIC      ,d.UPDATED_BATCH_NO
# MAGIC      ,d.CREATED_DT
# MAGIC      ,d.UPDATED_DT
# MAGIC      ,d.CREATED_BY
# MAGIC      ,d.UPDATED_BY
# MAGIC      ,d.SOURCE_SYSTEM_CD
# MAGIC     FROM CTE_D365 d
# MAGIC     LEFT JOIN CTE_HANA h 
# MAGIC     ON d.EMPLOYEE_CD = h.EMPLOYEE_CD
# MAGIC     LEFT JOIN lh_cdm_int.dim_employee_base dc 
# MAGIC     ON d.EMPLOYEE_CD = dc.EMPLOYEE_CD
# MAGIC     WHERE h.EMPLOYEE_CD is null AND dc.EMPLOYEE_CD is null
# MAGIC     UNION ALL
# MAGIC     -- Enriching data from D365
# MAGIC     SELECT 
# MAGIC       COALESCE(d1.EMPLOYEE_SK,h1.EMPLOYEE_SK) AS EMPLOYEE_SK
# MAGIC      ,COALESCE(d1.DATAAREA_ID,h1.DATAAREA_ID) AS DATAAREA_ID
# MAGIC      ,d1.EMPLOYEE_CD AS EMPLOYEE_CD
# MAGIC      ,COALESCE(d1.FIRST_NAME,h1.FIRST_NAME) AS FIRST_NAME
# MAGIC      ,h1.MIDDLE_NAME
# MAGIC      ,h1.LAST_NAME
# MAGIC      ,h1.WAREHOUSE_NUM
# MAGIC      ,h1.HIRE_DATE
# MAGIC      ,h1.STOCK_CONTROLLER_FLG
# MAGIC      ,h1.WAREHOUSE_EMPLOYEE_FLG
# MAGIC      ,h1.ASSOCIATE_NUM
# MAGIC      ,h1.ASSOCIATE_BIRTH_DATE
# MAGIC      ,h1.SOCIAL_SECURITY_NUM
# MAGIC      ,h1.EMPLOYMENT_TYP
# MAGIC      ,h1.SUPERVISOR_FLG
# MAGIC      ,h1.WORK_SCHEDULE_CD
# MAGIC      ,h1.ASSOCIATE_STATUS_ID
# MAGIC      ,h1.REPORTING_GROUP_CD
# MAGIC      ,h1.EXTRACT_DTM
# MAGIC      ,h1.PK_HASH_SK
# MAGIC      ,h1.EFF_START_DT
# MAGIC      ,h1.EFF_END_DT
# MAGIC      ,h1.ACTIVE_FLAG
# MAGIC      ,h1.CREATED_BATCH_NO
# MAGIC      ,h1.UPDATED_BATCH_NO
# MAGIC      ,h1.CREATED_DT
# MAGIC      ,h1.UPDATED_DT
# MAGIC      ,h1.CREATED_BY
# MAGIC      ,h1.UPDATED_BY
# MAGIC      ,h1.SOURCE_SYSTEM_CD
# MAGIC     FROM CTE_D365 d1
# MAGIC     INNER JOIN (SELECT * FROM CTE_HANA WHERE SOURCE_SYSTEM_CD = 1 and RN = 1) h1 
# MAGIC     ON IFNULL(d1.EMPLOYEE_CD,'') = IFNULL(h1.EMPLOYEE_CD,'')
# MAGIC     UNION ALL
# MAGIC     -- Employees exits ONLY in HANA
# MAGIC     SELECT 
# MAGIC        ch.EMPLOYEE_SK
# MAGIC       ,ch.DATAAREA_ID
# MAGIC       ,ch.EMPLOYEE_CD
# MAGIC       ,ch.FIRST_NAME
# MAGIC       ,ch.MIDDLE_NAME
# MAGIC       ,ch.LAST_NAME
# MAGIC       ,ch.WAREHOUSE_NUM
# MAGIC       ,ch.HIRE_DATE
# MAGIC       ,ch.STOCK_CONTROLLER_FLG
# MAGIC       ,ch.WAREHOUSE_EMPLOYEE_FLG
# MAGIC       ,ch.ASSOCIATE_NUM
# MAGIC       ,ch.ASSOCIATE_BIRTH_DATE
# MAGIC       ,ch.SOCIAL_SECURITY_NUM
# MAGIC       ,ch.EMPLOYMENT_TYP
# MAGIC       ,ch.SUPERVISOR_FLG
# MAGIC       ,ch.WORK_SCHEDULE_CD
# MAGIC       ,ch.ASSOCIATE_STATUS_ID
# MAGIC       ,ch.REPORTING_GROUP_CD
# MAGIC       ,ch.EXTRACT_DTM
# MAGIC       ,ch.PK_HASH_SK
# MAGIC       ,ch.EFF_START_DT
# MAGIC       ,ch.EFF_END_DT
# MAGIC       ,ch.ACTIVE_FLAG
# MAGIC       ,ch.CREATED_BATCH_NO
# MAGIC       ,ch.UPDATED_BATCH_NO
# MAGIC       ,ch.CREATED_DT
# MAGIC       ,ch.UPDATED_DT
# MAGIC       ,ch.CREATED_BY
# MAGIC       ,ch.UPDATED_BY
# MAGIC       ,ch.SOURCE_SYSTEM_CD
# MAGIC     FROM CTE_HANA ch
# MAGIC     left join CTE_D365 cd on cd.EMPLOYEE_CD = ch.EMPLOYEE_CD
# MAGIC     where cd.EMPLOYEE_CD is null
# MAGIC     and ch.RN = 1
# MAGIC )
# MAGIC -- Add HASH logic here in the final select
# MAGIC     SELECT DISTINCT
# MAGIC        EMPLOYEE_SK
# MAGIC       ,DATAAREA_ID
# MAGIC       ,EMPLOYEE_CD
# MAGIC       ,FIRST_NAME
# MAGIC       ,MIDDLE_NAME
# MAGIC       ,LAST_NAME
# MAGIC       ,WAREHOUSE_NUM
# MAGIC       ,HIRE_DATE
# MAGIC       ,STOCK_CONTROLLER_FLG
# MAGIC       ,WAREHOUSE_EMPLOYEE_FLG
# MAGIC       ,ASSOCIATE_NUM
# MAGIC       ,ASSOCIATE_BIRTH_DATE
# MAGIC       ,SOCIAL_SECURITY_NUM
# MAGIC       ,EMPLOYMENT_TYP
# MAGIC       ,SUPERVISOR_FLG
# MAGIC       ,WORK_SCHEDULE_CD
# MAGIC       ,ASSOCIATE_STATUS_ID
# MAGIC       ,REPORTING_GROUP_CD
# MAGIC       ,EXTRACT_DTM
# MAGIC       ,PK_HASH_SK
# MAGIC       ,sha2(
# MAGIC         concat_ws('||',
# MAGIC            COALESCE(trim(DATAAREA_ID),'<NULL>')
# MAGIC           ,COALESCE(trim(FIRST_NAME),'<NULL>')
# MAGIC           ,COALESCE(trim(MIDDLE_NAME),'<NULL>')
# MAGIC           ,COALESCE(trim(LAST_NAME),'<NULL>')
# MAGIC           ,COALESCE(trim(WAREHOUSE_NUM),'<NULL>')
# MAGIC           ,COALESCE(trim(HIRE_DATE),'<NULL>')
# MAGIC           ,COALESCE(trim(STOCK_CONTROLLER_FLG),'<NULL>')
# MAGIC           ,COALESCE(trim(WAREHOUSE_EMPLOYEE_FLG),'<NULL>')
# MAGIC           ,COALESCE(trim(ASSOCIATE_NUM),'<NULL>')
# MAGIC           ,COALESCE(trim(ASSOCIATE_BIRTH_DATE),'<NULL>')
# MAGIC           ,COALESCE(trim(SOCIAL_SECURITY_NUM),'<NULL>')
# MAGIC           ,COALESCE(trim(EMPLOYMENT_TYP),'<NULL>')
# MAGIC           ,COALESCE(trim(SUPERVISOR_FLG),'<NULL>')
# MAGIC           ,COALESCE(trim(WORK_SCHEDULE_CD),'<NULL>')
# MAGIC           ,COALESCE(trim(ASSOCIATE_STATUS_ID),'<NULL>')
# MAGIC           ,COALESCE(trim(REPORTING_GROUP_CD),'<NULL>')
# MAGIC           ,COALESCE(trim(EXTRACT_DTM),'<NULL>')
# MAGIC           ,COALESCE(trim(PK_HASH_SK),'<NULL>')
# MAGIC           ,COALESCE(trim(EMPLOYEE_CD),'<NULL>')
# MAGIC           ,COALESCE(trim(ACTIVE_FLAG),'<NULL>')
# MAGIC           ,COALESCE(trim(SOURCE_SYSTEM_CD),'<NULL>')
# MAGIC           ,COALESCE(trim(EFF_START_DT),'<NULL>')
# MAGIC           ,COALESCE(trim(EFF_END_DT),'<NULL>')
# MAGIC             ),
# MAGIC             256) AS EMPLOYEE_HASH_KEY
# MAGIC       ,EFF_START_DT
# MAGIC       ,EFF_END_DT
# MAGIC       ,ACTIVE_FLAG
# MAGIC       ,CREATED_BATCH_NO
# MAGIC       ,UPDATED_BATCH_NO
# MAGIC       ,CREATED_DT
# MAGIC       ,UPDATED_DT
# MAGIC       ,CREATED_BY
# MAGIC       ,UPDATED_BY
# MAGIC       ,SOURCE_SYSTEM_CD
# MAGIC     FROM CTE_FINAL
# MAGIC     where EMPLOYEE_CD is not null
# MAGIC     OR EMPLOYEE_CD <> ''
# MAGIC     -- new line else query wont run

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC   merge into lh_cdm_int.dim_employee_base as DBT_INTERNAL_DEST
# MAGIC       using dim_employee_base__dbt_tmp as DBT_INTERNAL_SOURCE
# MAGIC       on 
# MAGIC                   DBT_INTERNAL_SOURCE.employee_cd = DBT_INTERNAL_DEST.employee_cd
# MAGIC                and 
# MAGIC                   DBT_INTERNAL_SOURCE.employee_hash_key = DBT_INTERNAL_DEST.employee_hash_key
# MAGIC                and 
# MAGIC                   DBT_INTERNAL_SOURCE.active_flag = DBT_INTERNAL_DEST.active_flag
# MAGIC       when matched then update set
# MAGIC             employee_sk = DBT_INTERNAL_SOURCE.employee_sk,
# MAGIC             dataarea_id = DBT_INTERNAL_SOURCE.dataarea_id,
# MAGIC             employee_cd = DBT_INTERNAL_SOURCE.employee_cd,
# MAGIC             first_name = DBT_INTERNAL_SOURCE.first_name,
# MAGIC             middle_name = DBT_INTERNAL_SOURCE.middle_name,
# MAGIC             last_name = DBT_INTERNAL_SOURCE.last_name,
# MAGIC             warehouse_num = DBT_INTERNAL_SOURCE.warehouse_num,
# MAGIC             hire_date = DBT_INTERNAL_SOURCE.hire_date,
# MAGIC             stock_controller_flg = DBT_INTERNAL_SOURCE.stock_controller_flg,
# MAGIC             warehouse_employee_flg = DBT_INTERNAL_SOURCE.warehouse_employee_flg,
# MAGIC             associate_num = DBT_INTERNAL_SOURCE.associate_num,
# MAGIC             associate_birth_date = DBT_INTERNAL_SOURCE.associate_birth_date,
# MAGIC             social_security_num = DBT_INTERNAL_SOURCE.social_security_num,
# MAGIC             employment_typ = DBT_INTERNAL_SOURCE.employment_typ,
# MAGIC             supervisor_flg = DBT_INTERNAL_SOURCE.supervisor_flg,
# MAGIC             work_schedule_cd = DBT_INTERNAL_SOURCE.work_schedule_cd,
# MAGIC             associate_status_id = DBT_INTERNAL_SOURCE.associate_status_id,
# MAGIC             reporting_group_cd = DBT_INTERNAL_SOURCE.reporting_group_cd,
# MAGIC             extract_dtm = DBT_INTERNAL_SOURCE.extract_dtm,
# MAGIC             pk_hash_sk = DBT_INTERNAL_SOURCE.pk_hash_sk,
# MAGIC             employee_hash_key = DBT_INTERNAL_SOURCE.employee_hash_key,
# MAGIC             eff_start_dt = DBT_INTERNAL_SOURCE.eff_start_dt,
# MAGIC             eff_end_dt = DBT_INTERNAL_SOURCE.eff_end_dt,
# MAGIC             active_flag = DBT_INTERNAL_SOURCE.active_flag,
# MAGIC             created_batch_no = DBT_INTERNAL_SOURCE.created_batch_no,
# MAGIC             updated_batch_no = DBT_INTERNAL_SOURCE.updated_batch_no,
# MAGIC             created_dt = DBT_INTERNAL_SOURCE.created_dt,
# MAGIC             updated_dt = DBT_INTERNAL_SOURCE.updated_dt,
# MAGIC             created_by = DBT_INTERNAL_SOURCE.created_by,
# MAGIC             updated_by = DBT_INTERNAL_SOURCE.updated_by,
# MAGIC             source_system_cd = DBT_INTERNAL_SOURCE.source_system_cd
# MAGIC       when not matched then insert (employee_sk, dataarea_id, employee_cd, first_name, middle_name, last_name, warehouse_num, hire_date, stock_controller_flg, warehouse_employee_flg, associate_num, associate_birth_date, social_security_num, employment_typ, supervisor_flg, work_schedule_cd, associate_status_id, reporting_group_cd, extract_dtm, pk_hash_sk, employee_hash_key, eff_start_dt, eff_end_dt, active_flag, created_batch_no, updated_batch_no, created_dt, updated_dt, created_by, updated_by, source_system_cd)
# MAGIC       values (DBT_INTERNAL_SOURCE.employee_sk, DBT_INTERNAL_SOURCE.dataarea_id, DBT_INTERNAL_SOURCE.employee_cd, DBT_INTERNAL_SOURCE.first_name, DBT_INTERNAL_SOURCE.middle_name, DBT_INTERNAL_SOURCE.last_name, DBT_INTERNAL_SOURCE.warehouse_num, DBT_INTERNAL_SOURCE.hire_date, DBT_INTERNAL_SOURCE.stock_controller_flg, DBT_INTERNAL_SOURCE.warehouse_employee_flg, DBT_INTERNAL_SOURCE.associate_num, DBT_INTERNAL_SOURCE.associate_birth_date, DBT_INTERNAL_SOURCE.social_security_num, DBT_INTERNAL_SOURCE.employment_typ, DBT_INTERNAL_SOURCE.supervisor_flg, DBT_INTERNAL_SOURCE.work_schedule_cd, DBT_INTERNAL_SOURCE.associate_status_id, DBT_INTERNAL_SOURCE.reporting_group_cd, DBT_INTERNAL_SOURCE.extract_dtm, DBT_INTERNAL_SOURCE.pk_hash_sk, DBT_INTERNAL_SOURCE.employee_hash_key, DBT_INTERNAL_SOURCE.eff_start_dt, DBT_INTERNAL_SOURCE.eff_end_dt, DBT_INTERNAL_SOURCE.active_flag, DBT_INTERNAL_SOURCE.created_batch_no, DBT_INTERNAL_SOURCE.updated_batch_no, DBT_INTERNAL_SOURCE.created_dt, DBT_INTERNAL_SOURCE.updated_dt, DBT_INTERNAL_SOURCE.created_by, DBT_INTERNAL_SOURCE.updated_by, DBT_INTERNAL_SOURCE.source_system_cd)

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }
