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
CREATE TABLE IF NOT EXISTS lh_cdm_cmn.dim_employee (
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
    create or replace temporary view dim_employee__dbt_tmp as
SELECT DISTINCT
    employee_sk,
    dataarea_id,
    employee_cd,
    first_name,
    middle_name,
    last_name,
    warehouse_num,
    hire_date,
    stock_controller_flg,
    warehouse_employee_flg,
    associate_num,
    associate_birth_date,
    social_security_num,
    employment_typ,
    supervisor_flg,
    work_schedule_cd,
    associate_status_id,
    reporting_group_cd,
    extract_dtm,
    pk_hash_sk,
    employee_hash_key,
    eff_start_dt,
    eff_end_dt,
    active_flag,
    created_batch_no,
    updated_batch_no,
    created_dt,
    updated_dt,
    created_by,
    updated_by,
    source_system_cd
FROM (
    SELECT
        TDE.employee_sk,
        TDE.dataarea_id,
        TDE.employee_cd,
        TDE.first_name,
        TDE.middle_name,
        TDE.last_name,
        TDE.warehouse_num,
        TDE.hire_date,
        TDE.stock_controller_flg,
        TDE.warehouse_employee_flg,
        TDE.associate_num,
        TDE.associate_birth_date,
        TDE.social_security_num,
        TDE.employment_typ,
        TDE.supervisor_flg,
        TDE.work_schedule_cd,
        TDE.associate_status_id,
        TDE.reporting_group_cd,
        TDE.extract_dtm,
        TDE.pk_hash_sk,
        TDE.employee_hash_key,
        TDE.eff_start_dt,
        TDE.eff_end_dt,
        TDE.active_flag,
        TDE.created_batch_no,
        TDE.updated_batch_no,
        CURRENT_TIMESTAMP() AS created_dt,
        CURRENT_TIMESTAMP() AS updated_dt,
        TDE.created_by,
        TDE.updated_by,
        TDE.source_system_cd
    FROM lh_cdm_int.dim_employee_merge TDE
    UNION ALL
    SELECT
        TDE.employee_sk,
        TDE.dataarea_id,
        TDE.employee_cd,
        TDE.first_name,
        TDE.middle_name,
        TDE.last_name,
        TDE.warehouse_num,
        TDE.hire_date,
        TDE.stock_controller_flg,
        TDE.warehouse_employee_flg,
        TDE.associate_num,
        TDE.associate_birth_date,
        TDE.social_security_num,
        TDE.employment_typ,
        TDE.supervisor_flg,
        TDE.work_schedule_cd,
        TDE.associate_status_id,
        TDE.reporting_group_cd,
        TDE.extract_dtm,
        TDE.pk_hash_sk,
        TDE.employee_hash_key,
        CAST(TDE.eff_start_dt AS TIMESTAMP) as eff_start_dt,
        CAST(TDE.eff_end_dt AS TIMESTAMP) as eff_end_dt,
        TDE.active_flag,
        TDE.created_batch_no,
        TDE.updated_batch_no,
        CURRENT_TIMESTAMP() AS created_dt,
        CURRENT_TIMESTAMP() AS updated_dt,
        TDE.created_by,
        TDE.updated_by,
        TDE.source_system_cd
    FROM lh_cdm_int.dim_employee_base TDE
    LEFT JOIN lh_cdm_cmn.dim_employee DE
        ON TDE.employee_sk = DE.employee_sk
    WHERE DE.employee_sk IS NULL
) AS unioned'''

for s in sql.split(';\n'):
    spark.sql(s)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


sql = '''
  merge into lh_cdm_cmn.dim_employee as DBT_INTERNAL_DEST
      using dim_employee__dbt_tmp as DBT_INTERNAL_SOURCE
      on 
                  DBT_INTERNAL_SOURCE.employee_sk = DBT_INTERNAL_DEST.employee_sk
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
# MAGIC CREATE TABLE IF NOT EXISTS lh_cdm_cmn.dim_employee (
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
# MAGIC     create or replace temporary view dim_employee__dbt_tmp as
# MAGIC SELECT DISTINCT
# MAGIC     employee_sk,
# MAGIC     dataarea_id,
# MAGIC     employee_cd,
# MAGIC     first_name,
# MAGIC     middle_name,
# MAGIC     last_name,
# MAGIC     warehouse_num,
# MAGIC     hire_date,
# MAGIC     stock_controller_flg,
# MAGIC     warehouse_employee_flg,
# MAGIC     associate_num,
# MAGIC     associate_birth_date,
# MAGIC     social_security_num,
# MAGIC     employment_typ,
# MAGIC     supervisor_flg,
# MAGIC     work_schedule_cd,
# MAGIC     associate_status_id,
# MAGIC     reporting_group_cd,
# MAGIC     extract_dtm,
# MAGIC     pk_hash_sk,
# MAGIC     employee_hash_key,
# MAGIC     eff_start_dt,
# MAGIC     eff_end_dt,
# MAGIC     active_flag,
# MAGIC     created_batch_no,
# MAGIC     updated_batch_no,
# MAGIC     created_dt,
# MAGIC     updated_dt,
# MAGIC     created_by,
# MAGIC     updated_by,
# MAGIC     source_system_cd
# MAGIC FROM (
# MAGIC     SELECT
# MAGIC         TDE.employee_sk,
# MAGIC         TDE.dataarea_id,
# MAGIC         TDE.employee_cd,
# MAGIC         TDE.first_name,
# MAGIC         TDE.middle_name,
# MAGIC         TDE.last_name,
# MAGIC         TDE.warehouse_num,
# MAGIC         TDE.hire_date,
# MAGIC         TDE.stock_controller_flg,
# MAGIC         TDE.warehouse_employee_flg,
# MAGIC         TDE.associate_num,
# MAGIC         TDE.associate_birth_date,
# MAGIC         TDE.social_security_num,
# MAGIC         TDE.employment_typ,
# MAGIC         TDE.supervisor_flg,
# MAGIC         TDE.work_schedule_cd,
# MAGIC         TDE.associate_status_id,
# MAGIC         TDE.reporting_group_cd,
# MAGIC         TDE.extract_dtm,
# MAGIC         TDE.pk_hash_sk,
# MAGIC         TDE.employee_hash_key,
# MAGIC         TDE.eff_start_dt,
# MAGIC         TDE.eff_end_dt,
# MAGIC         TDE.active_flag,
# MAGIC         TDE.created_batch_no,
# MAGIC         TDE.updated_batch_no,
# MAGIC         CURRENT_TIMESTAMP() AS created_dt,
# MAGIC         CURRENT_TIMESTAMP() AS updated_dt,
# MAGIC         TDE.created_by,
# MAGIC         TDE.updated_by,
# MAGIC         TDE.source_system_cd
# MAGIC     FROM lh_cdm_int.dim_employee_merge TDE
# MAGIC     UNION ALL
# MAGIC     SELECT
# MAGIC         TDE.employee_sk,
# MAGIC         TDE.dataarea_id,
# MAGIC         TDE.employee_cd,
# MAGIC         TDE.first_name,
# MAGIC         TDE.middle_name,
# MAGIC         TDE.last_name,
# MAGIC         TDE.warehouse_num,
# MAGIC         TDE.hire_date,
# MAGIC         TDE.stock_controller_flg,
# MAGIC         TDE.warehouse_employee_flg,
# MAGIC         TDE.associate_num,
# MAGIC         TDE.associate_birth_date,
# MAGIC         TDE.social_security_num,
# MAGIC         TDE.employment_typ,
# MAGIC         TDE.supervisor_flg,
# MAGIC         TDE.work_schedule_cd,
# MAGIC         TDE.associate_status_id,
# MAGIC         TDE.reporting_group_cd,
# MAGIC         TDE.extract_dtm,
# MAGIC         TDE.pk_hash_sk,
# MAGIC         TDE.employee_hash_key,
# MAGIC         CAST(TDE.eff_start_dt AS TIMESTAMP) as eff_start_dt,
# MAGIC         CAST(TDE.eff_end_dt AS TIMESTAMP) as eff_end_dt,
# MAGIC         TDE.active_flag,
# MAGIC         TDE.created_batch_no,
# MAGIC         TDE.updated_batch_no,
# MAGIC         CURRENT_TIMESTAMP() AS created_dt,
# MAGIC         CURRENT_TIMESTAMP() AS updated_dt,
# MAGIC         TDE.created_by,
# MAGIC         TDE.updated_by,
# MAGIC         TDE.source_system_cd
# MAGIC     FROM lh_cdm_int.dim_employee_base TDE
# MAGIC     LEFT JOIN lh_cdm_cmn.dim_employee DE
# MAGIC         ON TDE.employee_sk = DE.employee_sk
# MAGIC     WHERE DE.employee_sk IS NULL
# MAGIC ) AS unioned

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC   merge into lh_cdm_cmn.dim_employee as DBT_INTERNAL_DEST
# MAGIC       using dim_employee__dbt_tmp as DBT_INTERNAL_SOURCE
# MAGIC       on 
# MAGIC                   DBT_INTERNAL_SOURCE.employee_sk = DBT_INTERNAL_DEST.employee_sk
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
