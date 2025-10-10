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
CREATE TABLE IF NOT EXISTS lh_cdm_int.dim_employee_merge (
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
    create or replace temporary view dim_employee_merge__dbt_tmp as
SELECT
    SRC.employee_sk,
    SRC.dataarea_id,
    SRC.employee_cd,
    SRC.first_name,
    SRC.middle_name,
    SRC.last_name,
    SRC.warehouse_num,
    SRC.hire_date,
    SRC.stock_controller_flg,
    SRC.warehouse_employee_flg,
    SRC.associate_num,
    SRC.associate_birth_date,
    SRC.social_security_num,
    SRC.employment_typ,
    SRC.supervisor_flg,
    SRC.work_schedule_cd,
    SRC.associate_status_id,
    SRC.reporting_group_cd,
    SRC.extract_dtm,
    SRC.pk_hash_sk,
    SRC.employee_hash_key,
    SRC.eff_start_dt,
    SRC.eff_end_dt,
    SRC.active_flag,
    SRC.created_batch_no,
    SRC.updated_batch_no,
    SRC.created_dt,
    SRC.updated_dt,
    SRC.created_by,
    SRC.updated_by,
    SRC.source_system_cd
FROM lh_cdm_int.dim_employee_base SRC
LEFT JOIN lh_cdm_int.dim_employee_merge TGT
    ON SRC.employee_cd = TGT.employee_cd
    AND SRC.employee_hash_key <> TGT.employee_hash_key'''

for s in sql.split(';\n'):
    spark.sql(s)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


sql = '''
  merge into lh_cdm_int.dim_employee_merge as DBT_INTERNAL_DEST
      using dim_employee_merge__dbt_tmp as DBT_INTERNAL_SOURCE
      on 
                  DBT_INTERNAL_SOURCE.employee_cd = DBT_INTERNAL_DEST.employee_cd
               and 
                  DBT_INTERNAL_SOURCE.employee_hash_key = DBT_INTERNAL_DEST.employee_hash_key
      when matched then update set
            updated_dt = DBT_INTERNAL_SOURCE.updated_dt,
            active_flag = DBT_INTERNAL_SOURCE.active_flag,
            eff_end_dt = DBT_INTERNAL_SOURCE.eff_end_dt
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
# MAGIC CREATE TABLE IF NOT EXISTS lh_cdm_int.dim_employee_merge (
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
# MAGIC     create or replace temporary view dim_employee_merge__dbt_tmp as
# MAGIC SELECT
# MAGIC     SRC.employee_sk,
# MAGIC     SRC.dataarea_id,
# MAGIC     SRC.employee_cd,
# MAGIC     SRC.first_name,
# MAGIC     SRC.middle_name,
# MAGIC     SRC.last_name,
# MAGIC     SRC.warehouse_num,
# MAGIC     SRC.hire_date,
# MAGIC     SRC.stock_controller_flg,
# MAGIC     SRC.warehouse_employee_flg,
# MAGIC     SRC.associate_num,
# MAGIC     SRC.associate_birth_date,
# MAGIC     SRC.social_security_num,
# MAGIC     SRC.employment_typ,
# MAGIC     SRC.supervisor_flg,
# MAGIC     SRC.work_schedule_cd,
# MAGIC     SRC.associate_status_id,
# MAGIC     SRC.reporting_group_cd,
# MAGIC     SRC.extract_dtm,
# MAGIC     SRC.pk_hash_sk,
# MAGIC     SRC.employee_hash_key,
# MAGIC     SRC.eff_start_dt,
# MAGIC     SRC.eff_end_dt,
# MAGIC     SRC.active_flag,
# MAGIC     SRC.created_batch_no,
# MAGIC     SRC.updated_batch_no,
# MAGIC     SRC.created_dt,
# MAGIC     SRC.updated_dt,
# MAGIC     SRC.created_by,
# MAGIC     SRC.updated_by,
# MAGIC     SRC.source_system_cd
# MAGIC FROM lh_cdm_int.dim_employee_base SRC
# MAGIC LEFT JOIN lh_cdm_int.dim_employee_merge TGT
# MAGIC     ON SRC.employee_cd = TGT.employee_cd
# MAGIC     AND SRC.employee_hash_key <> TGT.employee_hash_key

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC   merge into lh_cdm_int.dim_employee_merge as DBT_INTERNAL_DEST
# MAGIC       using dim_employee_merge__dbt_tmp as DBT_INTERNAL_SOURCE
# MAGIC       on 
# MAGIC                   DBT_INTERNAL_SOURCE.employee_cd = DBT_INTERNAL_DEST.employee_cd
# MAGIC                and 
# MAGIC                   DBT_INTERNAL_SOURCE.employee_hash_key = DBT_INTERNAL_DEST.employee_hash_key
# MAGIC       when matched then update set
# MAGIC             updated_dt = DBT_INTERNAL_SOURCE.updated_dt,
# MAGIC             active_flag = DBT_INTERNAL_SOURCE.active_flag,
# MAGIC             eff_end_dt = DBT_INTERNAL_SOURCE.eff_end_dt
# MAGIC       when not matched then insert (employee_sk, dataarea_id, employee_cd, first_name, middle_name, last_name, warehouse_num, hire_date, stock_controller_flg, warehouse_employee_flg, associate_num, associate_birth_date, social_security_num, employment_typ, supervisor_flg, work_schedule_cd, associate_status_id, reporting_group_cd, extract_dtm, pk_hash_sk, employee_hash_key, eff_start_dt, eff_end_dt, active_flag, created_batch_no, updated_batch_no, created_dt, updated_dt, created_by, updated_by, source_system_cd)
# MAGIC       values (DBT_INTERNAL_SOURCE.employee_sk, DBT_INTERNAL_SOURCE.dataarea_id, DBT_INTERNAL_SOURCE.employee_cd, DBT_INTERNAL_SOURCE.first_name, DBT_INTERNAL_SOURCE.middle_name, DBT_INTERNAL_SOURCE.last_name, DBT_INTERNAL_SOURCE.warehouse_num, DBT_INTERNAL_SOURCE.hire_date, DBT_INTERNAL_SOURCE.stock_controller_flg, DBT_INTERNAL_SOURCE.warehouse_employee_flg, DBT_INTERNAL_SOURCE.associate_num, DBT_INTERNAL_SOURCE.associate_birth_date, DBT_INTERNAL_SOURCE.social_security_num, DBT_INTERNAL_SOURCE.employment_typ, DBT_INTERNAL_SOURCE.supervisor_flg, DBT_INTERNAL_SOURCE.work_schedule_cd, DBT_INTERNAL_SOURCE.associate_status_id, DBT_INTERNAL_SOURCE.reporting_group_cd, DBT_INTERNAL_SOURCE.extract_dtm, DBT_INTERNAL_SOURCE.pk_hash_sk, DBT_INTERNAL_SOURCE.employee_hash_key, DBT_INTERNAL_SOURCE.eff_start_dt, DBT_INTERNAL_SOURCE.eff_end_dt, DBT_INTERNAL_SOURCE.active_flag, DBT_INTERNAL_SOURCE.created_batch_no, DBT_INTERNAL_SOURCE.updated_batch_no, DBT_INTERNAL_SOURCE.created_dt, DBT_INTERNAL_SOURCE.updated_dt, DBT_INTERNAL_SOURCE.created_by, DBT_INTERNAL_SOURCE.updated_by, DBT_INTERNAL_SOURCE.source_system_cd)

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }
