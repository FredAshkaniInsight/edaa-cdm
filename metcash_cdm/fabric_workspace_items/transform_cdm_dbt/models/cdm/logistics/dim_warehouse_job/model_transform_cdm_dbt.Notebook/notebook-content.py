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
        create or replace table lh_cdm_logstc.dim_warehouse_job
      as
SELECT
    JOB_SK               AS job_sk,
    JOB_CD               AS job_cd,
    JOB_DSC              AS job_dsc,
    WORK_ACTIVITY_CD     AS work_activity_cd,
    WORK_ACTIVITY_NM     AS work_activity_nm,
    WORK_FUNCTION_CD     AS work_function_cd,
    WORK_FUNCTION_NM     AS work_function_nm,
    CONTROL_TYPE_CD      AS control_type_cd,
    CONTROL_TYPE_NM      AS control_type_nm,
    WORK_TYPE_CD         AS work_type_cd,
    WORK_TYPE_NM         AS work_type_nm,
    UNPRODUCTIVE_FLG     AS unproductive_flg,
    UNPRODUCTIVE_NM      AS unproductive_nm,
    PAID_TIME_FLG        AS paid_time_flg,
    CREATED_BATCH_NO     AS created_batch_no,
    UPDATED_BATCH_NO     AS updated_batch_no,
    CREATED_DT           AS created_dt,
    UPDATED_DT           AS updated_dt,
    CREATED_BY           AS created_by,
    UPDATED_BY           AS updated_by,
    SOURCE_SYSTEM_CD     AS source_system_cd,
    MACHINE_HOURS_FLG    AS machine_hours_flg,
    REPORTED_JOB_CD      AS reported_job_cd,
    REPORTED_JOB_DSC     AS reported_job_dsc
FROM lh_cdm_stg.HANA_DIM_WAREHOUSE_JOB'''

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
# MAGIC         create or replace table lh_cdm_logstc.dim_warehouse_job
# MAGIC       as
# MAGIC SELECT
# MAGIC     JOB_SK               AS job_sk,
# MAGIC     JOB_CD               AS job_cd,
# MAGIC     JOB_DSC              AS job_dsc,
# MAGIC     WORK_ACTIVITY_CD     AS work_activity_cd,
# MAGIC     WORK_ACTIVITY_NM     AS work_activity_nm,
# MAGIC     WORK_FUNCTION_CD     AS work_function_cd,
# MAGIC     WORK_FUNCTION_NM     AS work_function_nm,
# MAGIC     CONTROL_TYPE_CD      AS control_type_cd,
# MAGIC     CONTROL_TYPE_NM      AS control_type_nm,
# MAGIC     WORK_TYPE_CD         AS work_type_cd,
# MAGIC     WORK_TYPE_NM         AS work_type_nm,
# MAGIC     UNPRODUCTIVE_FLG     AS unproductive_flg,
# MAGIC     UNPRODUCTIVE_NM      AS unproductive_nm,
# MAGIC     PAID_TIME_FLG        AS paid_time_flg,
# MAGIC     CREATED_BATCH_NO     AS created_batch_no,
# MAGIC     UPDATED_BATCH_NO     AS updated_batch_no,
# MAGIC     CREATED_DT           AS created_dt,
# MAGIC     UPDATED_DT           AS updated_dt,
# MAGIC     CREATED_BY           AS created_by,
# MAGIC     UPDATED_BY           AS updated_by,
# MAGIC     SOURCE_SYSTEM_CD     AS source_system_cd,
# MAGIC     MACHINE_HOURS_FLG    AS machine_hours_flg,
# MAGIC     REPORTED_JOB_CD      AS reported_job_cd,
# MAGIC     REPORTED_JOB_DSC     AS reported_job_dsc
# MAGIC FROM lh_cdm_stg.HANA_DIM_WAREHOUSE_JOB

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }
