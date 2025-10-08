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
        create or replace table lh_cdm_cmn.dim_retail_location
      as
WITH dim_retail_location AS (
    SELECT *
    FROM lh_cdm_stg.HANA_DIM_RETAIL_LOCATION
)
SELECT
    retail_location_sk,
    pk_hash_key,
    retail_location_cd,
    retail_location_nm,
    retail_pillar_state_cd,
    retail_location_type_cd,
    retail_location_type_desc,
    store_location_cd,
    store_channel_cd,
    store_type_cd,
    store_retail_m2_range_cd,
    competition_list_nm,
    retail_sales_range_group_cd,
    store_benchmark_group_cd,
    store_id,
    source_system_cd,
    extract_dtm,
    rec_hash_key,
    country_cd,
    comp_cd,
    mn_comp_cd,
    bus_pillar_cd,
    created_batch_no,
    upd_batch_no,
    created_dt,
    updated_dt,
    created_by,
    updated_by
FROM dim_retail_location'''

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
# MAGIC         create or replace table lh_cdm_cmn.dim_retail_location
# MAGIC       as
# MAGIC WITH dim_retail_location AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_cdm_stg.HANA_DIM_RETAIL_LOCATION
# MAGIC )
# MAGIC SELECT
# MAGIC     retail_location_sk,
# MAGIC     pk_hash_key,
# MAGIC     retail_location_cd,
# MAGIC     retail_location_nm,
# MAGIC     retail_pillar_state_cd,
# MAGIC     retail_location_type_cd,
# MAGIC     retail_location_type_desc,
# MAGIC     store_location_cd,
# MAGIC     store_channel_cd,
# MAGIC     store_type_cd,
# MAGIC     store_retail_m2_range_cd,
# MAGIC     competition_list_nm,
# MAGIC     retail_sales_range_group_cd,
# MAGIC     store_benchmark_group_cd,
# MAGIC     store_id,
# MAGIC     source_system_cd,
# MAGIC     extract_dtm,
# MAGIC     rec_hash_key,
# MAGIC     country_cd,
# MAGIC     comp_cd,
# MAGIC     mn_comp_cd,
# MAGIC     bus_pillar_cd,
# MAGIC     created_batch_no,
# MAGIC     upd_batch_no,
# MAGIC     created_dt,
# MAGIC     updated_dt,
# MAGIC     created_by,
# MAGIC     updated_by
# MAGIC FROM dim_retail_location

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }
