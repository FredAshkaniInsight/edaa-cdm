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
        create or replace table lh_cdm_logstc.dim_sub_vendor
      as
SELECT
    SUB_VENDOR_SK            AS sub_vendor_sk,
    PK_HASH_SK               AS pk_hash_sk,
    BRANCH_NUM               AS branch_num,
    SUB_VENDOR_CD            AS sub_vendor_cd,
    SUB_VENDOR_NM            AS sub_vendor_nm,
    BUS_PILLAR_CD            AS bus_pillar_cd,
    MAIN_ADDRESS_LINE_1      AS main_address_line_1,
    MAIN_ADDRESS_LINE_2      AS main_address_line_2,
    MAIN_ADDRESS_SUBURB      AS main_address_suburb,
    MAIN_ADDRESS_STATE_CD    AS main_address_state_cd,
    MAIN_ADDRESS_POST_CD     AS main_address_post_cd,
    PHONE_NUMBER             AS phone_number,
    FAX_NUMBER               AS fax_number,
    VENDOR_WAREHOUSE_CONTACT AS vendor_warehouse_contact,
    PURCHASING_LEAD_TIME     AS purchasing_lead_time,
    BUYER_NUMBER             AS buyer_number,
    EDI_FLAG                 AS edi_flag,
    CREATED_BATCH_NO         AS created_batch_no,
    UPDATED_BATCH_NO         AS updated_batch_no,
    CREATED_DT               AS created_dt,
    UPDATED_DT               AS updated_dt,
    CREATED_BY               AS created_by,
    UPDATED_BY               AS updated_by,
    SOURCE_SYSTEM_CD         AS source_system_cd
FROM lh_cdm_stg.HANA_DIM_SUB_VENDOR'''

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
# MAGIC         create or replace table lh_cdm_logstc.dim_sub_vendor
# MAGIC       as
# MAGIC SELECT
# MAGIC     SUB_VENDOR_SK            AS sub_vendor_sk,
# MAGIC     PK_HASH_SK               AS pk_hash_sk,
# MAGIC     BRANCH_NUM               AS branch_num,
# MAGIC     SUB_VENDOR_CD            AS sub_vendor_cd,
# MAGIC     SUB_VENDOR_NM            AS sub_vendor_nm,
# MAGIC     BUS_PILLAR_CD            AS bus_pillar_cd,
# MAGIC     MAIN_ADDRESS_LINE_1      AS main_address_line_1,
# MAGIC     MAIN_ADDRESS_LINE_2      AS main_address_line_2,
# MAGIC     MAIN_ADDRESS_SUBURB      AS main_address_suburb,
# MAGIC     MAIN_ADDRESS_STATE_CD    AS main_address_state_cd,
# MAGIC     MAIN_ADDRESS_POST_CD     AS main_address_post_cd,
# MAGIC     PHONE_NUMBER             AS phone_number,
# MAGIC     FAX_NUMBER               AS fax_number,
# MAGIC     VENDOR_WAREHOUSE_CONTACT AS vendor_warehouse_contact,
# MAGIC     PURCHASING_LEAD_TIME     AS purchasing_lead_time,
# MAGIC     BUYER_NUMBER             AS buyer_number,
# MAGIC     EDI_FLAG                 AS edi_flag,
# MAGIC     CREATED_BATCH_NO         AS created_batch_no,
# MAGIC     UPDATED_BATCH_NO         AS updated_batch_no,
# MAGIC     CREATED_DT               AS created_dt,
# MAGIC     UPDATED_DT               AS updated_dt,
# MAGIC     CREATED_BY               AS created_by,
# MAGIC     UPDATED_BY               AS updated_by,
# MAGIC     SOURCE_SYSTEM_CD         AS source_system_cd
# MAGIC FROM lh_cdm_stg.HANA_DIM_SUB_VENDOR

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }
