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
        create or replace table lh_cdm_cmn.ref_ffjitmbp_itm_whs_bal
      as
WITH src_pe_ffjitmbp_itm_whs_bal AS (
    SELECT *
    FROM lh_cdm_stg.SRC_PE_FFJITMBP_ITM_WHS_BAL
)
SELECT
    ffjcmpn,
    ffjdivn,
    ffjdptn,
    ffjitmn,
    ffjwhsn,
    ffjdtem,
    ffjdsdt,
    ffjdadc,
    ffjcdte,
    ffjzhhd,
    ffjsupi,
    ffjqohh,
    ffjqobc,
    ffjcstz,
    ffjduta,
    ffjpcki,
    ffjwtiw,
    ffjvndn,
    ffjbuyn,
    ffjarcd,
    source_extract_dtm,
    is_delete_flag,
    is_current_flag
FROM src_pe_ffjitmbp_itm_whs_bal'''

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
# MAGIC         create or replace table lh_cdm_cmn.ref_ffjitmbp_itm_whs_bal
# MAGIC       as
# MAGIC WITH src_pe_ffjitmbp_itm_whs_bal AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_cdm_stg.SRC_PE_FFJITMBP_ITM_WHS_BAL
# MAGIC )
# MAGIC SELECT
# MAGIC     ffjcmpn,
# MAGIC     ffjdivn,
# MAGIC     ffjdptn,
# MAGIC     ffjitmn,
# MAGIC     ffjwhsn,
# MAGIC     ffjdtem,
# MAGIC     ffjdsdt,
# MAGIC     ffjdadc,
# MAGIC     ffjcdte,
# MAGIC     ffjzhhd,
# MAGIC     ffjsupi,
# MAGIC     ffjqohh,
# MAGIC     ffjqobc,
# MAGIC     ffjcstz,
# MAGIC     ffjduta,
# MAGIC     ffjpcki,
# MAGIC     ffjwtiw,
# MAGIC     ffjvndn,
# MAGIC     ffjbuyn,
# MAGIC     ffjarcd,
# MAGIC     source_extract_dtm,
# MAGIC     is_delete_flag,
# MAGIC     is_current_flag
# MAGIC FROM src_pe_ffjitmbp_itm_whs_bal

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }
