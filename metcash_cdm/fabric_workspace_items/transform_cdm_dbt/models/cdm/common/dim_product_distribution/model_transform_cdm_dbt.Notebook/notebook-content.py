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
        create or replace table lh_cdm_cmn.dim_product_distribution
      as
WITH hana_dim_product_distribution AS (
    SELECT *
    FROM lh_cdm_stg.HANA_DIM_PRODUCT_DISTRIBUTION
)
SELECT
    product_sk,
    product_code,
    product_description,
    segment_head_of_trade,
    segment_trading_manager,
    category_manager,
    category_manager_name,
    msc_section_code,
    msc_section_name,
    msc_dept_code,
    msc_dept_name,
    msc_category_code,
    msc_category_name,
    msc_commodity_code,
    msc_commodity_name,
    msc_sub_commodity_code,
    msc_sub_commodity_name,
    pillar_state_code,
    subrange_cd,
    subrange_name,
    tobacco_flag,
    corporate_brand_type
FROM hana_dim_product_distribution'''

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
# MAGIC         create or replace table lh_cdm_cmn.dim_product_distribution
# MAGIC       as
# MAGIC WITH hana_dim_product_distribution AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_cdm_stg.HANA_DIM_PRODUCT_DISTRIBUTION
# MAGIC )
# MAGIC SELECT
# MAGIC     product_sk,
# MAGIC     product_code,
# MAGIC     product_description,
# MAGIC     segment_head_of_trade,
# MAGIC     segment_trading_manager,
# MAGIC     category_manager,
# MAGIC     category_manager_name,
# MAGIC     msc_section_code,
# MAGIC     msc_section_name,
# MAGIC     msc_dept_code,
# MAGIC     msc_dept_name,
# MAGIC     msc_category_code,
# MAGIC     msc_category_name,
# MAGIC     msc_commodity_code,
# MAGIC     msc_commodity_name,
# MAGIC     msc_sub_commodity_code,
# MAGIC     msc_sub_commodity_name,
# MAGIC     pillar_state_code,
# MAGIC     subrange_cd,
# MAGIC     subrange_name,
# MAGIC     tobacco_flag,
# MAGIC     corporate_brand_type
# MAGIC FROM hana_dim_product_distribution

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }
