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
        create or replace table lh_cdm_margin.fct_sales_beer_direct
      as
WITH hana_fct_sales_beer_direct AS (
    SELECT *
    FROM lh_cdm_stg.HANA_FCT_SALES_BEER_DIRECT
)
SELECT 
    brew_id,
    customer_sk,
    branch_sk,
    product_sk,
    supplier_sk,
    invoice_date_sk,
    pk_hash_sk,
    customer_cd,
    product_cd,
    branch_num,
    supplier_cd,
    bnr_group_cd,
    state_cd,
    store_id,
    sku_num,
    sku_nm,
    product_strength_cd,
    product_strength_nm,
    product_category,
    product_sub_category,
    apn,
    litres_per_unit,
    container_pack_nm,
    license_num,
    customer_id,
    store_account,
    customer_sort_nm,
    delivery_address_line_1,
    delivery_address_line_2,
    delivery_suburb,
    delivery_post_cd,
    delivery_state,
    buying_group_nm,
    invoice_num,
    invoice_line,
    calendar_dt,
    invoice_units,
    invoice_litres,
    line_value_excl_gst,
    wine_equalisation_tax,
    line_value_excl_gst_wet,
    created_batch_no,
    updated_batch_no,
    created_dt,
    updated_dt,
    created_by,
    updated_by,
    source_system_cd
FROM hana_fct_sales_beer_direct'''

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
# MAGIC         create or replace table lh_cdm_margin.fct_sales_beer_direct
# MAGIC       as
# MAGIC WITH hana_fct_sales_beer_direct AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_cdm_stg.HANA_FCT_SALES_BEER_DIRECT
# MAGIC )
# MAGIC SELECT 
# MAGIC     brew_id,
# MAGIC     customer_sk,
# MAGIC     branch_sk,
# MAGIC     product_sk,
# MAGIC     supplier_sk,
# MAGIC     invoice_date_sk,
# MAGIC     pk_hash_sk,
# MAGIC     customer_cd,
# MAGIC     product_cd,
# MAGIC     branch_num,
# MAGIC     supplier_cd,
# MAGIC     bnr_group_cd,
# MAGIC     state_cd,
# MAGIC     store_id,
# MAGIC     sku_num,
# MAGIC     sku_nm,
# MAGIC     product_strength_cd,
# MAGIC     product_strength_nm,
# MAGIC     product_category,
# MAGIC     product_sub_category,
# MAGIC     apn,
# MAGIC     litres_per_unit,
# MAGIC     container_pack_nm,
# MAGIC     license_num,
# MAGIC     customer_id,
# MAGIC     store_account,
# MAGIC     customer_sort_nm,
# MAGIC     delivery_address_line_1,
# MAGIC     delivery_address_line_2,
# MAGIC     delivery_suburb,
# MAGIC     delivery_post_cd,
# MAGIC     delivery_state,
# MAGIC     buying_group_nm,
# MAGIC     invoice_num,
# MAGIC     invoice_line,
# MAGIC     calendar_dt,
# MAGIC     invoice_units,
# MAGIC     invoice_litres,
# MAGIC     line_value_excl_gst,
# MAGIC     wine_equalisation_tax,
# MAGIC     line_value_excl_gst_wet,
# MAGIC     created_batch_no,
# MAGIC     updated_batch_no,
# MAGIC     created_dt,
# MAGIC     updated_dt,
# MAGIC     created_by,
# MAGIC     updated_by,
# MAGIC     source_system_cd
# MAGIC FROM hana_fct_sales_beer_direct

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }
