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
        create or replace table lh_cdm_cmn.dim_supplier_denorm
      as
WITH hana_dim_supplier_denorm AS (
    SELECT *
    FROM lh_cdm_stg.HANA_DIM_SUPPLIER_DENORM
)
SELECT 
  supplier_sk,
  supplier_cd,
  bus_pillar_cd,
  pillar_state_cd,
  supplier_nm,
  sa_cd,
  sa_nm,
  super_vendor_cd,
  super_vendor_nm,
  royal_supp_ind,
  edi_cd,
  edi_optn_ind,
  outbnd_po_ind,
  po_func_ack_ind,
  inbnd_po_ack_ind,
  adv_shp_ind,
  inbnd_inv_ind,
  etrade_ind,
  expr_rcpt_ind,
  cds_sup_reg_num,
  buyer_num,
  parent_company_nm,
  payment_days
FROM hana_dim_supplier_denorm'''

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
# MAGIC         create or replace table lh_cdm_cmn.dim_supplier_denorm
# MAGIC       as
# MAGIC WITH hana_dim_supplier_denorm AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_cdm_stg.HANA_DIM_SUPPLIER_DENORM
# MAGIC )
# MAGIC SELECT 
# MAGIC   supplier_sk,
# MAGIC   supplier_cd,
# MAGIC   bus_pillar_cd,
# MAGIC   pillar_state_cd,
# MAGIC   supplier_nm,
# MAGIC   sa_cd,
# MAGIC   sa_nm,
# MAGIC   super_vendor_cd,
# MAGIC   super_vendor_nm,
# MAGIC   royal_supp_ind,
# MAGIC   edi_cd,
# MAGIC   edi_optn_ind,
# MAGIC   outbnd_po_ind,
# MAGIC   po_func_ack_ind,
# MAGIC   inbnd_po_ack_ind,
# MAGIC   adv_shp_ind,
# MAGIC   inbnd_inv_ind,
# MAGIC   etrade_ind,
# MAGIC   expr_rcpt_ind,
# MAGIC   cds_sup_reg_num,
# MAGIC   buyer_num,
# MAGIC   parent_company_nm,
# MAGIC   payment_days
# MAGIC FROM hana_dim_supplier_denorm

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }
