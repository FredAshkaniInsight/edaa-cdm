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
        create or replace table lh_cdm_cmn.ref_stibo_locationitem
      as
WITH ref_stibo_locationitem AS (
    SELECT *
    FROM lh_cdm_stg.Ref_STIBO_LocationItem
)
SELECT
    id,
    name,
    attr_itemnumber,
    attr_loc_pillar,
    attr_loc_state,
    attr_loc_location,
    attr_fullitemdescription,
    attr_itemdescription,
    attr_itemdelete_status,
    attr_packsize,
    attr_outergtin,
    attr_innergtin,
    attr_consumergtin,
    buy_from_supplier_id,
    buy_from_supplier_name,
    attr_item_consumer_pack_form,
    attr_firstpromobrochure_ind,
    attr_firstpromodate,
    attr_item_inner_pack_form,
    attr_item_inner_pack_mat,
    attr_item_outer_pack_form,
    attr_item_outer_pack_mat,
    CASE 
        WHEN attr_targetinstoredate < '1900-01-01' THEN DATE('1900-01-01') -- Ancient timestamps in this field example '0020-10-30'
        ELSE attr_targetinstoredate
    END AS attr_targetinstoredate,
    attr_underbondproduct_ind,
    attr_masterbuyingpack,
    attr_isgs1item,
    attr_childtype,
    attr_releasedate,
    createddate
FROM ref_stibo_locationitem'''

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
# MAGIC         create or replace table lh_cdm_cmn.ref_stibo_locationitem
# MAGIC       as
# MAGIC WITH ref_stibo_locationitem AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_cdm_stg.Ref_STIBO_LocationItem
# MAGIC )
# MAGIC SELECT
# MAGIC     id,
# MAGIC     name,
# MAGIC     attr_itemnumber,
# MAGIC     attr_loc_pillar,
# MAGIC     attr_loc_state,
# MAGIC     attr_loc_location,
# MAGIC     attr_fullitemdescription,
# MAGIC     attr_itemdescription,
# MAGIC     attr_itemdelete_status,
# MAGIC     attr_packsize,
# MAGIC     attr_outergtin,
# MAGIC     attr_innergtin,
# MAGIC     attr_consumergtin,
# MAGIC     buy_from_supplier_id,
# MAGIC     buy_from_supplier_name,
# MAGIC     attr_item_consumer_pack_form,
# MAGIC     attr_firstpromobrochure_ind,
# MAGIC     attr_firstpromodate,
# MAGIC     attr_item_inner_pack_form,
# MAGIC     attr_item_inner_pack_mat,
# MAGIC     attr_item_outer_pack_form,
# MAGIC     attr_item_outer_pack_mat,
# MAGIC     CASE 
# MAGIC         WHEN attr_targetinstoredate < '1900-01-01' THEN DATE('1900-01-01') -- Ancient timestamps in this field example '0020-10-30'
# MAGIC         ELSE attr_targetinstoredate
# MAGIC     END AS attr_targetinstoredate,
# MAGIC     attr_underbondproduct_ind,
# MAGIC     attr_masterbuyingpack,
# MAGIC     attr_isgs1item,
# MAGIC     attr_childtype,
# MAGIC     attr_releasedate,
# MAGIC     createddate
# MAGIC FROM ref_stibo_locationitem

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }
