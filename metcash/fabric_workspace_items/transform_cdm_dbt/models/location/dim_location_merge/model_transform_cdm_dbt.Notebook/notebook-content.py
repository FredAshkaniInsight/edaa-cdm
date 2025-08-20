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
        CREATE TABLE IF NOT EXISTS dim_location_merge (
  location_sk LONG, 
  dataarea_id STRING, 
  bus_pillar_cd STRING, 
  pillar_state_cd STRING, 
  branch_num STRING, 
  branch_short_nm STRING, 
  warehouse_branch_cd STRING, 
  division_cd STRING, 
  distribution_centre_cd STRING, 
  warehouse_cd STRING, 
  chamber_nm STRING, 
  prim_st_line STRING, 
  prim_locy_nm STRING, 
  prim_post_cd STRING, 
  prim_phone_num STRING, 
  prim_fax_num STRING, 
  active_flag STRING, 
  liq_lic_num STRING,
  invent_site_id  STRING, 
  warehouse_enabled_flag BOOLEAN, 
  is_ndc_warehouse BOOLEAN, 
  is_csd_warehouse BOOLEAN, 
  source_system_cd STRING, 
  eff_start_dt TIMESTAMP, 
  eff_end_dt TIMESTAMP, 
  is_current BOOLEAN, 
  is_deleted BOOLEAN, 
  created_dt TIMESTAMP, 
  updated_dt TIMESTAMP, 
  created_by STRING, 
  updated_by STRING, 
  location_hash_key STRING, 
  change_hash_key STRING, 
  rn INT 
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
    create or replace temporary view dim_location_merge__dbt_tmp as
SELECT
    SRC.location_sk, 
    SRC.dataarea_id, 
    SRC.bus_pillar_cd, 
    SRC.pillar_state_cd, 
    SRC.branch_num, 
    SRC.branch_short_nm, 
    SRC.warehouse_branch_cd, 
    SRC.division_cd, 
    SRC.distribution_centre_cd, 
    SRC.warehouse_cd, 
    SRC.chamber_nm, 
    SRC.prim_st_line, 
    SRC.prim_locy_nm, 
    SRC.prim_post_cd, 
    SRC.prim_phone_num, 
    SRC.prim_fax_num, 
    SRC.active_flag, 
    SRC.liq_lic_num,
    SRC.invent_site_id, 
    SRC.warehouse_enabled_flag, 
    SRC.is_ndc_warehouse, 
    SRC.is_csd_warehouse,  
    SRC.source_system_cd, 
    SRC.eff_start_dt, 
    SRC.eff_end_dt, 
    SRC.is_current, 
    SRC.is_deleted, 
    SRC.created_dt, 
    SRC.updated_dt, 
    SRC.created_by, 
    SRC.updated_by, 
    SRC.location_hash_key, 
    SRC.change_hash_key, 
    SRC.rn
FROM lh_cdm_cmn.dim_location_base SRC
LEFT JOIN lh_cdm_cmn.dim_location_merge TGT
    ON SRC.branch_num = TGT.branch_num
    AND SRC.location_hash_key = TGT.location_hash_key
    AND SRC.change_hash_key <> TGT.change_hash_key
WHERE SRC.rn = 1'''

for s in sql.split(';\n'):
    spark.sql(s)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


sql = '''
    -- back compat for old kwarg name
  merge into lh_cdm_cmn.dim_location_merge as DBT_INTERNAL_DEST
      using dim_location_merge__dbt_tmp as DBT_INTERNAL_SOURCE
      on 
                  DBT_INTERNAL_SOURCE.branch_num = DBT_INTERNAL_DEST.branch_num
               and 
                  DBT_INTERNAL_SOURCE.location_hash_key = DBT_INTERNAL_DEST.location_hash_key
      when matched then update set
            updated_dt = DBT_INTERNAL_SOURCE.updated_dt,
            active_flag = DBT_INTERNAL_SOURCE.active_flag,
            eff_end_dt = DBT_INTERNAL_SOURCE.eff_end_dt
      when not matched then insert *'''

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
# MAGIC         CREATE TABLE IF NOT EXISTS dim_location_merge (
# MAGIC   location_sk LONG, 
# MAGIC   dataarea_id STRING, 
# MAGIC   bus_pillar_cd STRING, 
# MAGIC   pillar_state_cd STRING, 
# MAGIC   branch_num STRING, 
# MAGIC   branch_short_nm STRING, 
# MAGIC   warehouse_branch_cd STRING, 
# MAGIC   division_cd STRING, 
# MAGIC   distribution_centre_cd STRING, 
# MAGIC   warehouse_cd STRING, 
# MAGIC   chamber_nm STRING, 
# MAGIC   prim_st_line STRING, 
# MAGIC   prim_locy_nm STRING, 
# MAGIC   prim_post_cd STRING, 
# MAGIC   prim_phone_num STRING, 
# MAGIC   prim_fax_num STRING, 
# MAGIC   active_flag STRING, 
# MAGIC   liq_lic_num STRING,
# MAGIC   invent_site_id  STRING, 
# MAGIC   warehouse_enabled_flag BOOLEAN, 
# MAGIC   is_ndc_warehouse BOOLEAN, 
# MAGIC   is_csd_warehouse BOOLEAN, 
# MAGIC   source_system_cd STRING, 
# MAGIC   eff_start_dt TIMESTAMP, 
# MAGIC   eff_end_dt TIMESTAMP, 
# MAGIC   is_current BOOLEAN, 
# MAGIC   is_deleted BOOLEAN, 
# MAGIC   created_dt TIMESTAMP, 
# MAGIC   updated_dt TIMESTAMP, 
# MAGIC   created_by STRING, 
# MAGIC   updated_by STRING, 
# MAGIC   location_hash_key STRING, 
# MAGIC   change_hash_key STRING, 
# MAGIC   rn INT 
# MAGIC )

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC     create or replace temporary view dim_location_merge__dbt_tmp as
# MAGIC SELECT
# MAGIC     SRC.location_sk, 
# MAGIC     SRC.dataarea_id, 
# MAGIC     SRC.bus_pillar_cd, 
# MAGIC     SRC.pillar_state_cd, 
# MAGIC     SRC.branch_num, 
# MAGIC     SRC.branch_short_nm, 
# MAGIC     SRC.warehouse_branch_cd, 
# MAGIC     SRC.division_cd, 
# MAGIC     SRC.distribution_centre_cd, 
# MAGIC     SRC.warehouse_cd, 
# MAGIC     SRC.chamber_nm, 
# MAGIC     SRC.prim_st_line, 
# MAGIC     SRC.prim_locy_nm, 
# MAGIC     SRC.prim_post_cd, 
# MAGIC     SRC.prim_phone_num, 
# MAGIC     SRC.prim_fax_num, 
# MAGIC     SRC.active_flag, 
# MAGIC     SRC.liq_lic_num,
# MAGIC     SRC.invent_site_id, 
# MAGIC     SRC.warehouse_enabled_flag, 
# MAGIC     SRC.is_ndc_warehouse, 
# MAGIC     SRC.is_csd_warehouse,  
# MAGIC     SRC.source_system_cd, 
# MAGIC     SRC.eff_start_dt, 
# MAGIC     SRC.eff_end_dt, 
# MAGIC     SRC.is_current, 
# MAGIC     SRC.is_deleted, 
# MAGIC     SRC.created_dt, 
# MAGIC     SRC.updated_dt, 
# MAGIC     SRC.created_by, 
# MAGIC     SRC.updated_by, 
# MAGIC     SRC.location_hash_key, 
# MAGIC     SRC.change_hash_key, 
# MAGIC     SRC.rn
# MAGIC FROM lh_cdm_cmn.dim_location_base SRC
# MAGIC LEFT JOIN lh_cdm_cmn.dim_location_merge TGT
# MAGIC     ON SRC.branch_num = TGT.branch_num
# MAGIC     AND SRC.location_hash_key = TGT.location_hash_key
# MAGIC     AND SRC.change_hash_key <> TGT.change_hash_key
# MAGIC WHERE SRC.rn = 1

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC     -- back compat for old kwarg name
# MAGIC   merge into lh_cdm_cmn.dim_location_merge as DBT_INTERNAL_DEST
# MAGIC       using dim_location_merge__dbt_tmp as DBT_INTERNAL_SOURCE
# MAGIC       on 
# MAGIC                   DBT_INTERNAL_SOURCE.branch_num = DBT_INTERNAL_DEST.branch_num
# MAGIC                and 
# MAGIC                   DBT_INTERNAL_SOURCE.location_hash_key = DBT_INTERNAL_DEST.location_hash_key
# MAGIC       when matched then update set
# MAGIC             updated_dt = DBT_INTERNAL_SOURCE.updated_dt,
# MAGIC             active_flag = DBT_INTERNAL_SOURCE.active_flag,
# MAGIC             eff_end_dt = DBT_INTERNAL_SOURCE.eff_end_dt
# MAGIC       when not matched then insert *

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }
