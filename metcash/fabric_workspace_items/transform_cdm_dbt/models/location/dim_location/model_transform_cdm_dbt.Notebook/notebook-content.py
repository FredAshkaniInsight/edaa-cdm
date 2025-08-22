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
        CREATE TABLE IF NOT EXISTS dim_location (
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
  change_hash_key STRING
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
    create or replace temporary view dim_location__dbt_tmp as
SELECT
    TDL.location_sk, 
    TDL.dataarea_id, 
    TDL.bus_pillar_cd, 
    TDL.pillar_state_cd, 
    TDL.branch_num, 
    TDL.branch_short_nm, 
    TDL.warehouse_branch_cd, 
    TDL.division_cd, 
    TDL.distribution_centre_cd, 
    TDL.warehouse_cd, 
    TDL.chamber_nm, 
    TDL.prim_st_line, 
    TDL.prim_locy_nm, 
    TDL.prim_post_cd, 
    TDL.prim_phone_num, 
    TDL.prim_fax_num, 
    TDL.liq_lic_num,
    TDL.invent_site_id, 
    TDL.warehouse_enabled_flag, 
    TDL.is_ndc_warehouse, 
    TDL.is_csd_warehouse,  
    TDL.source_system_cd, 
    TDL.eff_start_dt, 
    TDL.eff_end_dt, 
    TDL.active_flag, 
    TDL.is_deleted,
    TDL.is_current,
    CURRENT_TIMESTAMP() AS created_dt, 
    CURRENT_TIMESTAMP() AS updated_dt, 
    TDL.created_by, 
    TDL.updated_by, 
    TDL.location_hash_key, 
    TDL.change_hash_key
FROM lh_cdm_cmn.dim_location_merge TDL
UNION
SELECT
    TDL.location_sk, 
    TDL.dataarea_id, 
    TDL.bus_pillar_cd, 
    TDL.pillar_state_cd, 
    TDL.branch_num, 
    TDL.branch_short_nm, 
    TDL.warehouse_branch_cd, 
    TDL.division_cd, 
    TDL.distribution_centre_cd, 
    TDL.warehouse_cd, 
    TDL.chamber_nm, 
    TDL.prim_st_line, 
    TDL.prim_locy_nm, 
    TDL.prim_post_cd, 
    TDL.prim_phone_num, 
    TDL.prim_fax_num, 
    TDL.liq_lic_num,
    TDL.invent_site_id, 
    TDL.warehouse_enabled_flag, 
    TDL.is_ndc_warehouse, 
    TDL.is_csd_warehouse,
    TDL.source_system_cd, 
    TDL.eff_start_dt, 
    TDL.eff_end_dt, 
    TDL.active_flag, 
    TDL.is_deleted,
    TDL.is_current,
    CURRENT_TIMESTAMP() AS created_dt, 
    CURRENT_TIMESTAMP() AS updated_dt, 
    TDL.created_by, 
    TDL.updated_by, 
    TDL.location_hash_key, 
    TDL.change_hash_key
FROM lh_cdm_cmn.dim_location_base TDL 
LEFT JOIN lh_cdm_cmn.dim_location DL
    ON TDL.location_sk = DL.location_sk
WHERE DL.location_sk IS NULL'''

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
  merge into lh_cdm_cmn.dim_location as DBT_INTERNAL_DEST
      using dim_location__dbt_tmp as DBT_INTERNAL_SOURCE
      on 
                  DBT_INTERNAL_SOURCE.location_sk = DBT_INTERNAL_DEST.location_sk
      when matched then update set
         * 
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
# MAGIC         CREATE TABLE IF NOT EXISTS dim_location (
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
# MAGIC   change_hash_key STRING
# MAGIC )

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC     create or replace temporary view dim_location__dbt_tmp as
# MAGIC SELECT
# MAGIC     TDL.location_sk, 
# MAGIC     TDL.dataarea_id, 
# MAGIC     TDL.bus_pillar_cd, 
# MAGIC     TDL.pillar_state_cd, 
# MAGIC     TDL.branch_num, 
# MAGIC     TDL.branch_short_nm, 
# MAGIC     TDL.warehouse_branch_cd, 
# MAGIC     TDL.division_cd, 
# MAGIC     TDL.distribution_centre_cd, 
# MAGIC     TDL.warehouse_cd, 
# MAGIC     TDL.chamber_nm, 
# MAGIC     TDL.prim_st_line, 
# MAGIC     TDL.prim_locy_nm, 
# MAGIC     TDL.prim_post_cd, 
# MAGIC     TDL.prim_phone_num, 
# MAGIC     TDL.prim_fax_num, 
# MAGIC     TDL.liq_lic_num,
# MAGIC     TDL.invent_site_id, 
# MAGIC     TDL.warehouse_enabled_flag, 
# MAGIC     TDL.is_ndc_warehouse, 
# MAGIC     TDL.is_csd_warehouse,  
# MAGIC     TDL.source_system_cd, 
# MAGIC     TDL.eff_start_dt, 
# MAGIC     TDL.eff_end_dt, 
# MAGIC     TDL.active_flag, 
# MAGIC     TDL.is_deleted,
# MAGIC     TDL.is_current,
# MAGIC     CURRENT_TIMESTAMP() AS created_dt, 
# MAGIC     CURRENT_TIMESTAMP() AS updated_dt, 
# MAGIC     TDL.created_by, 
# MAGIC     TDL.updated_by, 
# MAGIC     TDL.location_hash_key, 
# MAGIC     TDL.change_hash_key
# MAGIC FROM lh_cdm_cmn.dim_location_merge TDL
# MAGIC UNION
# MAGIC SELECT
# MAGIC     TDL.location_sk, 
# MAGIC     TDL.dataarea_id, 
# MAGIC     TDL.bus_pillar_cd, 
# MAGIC     TDL.pillar_state_cd, 
# MAGIC     TDL.branch_num, 
# MAGIC     TDL.branch_short_nm, 
# MAGIC     TDL.warehouse_branch_cd, 
# MAGIC     TDL.division_cd, 
# MAGIC     TDL.distribution_centre_cd, 
# MAGIC     TDL.warehouse_cd, 
# MAGIC     TDL.chamber_nm, 
# MAGIC     TDL.prim_st_line, 
# MAGIC     TDL.prim_locy_nm, 
# MAGIC     TDL.prim_post_cd, 
# MAGIC     TDL.prim_phone_num, 
# MAGIC     TDL.prim_fax_num, 
# MAGIC     TDL.liq_lic_num,
# MAGIC     TDL.invent_site_id, 
# MAGIC     TDL.warehouse_enabled_flag, 
# MAGIC     TDL.is_ndc_warehouse, 
# MAGIC     TDL.is_csd_warehouse,
# MAGIC     TDL.source_system_cd, 
# MAGIC     TDL.eff_start_dt, 
# MAGIC     TDL.eff_end_dt, 
# MAGIC     TDL.active_flag, 
# MAGIC     TDL.is_deleted,
# MAGIC     TDL.is_current,
# MAGIC     CURRENT_TIMESTAMP() AS created_dt, 
# MAGIC     CURRENT_TIMESTAMP() AS updated_dt, 
# MAGIC     TDL.created_by, 
# MAGIC     TDL.updated_by, 
# MAGIC     TDL.location_hash_key, 
# MAGIC     TDL.change_hash_key
# MAGIC FROM lh_cdm_cmn.dim_location_base TDL 
# MAGIC LEFT JOIN lh_cdm_cmn.dim_location DL
# MAGIC     ON TDL.location_sk = DL.location_sk
# MAGIC WHERE DL.location_sk IS NULL

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC     -- back compat for old kwarg name
# MAGIC   merge into lh_cdm_cmn.dim_location as DBT_INTERNAL_DEST
# MAGIC       using dim_location__dbt_tmp as DBT_INTERNAL_SOURCE
# MAGIC       on 
# MAGIC                   DBT_INTERNAL_SOURCE.location_sk = DBT_INTERNAL_DEST.location_sk
# MAGIC       when matched then update set
# MAGIC          * 
# MAGIC       when not matched then insert *

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }
