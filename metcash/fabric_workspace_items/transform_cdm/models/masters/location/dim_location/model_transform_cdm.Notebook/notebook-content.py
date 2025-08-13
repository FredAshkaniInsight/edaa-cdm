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
# MAGIC         "name": "LH_CDM_CMN",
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
  LOCATION_SK LONG, 
  DATAAREA_ID STRING, 
  BUS_PILLAR_CD STRING, 
  PILLAR_STATE_CD STRING, 
  BRANCH_NUM STRING, 
  BRANCH_SHORT_NM STRING, 
  WAREHOUSE_BRANCH_CD STRING, 
  DIVISION_CD STRING, 
  DISTRIBUTION_CENTRE_CD STRING, 
  WAREHOUSE_CD STRING, 
  CHAMBER_NM STRING, 
  PRIM_ST_LINE STRING, 
  PRIM_LOCY_NM STRING, 
  PRIM_POST_CD STRING, 
  PRIM_PHONE_NUM STRING, 
  PRIM_FAX_NUM STRING, 
  ACTIVE_FLAG STRING, 
  LIQ_LIC_NUM STRING, 
  SOURCE_SYSTEM_CD STRING, 
  EFF_START_DT TIMESTAMP, 
  EFF_END_DT TIMESTAMP, 
  IS_CURRENT BOOLEAN, 
  IS_DELETED BOOLEAN, 
  CREATED_DT TIMESTAMP, 
  UPDATED_DT TIMESTAMP, 
  CREATED_BY STRING, 
  UPDATED_BY STRING, 
  LOCATION_HASH_KEY STRING, 
  CHANGE_HASH_KEY STRING, 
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
        create or replace table LH_CDM_CMN.dim_location
      as
SELECT
    TDL.LOCATION_SK, 
    TDL.DATAAREA_ID, 
    TDL.BUS_PILLAR_CD, 
    TDL.PILLAR_STATE_CD, 
    TDL.BRANCH_NUM, 
    TDL.BRANCH_SHORT_NM, 
    TDL.WAREHOUSE_BRANCH_CD, 
    TDL.DIVISION_CD, 
    TDL.DISTRIBUTION_CENTRE_CD, 
    TDL.WAREHOUSE_CD, 
    TDL.CHAMBER_NM, 
    TDL.PRIM_ST_LINE, 
    TDL.PRIM_LOCY_NM, 
    TDL.PRIM_POST_CD, 
    TDL.PRIM_PHONE_NUM, 
    TDL.PRIM_FAX_NUM, 
    TDL.LIQ_LIC_NUM, 
    TDL.SOURCE_SYSTEM_CD, 
    TDL.EFF_START_DT, 
    TDL.EFF_END_DT, 
    TDL.ACTIVE_FLAG, 
    TDL.IS_DELETED,
    TDL.IS_CURRENT,
    CURRENT_TIMESTAMP() AS CREATED_DT, 
    CURRENT_TIMESTAMP() AS UPDATED_DT, 
    TDL.CREATED_BY, 
    TDL.UPDATED_BY, 
    TDL.LOCATION_HASH_KEY, 
    TDL.CHANGE_HASH_KEY, 
    TDL.rn
FROM LH_CDM_CMN.dim_location_merge TDL
UNION
SELECT
    TDL.LOCATION_SK, 
    TDL.DATAAREA_ID, 
    TDL.BUS_PILLAR_CD, 
    TDL.PILLAR_STATE_CD, 
    TDL.BRANCH_NUM, 
    TDL.BRANCH_SHORT_NM, 
    TDL.WAREHOUSE_BRANCH_CD, 
    TDL.DIVISION_CD, 
    TDL.DISTRIBUTION_CENTRE_CD, 
    TDL.WAREHOUSE_CD, 
    TDL.CHAMBER_NM, 
    TDL.PRIM_ST_LINE, 
    TDL.PRIM_LOCY_NM, 
    TDL.PRIM_POST_CD, 
    TDL.PRIM_PHONE_NUM, 
    TDL.PRIM_FAX_NUM, 
    TDL.LIQ_LIC_NUM, 
    TDL.SOURCE_SYSTEM_CD, 
    TDL.EFF_START_DT, 
    TDL.EFF_END_DT, 
    TDL.ACTIVE_FLAG, 
    TDL.IS_DELETED,
    TDL.IS_CURRENT,
    CURRENT_TIMESTAMP(), 
    CURRENT_TIMESTAMP(), 
    TDL.CREATED_BY, 
    TDL.UPDATED_BY, 
    TDL.lOCATION_HASH_KEY, 
    TDL.CHANGE_HASH_KEY, 
    TDL.rn 
FROM LH_CDM_CMN.dim_location_base TDL 
LEFT JOIN LH_CDM_CMN.dim_location DL
    ON TDL.LOCATION_SK = DL.LOCATION_SK 
WHERE DL.LOCATION_SK IS NULL'''

for s in sql.split(';\n'):
    spark.sql(s)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


sql = '''
        CREATE TABLE IF NOT EXISTS dim_location (
  LOCATION_SK LONG, 
  DATAAREA_ID STRING, 
  BUS_PILLAR_CD STRING, 
  PILLAR_STATE_CD STRING, 
  BRANCH_NUM STRING, 
  BRANCH_SHORT_NM STRING, 
  WAREHOUSE_BRANCH_CD STRING, 
  DIVISION_CD STRING, 
  DISTRIBUTION_CENTRE_CD STRING, 
  WAREHOUSE_CD STRING, 
  CHAMBER_NM STRING, 
  PRIM_ST_LINE STRING, 
  PRIM_LOCY_NM STRING, 
  PRIM_POST_CD STRING, 
  PRIM_PHONE_NUM STRING, 
  PRIM_FAX_NUM STRING, 
  ACTIVE_FLAG STRING, 
  LIQ_LIC_NUM STRING, 
  SOURCE_SYSTEM_CD STRING, 
  EFF_START_DT TIMESTAMP, 
  EFF_END_DT TIMESTAMP, 
  IS_CURRENT BOOLEAN, 
  IS_DELETED BOOLEAN, 
  CREATED_DT TIMESTAMP, 
  UPDATED_DT TIMESTAMP, 
  CREATED_BY STRING, 
  UPDATED_BY STRING, 
  LOCATION_HASH_KEY STRING, 
  CHANGE_HASH_KEY STRING, 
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
        create or replace table LH_CDM_CMN.dim_location
      as
SELECT
    TDL.LOCATION_SK, 
    TDL.DATAAREA_ID, 
    TDL.BUS_PILLAR_CD, 
    TDL.PILLAR_STATE_CD, 
    TDL.BRANCH_NUM, 
    TDL.BRANCH_SHORT_NM, 
    TDL.WAREHOUSE_BRANCH_CD, 
    TDL.DIVISION_CD, 
    TDL.DISTRIBUTION_CENTRE_CD, 
    TDL.WAREHOUSE_CD, 
    TDL.CHAMBER_NM, 
    TDL.PRIM_ST_LINE, 
    TDL.PRIM_LOCY_NM, 
    TDL.PRIM_POST_CD, 
    TDL.PRIM_PHONE_NUM, 
    TDL.PRIM_FAX_NUM, 
    TDL.LIQ_LIC_NUM, 
    TDL.SOURCE_SYSTEM_CD, 
    TDL.EFF_START_DT, 
    TDL.EFF_END_DT, 
    TDL.ACTIVE_FLAG, 
    TDL.IS_DELETED,
    TDL.IS_CURRENT,
    CURRENT_TIMESTAMP() AS CREATED_DT, 
    CURRENT_TIMESTAMP() AS UPDATED_DT, 
    TDL.CREATED_BY, 
    TDL.UPDATED_BY, 
    TDL.LOCATION_HASH_KEY, 
    TDL.CHANGE_HASH_KEY, 
    TDL.rn
FROM LH_CDM_CMN.dim_location_merge TDL
UNION
SELECT
    TDL.LOCATION_SK, 
    TDL.DATAAREA_ID, 
    TDL.BUS_PILLAR_CD, 
    TDL.PILLAR_STATE_CD, 
    TDL.BRANCH_NUM, 
    TDL.BRANCH_SHORT_NM, 
    TDL.WAREHOUSE_BRANCH_CD, 
    TDL.DIVISION_CD, 
    TDL.DISTRIBUTION_CENTRE_CD, 
    TDL.WAREHOUSE_CD, 
    TDL.CHAMBER_NM, 
    TDL.PRIM_ST_LINE, 
    TDL.PRIM_LOCY_NM, 
    TDL.PRIM_POST_CD, 
    TDL.PRIM_PHONE_NUM, 
    TDL.PRIM_FAX_NUM, 
    TDL.LIQ_LIC_NUM, 
    TDL.SOURCE_SYSTEM_CD, 
    TDL.EFF_START_DT, 
    TDL.EFF_END_DT, 
    TDL.ACTIVE_FLAG, 
    TDL.IS_DELETED,
    TDL.IS_CURRENT,
    CURRENT_TIMESTAMP(), 
    CURRENT_TIMESTAMP(), 
    TDL.CREATED_BY, 
    TDL.UPDATED_BY, 
    TDL.lOCATION_HASH_KEY, 
    TDL.CHANGE_HASH_KEY, 
    TDL.rn 
FROM LH_CDM_CMN.dim_location_base TDL 
LEFT JOIN LH_CDM_CMN.dim_location DL
    ON TDL.LOCATION_SK = DL.LOCATION_SK 
WHERE DL.LOCATION_SK IS NULL'''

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
# MAGIC   LOCATION_SK LONG, 
# MAGIC   DATAAREA_ID STRING, 
# MAGIC   BUS_PILLAR_CD STRING, 
# MAGIC   PILLAR_STATE_CD STRING, 
# MAGIC   BRANCH_NUM STRING, 
# MAGIC   BRANCH_SHORT_NM STRING, 
# MAGIC   WAREHOUSE_BRANCH_CD STRING, 
# MAGIC   DIVISION_CD STRING, 
# MAGIC   DISTRIBUTION_CENTRE_CD STRING, 
# MAGIC   WAREHOUSE_CD STRING, 
# MAGIC   CHAMBER_NM STRING, 
# MAGIC   PRIM_ST_LINE STRING, 
# MAGIC   PRIM_LOCY_NM STRING, 
# MAGIC   PRIM_POST_CD STRING, 
# MAGIC   PRIM_PHONE_NUM STRING, 
# MAGIC   PRIM_FAX_NUM STRING, 
# MAGIC   ACTIVE_FLAG STRING, 
# MAGIC   LIQ_LIC_NUM STRING, 
# MAGIC   SOURCE_SYSTEM_CD STRING, 
# MAGIC   EFF_START_DT TIMESTAMP, 
# MAGIC   EFF_END_DT TIMESTAMP, 
# MAGIC   IS_CURRENT BOOLEAN, 
# MAGIC   IS_DELETED BOOLEAN, 
# MAGIC   CREATED_DT TIMESTAMP, 
# MAGIC   UPDATED_DT TIMESTAMP, 
# MAGIC   CREATED_BY STRING, 
# MAGIC   UPDATED_BY STRING, 
# MAGIC   LOCATION_HASH_KEY STRING, 
# MAGIC   CHANGE_HASH_KEY STRING, 
# MAGIC   rn INT 
# MAGIC )

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC         create or replace table LH_CDM_CMN.dim_location
# MAGIC       as
# MAGIC SELECT
# MAGIC     TDL.LOCATION_SK, 
# MAGIC     TDL.DATAAREA_ID, 
# MAGIC     TDL.BUS_PILLAR_CD, 
# MAGIC     TDL.PILLAR_STATE_CD, 
# MAGIC     TDL.BRANCH_NUM, 
# MAGIC     TDL.BRANCH_SHORT_NM, 
# MAGIC     TDL.WAREHOUSE_BRANCH_CD, 
# MAGIC     TDL.DIVISION_CD, 
# MAGIC     TDL.DISTRIBUTION_CENTRE_CD, 
# MAGIC     TDL.WAREHOUSE_CD, 
# MAGIC     TDL.CHAMBER_NM, 
# MAGIC     TDL.PRIM_ST_LINE, 
# MAGIC     TDL.PRIM_LOCY_NM, 
# MAGIC     TDL.PRIM_POST_CD, 
# MAGIC     TDL.PRIM_PHONE_NUM, 
# MAGIC     TDL.PRIM_FAX_NUM, 
# MAGIC     TDL.LIQ_LIC_NUM, 
# MAGIC     TDL.SOURCE_SYSTEM_CD, 
# MAGIC     TDL.EFF_START_DT, 
# MAGIC     TDL.EFF_END_DT, 
# MAGIC     TDL.ACTIVE_FLAG, 
# MAGIC     TDL.IS_DELETED,
# MAGIC     TDL.IS_CURRENT,
# MAGIC     CURRENT_TIMESTAMP() AS CREATED_DT, 
# MAGIC     CURRENT_TIMESTAMP() AS UPDATED_DT, 
# MAGIC     TDL.CREATED_BY, 
# MAGIC     TDL.UPDATED_BY, 
# MAGIC     TDL.LOCATION_HASH_KEY, 
# MAGIC     TDL.CHANGE_HASH_KEY, 
# MAGIC     TDL.rn
# MAGIC FROM LH_CDM_CMN.dim_location_merge TDL
# MAGIC UNION
# MAGIC SELECT
# MAGIC     TDL.LOCATION_SK, 
# MAGIC     TDL.DATAAREA_ID, 
# MAGIC     TDL.BUS_PILLAR_CD, 
# MAGIC     TDL.PILLAR_STATE_CD, 
# MAGIC     TDL.BRANCH_NUM, 
# MAGIC     TDL.BRANCH_SHORT_NM, 
# MAGIC     TDL.WAREHOUSE_BRANCH_CD, 
# MAGIC     TDL.DIVISION_CD, 
# MAGIC     TDL.DISTRIBUTION_CENTRE_CD, 
# MAGIC     TDL.WAREHOUSE_CD, 
# MAGIC     TDL.CHAMBER_NM, 
# MAGIC     TDL.PRIM_ST_LINE, 
# MAGIC     TDL.PRIM_LOCY_NM, 
# MAGIC     TDL.PRIM_POST_CD, 
# MAGIC     TDL.PRIM_PHONE_NUM, 
# MAGIC     TDL.PRIM_FAX_NUM, 
# MAGIC     TDL.LIQ_LIC_NUM, 
# MAGIC     TDL.SOURCE_SYSTEM_CD, 
# MAGIC     TDL.EFF_START_DT, 
# MAGIC     TDL.EFF_END_DT, 
# MAGIC     TDL.ACTIVE_FLAG, 
# MAGIC     TDL.IS_DELETED,
# MAGIC     TDL.IS_CURRENT,
# MAGIC     CURRENT_TIMESTAMP(), 
# MAGIC     CURRENT_TIMESTAMP(), 
# MAGIC     TDL.CREATED_BY, 
# MAGIC     TDL.UPDATED_BY, 
# MAGIC     TDL.lOCATION_HASH_KEY, 
# MAGIC     TDL.CHANGE_HASH_KEY, 
# MAGIC     TDL.rn 
# MAGIC FROM LH_CDM_CMN.dim_location_base TDL 
# MAGIC LEFT JOIN LH_CDM_CMN.dim_location DL
# MAGIC     ON TDL.LOCATION_SK = DL.LOCATION_SK 
# MAGIC WHERE DL.LOCATION_SK IS NULL

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }
