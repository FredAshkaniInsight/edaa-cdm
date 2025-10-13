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
CREATE TABLE IF NOT EXISTS lh_cdm_dmplan.fct_skuspecifications (
          product_sk BIGINT,
          location_sk BIGINT,
          processdate INT,
          loc STRING,
          item STRING,
          discdate INT,
          effdate INT,
          plannerid STRING,
          managerid STRING,
          newlineind INT,
          planconfirmstart INT,
          planconfirmend INT,
          planconfirmreasoncode STRING,
          createddt TIMESTAMP,
          updateddt TIMESTAMP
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
    create or replace temporary view fct_skuspecifications__dbt_tmp as
SELECT
    Product_sk            AS product_sk,
    Location_sk           AS location_sk,
    ProcessDate           AS processdate,
    Loc                   AS loc,
    Item                  AS item,
    DiscDate              AS discdate,
    EffDate               AS effdate,
    PlannerID             AS plannerid,
    ManagerID             AS managerid,
    NewLineInd            AS newlineind,
    PlanConfirmStart      AS planconfirmstart,
    PlanConfirmEnd        AS planconfirmend,
    PlanConfirmReasonCode AS planconfirmreasoncode,
    CreatedDt             AS createddt,
    UpdatedDt             AS updateddt
FROM lh_cdm_stg.BY_FCT_SkuSpecifications'''

for s in sql.split(';\n'):
    spark.sql(s)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


sql = '''
  merge into lh_cdm_dmplan.fct_skuspecifications as DBT_INTERNAL_DEST
      using fct_skuspecifications__dbt_tmp as DBT_INTERNAL_SOURCE
      on 
                  DBT_INTERNAL_SOURCE.item = DBT_INTERNAL_DEST.item
               and 
                  DBT_INTERNAL_SOURCE.loc = DBT_INTERNAL_DEST.loc
               and 
                  DBT_INTERNAL_SOURCE.processdate = DBT_INTERNAL_DEST.processdate
               and 
                  DBT_INTERNAL_SOURCE.updateddt = DBT_INTERNAL_DEST.updateddt
      when matched then update set
            product_sk = DBT_INTERNAL_SOURCE.product_sk,
            location_sk = DBT_INTERNAL_SOURCE.location_sk,
            processdate = DBT_INTERNAL_SOURCE.processdate,
            loc = DBT_INTERNAL_SOURCE.loc,
            item = DBT_INTERNAL_SOURCE.item,
            discdate = DBT_INTERNAL_SOURCE.discdate,
            effdate = DBT_INTERNAL_SOURCE.effdate,
            plannerid = DBT_INTERNAL_SOURCE.plannerid,
            managerid = DBT_INTERNAL_SOURCE.managerid,
            newlineind = DBT_INTERNAL_SOURCE.newlineind,
            planconfirmstart = DBT_INTERNAL_SOURCE.planconfirmstart,
            planconfirmend = DBT_INTERNAL_SOURCE.planconfirmend,
            planconfirmreasoncode = DBT_INTERNAL_SOURCE.planconfirmreasoncode,
            createddt = DBT_INTERNAL_SOURCE.createddt,
            updateddt = DBT_INTERNAL_SOURCE.updateddt
      when not matched then insert (product_sk, location_sk, processdate, loc, item, discdate, effdate, plannerid, managerid, newlineind, planconfirmstart, planconfirmend, planconfirmreasoncode, createddt, updateddt)
      values (DBT_INTERNAL_SOURCE.product_sk, DBT_INTERNAL_SOURCE.location_sk, DBT_INTERNAL_SOURCE.processdate, DBT_INTERNAL_SOURCE.loc, DBT_INTERNAL_SOURCE.item, DBT_INTERNAL_SOURCE.discdate, DBT_INTERNAL_SOURCE.effdate, DBT_INTERNAL_SOURCE.plannerid, DBT_INTERNAL_SOURCE.managerid, DBT_INTERNAL_SOURCE.newlineind, DBT_INTERNAL_SOURCE.planconfirmstart, DBT_INTERNAL_SOURCE.planconfirmend, DBT_INTERNAL_SOURCE.planconfirmreasoncode, DBT_INTERNAL_SOURCE.createddt, DBT_INTERNAL_SOURCE.updateddt)'''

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
# MAGIC CREATE TABLE IF NOT EXISTS lh_cdm_dmplan.fct_skuspecifications (
# MAGIC           product_sk BIGINT,
# MAGIC           location_sk BIGINT,
# MAGIC           processdate INT,
# MAGIC           loc STRING,
# MAGIC           item STRING,
# MAGIC           discdate INT,
# MAGIC           effdate INT,
# MAGIC           plannerid STRING,
# MAGIC           managerid STRING,
# MAGIC           newlineind INT,
# MAGIC           planconfirmstart INT,
# MAGIC           planconfirmend INT,
# MAGIC           planconfirmreasoncode STRING,
# MAGIC           createddt TIMESTAMP,
# MAGIC           updateddt TIMESTAMP
# MAGIC       )

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC     create or replace temporary view fct_skuspecifications__dbt_tmp as
# MAGIC SELECT
# MAGIC     Product_sk            AS product_sk,
# MAGIC     Location_sk           AS location_sk,
# MAGIC     ProcessDate           AS processdate,
# MAGIC     Loc                   AS loc,
# MAGIC     Item                  AS item,
# MAGIC     DiscDate              AS discdate,
# MAGIC     EffDate               AS effdate,
# MAGIC     PlannerID             AS plannerid,
# MAGIC     ManagerID             AS managerid,
# MAGIC     NewLineInd            AS newlineind,
# MAGIC     PlanConfirmStart      AS planconfirmstart,
# MAGIC     PlanConfirmEnd        AS planconfirmend,
# MAGIC     PlanConfirmReasonCode AS planconfirmreasoncode,
# MAGIC     CreatedDt             AS createddt,
# MAGIC     UpdatedDt             AS updateddt
# MAGIC FROM lh_cdm_stg.BY_FCT_SkuSpecifications

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC   merge into lh_cdm_dmplan.fct_skuspecifications as DBT_INTERNAL_DEST
# MAGIC       using fct_skuspecifications__dbt_tmp as DBT_INTERNAL_SOURCE
# MAGIC       on 
# MAGIC                   DBT_INTERNAL_SOURCE.item = DBT_INTERNAL_DEST.item
# MAGIC                and 
# MAGIC                   DBT_INTERNAL_SOURCE.loc = DBT_INTERNAL_DEST.loc
# MAGIC                and 
# MAGIC                   DBT_INTERNAL_SOURCE.processdate = DBT_INTERNAL_DEST.processdate
# MAGIC                and 
# MAGIC                   DBT_INTERNAL_SOURCE.updateddt = DBT_INTERNAL_DEST.updateddt
# MAGIC       when matched then update set
# MAGIC             product_sk = DBT_INTERNAL_SOURCE.product_sk,
# MAGIC             location_sk = DBT_INTERNAL_SOURCE.location_sk,
# MAGIC             processdate = DBT_INTERNAL_SOURCE.processdate,
# MAGIC             loc = DBT_INTERNAL_SOURCE.loc,
# MAGIC             item = DBT_INTERNAL_SOURCE.item,
# MAGIC             discdate = DBT_INTERNAL_SOURCE.discdate,
# MAGIC             effdate = DBT_INTERNAL_SOURCE.effdate,
# MAGIC             plannerid = DBT_INTERNAL_SOURCE.plannerid,
# MAGIC             managerid = DBT_INTERNAL_SOURCE.managerid,
# MAGIC             newlineind = DBT_INTERNAL_SOURCE.newlineind,
# MAGIC             planconfirmstart = DBT_INTERNAL_SOURCE.planconfirmstart,
# MAGIC             planconfirmend = DBT_INTERNAL_SOURCE.planconfirmend,
# MAGIC             planconfirmreasoncode = DBT_INTERNAL_SOURCE.planconfirmreasoncode,
# MAGIC             createddt = DBT_INTERNAL_SOURCE.createddt,
# MAGIC             updateddt = DBT_INTERNAL_SOURCE.updateddt
# MAGIC       when not matched then insert (product_sk, location_sk, processdate, loc, item, discdate, effdate, plannerid, managerid, newlineind, planconfirmstart, planconfirmend, planconfirmreasoncode, createddt, updateddt)
# MAGIC       values (DBT_INTERNAL_SOURCE.product_sk, DBT_INTERNAL_SOURCE.location_sk, DBT_INTERNAL_SOURCE.processdate, DBT_INTERNAL_SOURCE.loc, DBT_INTERNAL_SOURCE.item, DBT_INTERNAL_SOURCE.discdate, DBT_INTERNAL_SOURCE.effdate, DBT_INTERNAL_SOURCE.plannerid, DBT_INTERNAL_SOURCE.managerid, DBT_INTERNAL_SOURCE.newlineind, DBT_INTERNAL_SOURCE.planconfirmstart, DBT_INTERNAL_SOURCE.planconfirmend, DBT_INTERNAL_SOURCE.planconfirmreasoncode, DBT_INTERNAL_SOURCE.createddt, DBT_INTERNAL_SOURCE.updateddt)

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }
