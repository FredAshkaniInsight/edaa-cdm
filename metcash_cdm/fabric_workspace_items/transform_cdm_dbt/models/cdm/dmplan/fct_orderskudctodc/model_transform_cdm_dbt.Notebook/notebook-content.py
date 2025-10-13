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
CREATE TABLE IF NOT EXISTS lh_cdm_dmplan.fct_orderskudctodc (
          product_sk BIGINT,
          source_location_sk BIGINT,
          dest_location_sk BIGINT,
          loadid STRING,
          item STRING,
          descr STRING,
          source STRING,
          dest STRING,
          schedshipdate INT,
          schedarrivdate INT,
          shipdate INT,
          arrivdate INT,
          qty DOUBLE,
          mustgoqty DOUBLE,
          approvalstatus INT,
          exported INT,
          createdate INT,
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
    create or replace temporary view fct_orderskudctodc__dbt_tmp as
SELECT
    Product_sk         AS product_sk,
    Source_Location_sk AS source_location_sk,
    Dest_Location_sk   AS dest_location_sk,
    LoadId             AS loadid,
    Item               AS item,
    Descr              AS descr,
    Source             AS source,
    Dest               AS dest,
    SchedShipDate      AS schedshipdate,
    SchedArrivDate     AS schedarrivdate,
    ShipDate           AS shipdate,
    ArrivDate          AS arrivdate,
    Qty                AS qty,
    MustGoQty          AS mustgoqty,
    ApprovalStatus     AS approvalstatus,
    Exported           AS exported,
    CreateDate         AS createdate,
    CreatedDt          AS createddt,
    UpdatedDt          AS updateddt
FROM lh_cdm_stg.BY_FCT_OrderSkuDCToDC'''

for s in sql.split(';\n'):
    spark.sql(s)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


sql = '''
  merge into lh_cdm_dmplan.fct_orderskudctodc as DBT_INTERNAL_DEST
      using fct_orderskudctodc__dbt_tmp as DBT_INTERNAL_SOURCE
      on 
                  DBT_INTERNAL_SOURCE.loadid = DBT_INTERNAL_DEST.loadid
               and 
                  DBT_INTERNAL_SOURCE.item = DBT_INTERNAL_DEST.item
               and 
                  DBT_INTERNAL_SOURCE.source = DBT_INTERNAL_DEST.source
               and 
                  DBT_INTERNAL_SOURCE.dest = DBT_INTERNAL_DEST.dest
               and 
                  DBT_INTERNAL_SOURCE.createdate = DBT_INTERNAL_DEST.createdate
      when matched then update set
            product_sk = DBT_INTERNAL_SOURCE.product_sk,
            source_location_sk = DBT_INTERNAL_SOURCE.source_location_sk,
            dest_location_sk = DBT_INTERNAL_SOURCE.dest_location_sk,
            loadid = DBT_INTERNAL_SOURCE.loadid,
            item = DBT_INTERNAL_SOURCE.item,
            descr = DBT_INTERNAL_SOURCE.descr,
            source = DBT_INTERNAL_SOURCE.source,
            dest = DBT_INTERNAL_SOURCE.dest,
            schedshipdate = DBT_INTERNAL_SOURCE.schedshipdate,
            schedarrivdate = DBT_INTERNAL_SOURCE.schedarrivdate,
            shipdate = DBT_INTERNAL_SOURCE.shipdate,
            arrivdate = DBT_INTERNAL_SOURCE.arrivdate,
            qty = DBT_INTERNAL_SOURCE.qty,
            mustgoqty = DBT_INTERNAL_SOURCE.mustgoqty,
            approvalstatus = DBT_INTERNAL_SOURCE.approvalstatus,
            exported = DBT_INTERNAL_SOURCE.exported,
            createdate = DBT_INTERNAL_SOURCE.createdate,
            createddt = DBT_INTERNAL_SOURCE.createddt,
            updateddt = DBT_INTERNAL_SOURCE.updateddt
      when not matched then insert (product_sk, source_location_sk, dest_location_sk, loadid, item, descr, source, dest, schedshipdate, schedarrivdate, shipdate, arrivdate, qty, mustgoqty, approvalstatus, exported, createdate, createddt, updateddt)
      values (DBT_INTERNAL_SOURCE.product_sk, DBT_INTERNAL_SOURCE.source_location_sk, DBT_INTERNAL_SOURCE.dest_location_sk, DBT_INTERNAL_SOURCE.loadid, DBT_INTERNAL_SOURCE.item, DBT_INTERNAL_SOURCE.descr, DBT_INTERNAL_SOURCE.source, DBT_INTERNAL_SOURCE.dest, DBT_INTERNAL_SOURCE.schedshipdate, DBT_INTERNAL_SOURCE.schedarrivdate, DBT_INTERNAL_SOURCE.shipdate, DBT_INTERNAL_SOURCE.arrivdate, DBT_INTERNAL_SOURCE.qty, DBT_INTERNAL_SOURCE.mustgoqty, DBT_INTERNAL_SOURCE.approvalstatus, DBT_INTERNAL_SOURCE.exported, DBT_INTERNAL_SOURCE.createdate, DBT_INTERNAL_SOURCE.createddt, DBT_INTERNAL_SOURCE.updateddt)'''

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
# MAGIC CREATE TABLE IF NOT EXISTS lh_cdm_dmplan.fct_orderskudctodc (
# MAGIC           product_sk BIGINT,
# MAGIC           source_location_sk BIGINT,
# MAGIC           dest_location_sk BIGINT,
# MAGIC           loadid STRING,
# MAGIC           item STRING,
# MAGIC           descr STRING,
# MAGIC           source STRING,
# MAGIC           dest STRING,
# MAGIC           schedshipdate INT,
# MAGIC           schedarrivdate INT,
# MAGIC           shipdate INT,
# MAGIC           arrivdate INT,
# MAGIC           qty DOUBLE,
# MAGIC           mustgoqty DOUBLE,
# MAGIC           approvalstatus INT,
# MAGIC           exported INT,
# MAGIC           createdate INT,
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
# MAGIC     create or replace temporary view fct_orderskudctodc__dbt_tmp as
# MAGIC SELECT
# MAGIC     Product_sk         AS product_sk,
# MAGIC     Source_Location_sk AS source_location_sk,
# MAGIC     Dest_Location_sk   AS dest_location_sk,
# MAGIC     LoadId             AS loadid,
# MAGIC     Item               AS item,
# MAGIC     Descr              AS descr,
# MAGIC     Source             AS source,
# MAGIC     Dest               AS dest,
# MAGIC     SchedShipDate      AS schedshipdate,
# MAGIC     SchedArrivDate     AS schedarrivdate,
# MAGIC     ShipDate           AS shipdate,
# MAGIC     ArrivDate          AS arrivdate,
# MAGIC     Qty                AS qty,
# MAGIC     MustGoQty          AS mustgoqty,
# MAGIC     ApprovalStatus     AS approvalstatus,
# MAGIC     Exported           AS exported,
# MAGIC     CreateDate         AS createdate,
# MAGIC     CreatedDt          AS createddt,
# MAGIC     UpdatedDt          AS updateddt
# MAGIC FROM lh_cdm_stg.BY_FCT_OrderSkuDCToDC

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC   merge into lh_cdm_dmplan.fct_orderskudctodc as DBT_INTERNAL_DEST
# MAGIC       using fct_orderskudctodc__dbt_tmp as DBT_INTERNAL_SOURCE
# MAGIC       on 
# MAGIC                   DBT_INTERNAL_SOURCE.loadid = DBT_INTERNAL_DEST.loadid
# MAGIC                and 
# MAGIC                   DBT_INTERNAL_SOURCE.item = DBT_INTERNAL_DEST.item
# MAGIC                and 
# MAGIC                   DBT_INTERNAL_SOURCE.source = DBT_INTERNAL_DEST.source
# MAGIC                and 
# MAGIC                   DBT_INTERNAL_SOURCE.dest = DBT_INTERNAL_DEST.dest
# MAGIC                and 
# MAGIC                   DBT_INTERNAL_SOURCE.createdate = DBT_INTERNAL_DEST.createdate
# MAGIC       when matched then update set
# MAGIC             product_sk = DBT_INTERNAL_SOURCE.product_sk,
# MAGIC             source_location_sk = DBT_INTERNAL_SOURCE.source_location_sk,
# MAGIC             dest_location_sk = DBT_INTERNAL_SOURCE.dest_location_sk,
# MAGIC             loadid = DBT_INTERNAL_SOURCE.loadid,
# MAGIC             item = DBT_INTERNAL_SOURCE.item,
# MAGIC             descr = DBT_INTERNAL_SOURCE.descr,
# MAGIC             source = DBT_INTERNAL_SOURCE.source,
# MAGIC             dest = DBT_INTERNAL_SOURCE.dest,
# MAGIC             schedshipdate = DBT_INTERNAL_SOURCE.schedshipdate,
# MAGIC             schedarrivdate = DBT_INTERNAL_SOURCE.schedarrivdate,
# MAGIC             shipdate = DBT_INTERNAL_SOURCE.shipdate,
# MAGIC             arrivdate = DBT_INTERNAL_SOURCE.arrivdate,
# MAGIC             qty = DBT_INTERNAL_SOURCE.qty,
# MAGIC             mustgoqty = DBT_INTERNAL_SOURCE.mustgoqty,
# MAGIC             approvalstatus = DBT_INTERNAL_SOURCE.approvalstatus,
# MAGIC             exported = DBT_INTERNAL_SOURCE.exported,
# MAGIC             createdate = DBT_INTERNAL_SOURCE.createdate,
# MAGIC             createddt = DBT_INTERNAL_SOURCE.createddt,
# MAGIC             updateddt = DBT_INTERNAL_SOURCE.updateddt
# MAGIC       when not matched then insert (product_sk, source_location_sk, dest_location_sk, loadid, item, descr, source, dest, schedshipdate, schedarrivdate, shipdate, arrivdate, qty, mustgoqty, approvalstatus, exported, createdate, createddt, updateddt)
# MAGIC       values (DBT_INTERNAL_SOURCE.product_sk, DBT_INTERNAL_SOURCE.source_location_sk, DBT_INTERNAL_SOURCE.dest_location_sk, DBT_INTERNAL_SOURCE.loadid, DBT_INTERNAL_SOURCE.item, DBT_INTERNAL_SOURCE.descr, DBT_INTERNAL_SOURCE.source, DBT_INTERNAL_SOURCE.dest, DBT_INTERNAL_SOURCE.schedshipdate, DBT_INTERNAL_SOURCE.schedarrivdate, DBT_INTERNAL_SOURCE.shipdate, DBT_INTERNAL_SOURCE.arrivdate, DBT_INTERNAL_SOURCE.qty, DBT_INTERNAL_SOURCE.mustgoqty, DBT_INTERNAL_SOURCE.approvalstatus, DBT_INTERNAL_SOURCE.exported, DBT_INTERNAL_SOURCE.createdate, DBT_INTERNAL_SOURCE.createddt, DBT_INTERNAL_SOURCE.updateddt)

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }
