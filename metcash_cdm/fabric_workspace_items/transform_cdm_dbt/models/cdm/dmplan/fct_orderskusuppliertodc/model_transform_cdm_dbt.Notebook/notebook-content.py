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
CREATE TABLE IF NOT EXISTS lh_cdm_dmplan.fct_orderskusuppliertodc (
          location_sk BIGINT,
          product_sk BIGINT,
          supplier_sk BIGINT,
          loadid STRING,
          item STRING,
          descr STRING,
          loc STRING,
          source STRING,
          fwdbuydate INT,
          fwdbuydur INT,
          fwdbuyqty DOUBLE,
          rawsystemsoq DOUBLE,
          roundedsystemsoq DOUBLE,
          usersoqoverride DOUBLE,
          soq DOUBLE,
          soqcovdur DOUBLE,
          orderplacedate TIMESTAMP,
          deliverydate INT,
          approvalstatus STRING,
          createdate INT,
          duestatus STRING,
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
    create or replace temporary view fct_orderskusuppliertodc__dbt_tmp as
SELECT
    Location_sk      AS location_sk,
    Product_sk       AS product_sk,
    Supplier_sk      AS supplier_sk,
    LoadID           AS loadid,
    Item             AS item,
    Descr            AS descr,
    Loc              AS loc,
    Source           AS source,
    FwdBuyDate       AS fwdbuydate,
    FwdBuyDur        AS fwdbuydur,
    FwdBuyQty        AS fwdbuyqty,
    RawSystemSoq     AS rawsystemsoq,
    RoundedSystemSoq AS roundedsystemsoq,
    UserSoqOverride  AS usersoqoverride,
    Soq              AS soq,
    SoqCovDur        AS soqcovdur,
    OrderPlaceDate   AS orderplacedate,
    DeliveryDate     AS deliverydate,
    ApprovalStatus   AS approvalstatus,
    CREATEDATE       AS createdate,
    DUESTATUS        AS duestatus,
    CreatedDt        AS createddt,
    UpdatedDt        AS updateddt
FROM lh_cdm_stg.BY_FCT_OrderSkuSupplierToDC'''

for s in sql.split(';\n'):
    spark.sql(s)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


sql = '''
  merge into lh_cdm_dmplan.fct_orderskusuppliertodc as DBT_INTERNAL_DEST
      using fct_orderskusuppliertodc__dbt_tmp as DBT_INTERNAL_SOURCE
      on 
                  DBT_INTERNAL_SOURCE.loadid = DBT_INTERNAL_DEST.loadid
               and 
                  DBT_INTERNAL_SOURCE.item = DBT_INTERNAL_DEST.item
               and 
                  DBT_INTERNAL_SOURCE.source = DBT_INTERNAL_DEST.source
               and 
                  DBT_INTERNAL_SOURCE.loc = DBT_INTERNAL_DEST.loc
               and 
                  DBT_INTERNAL_SOURCE.createdate = DBT_INTERNAL_DEST.createdate
      when matched then update set
            location_sk = DBT_INTERNAL_SOURCE.location_sk,
            product_sk = DBT_INTERNAL_SOURCE.product_sk,
            supplier_sk = DBT_INTERNAL_SOURCE.supplier_sk,
            loadid = DBT_INTERNAL_SOURCE.loadid,
            item = DBT_INTERNAL_SOURCE.item,
            descr = DBT_INTERNAL_SOURCE.descr,
            loc = DBT_INTERNAL_SOURCE.loc,
            source = DBT_INTERNAL_SOURCE.source,
            fwdbuydate = DBT_INTERNAL_SOURCE.fwdbuydate,
            fwdbuydur = DBT_INTERNAL_SOURCE.fwdbuydur,
            fwdbuyqty = DBT_INTERNAL_SOURCE.fwdbuyqty,
            rawsystemsoq = DBT_INTERNAL_SOURCE.rawsystemsoq,
            roundedsystemsoq = DBT_INTERNAL_SOURCE.roundedsystemsoq,
            usersoqoverride = DBT_INTERNAL_SOURCE.usersoqoverride,
            soq = DBT_INTERNAL_SOURCE.soq,
            soqcovdur = DBT_INTERNAL_SOURCE.soqcovdur,
            orderplacedate = DBT_INTERNAL_SOURCE.orderplacedate,
            deliverydate = DBT_INTERNAL_SOURCE.deliverydate,
            approvalstatus = DBT_INTERNAL_SOURCE.approvalstatus,
            createdate = DBT_INTERNAL_SOURCE.createdate,
            duestatus = DBT_INTERNAL_SOURCE.duestatus,
            createddt = DBT_INTERNAL_SOURCE.createddt,
            updateddt = DBT_INTERNAL_SOURCE.updateddt
      when not matched then insert (location_sk, product_sk, supplier_sk, loadid, item, descr, loc, source, fwdbuydate, fwdbuydur, fwdbuyqty, rawsystemsoq, roundedsystemsoq, usersoqoverride, soq, soqcovdur, orderplacedate, deliverydate, approvalstatus, createdate, duestatus, createddt, updateddt)
      values (DBT_INTERNAL_SOURCE.location_sk, DBT_INTERNAL_SOURCE.product_sk, DBT_INTERNAL_SOURCE.supplier_sk, DBT_INTERNAL_SOURCE.loadid, DBT_INTERNAL_SOURCE.item, DBT_INTERNAL_SOURCE.descr, DBT_INTERNAL_SOURCE.loc, DBT_INTERNAL_SOURCE.source, DBT_INTERNAL_SOURCE.fwdbuydate, DBT_INTERNAL_SOURCE.fwdbuydur, DBT_INTERNAL_SOURCE.fwdbuyqty, DBT_INTERNAL_SOURCE.rawsystemsoq, DBT_INTERNAL_SOURCE.roundedsystemsoq, DBT_INTERNAL_SOURCE.usersoqoverride, DBT_INTERNAL_SOURCE.soq, DBT_INTERNAL_SOURCE.soqcovdur, DBT_INTERNAL_SOURCE.orderplacedate, DBT_INTERNAL_SOURCE.deliverydate, DBT_INTERNAL_SOURCE.approvalstatus, DBT_INTERNAL_SOURCE.createdate, DBT_INTERNAL_SOURCE.duestatus, DBT_INTERNAL_SOURCE.createddt, DBT_INTERNAL_SOURCE.updateddt)'''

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
# MAGIC CREATE TABLE IF NOT EXISTS lh_cdm_dmplan.fct_orderskusuppliertodc (
# MAGIC           location_sk BIGINT,
# MAGIC           product_sk BIGINT,
# MAGIC           supplier_sk BIGINT,
# MAGIC           loadid STRING,
# MAGIC           item STRING,
# MAGIC           descr STRING,
# MAGIC           loc STRING,
# MAGIC           source STRING,
# MAGIC           fwdbuydate INT,
# MAGIC           fwdbuydur INT,
# MAGIC           fwdbuyqty DOUBLE,
# MAGIC           rawsystemsoq DOUBLE,
# MAGIC           roundedsystemsoq DOUBLE,
# MAGIC           usersoqoverride DOUBLE,
# MAGIC           soq DOUBLE,
# MAGIC           soqcovdur DOUBLE,
# MAGIC           orderplacedate TIMESTAMP,
# MAGIC           deliverydate INT,
# MAGIC           approvalstatus STRING,
# MAGIC           createdate INT,
# MAGIC           duestatus STRING,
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
# MAGIC     create or replace temporary view fct_orderskusuppliertodc__dbt_tmp as
# MAGIC SELECT
# MAGIC     Location_sk      AS location_sk,
# MAGIC     Product_sk       AS product_sk,
# MAGIC     Supplier_sk      AS supplier_sk,
# MAGIC     LoadID           AS loadid,
# MAGIC     Item             AS item,
# MAGIC     Descr            AS descr,
# MAGIC     Loc              AS loc,
# MAGIC     Source           AS source,
# MAGIC     FwdBuyDate       AS fwdbuydate,
# MAGIC     FwdBuyDur        AS fwdbuydur,
# MAGIC     FwdBuyQty        AS fwdbuyqty,
# MAGIC     RawSystemSoq     AS rawsystemsoq,
# MAGIC     RoundedSystemSoq AS roundedsystemsoq,
# MAGIC     UserSoqOverride  AS usersoqoverride,
# MAGIC     Soq              AS soq,
# MAGIC     SoqCovDur        AS soqcovdur,
# MAGIC     OrderPlaceDate   AS orderplacedate,
# MAGIC     DeliveryDate     AS deliverydate,
# MAGIC     ApprovalStatus   AS approvalstatus,
# MAGIC     CREATEDATE       AS createdate,
# MAGIC     DUESTATUS        AS duestatus,
# MAGIC     CreatedDt        AS createddt,
# MAGIC     UpdatedDt        AS updateddt
# MAGIC FROM lh_cdm_stg.BY_FCT_OrderSkuSupplierToDC

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC   merge into lh_cdm_dmplan.fct_orderskusuppliertodc as DBT_INTERNAL_DEST
# MAGIC       using fct_orderskusuppliertodc__dbt_tmp as DBT_INTERNAL_SOURCE
# MAGIC       on 
# MAGIC                   DBT_INTERNAL_SOURCE.loadid = DBT_INTERNAL_DEST.loadid
# MAGIC                and 
# MAGIC                   DBT_INTERNAL_SOURCE.item = DBT_INTERNAL_DEST.item
# MAGIC                and 
# MAGIC                   DBT_INTERNAL_SOURCE.source = DBT_INTERNAL_DEST.source
# MAGIC                and 
# MAGIC                   DBT_INTERNAL_SOURCE.loc = DBT_INTERNAL_DEST.loc
# MAGIC                and 
# MAGIC                   DBT_INTERNAL_SOURCE.createdate = DBT_INTERNAL_DEST.createdate
# MAGIC       when matched then update set
# MAGIC             location_sk = DBT_INTERNAL_SOURCE.location_sk,
# MAGIC             product_sk = DBT_INTERNAL_SOURCE.product_sk,
# MAGIC             supplier_sk = DBT_INTERNAL_SOURCE.supplier_sk,
# MAGIC             loadid = DBT_INTERNAL_SOURCE.loadid,
# MAGIC             item = DBT_INTERNAL_SOURCE.item,
# MAGIC             descr = DBT_INTERNAL_SOURCE.descr,
# MAGIC             loc = DBT_INTERNAL_SOURCE.loc,
# MAGIC             source = DBT_INTERNAL_SOURCE.source,
# MAGIC             fwdbuydate = DBT_INTERNAL_SOURCE.fwdbuydate,
# MAGIC             fwdbuydur = DBT_INTERNAL_SOURCE.fwdbuydur,
# MAGIC             fwdbuyqty = DBT_INTERNAL_SOURCE.fwdbuyqty,
# MAGIC             rawsystemsoq = DBT_INTERNAL_SOURCE.rawsystemsoq,
# MAGIC             roundedsystemsoq = DBT_INTERNAL_SOURCE.roundedsystemsoq,
# MAGIC             usersoqoverride = DBT_INTERNAL_SOURCE.usersoqoverride,
# MAGIC             soq = DBT_INTERNAL_SOURCE.soq,
# MAGIC             soqcovdur = DBT_INTERNAL_SOURCE.soqcovdur,
# MAGIC             orderplacedate = DBT_INTERNAL_SOURCE.orderplacedate,
# MAGIC             deliverydate = DBT_INTERNAL_SOURCE.deliverydate,
# MAGIC             approvalstatus = DBT_INTERNAL_SOURCE.approvalstatus,
# MAGIC             createdate = DBT_INTERNAL_SOURCE.createdate,
# MAGIC             duestatus = DBT_INTERNAL_SOURCE.duestatus,
# MAGIC             createddt = DBT_INTERNAL_SOURCE.createddt,
# MAGIC             updateddt = DBT_INTERNAL_SOURCE.updateddt
# MAGIC       when not matched then insert (location_sk, product_sk, supplier_sk, loadid, item, descr, loc, source, fwdbuydate, fwdbuydur, fwdbuyqty, rawsystemsoq, roundedsystemsoq, usersoqoverride, soq, soqcovdur, orderplacedate, deliverydate, approvalstatus, createdate, duestatus, createddt, updateddt)
# MAGIC       values (DBT_INTERNAL_SOURCE.location_sk, DBT_INTERNAL_SOURCE.product_sk, DBT_INTERNAL_SOURCE.supplier_sk, DBT_INTERNAL_SOURCE.loadid, DBT_INTERNAL_SOURCE.item, DBT_INTERNAL_SOURCE.descr, DBT_INTERNAL_SOURCE.loc, DBT_INTERNAL_SOURCE.source, DBT_INTERNAL_SOURCE.fwdbuydate, DBT_INTERNAL_SOURCE.fwdbuydur, DBT_INTERNAL_SOURCE.fwdbuyqty, DBT_INTERNAL_SOURCE.rawsystemsoq, DBT_INTERNAL_SOURCE.roundedsystemsoq, DBT_INTERNAL_SOURCE.usersoqoverride, DBT_INTERNAL_SOURCE.soq, DBT_INTERNAL_SOURCE.soqcovdur, DBT_INTERNAL_SOURCE.orderplacedate, DBT_INTERNAL_SOURCE.deliverydate, DBT_INTERNAL_SOURCE.approvalstatus, DBT_INTERNAL_SOURCE.createdate, DBT_INTERNAL_SOURCE.duestatus, DBT_INTERNAL_SOURCE.createddt, DBT_INTERNAL_SOURCE.updateddt)

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }
