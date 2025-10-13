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
CREATE TABLE IF NOT EXISTS lh_cdm_dmplan.fct_sourcingspecifications (
          product_sk BIGINT,
          location_sk BIGINT,
          source_sk BIGINT,
          processdate INT,
          product STRING,
          source STRING,
          dest STRING,
          orderschedule STRING,
          transmode STRING,
          majorshipqty DOUBLE,
          minorshipqty DOUBLE,
          splitqty DOUBLE,
          roundingfactor DOUBLE,
          convenientshipqty DOUBLE,
          convenientadjuppct DOUBLE,
          uselookaheadsw STRING,
          loaddur DOUBLE,
          transleadtime DOUBLE,
          unloaddur DOUBLE,
          pullforwarddur DOUBLE,
          ordergroup STRING,
          ordergroupmember STRING,
          shipcal STRING,
          arrivcal STRING,
          transcal STRING,
          sourcing STRING,
          eff INT,
          disc INT,
          udc_plannerid STRING,
          udc_managerid STRING,
          autoapprovalsw STRING,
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
    create or replace temporary view fct_sourcingspecifications__dbt_tmp as
SELECT
    Product_sk         AS product_sk,
    Location_sk        AS location_sk,
    Source_SK          AS source_sk,
    ProcessDate        AS processdate,
    Product            AS product,
    Source             AS source,
    Dest               AS dest,
    OrderSchedule      AS orderschedule,
    TransMode          AS transmode,
    MajorShipQty       AS majorshipqty,
    MinorShipQty       AS minorshipqty,
    SplitQty           AS splitqty,
    RoundingFactor     AS roundingfactor,
    ConvenientShipQty  AS convenientshipqty,
    ConvenientAdjUpPct AS convenientadjuppct,
    UseLookAheadSw     AS uselookaheadsw,
    LoadDur            AS loaddur,
    TransLeadTime      AS transleadtime,
    UnloadDur          AS unloaddur,
    PullForwardDur     AS pullforwarddur,
    OrderGroup         AS ordergroup,
    OrderGroupMember   AS ordergroupmember,
    ShipCal            AS shipcal,
    ArrivCal           AS arrivcal,
    TransCal           AS transcal,
    Sourcing           AS sourcing,
    Eff                AS eff,
    Disc               AS disc,
    UDC_PlannerID      AS udc_plannerid,
    UDC_ManagerID      AS udc_managerid,
    AutoApprovalSw     AS autoapprovalsw,
    CreatedDt          AS createddt,
    UpdatedDt          AS updateddt
FROM lh_cdm_stg.BY_FCT_SourcingSpecifications'''

for s in sql.split(';\n'):
    spark.sql(s)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


sql = '''
  merge into lh_cdm_dmplan.fct_sourcingspecifications as DBT_INTERNAL_DEST
      using fct_sourcingspecifications__dbt_tmp as DBT_INTERNAL_SOURCE
      on 
                  DBT_INTERNAL_SOURCE.processdate = DBT_INTERNAL_DEST.processdate
               and 
                  DBT_INTERNAL_SOURCE.product = DBT_INTERNAL_DEST.product
               and 
                  DBT_INTERNAL_SOURCE.source = DBT_INTERNAL_DEST.source
               and 
                  DBT_INTERNAL_SOURCE.dest = DBT_INTERNAL_DEST.dest
               and 
                  DBT_INTERNAL_SOURCE.createddt = DBT_INTERNAL_DEST.createddt
      when matched then update set
            product_sk = DBT_INTERNAL_SOURCE.product_sk,
            location_sk = DBT_INTERNAL_SOURCE.location_sk,
            source_sk = DBT_INTERNAL_SOURCE.source_sk,
            processdate = DBT_INTERNAL_SOURCE.processdate,
            product = DBT_INTERNAL_SOURCE.product,
            source = DBT_INTERNAL_SOURCE.source,
            dest = DBT_INTERNAL_SOURCE.dest,
            orderschedule = DBT_INTERNAL_SOURCE.orderschedule,
            transmode = DBT_INTERNAL_SOURCE.transmode,
            majorshipqty = DBT_INTERNAL_SOURCE.majorshipqty,
            minorshipqty = DBT_INTERNAL_SOURCE.minorshipqty,
            splitqty = DBT_INTERNAL_SOURCE.splitqty,
            roundingfactor = DBT_INTERNAL_SOURCE.roundingfactor,
            convenientshipqty = DBT_INTERNAL_SOURCE.convenientshipqty,
            convenientadjuppct = DBT_INTERNAL_SOURCE.convenientadjuppct,
            uselookaheadsw = DBT_INTERNAL_SOURCE.uselookaheadsw,
            loaddur = DBT_INTERNAL_SOURCE.loaddur,
            transleadtime = DBT_INTERNAL_SOURCE.transleadtime,
            unloaddur = DBT_INTERNAL_SOURCE.unloaddur,
            pullforwarddur = DBT_INTERNAL_SOURCE.pullforwarddur,
            ordergroup = DBT_INTERNAL_SOURCE.ordergroup,
            ordergroupmember = DBT_INTERNAL_SOURCE.ordergroupmember,
            shipcal = DBT_INTERNAL_SOURCE.shipcal,
            arrivcal = DBT_INTERNAL_SOURCE.arrivcal,
            transcal = DBT_INTERNAL_SOURCE.transcal,
            sourcing = DBT_INTERNAL_SOURCE.sourcing,
            eff = DBT_INTERNAL_SOURCE.eff,
            disc = DBT_INTERNAL_SOURCE.disc,
            udc_plannerid = DBT_INTERNAL_SOURCE.udc_plannerid,
            udc_managerid = DBT_INTERNAL_SOURCE.udc_managerid,
            autoapprovalsw = DBT_INTERNAL_SOURCE.autoapprovalsw,
            createddt = DBT_INTERNAL_SOURCE.createddt,
            updateddt = DBT_INTERNAL_SOURCE.updateddt
      when not matched then insert (product_sk, location_sk, source_sk, processdate, product, source, dest, orderschedule, transmode, majorshipqty, minorshipqty, splitqty, roundingfactor, convenientshipqty, convenientadjuppct, uselookaheadsw, loaddur, transleadtime, unloaddur, pullforwarddur, ordergroup, ordergroupmember, shipcal, arrivcal, transcal, sourcing, eff, disc, udc_plannerid, udc_managerid, autoapprovalsw, createddt, updateddt)
      values (DBT_INTERNAL_SOURCE.product_sk, DBT_INTERNAL_SOURCE.location_sk, DBT_INTERNAL_SOURCE.source_sk, DBT_INTERNAL_SOURCE.processdate, DBT_INTERNAL_SOURCE.product, DBT_INTERNAL_SOURCE.source, DBT_INTERNAL_SOURCE.dest, DBT_INTERNAL_SOURCE.orderschedule, DBT_INTERNAL_SOURCE.transmode, DBT_INTERNAL_SOURCE.majorshipqty, DBT_INTERNAL_SOURCE.minorshipqty, DBT_INTERNAL_SOURCE.splitqty, DBT_INTERNAL_SOURCE.roundingfactor, DBT_INTERNAL_SOURCE.convenientshipqty, DBT_INTERNAL_SOURCE.convenientadjuppct, DBT_INTERNAL_SOURCE.uselookaheadsw, DBT_INTERNAL_SOURCE.loaddur, DBT_INTERNAL_SOURCE.transleadtime, DBT_INTERNAL_SOURCE.unloaddur, DBT_INTERNAL_SOURCE.pullforwarddur, DBT_INTERNAL_SOURCE.ordergroup, DBT_INTERNAL_SOURCE.ordergroupmember, DBT_INTERNAL_SOURCE.shipcal, DBT_INTERNAL_SOURCE.arrivcal, DBT_INTERNAL_SOURCE.transcal, DBT_INTERNAL_SOURCE.sourcing, DBT_INTERNAL_SOURCE.eff, DBT_INTERNAL_SOURCE.disc, DBT_INTERNAL_SOURCE.udc_plannerid, DBT_INTERNAL_SOURCE.udc_managerid, DBT_INTERNAL_SOURCE.autoapprovalsw, DBT_INTERNAL_SOURCE.createddt, DBT_INTERNAL_SOURCE.updateddt)'''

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
# MAGIC CREATE TABLE IF NOT EXISTS lh_cdm_dmplan.fct_sourcingspecifications (
# MAGIC           product_sk BIGINT,
# MAGIC           location_sk BIGINT,
# MAGIC           source_sk BIGINT,
# MAGIC           processdate INT,
# MAGIC           product STRING,
# MAGIC           source STRING,
# MAGIC           dest STRING,
# MAGIC           orderschedule STRING,
# MAGIC           transmode STRING,
# MAGIC           majorshipqty DOUBLE,
# MAGIC           minorshipqty DOUBLE,
# MAGIC           splitqty DOUBLE,
# MAGIC           roundingfactor DOUBLE,
# MAGIC           convenientshipqty DOUBLE,
# MAGIC           convenientadjuppct DOUBLE,
# MAGIC           uselookaheadsw STRING,
# MAGIC           loaddur DOUBLE,
# MAGIC           transleadtime DOUBLE,
# MAGIC           unloaddur DOUBLE,
# MAGIC           pullforwarddur DOUBLE,
# MAGIC           ordergroup STRING,
# MAGIC           ordergroupmember STRING,
# MAGIC           shipcal STRING,
# MAGIC           arrivcal STRING,
# MAGIC           transcal STRING,
# MAGIC           sourcing STRING,
# MAGIC           eff INT,
# MAGIC           disc INT,
# MAGIC           udc_plannerid STRING,
# MAGIC           udc_managerid STRING,
# MAGIC           autoapprovalsw STRING,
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
# MAGIC     create or replace temporary view fct_sourcingspecifications__dbt_tmp as
# MAGIC SELECT
# MAGIC     Product_sk         AS product_sk,
# MAGIC     Location_sk        AS location_sk,
# MAGIC     Source_SK          AS source_sk,
# MAGIC     ProcessDate        AS processdate,
# MAGIC     Product            AS product,
# MAGIC     Source             AS source,
# MAGIC     Dest               AS dest,
# MAGIC     OrderSchedule      AS orderschedule,
# MAGIC     TransMode          AS transmode,
# MAGIC     MajorShipQty       AS majorshipqty,
# MAGIC     MinorShipQty       AS minorshipqty,
# MAGIC     SplitQty           AS splitqty,
# MAGIC     RoundingFactor     AS roundingfactor,
# MAGIC     ConvenientShipQty  AS convenientshipqty,
# MAGIC     ConvenientAdjUpPct AS convenientadjuppct,
# MAGIC     UseLookAheadSw     AS uselookaheadsw,
# MAGIC     LoadDur            AS loaddur,
# MAGIC     TransLeadTime      AS transleadtime,
# MAGIC     UnloadDur          AS unloaddur,
# MAGIC     PullForwardDur     AS pullforwarddur,
# MAGIC     OrderGroup         AS ordergroup,
# MAGIC     OrderGroupMember   AS ordergroupmember,
# MAGIC     ShipCal            AS shipcal,
# MAGIC     ArrivCal           AS arrivcal,
# MAGIC     TransCal           AS transcal,
# MAGIC     Sourcing           AS sourcing,
# MAGIC     Eff                AS eff,
# MAGIC     Disc               AS disc,
# MAGIC     UDC_PlannerID      AS udc_plannerid,
# MAGIC     UDC_ManagerID      AS udc_managerid,
# MAGIC     AutoApprovalSw     AS autoapprovalsw,
# MAGIC     CreatedDt          AS createddt,
# MAGIC     UpdatedDt          AS updateddt
# MAGIC FROM lh_cdm_stg.BY_FCT_SourcingSpecifications

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC   merge into lh_cdm_dmplan.fct_sourcingspecifications as DBT_INTERNAL_DEST
# MAGIC       using fct_sourcingspecifications__dbt_tmp as DBT_INTERNAL_SOURCE
# MAGIC       on 
# MAGIC                   DBT_INTERNAL_SOURCE.processdate = DBT_INTERNAL_DEST.processdate
# MAGIC                and 
# MAGIC                   DBT_INTERNAL_SOURCE.product = DBT_INTERNAL_DEST.product
# MAGIC                and 
# MAGIC                   DBT_INTERNAL_SOURCE.source = DBT_INTERNAL_DEST.source
# MAGIC                and 
# MAGIC                   DBT_INTERNAL_SOURCE.dest = DBT_INTERNAL_DEST.dest
# MAGIC                and 
# MAGIC                   DBT_INTERNAL_SOURCE.createddt = DBT_INTERNAL_DEST.createddt
# MAGIC       when matched then update set
# MAGIC             product_sk = DBT_INTERNAL_SOURCE.product_sk,
# MAGIC             location_sk = DBT_INTERNAL_SOURCE.location_sk,
# MAGIC             source_sk = DBT_INTERNAL_SOURCE.source_sk,
# MAGIC             processdate = DBT_INTERNAL_SOURCE.processdate,
# MAGIC             product = DBT_INTERNAL_SOURCE.product,
# MAGIC             source = DBT_INTERNAL_SOURCE.source,
# MAGIC             dest = DBT_INTERNAL_SOURCE.dest,
# MAGIC             orderschedule = DBT_INTERNAL_SOURCE.orderschedule,
# MAGIC             transmode = DBT_INTERNAL_SOURCE.transmode,
# MAGIC             majorshipqty = DBT_INTERNAL_SOURCE.majorshipqty,
# MAGIC             minorshipqty = DBT_INTERNAL_SOURCE.minorshipqty,
# MAGIC             splitqty = DBT_INTERNAL_SOURCE.splitqty,
# MAGIC             roundingfactor = DBT_INTERNAL_SOURCE.roundingfactor,
# MAGIC             convenientshipqty = DBT_INTERNAL_SOURCE.convenientshipqty,
# MAGIC             convenientadjuppct = DBT_INTERNAL_SOURCE.convenientadjuppct,
# MAGIC             uselookaheadsw = DBT_INTERNAL_SOURCE.uselookaheadsw,
# MAGIC             loaddur = DBT_INTERNAL_SOURCE.loaddur,
# MAGIC             transleadtime = DBT_INTERNAL_SOURCE.transleadtime,
# MAGIC             unloaddur = DBT_INTERNAL_SOURCE.unloaddur,
# MAGIC             pullforwarddur = DBT_INTERNAL_SOURCE.pullforwarddur,
# MAGIC             ordergroup = DBT_INTERNAL_SOURCE.ordergroup,
# MAGIC             ordergroupmember = DBT_INTERNAL_SOURCE.ordergroupmember,
# MAGIC             shipcal = DBT_INTERNAL_SOURCE.shipcal,
# MAGIC             arrivcal = DBT_INTERNAL_SOURCE.arrivcal,
# MAGIC             transcal = DBT_INTERNAL_SOURCE.transcal,
# MAGIC             sourcing = DBT_INTERNAL_SOURCE.sourcing,
# MAGIC             eff = DBT_INTERNAL_SOURCE.eff,
# MAGIC             disc = DBT_INTERNAL_SOURCE.disc,
# MAGIC             udc_plannerid = DBT_INTERNAL_SOURCE.udc_plannerid,
# MAGIC             udc_managerid = DBT_INTERNAL_SOURCE.udc_managerid,
# MAGIC             autoapprovalsw = DBT_INTERNAL_SOURCE.autoapprovalsw,
# MAGIC             createddt = DBT_INTERNAL_SOURCE.createddt,
# MAGIC             updateddt = DBT_INTERNAL_SOURCE.updateddt
# MAGIC       when not matched then insert (product_sk, location_sk, source_sk, processdate, product, source, dest, orderschedule, transmode, majorshipqty, minorshipqty, splitqty, roundingfactor, convenientshipqty, convenientadjuppct, uselookaheadsw, loaddur, transleadtime, unloaddur, pullforwarddur, ordergroup, ordergroupmember, shipcal, arrivcal, transcal, sourcing, eff, disc, udc_plannerid, udc_managerid, autoapprovalsw, createddt, updateddt)
# MAGIC       values (DBT_INTERNAL_SOURCE.product_sk, DBT_INTERNAL_SOURCE.location_sk, DBT_INTERNAL_SOURCE.source_sk, DBT_INTERNAL_SOURCE.processdate, DBT_INTERNAL_SOURCE.product, DBT_INTERNAL_SOURCE.source, DBT_INTERNAL_SOURCE.dest, DBT_INTERNAL_SOURCE.orderschedule, DBT_INTERNAL_SOURCE.transmode, DBT_INTERNAL_SOURCE.majorshipqty, DBT_INTERNAL_SOURCE.minorshipqty, DBT_INTERNAL_SOURCE.splitqty, DBT_INTERNAL_SOURCE.roundingfactor, DBT_INTERNAL_SOURCE.convenientshipqty, DBT_INTERNAL_SOURCE.convenientadjuppct, DBT_INTERNAL_SOURCE.uselookaheadsw, DBT_INTERNAL_SOURCE.loaddur, DBT_INTERNAL_SOURCE.transleadtime, DBT_INTERNAL_SOURCE.unloaddur, DBT_INTERNAL_SOURCE.pullforwarddur, DBT_INTERNAL_SOURCE.ordergroup, DBT_INTERNAL_SOURCE.ordergroupmember, DBT_INTERNAL_SOURCE.shipcal, DBT_INTERNAL_SOURCE.arrivcal, DBT_INTERNAL_SOURCE.transcal, DBT_INTERNAL_SOURCE.sourcing, DBT_INTERNAL_SOURCE.eff, DBT_INTERNAL_SOURCE.disc, DBT_INTERNAL_SOURCE.udc_plannerid, DBT_INTERNAL_SOURCE.udc_managerid, DBT_INTERNAL_SOURCE.autoapprovalsw, DBT_INTERNAL_SOURCE.createddt, DBT_INTERNAL_SOURCE.updateddt)

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }
