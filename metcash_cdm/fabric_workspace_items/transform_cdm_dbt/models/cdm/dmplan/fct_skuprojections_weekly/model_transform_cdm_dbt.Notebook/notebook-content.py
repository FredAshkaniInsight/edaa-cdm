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
CREATE TABLE IF NOT EXISTS lh_cdm_dmplan.fct_skuprojections_weekly (
          location_sk BIGINT,
          product_sk BIGINT,
          source_sk BIGINT,
          item STRING,
          loc STRING,
          source STRING,
          startdate INT,
          dur INT,
          processdate INT,
          totdmd DOUBLE,
          ignoredmd DOUBLE,
          nonfcstcustorders DOUBLE,
          fcstcustorders DOUBLE,
          adjalloctotfcst DOUBLE,
          commitintransout DOUBLE,
          totship DOUBLE,
          soq DOUBLE,
          totsupply DOUBLE,
          schedrcpts DOUBLE,
          actualintransin DOUBLE,
          commitintransin DOUBLE,
          planarriv DOUBLE,
          statss DOUBLE,
          presentationqty DOUBLE,
          displayqty DOUBLE,
          incmincovdur INT,
          ss DOUBLE,
          projavail DOUBLE,
          covdur DOUBLE,
          projoh DOUBLE,
          unuseoh DOUBLE,
          expoh DOUBLE,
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
    create or replace temporary view fct_skuprojections_weekly__dbt_tmp as
SELECT
    Location_sk       AS location_sk,
    Product_sk        AS product_sk,
    Source_SK         AS source_sk,
    ITEM              AS item,
    LOC               AS loc,
    Source            AS source,
    StartDate         AS startdate,
    Dur               AS dur,
    ProcessDate       AS processdate,
    TotDmd            AS totdmd,
    IgnoreDmd         AS ignoredmd,
    NonFcstCustOrders AS nonfcstcustorders,
    FcstCustOrders    AS fcstcustorders,
    AdjAllocTotFcst   AS adjalloctotfcst,
    CommitIntransOut  AS commitintransout,
    TotShip           AS totship,
    SOQ               AS soq,
    TotSupply         AS totsupply,
    SchedRcpts        AS schedrcpts,
    ActualIntransIn   AS actualintransin,
    CommitIntransIn   AS commitintransin,
    PlanArriv         AS planarriv,
    StatSS            AS statss,
    PresentationQty   AS presentationqty,
    DisplayQty        AS displayqty,
    IncMinCovDur      AS incmincovdur,
    SS                AS ss,
    ProjAvail         AS projavail,
    CovDur            AS covdur,
    ProjOH            AS projoh,
    UnUseOH           AS unuseoh,
    ExpOH             AS expoh,
    CreatedDt         AS createddt,
    UpdatedDt         AS updateddt
FROM lh_cdm_stg.BY_FCT_SkuProjections_Weekly
WHERE UpdatedDt > (SELECT COALESCE(MAX(updateddt), '1900-01-01') FROM lh_cdm_dmplan.fct_skuprojections_weekly)'''

for s in sql.split(';\n'):
    spark.sql(s)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


sql = '''
  merge into lh_cdm_dmplan.fct_skuprojections_weekly as DBT_INTERNAL_DEST
      using fct_skuprojections_weekly__dbt_tmp as DBT_INTERNAL_SOURCE
      on 
                  DBT_INTERNAL_SOURCE.item = DBT_INTERNAL_DEST.item
               and 
                  DBT_INTERNAL_SOURCE.loc = DBT_INTERNAL_DEST.loc
               and 
                  DBT_INTERNAL_SOURCE.startdate = DBT_INTERNAL_DEST.startdate
               and 
                  DBT_INTERNAL_SOURCE.processdate = DBT_INTERNAL_DEST.processdate
               and 
                  DBT_INTERNAL_SOURCE.updateddt = DBT_INTERNAL_DEST.updateddt
      when matched then update set
            location_sk = DBT_INTERNAL_SOURCE.location_sk,
            product_sk = DBT_INTERNAL_SOURCE.product_sk,
            source_sk = DBT_INTERNAL_SOURCE.source_sk,
            item = DBT_INTERNAL_SOURCE.item,
            loc = DBT_INTERNAL_SOURCE.loc,
            source = DBT_INTERNAL_SOURCE.source,
            startdate = DBT_INTERNAL_SOURCE.startdate,
            dur = DBT_INTERNAL_SOURCE.dur,
            processdate = DBT_INTERNAL_SOURCE.processdate,
            totdmd = DBT_INTERNAL_SOURCE.totdmd,
            ignoredmd = DBT_INTERNAL_SOURCE.ignoredmd,
            nonfcstcustorders = DBT_INTERNAL_SOURCE.nonfcstcustorders,
            fcstcustorders = DBT_INTERNAL_SOURCE.fcstcustorders,
            adjalloctotfcst = DBT_INTERNAL_SOURCE.adjalloctotfcst,
            commitintransout = DBT_INTERNAL_SOURCE.commitintransout,
            totship = DBT_INTERNAL_SOURCE.totship,
            soq = DBT_INTERNAL_SOURCE.soq,
            totsupply = DBT_INTERNAL_SOURCE.totsupply,
            schedrcpts = DBT_INTERNAL_SOURCE.schedrcpts,
            actualintransin = DBT_INTERNAL_SOURCE.actualintransin,
            commitintransin = DBT_INTERNAL_SOURCE.commitintransin,
            planarriv = DBT_INTERNAL_SOURCE.planarriv,
            statss = DBT_INTERNAL_SOURCE.statss,
            presentationqty = DBT_INTERNAL_SOURCE.presentationqty,
            displayqty = DBT_INTERNAL_SOURCE.displayqty,
            incmincovdur = DBT_INTERNAL_SOURCE.incmincovdur,
            ss = DBT_INTERNAL_SOURCE.ss,
            projavail = DBT_INTERNAL_SOURCE.projavail,
            covdur = DBT_INTERNAL_SOURCE.covdur,
            projoh = DBT_INTERNAL_SOURCE.projoh,
            unuseoh = DBT_INTERNAL_SOURCE.unuseoh,
            expoh = DBT_INTERNAL_SOURCE.expoh,
            createddt = DBT_INTERNAL_SOURCE.createddt,
            updateddt = DBT_INTERNAL_SOURCE.updateddt
      when not matched then insert (location_sk, product_sk, source_sk, item, loc, source, startdate, dur, processdate, totdmd, ignoredmd, nonfcstcustorders, fcstcustorders, adjalloctotfcst, commitintransout, totship, soq, totsupply, schedrcpts, actualintransin, commitintransin, planarriv, statss, presentationqty, displayqty, incmincovdur, ss, projavail, covdur, projoh, unuseoh, expoh, createddt, updateddt)
      values (DBT_INTERNAL_SOURCE.location_sk, DBT_INTERNAL_SOURCE.product_sk, DBT_INTERNAL_SOURCE.source_sk, DBT_INTERNAL_SOURCE.item, DBT_INTERNAL_SOURCE.loc, DBT_INTERNAL_SOURCE.source, DBT_INTERNAL_SOURCE.startdate, DBT_INTERNAL_SOURCE.dur, DBT_INTERNAL_SOURCE.processdate, DBT_INTERNAL_SOURCE.totdmd, DBT_INTERNAL_SOURCE.ignoredmd, DBT_INTERNAL_SOURCE.nonfcstcustorders, DBT_INTERNAL_SOURCE.fcstcustorders, DBT_INTERNAL_SOURCE.adjalloctotfcst, DBT_INTERNAL_SOURCE.commitintransout, DBT_INTERNAL_SOURCE.totship, DBT_INTERNAL_SOURCE.soq, DBT_INTERNAL_SOURCE.totsupply, DBT_INTERNAL_SOURCE.schedrcpts, DBT_INTERNAL_SOURCE.actualintransin, DBT_INTERNAL_SOURCE.commitintransin, DBT_INTERNAL_SOURCE.planarriv, DBT_INTERNAL_SOURCE.statss, DBT_INTERNAL_SOURCE.presentationqty, DBT_INTERNAL_SOURCE.displayqty, DBT_INTERNAL_SOURCE.incmincovdur, DBT_INTERNAL_SOURCE.ss, DBT_INTERNAL_SOURCE.projavail, DBT_INTERNAL_SOURCE.covdur, DBT_INTERNAL_SOURCE.projoh, DBT_INTERNAL_SOURCE.unuseoh, DBT_INTERNAL_SOURCE.expoh, DBT_INTERNAL_SOURCE.createddt, DBT_INTERNAL_SOURCE.updateddt)'''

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
# MAGIC CREATE TABLE IF NOT EXISTS lh_cdm_dmplan.fct_skuprojections_weekly (
# MAGIC           location_sk BIGINT,
# MAGIC           product_sk BIGINT,
# MAGIC           source_sk BIGINT,
# MAGIC           item STRING,
# MAGIC           loc STRING,
# MAGIC           source STRING,
# MAGIC           startdate INT,
# MAGIC           dur INT,
# MAGIC           processdate INT,
# MAGIC           totdmd DOUBLE,
# MAGIC           ignoredmd DOUBLE,
# MAGIC           nonfcstcustorders DOUBLE,
# MAGIC           fcstcustorders DOUBLE,
# MAGIC           adjalloctotfcst DOUBLE,
# MAGIC           commitintransout DOUBLE,
# MAGIC           totship DOUBLE,
# MAGIC           soq DOUBLE,
# MAGIC           totsupply DOUBLE,
# MAGIC           schedrcpts DOUBLE,
# MAGIC           actualintransin DOUBLE,
# MAGIC           commitintransin DOUBLE,
# MAGIC           planarriv DOUBLE,
# MAGIC           statss DOUBLE,
# MAGIC           presentationqty DOUBLE,
# MAGIC           displayqty DOUBLE,
# MAGIC           incmincovdur INT,
# MAGIC           ss DOUBLE,
# MAGIC           projavail DOUBLE,
# MAGIC           covdur DOUBLE,
# MAGIC           projoh DOUBLE,
# MAGIC           unuseoh DOUBLE,
# MAGIC           expoh DOUBLE,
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
# MAGIC     create or replace temporary view fct_skuprojections_weekly__dbt_tmp as
# MAGIC SELECT
# MAGIC     Location_sk       AS location_sk,
# MAGIC     Product_sk        AS product_sk,
# MAGIC     Source_SK         AS source_sk,
# MAGIC     ITEM              AS item,
# MAGIC     LOC               AS loc,
# MAGIC     Source            AS source,
# MAGIC     StartDate         AS startdate,
# MAGIC     Dur               AS dur,
# MAGIC     ProcessDate       AS processdate,
# MAGIC     TotDmd            AS totdmd,
# MAGIC     IgnoreDmd         AS ignoredmd,
# MAGIC     NonFcstCustOrders AS nonfcstcustorders,
# MAGIC     FcstCustOrders    AS fcstcustorders,
# MAGIC     AdjAllocTotFcst   AS adjalloctotfcst,
# MAGIC     CommitIntransOut  AS commitintransout,
# MAGIC     TotShip           AS totship,
# MAGIC     SOQ               AS soq,
# MAGIC     TotSupply         AS totsupply,
# MAGIC     SchedRcpts        AS schedrcpts,
# MAGIC     ActualIntransIn   AS actualintransin,
# MAGIC     CommitIntransIn   AS commitintransin,
# MAGIC     PlanArriv         AS planarriv,
# MAGIC     StatSS            AS statss,
# MAGIC     PresentationQty   AS presentationqty,
# MAGIC     DisplayQty        AS displayqty,
# MAGIC     IncMinCovDur      AS incmincovdur,
# MAGIC     SS                AS ss,
# MAGIC     ProjAvail         AS projavail,
# MAGIC     CovDur            AS covdur,
# MAGIC     ProjOH            AS projoh,
# MAGIC     UnUseOH           AS unuseoh,
# MAGIC     ExpOH             AS expoh,
# MAGIC     CreatedDt         AS createddt,
# MAGIC     UpdatedDt         AS updateddt
# MAGIC FROM lh_cdm_stg.BY_FCT_SkuProjections_Weekly
# MAGIC WHERE UpdatedDt > (SELECT COALESCE(MAX(updateddt), '1900-01-01') FROM lh_cdm_dmplan.fct_skuprojections_weekly)

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC   merge into lh_cdm_dmplan.fct_skuprojections_weekly as DBT_INTERNAL_DEST
# MAGIC       using fct_skuprojections_weekly__dbt_tmp as DBT_INTERNAL_SOURCE
# MAGIC       on 
# MAGIC                   DBT_INTERNAL_SOURCE.item = DBT_INTERNAL_DEST.item
# MAGIC                and 
# MAGIC                   DBT_INTERNAL_SOURCE.loc = DBT_INTERNAL_DEST.loc
# MAGIC                and 
# MAGIC                   DBT_INTERNAL_SOURCE.startdate = DBT_INTERNAL_DEST.startdate
# MAGIC                and 
# MAGIC                   DBT_INTERNAL_SOURCE.processdate = DBT_INTERNAL_DEST.processdate
# MAGIC                and 
# MAGIC                   DBT_INTERNAL_SOURCE.updateddt = DBT_INTERNAL_DEST.updateddt
# MAGIC       when matched then update set
# MAGIC             location_sk = DBT_INTERNAL_SOURCE.location_sk,
# MAGIC             product_sk = DBT_INTERNAL_SOURCE.product_sk,
# MAGIC             source_sk = DBT_INTERNAL_SOURCE.source_sk,
# MAGIC             item = DBT_INTERNAL_SOURCE.item,
# MAGIC             loc = DBT_INTERNAL_SOURCE.loc,
# MAGIC             source = DBT_INTERNAL_SOURCE.source,
# MAGIC             startdate = DBT_INTERNAL_SOURCE.startdate,
# MAGIC             dur = DBT_INTERNAL_SOURCE.dur,
# MAGIC             processdate = DBT_INTERNAL_SOURCE.processdate,
# MAGIC             totdmd = DBT_INTERNAL_SOURCE.totdmd,
# MAGIC             ignoredmd = DBT_INTERNAL_SOURCE.ignoredmd,
# MAGIC             nonfcstcustorders = DBT_INTERNAL_SOURCE.nonfcstcustorders,
# MAGIC             fcstcustorders = DBT_INTERNAL_SOURCE.fcstcustorders,
# MAGIC             adjalloctotfcst = DBT_INTERNAL_SOURCE.adjalloctotfcst,
# MAGIC             commitintransout = DBT_INTERNAL_SOURCE.commitintransout,
# MAGIC             totship = DBT_INTERNAL_SOURCE.totship,
# MAGIC             soq = DBT_INTERNAL_SOURCE.soq,
# MAGIC             totsupply = DBT_INTERNAL_SOURCE.totsupply,
# MAGIC             schedrcpts = DBT_INTERNAL_SOURCE.schedrcpts,
# MAGIC             actualintransin = DBT_INTERNAL_SOURCE.actualintransin,
# MAGIC             commitintransin = DBT_INTERNAL_SOURCE.commitintransin,
# MAGIC             planarriv = DBT_INTERNAL_SOURCE.planarriv,
# MAGIC             statss = DBT_INTERNAL_SOURCE.statss,
# MAGIC             presentationqty = DBT_INTERNAL_SOURCE.presentationqty,
# MAGIC             displayqty = DBT_INTERNAL_SOURCE.displayqty,
# MAGIC             incmincovdur = DBT_INTERNAL_SOURCE.incmincovdur,
# MAGIC             ss = DBT_INTERNAL_SOURCE.ss,
# MAGIC             projavail = DBT_INTERNAL_SOURCE.projavail,
# MAGIC             covdur = DBT_INTERNAL_SOURCE.covdur,
# MAGIC             projoh = DBT_INTERNAL_SOURCE.projoh,
# MAGIC             unuseoh = DBT_INTERNAL_SOURCE.unuseoh,
# MAGIC             expoh = DBT_INTERNAL_SOURCE.expoh,
# MAGIC             createddt = DBT_INTERNAL_SOURCE.createddt,
# MAGIC             updateddt = DBT_INTERNAL_SOURCE.updateddt
# MAGIC       when not matched then insert (location_sk, product_sk, source_sk, item, loc, source, startdate, dur, processdate, totdmd, ignoredmd, nonfcstcustorders, fcstcustorders, adjalloctotfcst, commitintransout, totship, soq, totsupply, schedrcpts, actualintransin, commitintransin, planarriv, statss, presentationqty, displayqty, incmincovdur, ss, projavail, covdur, projoh, unuseoh, expoh, createddt, updateddt)
# MAGIC       values (DBT_INTERNAL_SOURCE.location_sk, DBT_INTERNAL_SOURCE.product_sk, DBT_INTERNAL_SOURCE.source_sk, DBT_INTERNAL_SOURCE.item, DBT_INTERNAL_SOURCE.loc, DBT_INTERNAL_SOURCE.source, DBT_INTERNAL_SOURCE.startdate, DBT_INTERNAL_SOURCE.dur, DBT_INTERNAL_SOURCE.processdate, DBT_INTERNAL_SOURCE.totdmd, DBT_INTERNAL_SOURCE.ignoredmd, DBT_INTERNAL_SOURCE.nonfcstcustorders, DBT_INTERNAL_SOURCE.fcstcustorders, DBT_INTERNAL_SOURCE.adjalloctotfcst, DBT_INTERNAL_SOURCE.commitintransout, DBT_INTERNAL_SOURCE.totship, DBT_INTERNAL_SOURCE.soq, DBT_INTERNAL_SOURCE.totsupply, DBT_INTERNAL_SOURCE.schedrcpts, DBT_INTERNAL_SOURCE.actualintransin, DBT_INTERNAL_SOURCE.commitintransin, DBT_INTERNAL_SOURCE.planarriv, DBT_INTERNAL_SOURCE.statss, DBT_INTERNAL_SOURCE.presentationqty, DBT_INTERNAL_SOURCE.displayqty, DBT_INTERNAL_SOURCE.incmincovdur, DBT_INTERNAL_SOURCE.ss, DBT_INTERNAL_SOURCE.projavail, DBT_INTERNAL_SOURCE.covdur, DBT_INTERNAL_SOURCE.projoh, DBT_INTERNAL_SOURCE.unuseoh, DBT_INTERNAL_SOURCE.expoh, DBT_INTERNAL_SOURCE.createddt, DBT_INTERNAL_SOURCE.updateddt)

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }
