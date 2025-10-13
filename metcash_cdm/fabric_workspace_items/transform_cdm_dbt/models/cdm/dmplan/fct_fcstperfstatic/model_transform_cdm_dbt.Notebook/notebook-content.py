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
CREATE TABLE IF NOT EXISTS lh_cdm_dmplan.fct_fcstperfstatic (
          product_sk BIGINT,
          location_sk BIGINT,
          dmdunit STRING,
          dmdgroup STRING,
          loc STRING,
          model STRING,
          fcstdate INT,
          startdate INT,
          dur INT,
          lag INT,
          basefcst DOUBLE,
          tothist DOUBLE,
          totfcst DOUBLE,
          marketactivity DOUBLE,
          datadrivenevents DOUBLE,
          mediatype STRING,
          mediapriority INT,
          baseprice DOUBLE,
          promoprice DOUBLE,
          oosflag INT,
          newlineind INT,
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
    create or replace temporary view fct_fcstperfstatic__dbt_tmp as
SELECT
    Product_sk       AS product_sk,
    Location_sk      AS location_sk,
    DMDUNIT          AS dmdunit,
    DMDGROUP         AS dmdgroup,
    LOC              AS loc,
    Model            AS model,
    FCSTDate         AS fcstdate,
    StartDate        AS startdate,
    Dur              AS dur,
    Lag              AS lag,
    BaseFcst         AS basefcst,
    TotHist          AS tothist,
    TotFcst          AS totfcst,
    MarketActivity   AS marketactivity,
    DataDrivenEvents AS datadrivenevents,
    MediaType        AS mediatype,
    MediaPriority    AS mediapriority,
    BasePrice        AS baseprice,
    PromoPrice       AS promoprice,
    OOSFlag          AS oosflag,
    NewLineInd       AS newlineind,
    CreatedDt        AS createddt,
    UpdatedDt        AS updateddt
FROM lh_cdm_stg.BY_FCT_FcstPerfStatic
WHERE UpdatedDt > (SELECT COALESCE(MAX(updateddt), '1900-01-01') FROM lh_cdm_dmplan.fct_fcstperfstatic)'''

for s in sql.split(';\n'):
    spark.sql(s)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


sql = '''
  merge into lh_cdm_dmplan.fct_fcstperfstatic as DBT_INTERNAL_DEST
      using fct_fcstperfstatic__dbt_tmp as DBT_INTERNAL_SOURCE
      on 
                  DBT_INTERNAL_SOURCE.dmdunit = DBT_INTERNAL_DEST.dmdunit
               and 
                  DBT_INTERNAL_SOURCE.dmdgroup = DBT_INTERNAL_DEST.dmdgroup
               and 
                  DBT_INTERNAL_SOURCE.loc = DBT_INTERNAL_DEST.loc
               and 
                  DBT_INTERNAL_SOURCE.model = DBT_INTERNAL_DEST.model
               and 
                  DBT_INTERNAL_SOURCE.fcstdate = DBT_INTERNAL_DEST.fcstdate
               and 
                  DBT_INTERNAL_SOURCE.startdate = DBT_INTERNAL_DEST.startdate
      when matched then update set
            product_sk = DBT_INTERNAL_SOURCE.product_sk,
            location_sk = DBT_INTERNAL_SOURCE.location_sk,
            dmdunit = DBT_INTERNAL_SOURCE.dmdunit,
            dmdgroup = DBT_INTERNAL_SOURCE.dmdgroup,
            loc = DBT_INTERNAL_SOURCE.loc,
            model = DBT_INTERNAL_SOURCE.model,
            fcstdate = DBT_INTERNAL_SOURCE.fcstdate,
            startdate = DBT_INTERNAL_SOURCE.startdate,
            dur = DBT_INTERNAL_SOURCE.dur,
            lag = DBT_INTERNAL_SOURCE.lag,
            basefcst = DBT_INTERNAL_SOURCE.basefcst,
            tothist = DBT_INTERNAL_SOURCE.tothist,
            totfcst = DBT_INTERNAL_SOURCE.totfcst,
            marketactivity = DBT_INTERNAL_SOURCE.marketactivity,
            datadrivenevents = DBT_INTERNAL_SOURCE.datadrivenevents,
            mediatype = DBT_INTERNAL_SOURCE.mediatype,
            mediapriority = DBT_INTERNAL_SOURCE.mediapriority,
            baseprice = DBT_INTERNAL_SOURCE.baseprice,
            promoprice = DBT_INTERNAL_SOURCE.promoprice,
            oosflag = DBT_INTERNAL_SOURCE.oosflag,
            newlineind = DBT_INTERNAL_SOURCE.newlineind,
            createddt = DBT_INTERNAL_SOURCE.createddt,
            updateddt = DBT_INTERNAL_SOURCE.updateddt
      when not matched then insert (product_sk, location_sk, dmdunit, dmdgroup, loc, model, fcstdate, startdate, dur, lag, basefcst, tothist, totfcst, marketactivity, datadrivenevents, mediatype, mediapriority, baseprice, promoprice, oosflag, newlineind, createddt, updateddt)
      values (DBT_INTERNAL_SOURCE.product_sk, DBT_INTERNAL_SOURCE.location_sk, DBT_INTERNAL_SOURCE.dmdunit, DBT_INTERNAL_SOURCE.dmdgroup, DBT_INTERNAL_SOURCE.loc, DBT_INTERNAL_SOURCE.model, DBT_INTERNAL_SOURCE.fcstdate, DBT_INTERNAL_SOURCE.startdate, DBT_INTERNAL_SOURCE.dur, DBT_INTERNAL_SOURCE.lag, DBT_INTERNAL_SOURCE.basefcst, DBT_INTERNAL_SOURCE.tothist, DBT_INTERNAL_SOURCE.totfcst, DBT_INTERNAL_SOURCE.marketactivity, DBT_INTERNAL_SOURCE.datadrivenevents, DBT_INTERNAL_SOURCE.mediatype, DBT_INTERNAL_SOURCE.mediapriority, DBT_INTERNAL_SOURCE.baseprice, DBT_INTERNAL_SOURCE.promoprice, DBT_INTERNAL_SOURCE.oosflag, DBT_INTERNAL_SOURCE.newlineind, DBT_INTERNAL_SOURCE.createddt, DBT_INTERNAL_SOURCE.updateddt)'''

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
# MAGIC CREATE TABLE IF NOT EXISTS lh_cdm_dmplan.fct_fcstperfstatic (
# MAGIC           product_sk BIGINT,
# MAGIC           location_sk BIGINT,
# MAGIC           dmdunit STRING,
# MAGIC           dmdgroup STRING,
# MAGIC           loc STRING,
# MAGIC           model STRING,
# MAGIC           fcstdate INT,
# MAGIC           startdate INT,
# MAGIC           dur INT,
# MAGIC           lag INT,
# MAGIC           basefcst DOUBLE,
# MAGIC           tothist DOUBLE,
# MAGIC           totfcst DOUBLE,
# MAGIC           marketactivity DOUBLE,
# MAGIC           datadrivenevents DOUBLE,
# MAGIC           mediatype STRING,
# MAGIC           mediapriority INT,
# MAGIC           baseprice DOUBLE,
# MAGIC           promoprice DOUBLE,
# MAGIC           oosflag INT,
# MAGIC           newlineind INT,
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
# MAGIC     create or replace temporary view fct_fcstperfstatic__dbt_tmp as
# MAGIC SELECT
# MAGIC     Product_sk       AS product_sk,
# MAGIC     Location_sk      AS location_sk,
# MAGIC     DMDUNIT          AS dmdunit,
# MAGIC     DMDGROUP         AS dmdgroup,
# MAGIC     LOC              AS loc,
# MAGIC     Model            AS model,
# MAGIC     FCSTDate         AS fcstdate,
# MAGIC     StartDate        AS startdate,
# MAGIC     Dur              AS dur,
# MAGIC     Lag              AS lag,
# MAGIC     BaseFcst         AS basefcst,
# MAGIC     TotHist          AS tothist,
# MAGIC     TotFcst          AS totfcst,
# MAGIC     MarketActivity   AS marketactivity,
# MAGIC     DataDrivenEvents AS datadrivenevents,
# MAGIC     MediaType        AS mediatype,
# MAGIC     MediaPriority    AS mediapriority,
# MAGIC     BasePrice        AS baseprice,
# MAGIC     PromoPrice       AS promoprice,
# MAGIC     OOSFlag          AS oosflag,
# MAGIC     NewLineInd       AS newlineind,
# MAGIC     CreatedDt        AS createddt,
# MAGIC     UpdatedDt        AS updateddt
# MAGIC FROM lh_cdm_stg.BY_FCT_FcstPerfStatic
# MAGIC WHERE UpdatedDt > (SELECT COALESCE(MAX(updateddt), '1900-01-01') FROM lh_cdm_dmplan.fct_fcstperfstatic)

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC   merge into lh_cdm_dmplan.fct_fcstperfstatic as DBT_INTERNAL_DEST
# MAGIC       using fct_fcstperfstatic__dbt_tmp as DBT_INTERNAL_SOURCE
# MAGIC       on 
# MAGIC                   DBT_INTERNAL_SOURCE.dmdunit = DBT_INTERNAL_DEST.dmdunit
# MAGIC                and 
# MAGIC                   DBT_INTERNAL_SOURCE.dmdgroup = DBT_INTERNAL_DEST.dmdgroup
# MAGIC                and 
# MAGIC                   DBT_INTERNAL_SOURCE.loc = DBT_INTERNAL_DEST.loc
# MAGIC                and 
# MAGIC                   DBT_INTERNAL_SOURCE.model = DBT_INTERNAL_DEST.model
# MAGIC                and 
# MAGIC                   DBT_INTERNAL_SOURCE.fcstdate = DBT_INTERNAL_DEST.fcstdate
# MAGIC                and 
# MAGIC                   DBT_INTERNAL_SOURCE.startdate = DBT_INTERNAL_DEST.startdate
# MAGIC       when matched then update set
# MAGIC             product_sk = DBT_INTERNAL_SOURCE.product_sk,
# MAGIC             location_sk = DBT_INTERNAL_SOURCE.location_sk,
# MAGIC             dmdunit = DBT_INTERNAL_SOURCE.dmdunit,
# MAGIC             dmdgroup = DBT_INTERNAL_SOURCE.dmdgroup,
# MAGIC             loc = DBT_INTERNAL_SOURCE.loc,
# MAGIC             model = DBT_INTERNAL_SOURCE.model,
# MAGIC             fcstdate = DBT_INTERNAL_SOURCE.fcstdate,
# MAGIC             startdate = DBT_INTERNAL_SOURCE.startdate,
# MAGIC             dur = DBT_INTERNAL_SOURCE.dur,
# MAGIC             lag = DBT_INTERNAL_SOURCE.lag,
# MAGIC             basefcst = DBT_INTERNAL_SOURCE.basefcst,
# MAGIC             tothist = DBT_INTERNAL_SOURCE.tothist,
# MAGIC             totfcst = DBT_INTERNAL_SOURCE.totfcst,
# MAGIC             marketactivity = DBT_INTERNAL_SOURCE.marketactivity,
# MAGIC             datadrivenevents = DBT_INTERNAL_SOURCE.datadrivenevents,
# MAGIC             mediatype = DBT_INTERNAL_SOURCE.mediatype,
# MAGIC             mediapriority = DBT_INTERNAL_SOURCE.mediapriority,
# MAGIC             baseprice = DBT_INTERNAL_SOURCE.baseprice,
# MAGIC             promoprice = DBT_INTERNAL_SOURCE.promoprice,
# MAGIC             oosflag = DBT_INTERNAL_SOURCE.oosflag,
# MAGIC             newlineind = DBT_INTERNAL_SOURCE.newlineind,
# MAGIC             createddt = DBT_INTERNAL_SOURCE.createddt,
# MAGIC             updateddt = DBT_INTERNAL_SOURCE.updateddt
# MAGIC       when not matched then insert (product_sk, location_sk, dmdunit, dmdgroup, loc, model, fcstdate, startdate, dur, lag, basefcst, tothist, totfcst, marketactivity, datadrivenevents, mediatype, mediapriority, baseprice, promoprice, oosflag, newlineind, createddt, updateddt)
# MAGIC       values (DBT_INTERNAL_SOURCE.product_sk, DBT_INTERNAL_SOURCE.location_sk, DBT_INTERNAL_SOURCE.dmdunit, DBT_INTERNAL_SOURCE.dmdgroup, DBT_INTERNAL_SOURCE.loc, DBT_INTERNAL_SOURCE.model, DBT_INTERNAL_SOURCE.fcstdate, DBT_INTERNAL_SOURCE.startdate, DBT_INTERNAL_SOURCE.dur, DBT_INTERNAL_SOURCE.lag, DBT_INTERNAL_SOURCE.basefcst, DBT_INTERNAL_SOURCE.tothist, DBT_INTERNAL_SOURCE.totfcst, DBT_INTERNAL_SOURCE.marketactivity, DBT_INTERNAL_SOURCE.datadrivenevents, DBT_INTERNAL_SOURCE.mediatype, DBT_INTERNAL_SOURCE.mediapriority, DBT_INTERNAL_SOURCE.baseprice, DBT_INTERNAL_SOURCE.promoprice, DBT_INTERNAL_SOURCE.oosflag, DBT_INTERNAL_SOURCE.newlineind, DBT_INTERNAL_SOURCE.createddt, DBT_INTERNAL_SOURCE.updateddt)

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }
