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
CREATE TABLE IF NOT EXISTS lh_cdm_dmplan.fct_fcstspecs (
          location_sk BIGINT,
          product_sk BIGINT,
          loc STRING,
          dmdgroup STRING,
          dmdunit STRING,
          fcstdate INT,
          startdate INT,
          basefcst DOUBLE,
          fcstdde DOUBLE,
          marketactivity DOUBLE,
          finalfcst DOUBLE,
          mediatype STRING,
          mediapriority INT,
          baseprice DOUBLE,
          promoprice DOUBLE,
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
    create or replace temporary view fct_fcstspecs__dbt_tmp as
SELECT
    Location_sk     AS location_sk,
    Product_sk      AS product_sk,
    Loc             AS loc,
    DmdGroup        AS dmdgroup,
    DmdUnit         AS dmdunit,
    FCSTDATE        AS fcstdate,
    STARTDATE       AS startdate,
    BaseFcst        AS basefcst,
    FcstDDE         AS fcstdde,
    MarketActivity  AS marketactivity,
    FinalFcst       AS finalfcst,
    MediaType       AS mediatype,
    MediaPriority   AS mediapriority,
    BasePrice       AS baseprice,
    PromoPrice      AS promoprice,
    CreatedDt       AS createddt,
    UpdatedDt       AS updateddt
FROM lh_cdm_stg.BY_FCT_FcstSpecs
WHERE UpdatedDt > (SELECT COALESCE(MAX(updateddt), '1900-01-01') FROM lh_cdm_dmplan.fct_fcstspecs)'''

for s in sql.split(';\n'):
    spark.sql(s)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


sql = '''
  merge into lh_cdm_dmplan.fct_fcstspecs as DBT_INTERNAL_DEST
      using fct_fcstspecs__dbt_tmp as DBT_INTERNAL_SOURCE
      on 
                  DBT_INTERNAL_SOURCE.dmdunit = DBT_INTERNAL_DEST.dmdunit
               and 
                  DBT_INTERNAL_SOURCE.dmdgroup = DBT_INTERNAL_DEST.dmdgroup
               and 
                  DBT_INTERNAL_SOURCE.loc = DBT_INTERNAL_DEST.loc
               and 
                  DBT_INTERNAL_SOURCE.fcstdate = DBT_INTERNAL_DEST.fcstdate
               and 
                  DBT_INTERNAL_SOURCE.startdate = DBT_INTERNAL_DEST.startdate
               and 
                  DBT_INTERNAL_SOURCE.createddt = DBT_INTERNAL_DEST.createddt
      when matched then update set
            location_sk = DBT_INTERNAL_SOURCE.location_sk,
            product_sk = DBT_INTERNAL_SOURCE.product_sk,
            loc = DBT_INTERNAL_SOURCE.loc,
            dmdgroup = DBT_INTERNAL_SOURCE.dmdgroup,
            dmdunit = DBT_INTERNAL_SOURCE.dmdunit,
            fcstdate = DBT_INTERNAL_SOURCE.fcstdate,
            startdate = DBT_INTERNAL_SOURCE.startdate,
            basefcst = DBT_INTERNAL_SOURCE.basefcst,
            fcstdde = DBT_INTERNAL_SOURCE.fcstdde,
            marketactivity = DBT_INTERNAL_SOURCE.marketactivity,
            finalfcst = DBT_INTERNAL_SOURCE.finalfcst,
            mediatype = DBT_INTERNAL_SOURCE.mediatype,
            mediapriority = DBT_INTERNAL_SOURCE.mediapriority,
            baseprice = DBT_INTERNAL_SOURCE.baseprice,
            promoprice = DBT_INTERNAL_SOURCE.promoprice,
            createddt = DBT_INTERNAL_SOURCE.createddt,
            updateddt = DBT_INTERNAL_SOURCE.updateddt
      when not matched then insert (location_sk, product_sk, loc, dmdgroup, dmdunit, fcstdate, startdate, basefcst, fcstdde, marketactivity, finalfcst, mediatype, mediapriority, baseprice, promoprice, createddt, updateddt)
      values (DBT_INTERNAL_SOURCE.location_sk, DBT_INTERNAL_SOURCE.product_sk, DBT_INTERNAL_SOURCE.loc, DBT_INTERNAL_SOURCE.dmdgroup, DBT_INTERNAL_SOURCE.dmdunit, DBT_INTERNAL_SOURCE.fcstdate, DBT_INTERNAL_SOURCE.startdate, DBT_INTERNAL_SOURCE.basefcst, DBT_INTERNAL_SOURCE.fcstdde, DBT_INTERNAL_SOURCE.marketactivity, DBT_INTERNAL_SOURCE.finalfcst, DBT_INTERNAL_SOURCE.mediatype, DBT_INTERNAL_SOURCE.mediapriority, DBT_INTERNAL_SOURCE.baseprice, DBT_INTERNAL_SOURCE.promoprice, DBT_INTERNAL_SOURCE.createddt, DBT_INTERNAL_SOURCE.updateddt)'''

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
# MAGIC CREATE TABLE IF NOT EXISTS lh_cdm_dmplan.fct_fcstspecs (
# MAGIC           location_sk BIGINT,
# MAGIC           product_sk BIGINT,
# MAGIC           loc STRING,
# MAGIC           dmdgroup STRING,
# MAGIC           dmdunit STRING,
# MAGIC           fcstdate INT,
# MAGIC           startdate INT,
# MAGIC           basefcst DOUBLE,
# MAGIC           fcstdde DOUBLE,
# MAGIC           marketactivity DOUBLE,
# MAGIC           finalfcst DOUBLE,
# MAGIC           mediatype STRING,
# MAGIC           mediapriority INT,
# MAGIC           baseprice DOUBLE,
# MAGIC           promoprice DOUBLE,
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
# MAGIC     create or replace temporary view fct_fcstspecs__dbt_tmp as
# MAGIC SELECT
# MAGIC     Location_sk     AS location_sk,
# MAGIC     Product_sk      AS product_sk,
# MAGIC     Loc             AS loc,
# MAGIC     DmdGroup        AS dmdgroup,
# MAGIC     DmdUnit         AS dmdunit,
# MAGIC     FCSTDATE        AS fcstdate,
# MAGIC     STARTDATE       AS startdate,
# MAGIC     BaseFcst        AS basefcst,
# MAGIC     FcstDDE         AS fcstdde,
# MAGIC     MarketActivity  AS marketactivity,
# MAGIC     FinalFcst       AS finalfcst,
# MAGIC     MediaType       AS mediatype,
# MAGIC     MediaPriority   AS mediapriority,
# MAGIC     BasePrice       AS baseprice,
# MAGIC     PromoPrice      AS promoprice,
# MAGIC     CreatedDt       AS createddt,
# MAGIC     UpdatedDt       AS updateddt
# MAGIC FROM lh_cdm_stg.BY_FCT_FcstSpecs
# MAGIC WHERE UpdatedDt > (SELECT COALESCE(MAX(updateddt), '1900-01-01') FROM lh_cdm_dmplan.fct_fcstspecs)

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC   merge into lh_cdm_dmplan.fct_fcstspecs as DBT_INTERNAL_DEST
# MAGIC       using fct_fcstspecs__dbt_tmp as DBT_INTERNAL_SOURCE
# MAGIC       on 
# MAGIC                   DBT_INTERNAL_SOURCE.dmdunit = DBT_INTERNAL_DEST.dmdunit
# MAGIC                and 
# MAGIC                   DBT_INTERNAL_SOURCE.dmdgroup = DBT_INTERNAL_DEST.dmdgroup
# MAGIC                and 
# MAGIC                   DBT_INTERNAL_SOURCE.loc = DBT_INTERNAL_DEST.loc
# MAGIC                and 
# MAGIC                   DBT_INTERNAL_SOURCE.fcstdate = DBT_INTERNAL_DEST.fcstdate
# MAGIC                and 
# MAGIC                   DBT_INTERNAL_SOURCE.startdate = DBT_INTERNAL_DEST.startdate
# MAGIC                and 
# MAGIC                   DBT_INTERNAL_SOURCE.createddt = DBT_INTERNAL_DEST.createddt
# MAGIC       when matched then update set
# MAGIC             location_sk = DBT_INTERNAL_SOURCE.location_sk,
# MAGIC             product_sk = DBT_INTERNAL_SOURCE.product_sk,
# MAGIC             loc = DBT_INTERNAL_SOURCE.loc,
# MAGIC             dmdgroup = DBT_INTERNAL_SOURCE.dmdgroup,
# MAGIC             dmdunit = DBT_INTERNAL_SOURCE.dmdunit,
# MAGIC             fcstdate = DBT_INTERNAL_SOURCE.fcstdate,
# MAGIC             startdate = DBT_INTERNAL_SOURCE.startdate,
# MAGIC             basefcst = DBT_INTERNAL_SOURCE.basefcst,
# MAGIC             fcstdde = DBT_INTERNAL_SOURCE.fcstdde,
# MAGIC             marketactivity = DBT_INTERNAL_SOURCE.marketactivity,
# MAGIC             finalfcst = DBT_INTERNAL_SOURCE.finalfcst,
# MAGIC             mediatype = DBT_INTERNAL_SOURCE.mediatype,
# MAGIC             mediapriority = DBT_INTERNAL_SOURCE.mediapriority,
# MAGIC             baseprice = DBT_INTERNAL_SOURCE.baseprice,
# MAGIC             promoprice = DBT_INTERNAL_SOURCE.promoprice,
# MAGIC             createddt = DBT_INTERNAL_SOURCE.createddt,
# MAGIC             updateddt = DBT_INTERNAL_SOURCE.updateddt
# MAGIC       when not matched then insert (location_sk, product_sk, loc, dmdgroup, dmdunit, fcstdate, startdate, basefcst, fcstdde, marketactivity, finalfcst, mediatype, mediapriority, baseprice, promoprice, createddt, updateddt)
# MAGIC       values (DBT_INTERNAL_SOURCE.location_sk, DBT_INTERNAL_SOURCE.product_sk, DBT_INTERNAL_SOURCE.loc, DBT_INTERNAL_SOURCE.dmdgroup, DBT_INTERNAL_SOURCE.dmdunit, DBT_INTERNAL_SOURCE.fcstdate, DBT_INTERNAL_SOURCE.startdate, DBT_INTERNAL_SOURCE.basefcst, DBT_INTERNAL_SOURCE.fcstdde, DBT_INTERNAL_SOURCE.marketactivity, DBT_INTERNAL_SOURCE.finalfcst, DBT_INTERNAL_SOURCE.mediatype, DBT_INTERNAL_SOURCE.mediapriority, DBT_INTERNAL_SOURCE.baseprice, DBT_INTERNAL_SOURCE.promoprice, DBT_INTERNAL_SOURCE.createddt, DBT_INTERNAL_SOURCE.updateddt)

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }
