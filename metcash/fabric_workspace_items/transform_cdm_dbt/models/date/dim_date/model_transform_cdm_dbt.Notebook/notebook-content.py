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
        CREATE TABLE IF NOT EXISTS dim_date ( DATE_SK BIGINT, GREG_DATE TIMESTAMP, GREG_DAY_NM STRING, GREG_DAY_ABBR_NM STRING, GREG_WK_DAY_NUM DECIMAL(5,0), GREG_WK_START_DT TIMESTAMP, GREG_WK_END_DT TIMESTAMP, GREG_MTH_DAY_NUM DECIMAL(5,0), GREG_MTH_WK_NUM DECIMAL(5,0), GREG_MTH_NUM DECIMAL(5,0), GREG_MONTH_NM STRING, GREG_MTH_ABBR_NM STRING, GREG_MTH_START_DT TIMESTAMP, GREG_MTH_END_DT TIMESTAMP, GREG_QTR_NUM DECIMAL(5,0), GREG_QTR_NM STRING, GREG_QTR_START_DT TIMESTAMP, GREG_QTR_END_DT TIMESTAMP, GREG_YEAR_DAY_NUM DECIMAL(5,0), GREG_YEAR_WK_NUM DECIMAL(5,0), GREG_YEAR_NUM DECIMAL(5,0), GREG_YEAR_NM STRING, GREG_YEAR_START_DT TIMESTAMP, GREG_YEAR_END_DT TIMESTAMP, GREG_MLST_DAY_IND STRING, GREG_QLST_DAY_IND STRING, GREG_YLST_DAY_IND STRING, PROM_DATE TIMESTAMP, PROM_DAY_NM STRING, PROM_DAY_ABBR_NM STRING, PROM_WK_DAY_NUM DECIMAL(5,0), PROM_WK_START_DT TIMESTAMP, PROM_WK_END_DT TIMESTAMP, PROM_MTH_DAY_NUM DECIMAL(5,0), PROM_MTH_WK_NUM DECIMAL(5,0), PROM_MTH_NUM DECIMAL(5,0), PROM_MONTH_NM STRING, PROM_MTH_ABBR_NM STRING, PROM_MTH_START_DT TIMESTAMP, PROM_MTH_END_DT TIMESTAMP, PROM_QTR_NUM DECIMAL(5,0), PROM_QTR_NM STRING, PROM_QTR_START_DT TIMESTAMP, PROM_QTR_END_DT TIMESTAMP, PROM_YEAR_DAY_NUM DECIMAL(5,0), PROM_YEAR_WK_NUM DECIMAL(5,0), PROM_YEAR_NUM DECIMAL(5,0), PROM_YEAR_NM STRING, PROM_YEAR_START_DT TIMESTAMP, PROM_YEAR_END_DT TIMESTAMP, PROM_MLST_DAY_IND STRING, PROM_QLST_DAY_IND STRING, PROM_YLST_DAY_IND STRING, FISC_DATE TIMESTAMP, FISC_DAY_NM STRING, FISC_DAY_ABBR_NM STRING, FISC_WK_DAY_NUM DECIMAL(5,0), FISC_WK_START_DT TIMESTAMP, FISC_WK_END_DT TIMESTAMP, FISC_MTH_DAY_NUM DECIMAL(5,0), FISC_MTH_WK_NUM DECIMAL(5,0), FISC_MTH_NUM DECIMAL(5,0), FISC_MONTH_NM STRING, FISC_MTH_ABBR_NM STRING, FISC_MTH_START_DT TIMESTAMP, FISC_MTH_END_DT TIMESTAMP, FISC_QTR_NUM DECIMAL(5,0), FISC_QTR_NM STRING, FISC_QTR_START_DT TIMESTAMP, FISC_QTR_END_DT TIMESTAMP, FISC_YEAR_DAY_NUM DECIMAL(5,0), FISC_YEAR_WK_NUM DECIMAL(5,0), FISC_YEAR_NUM DECIMAL(5,0), FISC_YEAR_NM STRING, FISC_YEAR_START_DT TIMESTAMP, FISC_YEAR_END_DT TIMESTAMP, FISC_MLST_DAY_IND STRING, FISC_QLST_DAY_IND STRING, FISC_YLST_DAY_IND STRING, NATFIN_DATE TIMESTAMP, NATFIN_DAY_NM STRING, NATFIN_DAY_ABBR_NM STRING, NATFIN_WK_DAY_NUM DECIMAL(5,0), NATFIN_WK_START_DT TIMESTAMP, NATFIN_WK_END_DT TIMESTAMP, NATFIN_MTH_DAY_NUM DECIMAL(5,0), NATFIN_MTH_WK_NUM DECIMAL(5,0), NATFIN_MTH_NUM DECIMAL(5,0), NATFIN_MONTH_NM STRING, NATFIN_MTH_ABBR_NM STRING, NATF_MTH_START_DT TIMESTAMP, NATFIN_MTH_END_DT TIMESTAMP, NATFIN_QTR_NUM DECIMAL(5,0), NATFIN_QTR_NM STRING, NATF_QTR_START_DT TIMESTAMP, NATFIN_QTR_END_DT TIMESTAMP, NATF_YEAR_DAY_NUM DECIMAL(5,0), NATFIN_YEAR_WK_NUM DECIMAL(5,0), NATFIN_YEAR_NUM DECIMAL(5,0), NATFIN_YEAR_NM STRING, NATF_YEAR_START_DT TIMESTAMP, NATFIN_YEAR_END_DT TIMESTAMP, NATF_MLST_DAY_IND STRING, NATF_QLST_DAY_IND STRING, NATF_YLST_DAY_IND STRING, DAYLIGHT_SAV_IND STRING, CREATED_BATCH_NO DECIMAL(9,0), UPDATED_BATCH_NO DECIMAL(9,0), CREATED_DT TIMESTAMP, UPDATED_DT TIMESTAMP )'''

for s in sql.split(';\n'):
    spark.sql(s)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


sql = '''
    create or replace temporary view dim_date__dbt_tmp as
SELECT  DATE_SK
      ,GREG_DATE
      ,GREG_DAY_NM
      ,GREG_DAY_ABBR_NM
      ,GREG_WK_DAY_NUM
      ,GREG_WK_START_DT
      ,GREG_WK_END_DT
      ,GREG_MTH_DAY_NUM
      ,GREG_MTH_WK_NUM
      ,GREG_MTH_NUM
      ,GREG_MONTH_NM
      ,GREG_MTH_ABBR_NM
      ,GREG_MTH_START_DT
      ,GREG_MTH_END_DT
      ,GREG_QTR_NUM
      ,GREG_QTR_NM
      ,GREG_QTR_START_DT
      ,GREG_QTR_END_DT
      ,GREG_YEAR_DAY_NUM
      ,GREG_YEAR_WK_NUM
      ,GREG_YEAR_NUM
      ,GREG_YEAR_NM
      ,GREG_YEAR_START_DT
      ,GREG_YEAR_END_DT
      ,GREG_MLST_DAY_IND
      ,GREG_QLST_DAY_IND
      ,GREG_YLST_DAY_IND
      ,PROM_DATE
      ,PROM_DAY_NM
      ,PROM_DAY_ABBR_NM
      ,PROM_WK_DAY_NUM
      ,PROM_WK_START_DT
      ,PROM_WK_END_DT
      ,PROM_MTH_DAY_NUM
      ,PROM_MTH_WK_NUM
      ,PROM_MTH_NUM
      ,PROM_MONTH_NM
      ,PROM_MTH_ABBR_NM
      ,PROM_MTH_START_DT
      ,PROM_MTH_END_DT
      ,PROM_QTR_NUM
      ,PROM_QTR_NM
      ,PROM_QTR_START_DT
      ,PROM_QTR_END_DT
      ,PROM_YEAR_DAY_NUM
      ,PROM_YEAR_WK_NUM
      ,PROM_YEAR_NUM
      ,PROM_YEAR_NM
      ,PROM_YEAR_START_DT
      ,PROM_YEAR_END_DT
      ,PROM_MLST_DAY_IND
      ,PROM_QLST_DAY_IND
      ,PROM_YLST_DAY_IND
      ,FISC_DATE
      ,FISC_DAY_NM
      ,FISC_DAY_ABBR_NM
      ,FISC_WK_DAY_NUM
      ,FISC_WK_START_DT
      ,FISC_WK_END_DT
      ,FISC_MTH_DAY_NUM
      ,FISC_MTH_WK_NUM
      ,FISC_MTH_NUM
      ,FISC_MONTH_NM
      ,FISC_MTH_ABBR_NM
      ,FISC_MTH_START_DT
      ,FISC_MTH_END_DT
      ,FISC_QTR_NUM
      ,FISC_QTR_NM
      ,FISC_QTR_START_DT
      ,FISC_QTR_END_DT
      ,FISC_YEAR_DAY_NUM
      ,FISC_YEAR_WK_NUM
      ,FISC_YEAR_NUM
      ,FISC_YEAR_NM
      ,FISC_YEAR_START_DT
      ,FISC_YEAR_END_DT
      ,FISC_MLST_DAY_IND
      ,FISC_QLST_DAY_IND
      ,FISC_YLST_DAY_IND
      ,NATFIN_DATE
      ,NATFIN_DAY_NM
      ,NATFIN_DAY_ABBR_NM
      ,NATFIN_WK_DAY_NUM
      ,NATFIN_WK_START_DT
      ,NATFIN_WK_END_DT
      ,NATFIN_MTH_DAY_NUM
      ,NATFIN_MTH_WK_NUM
      ,NATFIN_MTH_NUM
      ,NATFIN_MONTH_NM
      ,NATFIN_MTH_ABBR_NM
      ,NATF_MTH_START_DT
      ,NATFIN_MTH_END_DT
      ,NATFIN_QTR_NUM
      ,NATFIN_QTR_NM
      ,NATF_QTR_START_DT
      ,NATFIN_QTR_END_DT
      ,NATF_YEAR_DAY_NUM
      ,NATFIN_YEAR_WK_NUM
      ,NATFIN_YEAR_NUM
      ,NATFIN_YEAR_NM
      ,NATF_YEAR_START_DT
      ,NATFIN_YEAR_END_DT
      ,NATF_MLST_DAY_IND
      ,NATF_QLST_DAY_IND
      ,NATF_YLST_DAY_IND
      ,DAYLIGHT_SAV_IND
      ,CREATED_BATCH_NO
      ,UPDATED_BATCH_NO
      ,CREATED_DT
      ,UPDATED_DT
  FROM lh_cdm_stg.HANA_DIM_DATE'''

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
  merge into lh_cdm_cmn.dim_date as DBT_INTERNAL_DEST
      using dim_date__dbt_tmp as DBT_INTERNAL_SOURCE
      on 
                  DBT_INTERNAL_SOURCE.DATE_SK = DBT_INTERNAL_DEST.DATE_SK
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
# MAGIC         CREATE TABLE IF NOT EXISTS dim_date ( DATE_SK BIGINT, GREG_DATE TIMESTAMP, GREG_DAY_NM STRING, GREG_DAY_ABBR_NM STRING, GREG_WK_DAY_NUM DECIMAL(5,0), GREG_WK_START_DT TIMESTAMP, GREG_WK_END_DT TIMESTAMP, GREG_MTH_DAY_NUM DECIMAL(5,0), GREG_MTH_WK_NUM DECIMAL(5,0), GREG_MTH_NUM DECIMAL(5,0), GREG_MONTH_NM STRING, GREG_MTH_ABBR_NM STRING, GREG_MTH_START_DT TIMESTAMP, GREG_MTH_END_DT TIMESTAMP, GREG_QTR_NUM DECIMAL(5,0), GREG_QTR_NM STRING, GREG_QTR_START_DT TIMESTAMP, GREG_QTR_END_DT TIMESTAMP, GREG_YEAR_DAY_NUM DECIMAL(5,0), GREG_YEAR_WK_NUM DECIMAL(5,0), GREG_YEAR_NUM DECIMAL(5,0), GREG_YEAR_NM STRING, GREG_YEAR_START_DT TIMESTAMP, GREG_YEAR_END_DT TIMESTAMP, GREG_MLST_DAY_IND STRING, GREG_QLST_DAY_IND STRING, GREG_YLST_DAY_IND STRING, PROM_DATE TIMESTAMP, PROM_DAY_NM STRING, PROM_DAY_ABBR_NM STRING, PROM_WK_DAY_NUM DECIMAL(5,0), PROM_WK_START_DT TIMESTAMP, PROM_WK_END_DT TIMESTAMP, PROM_MTH_DAY_NUM DECIMAL(5,0), PROM_MTH_WK_NUM DECIMAL(5,0), PROM_MTH_NUM DECIMAL(5,0), PROM_MONTH_NM STRING, PROM_MTH_ABBR_NM STRING, PROM_MTH_START_DT TIMESTAMP, PROM_MTH_END_DT TIMESTAMP, PROM_QTR_NUM DECIMAL(5,0), PROM_QTR_NM STRING, PROM_QTR_START_DT TIMESTAMP, PROM_QTR_END_DT TIMESTAMP, PROM_YEAR_DAY_NUM DECIMAL(5,0), PROM_YEAR_WK_NUM DECIMAL(5,0), PROM_YEAR_NUM DECIMAL(5,0), PROM_YEAR_NM STRING, PROM_YEAR_START_DT TIMESTAMP, PROM_YEAR_END_DT TIMESTAMP, PROM_MLST_DAY_IND STRING, PROM_QLST_DAY_IND STRING, PROM_YLST_DAY_IND STRING, FISC_DATE TIMESTAMP, FISC_DAY_NM STRING, FISC_DAY_ABBR_NM STRING, FISC_WK_DAY_NUM DECIMAL(5,0), FISC_WK_START_DT TIMESTAMP, FISC_WK_END_DT TIMESTAMP, FISC_MTH_DAY_NUM DECIMAL(5,0), FISC_MTH_WK_NUM DECIMAL(5,0), FISC_MTH_NUM DECIMAL(5,0), FISC_MONTH_NM STRING, FISC_MTH_ABBR_NM STRING, FISC_MTH_START_DT TIMESTAMP, FISC_MTH_END_DT TIMESTAMP, FISC_QTR_NUM DECIMAL(5,0), FISC_QTR_NM STRING, FISC_QTR_START_DT TIMESTAMP, FISC_QTR_END_DT TIMESTAMP, FISC_YEAR_DAY_NUM DECIMAL(5,0), FISC_YEAR_WK_NUM DECIMAL(5,0), FISC_YEAR_NUM DECIMAL(5,0), FISC_YEAR_NM STRING, FISC_YEAR_START_DT TIMESTAMP, FISC_YEAR_END_DT TIMESTAMP, FISC_MLST_DAY_IND STRING, FISC_QLST_DAY_IND STRING, FISC_YLST_DAY_IND STRING, NATFIN_DATE TIMESTAMP, NATFIN_DAY_NM STRING, NATFIN_DAY_ABBR_NM STRING, NATFIN_WK_DAY_NUM DECIMAL(5,0), NATFIN_WK_START_DT TIMESTAMP, NATFIN_WK_END_DT TIMESTAMP, NATFIN_MTH_DAY_NUM DECIMAL(5,0), NATFIN_MTH_WK_NUM DECIMAL(5,0), NATFIN_MTH_NUM DECIMAL(5,0), NATFIN_MONTH_NM STRING, NATFIN_MTH_ABBR_NM STRING, NATF_MTH_START_DT TIMESTAMP, NATFIN_MTH_END_DT TIMESTAMP, NATFIN_QTR_NUM DECIMAL(5,0), NATFIN_QTR_NM STRING, NATF_QTR_START_DT TIMESTAMP, NATFIN_QTR_END_DT TIMESTAMP, NATF_YEAR_DAY_NUM DECIMAL(5,0), NATFIN_YEAR_WK_NUM DECIMAL(5,0), NATFIN_YEAR_NUM DECIMAL(5,0), NATFIN_YEAR_NM STRING, NATF_YEAR_START_DT TIMESTAMP, NATFIN_YEAR_END_DT TIMESTAMP, NATF_MLST_DAY_IND STRING, NATF_QLST_DAY_IND STRING, NATF_YLST_DAY_IND STRING, DAYLIGHT_SAV_IND STRING, CREATED_BATCH_NO DECIMAL(9,0), UPDATED_BATCH_NO DECIMAL(9,0), CREATED_DT TIMESTAMP, UPDATED_DT TIMESTAMP )

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC     create or replace temporary view dim_date__dbt_tmp as
# MAGIC SELECT  DATE_SK
# MAGIC       ,GREG_DATE
# MAGIC       ,GREG_DAY_NM
# MAGIC       ,GREG_DAY_ABBR_NM
# MAGIC       ,GREG_WK_DAY_NUM
# MAGIC       ,GREG_WK_START_DT
# MAGIC       ,GREG_WK_END_DT
# MAGIC       ,GREG_MTH_DAY_NUM
# MAGIC       ,GREG_MTH_WK_NUM
# MAGIC       ,GREG_MTH_NUM
# MAGIC       ,GREG_MONTH_NM
# MAGIC       ,GREG_MTH_ABBR_NM
# MAGIC       ,GREG_MTH_START_DT
# MAGIC       ,GREG_MTH_END_DT
# MAGIC       ,GREG_QTR_NUM
# MAGIC       ,GREG_QTR_NM
# MAGIC       ,GREG_QTR_START_DT
# MAGIC       ,GREG_QTR_END_DT
# MAGIC       ,GREG_YEAR_DAY_NUM
# MAGIC       ,GREG_YEAR_WK_NUM
# MAGIC       ,GREG_YEAR_NUM
# MAGIC       ,GREG_YEAR_NM
# MAGIC       ,GREG_YEAR_START_DT
# MAGIC       ,GREG_YEAR_END_DT
# MAGIC       ,GREG_MLST_DAY_IND
# MAGIC       ,GREG_QLST_DAY_IND
# MAGIC       ,GREG_YLST_DAY_IND
# MAGIC       ,PROM_DATE
# MAGIC       ,PROM_DAY_NM
# MAGIC       ,PROM_DAY_ABBR_NM
# MAGIC       ,PROM_WK_DAY_NUM
# MAGIC       ,PROM_WK_START_DT
# MAGIC       ,PROM_WK_END_DT
# MAGIC       ,PROM_MTH_DAY_NUM
# MAGIC       ,PROM_MTH_WK_NUM
# MAGIC       ,PROM_MTH_NUM
# MAGIC       ,PROM_MONTH_NM
# MAGIC       ,PROM_MTH_ABBR_NM
# MAGIC       ,PROM_MTH_START_DT
# MAGIC       ,PROM_MTH_END_DT
# MAGIC       ,PROM_QTR_NUM
# MAGIC       ,PROM_QTR_NM
# MAGIC       ,PROM_QTR_START_DT
# MAGIC       ,PROM_QTR_END_DT
# MAGIC       ,PROM_YEAR_DAY_NUM
# MAGIC       ,PROM_YEAR_WK_NUM
# MAGIC       ,PROM_YEAR_NUM
# MAGIC       ,PROM_YEAR_NM
# MAGIC       ,PROM_YEAR_START_DT
# MAGIC       ,PROM_YEAR_END_DT
# MAGIC       ,PROM_MLST_DAY_IND
# MAGIC       ,PROM_QLST_DAY_IND
# MAGIC       ,PROM_YLST_DAY_IND
# MAGIC       ,FISC_DATE
# MAGIC       ,FISC_DAY_NM
# MAGIC       ,FISC_DAY_ABBR_NM
# MAGIC       ,FISC_WK_DAY_NUM
# MAGIC       ,FISC_WK_START_DT
# MAGIC       ,FISC_WK_END_DT
# MAGIC       ,FISC_MTH_DAY_NUM
# MAGIC       ,FISC_MTH_WK_NUM
# MAGIC       ,FISC_MTH_NUM
# MAGIC       ,FISC_MONTH_NM
# MAGIC       ,FISC_MTH_ABBR_NM
# MAGIC       ,FISC_MTH_START_DT
# MAGIC       ,FISC_MTH_END_DT
# MAGIC       ,FISC_QTR_NUM
# MAGIC       ,FISC_QTR_NM
# MAGIC       ,FISC_QTR_START_DT
# MAGIC       ,FISC_QTR_END_DT
# MAGIC       ,FISC_YEAR_DAY_NUM
# MAGIC       ,FISC_YEAR_WK_NUM
# MAGIC       ,FISC_YEAR_NUM
# MAGIC       ,FISC_YEAR_NM
# MAGIC       ,FISC_YEAR_START_DT
# MAGIC       ,FISC_YEAR_END_DT
# MAGIC       ,FISC_MLST_DAY_IND
# MAGIC       ,FISC_QLST_DAY_IND
# MAGIC       ,FISC_YLST_DAY_IND
# MAGIC       ,NATFIN_DATE
# MAGIC       ,NATFIN_DAY_NM
# MAGIC       ,NATFIN_DAY_ABBR_NM
# MAGIC       ,NATFIN_WK_DAY_NUM
# MAGIC       ,NATFIN_WK_START_DT
# MAGIC       ,NATFIN_WK_END_DT
# MAGIC       ,NATFIN_MTH_DAY_NUM
# MAGIC       ,NATFIN_MTH_WK_NUM
# MAGIC       ,NATFIN_MTH_NUM
# MAGIC       ,NATFIN_MONTH_NM
# MAGIC       ,NATFIN_MTH_ABBR_NM
# MAGIC       ,NATF_MTH_START_DT
# MAGIC       ,NATFIN_MTH_END_DT
# MAGIC       ,NATFIN_QTR_NUM
# MAGIC       ,NATFIN_QTR_NM
# MAGIC       ,NATF_QTR_START_DT
# MAGIC       ,NATFIN_QTR_END_DT
# MAGIC       ,NATF_YEAR_DAY_NUM
# MAGIC       ,NATFIN_YEAR_WK_NUM
# MAGIC       ,NATFIN_YEAR_NUM
# MAGIC       ,NATFIN_YEAR_NM
# MAGIC       ,NATF_YEAR_START_DT
# MAGIC       ,NATFIN_YEAR_END_DT
# MAGIC       ,NATF_MLST_DAY_IND
# MAGIC       ,NATF_QLST_DAY_IND
# MAGIC       ,NATF_YLST_DAY_IND
# MAGIC       ,DAYLIGHT_SAV_IND
# MAGIC       ,CREATED_BATCH_NO
# MAGIC       ,UPDATED_BATCH_NO
# MAGIC       ,CREATED_DT
# MAGIC       ,UPDATED_DT
# MAGIC   FROM lh_cdm_stg.HANA_DIM_DATE

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC     -- back compat for old kwarg name
# MAGIC   merge into lh_cdm_cmn.dim_date as DBT_INTERNAL_DEST
# MAGIC       using dim_date__dbt_tmp as DBT_INTERNAL_SOURCE
# MAGIC       on 
# MAGIC                   DBT_INTERNAL_SOURCE.DATE_SK = DBT_INTERNAL_DEST.DATE_SK
# MAGIC       when matched then update set
# MAGIC          * 
# MAGIC       when not matched then insert *

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }
