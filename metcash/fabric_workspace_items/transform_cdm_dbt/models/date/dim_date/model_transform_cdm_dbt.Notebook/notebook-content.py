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
        CREATE TABLE IF NOT EXISTS dim_date ( date_sk BIGINT, greg_date TIMESTAMP, greg_day_nm STRING, greg_day_abbr_nm STRING, greg_wk_day_num DECIMAL(5,0), greg_wk_start_dt TIMESTAMP, greg_wk_end_dt TIMESTAMP, greg_mth_day_num DECIMAL(5,0), greg_mth_wk_num DECIMAL(5,0), greg_mth_num DECIMAL(5,0), greg_month_nm STRING, greg_mth_abbr_nm STRING, greg_mth_start_dt TIMESTAMP, greg_mth_end_dt TIMESTAMP, greg_qtr_num DECIMAL(5,0), greg_qtr_nm STRING, greg_qtr_start_dt TIMESTAMP, greg_qtr_end_dt TIMESTAMP, greg_year_day_num DECIMAL(5,0), greg_year_wk_num DECIMAL(5,0), greg_year_num DECIMAL(5,0), greg_year_nm STRING, greg_year_start_dt TIMESTAMP, greg_year_end_dt TIMESTAMP, greg_mlst_day_ind STRING, greg_qlst_day_ind STRING, greg_ylst_day_ind STRING, prom_date TIMESTAMP, prom_day_nm STRING, prom_day_abbr_nm STRING, prom_wk_day_num DECIMAL(5,0), prom_wk_start_dt TIMESTAMP, prom_wk_end_dt TIMESTAMP, prom_mth_day_num DECIMAL(5,0), prom_mth_wk_num DECIMAL(5,0), prom_mth_num DECIMAL(5,0), prom_month_nm STRING, prom_mth_abbr_nm STRING, prom_mth_start_dt TIMESTAMP, prom_mth_end_dt TIMESTAMP, prom_qtr_num DECIMAL(5,0), prom_qtr_nm STRING, prom_qtr_start_dt TIMESTAMP, prom_qtr_end_dt TIMESTAMP, prom_year_day_num DECIMAL(5,0), prom_year_wk_num DECIMAL(5,0), prom_year_num DECIMAL(5,0), prom_year_nm STRING, prom_year_start_dt TIMESTAMP, prom_year_end_dt TIMESTAMP, prom_mlst_day_ind STRING, prom_qlst_day_ind STRING, prom_ylst_day_ind STRING, fisc_date TIMESTAMP, fisc_day_nm STRING, fisc_day_abbr_nm STRING, fisc_wk_day_num DECIMAL(5,0), fisc_wk_start_dt TIMESTAMP, fisc_wk_end_dt TIMESTAMP, fisc_mth_day_num DECIMAL(5,0), fisc_mth_wk_num DECIMAL(5,0), fisc_mth_num DECIMAL(5,0), fisc_month_nm STRING, fisc_mth_abbr_nm STRING, fisc_mth_start_dt TIMESTAMP, fisc_mth_end_dt TIMESTAMP, fisc_qtr_num DECIMAL(5,0), fisc_qtr_nm STRING, fisc_qtr_start_dt TIMESTAMP, fisc_qtr_end_dt TIMESTAMP, fisc_year_day_num DECIMAL(5,0), fisc_year_wk_num DECIMAL(5,0), fisc_year_num DECIMAL(5,0), fisc_year_nm STRING, fisc_year_start_dt TIMESTAMP, fisc_year_end_dt TIMESTAMP, fisc_mlst_day_ind STRING, fisc_qlst_day_ind STRING, fisc_ylst_day_ind STRING, natfin_date TIMESTAMP, natfin_day_nm STRING, natfin_day_abbr_nm STRING, natfin_wk_day_num DECIMAL(5,0), natfin_wk_start_dt TIMESTAMP, natfin_wk_end_dt TIMESTAMP, natfin_mth_day_num DECIMAL(5,0), natfin_mth_wk_num DECIMAL(5,0), natfin_mth_num DECIMAL(5,0), natfin_month_nm STRING, natfin_mth_abbr_nm STRING, natf_mth_start_dt TIMESTAMP, natfin_mth_end_dt TIMESTAMP, natfin_qtr_num DECIMAL(5,0), natfin_qtr_nm STRING, natf_qtr_start_dt TIMESTAMP, natfin_qtr_end_dt TIMESTAMP, natf_year_day_num DECIMAL(5,0), natfin_year_wk_num DECIMAL(5,0), natfin_year_num DECIMAL(5,0), natfin_year_nm STRING, natf_year_start_dt TIMESTAMP, natfin_year_end_dt TIMESTAMP, natf_mlst_day_ind STRING, natf_qlst_day_ind STRING, natf_ylst_day_ind STRING, daylight_sav_ind STRING, created_batch_no DECIMAL(9,0), updated_batch_no DECIMAL(9,0), created_dt TIMESTAMP, updated_dt  TIMESTAMP   )'''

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
SELECT DATE_SK             AS date_sk,
       GREG_DATE           AS greg_date,
       GREG_DAY_NM         AS greg_day_nm,
       GREG_DAY_ABBR_NM    AS greg_day_abbr_nm,
       GREG_WK_DAY_NUM     AS greg_wk_day_num,
       GREG_WK_START_DT    AS greg_wk_start_dt,
       GREG_WK_END_DT      AS greg_wk_end_dt,
       GREG_MTH_DAY_NUM    AS greg_mth_day_num,
       GREG_MTH_WK_NUM     AS greg_mth_wk_num,
       GREG_MTH_NUM        AS greg_mth_num,
       GREG_MONTH_NM       AS greg_month_nm,
       GREG_MTH_ABBR_NM    AS greg_mth_abbr_nm,
       GREG_MTH_START_DT   AS greg_mth_start_dt,
       GREG_MTH_END_DT     AS greg_mth_end_dt,
       GREG_QTR_NUM        AS greg_qtr_num,
       GREG_QTR_NM         AS greg_qtr_nm,
       GREG_QTR_START_DT   AS greg_qtr_start_dt,
       GREG_QTR_END_DT     AS greg_qtr_end_dt,
       GREG_YEAR_DAY_NUM   AS greg_year_day_num,
       GREG_YEAR_WK_NUM    AS greg_year_wk_num,
       GREG_YEAR_NUM       AS greg_year_num,
       GREG_YEAR_NM        AS greg_year_nm,
       GREG_YEAR_START_DT  AS greg_year_start_dt,
       GREG_YEAR_END_DT    AS greg_year_end_dt,
       GREG_MLST_DAY_IND   AS greg_mlst_day_ind,
       GREG_QLST_DAY_IND   AS greg_qlst_day_ind,
       GREG_YLST_DAY_IND   AS greg_ylst_day_ind,
       PROM_DATE           AS prom_date,
       PROM_DAY_NM         AS prom_day_nm,
       PROM_DAY_ABBR_NM    AS prom_day_abbr_nm,
       PROM_WK_DAY_NUM     AS prom_wk_day_num,
       PROM_WK_START_DT    AS prom_wk_start_dt,
       PROM_WK_END_DT      AS prom_wk_end_dt,
       PROM_MTH_DAY_NUM    AS prom_mth_day_num,
       PROM_MTH_WK_NUM     AS prom_mth_wk_num,
       PROM_MTH_NUM        AS prom_mth_num,
       PROM_MONTH_NM       AS prom_month_nm,
       PROM_MTH_ABBR_NM    AS prom_mth_abbr_nm,
       PROM_MTH_START_DT   AS prom_mth_start_dt,
       PROM_MTH_END_DT     AS prom_mth_end_dt,
       PROM_QTR_NUM        AS prom_qtr_num,
       PROM_QTR_NM         AS prom_qtr_nm,
       PROM_QTR_START_DT   AS prom_qtr_start_dt,
       PROM_QTR_END_DT     AS prom_qtr_end_dt,
       PROM_YEAR_DAY_NUM   AS prom_year_day_num,
       PROM_YEAR_WK_NUM    AS prom_year_wk_num,
       PROM_YEAR_NUM       AS prom_year_num,
       PROM_YEAR_NM        AS prom_year_nm,
       PROM_YEAR_START_DT  AS prom_year_start_dt,
       PROM_YEAR_END_DT    AS prom_year_end_dt,
       PROM_MLST_DAY_IND   AS prom_mlst_day_ind,
       PROM_QLST_DAY_IND   AS prom_qlst_day_ind,
       PROM_YLST_DAY_IND   AS prom_ylst_day_ind,
       FISC_DATE           AS fisc_date,
       FISC_DAY_NM         AS fisc_day_nm,
       FISC_DAY_ABBR_NM    AS fisc_day_abbr_nm,
       FISC_WK_DAY_NUM     AS fisc_wk_day_num,
       FISC_WK_START_DT    AS fisc_wk_start_dt,
       FISC_WK_END_DT      AS fisc_wk_end_dt,
       FISC_MTH_DAY_NUM    AS fisc_mth_day_num,
       FISC_MTH_WK_NUM     AS fisc_mth_wk_num,
       FISC_MTH_NUM        AS fisc_mth_num,
       FISC_MONTH_NM       AS fisc_month_nm,
       FISC_MTH_ABBR_NM    AS fisc_mth_abbr_nm,
       FISC_MTH_START_DT   AS fisc_mth_start_dt,
       FISC_MTH_END_DT     AS fisc_mth_end_dt,
       FISC_QTR_NUM        AS fisc_qtr_num,
       FISC_QTR_NM         AS fisc_qtr_nm,
       FISC_QTR_START_DT   AS fisc_qtr_start_dt,
       FISC_QTR_END_DT     AS fisc_qtr_end_dt,
       FISC_YEAR_DAY_NUM   AS fisc_year_day_num,
       FISC_YEAR_WK_NUM    AS fisc_year_wk_num,
       FISC_YEAR_NUM       AS fisc_year_num,
       FISC_YEAR_NM        AS fisc_year_nm,
       FISC_YEAR_START_DT  AS fisc_year_start_dt,
       FISC_YEAR_END_DT    AS fisc_year_end_dt,
       FISC_MLST_DAY_IND   AS fisc_mlst_day_ind,
       FISC_QLST_DAY_IND   AS fisc_qlst_day_ind,
       FISC_YLST_DAY_IND   AS fisc_ylst_day_ind,
       NATFIN_DATE         AS natfin_date,
       NATFIN_DAY_NM       AS natfin_day_nm,
       NATFIN_DAY_ABBR_NM  AS natfin_day_abbr_nm,
       NATFIN_WK_DAY_NUM   AS natfin_wk_day_num,
       NATFIN_WK_START_DT  AS natfin_wk_start_dt,
       NATFIN_WK_END_DT    AS natfin_wk_end_dt,
       NATFIN_MTH_DAY_NUM  AS natfin_mth_day_num,
       NATFIN_MTH_WK_NUM   AS natfin_mth_wk_num,
       NATFIN_MTH_NUM      AS natfin_mth_num,
       NATFIN_MONTH_NM     AS natfin_month_nm,
       NATFIN_MTH_ABBR_NM  AS natfin_mth_abbr_nm,
       NATF_MTH_START_DT   AS natf_mth_start_dt,
       NATFIN_MTH_END_DT   AS natfin_mth_end_dt,
       NATFIN_QTR_NUM      AS natfin_qtr_num,
       NATFIN_QTR_NM       AS natfin_qtr_nm,
       NATF_QTR_START_DT   AS natf_qtr_start_dt,
       NATFIN_QTR_END_DT   AS natfin_qtr_end_dt,
       NATF_YEAR_DAY_NUM   AS natf_year_day_num,
       NATFIN_YEAR_WK_NUM  AS natfin_year_wk_num,
       NATFIN_YEAR_NUM     AS natfin_year_num,
       NATFIN_YEAR_NM      AS natfin_year_nm,
       NATF_YEAR_START_DT  AS natf_year_start_dt,
       NATFIN_YEAR_END_DT  AS natfin_year_end_dt,
       NATF_MLST_DAY_IND   AS natf_mlst_day_ind,
       NATF_QLST_DAY_IND   AS natf_qlst_day_ind,
       NATF_YLST_DAY_IND   AS natf_ylst_day_ind,
       DAYLIGHT_SAV_IND    AS daylight_sav_ind,
       CREATED_BATCH_NO    AS created_batch_no,
       UPDATED_BATCH_NO    AS updated_batch_no,
       CREATED_DT          AS created_dt,
       UPDATED_DT          AS updated_dt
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
# MAGIC         CREATE TABLE IF NOT EXISTS dim_date ( date_sk BIGINT, greg_date TIMESTAMP, greg_day_nm STRING, greg_day_abbr_nm STRING, greg_wk_day_num DECIMAL(5,0), greg_wk_start_dt TIMESTAMP, greg_wk_end_dt TIMESTAMP, greg_mth_day_num DECIMAL(5,0), greg_mth_wk_num DECIMAL(5,0), greg_mth_num DECIMAL(5,0), greg_month_nm STRING, greg_mth_abbr_nm STRING, greg_mth_start_dt TIMESTAMP, greg_mth_end_dt TIMESTAMP, greg_qtr_num DECIMAL(5,0), greg_qtr_nm STRING, greg_qtr_start_dt TIMESTAMP, greg_qtr_end_dt TIMESTAMP, greg_year_day_num DECIMAL(5,0), greg_year_wk_num DECIMAL(5,0), greg_year_num DECIMAL(5,0), greg_year_nm STRING, greg_year_start_dt TIMESTAMP, greg_year_end_dt TIMESTAMP, greg_mlst_day_ind STRING, greg_qlst_day_ind STRING, greg_ylst_day_ind STRING, prom_date TIMESTAMP, prom_day_nm STRING, prom_day_abbr_nm STRING, prom_wk_day_num DECIMAL(5,0), prom_wk_start_dt TIMESTAMP, prom_wk_end_dt TIMESTAMP, prom_mth_day_num DECIMAL(5,0), prom_mth_wk_num DECIMAL(5,0), prom_mth_num DECIMAL(5,0), prom_month_nm STRING, prom_mth_abbr_nm STRING, prom_mth_start_dt TIMESTAMP, prom_mth_end_dt TIMESTAMP, prom_qtr_num DECIMAL(5,0), prom_qtr_nm STRING, prom_qtr_start_dt TIMESTAMP, prom_qtr_end_dt TIMESTAMP, prom_year_day_num DECIMAL(5,0), prom_year_wk_num DECIMAL(5,0), prom_year_num DECIMAL(5,0), prom_year_nm STRING, prom_year_start_dt TIMESTAMP, prom_year_end_dt TIMESTAMP, prom_mlst_day_ind STRING, prom_qlst_day_ind STRING, prom_ylst_day_ind STRING, fisc_date TIMESTAMP, fisc_day_nm STRING, fisc_day_abbr_nm STRING, fisc_wk_day_num DECIMAL(5,0), fisc_wk_start_dt TIMESTAMP, fisc_wk_end_dt TIMESTAMP, fisc_mth_day_num DECIMAL(5,0), fisc_mth_wk_num DECIMAL(5,0), fisc_mth_num DECIMAL(5,0), fisc_month_nm STRING, fisc_mth_abbr_nm STRING, fisc_mth_start_dt TIMESTAMP, fisc_mth_end_dt TIMESTAMP, fisc_qtr_num DECIMAL(5,0), fisc_qtr_nm STRING, fisc_qtr_start_dt TIMESTAMP, fisc_qtr_end_dt TIMESTAMP, fisc_year_day_num DECIMAL(5,0), fisc_year_wk_num DECIMAL(5,0), fisc_year_num DECIMAL(5,0), fisc_year_nm STRING, fisc_year_start_dt TIMESTAMP, fisc_year_end_dt TIMESTAMP, fisc_mlst_day_ind STRING, fisc_qlst_day_ind STRING, fisc_ylst_day_ind STRING, natfin_date TIMESTAMP, natfin_day_nm STRING, natfin_day_abbr_nm STRING, natfin_wk_day_num DECIMAL(5,0), natfin_wk_start_dt TIMESTAMP, natfin_wk_end_dt TIMESTAMP, natfin_mth_day_num DECIMAL(5,0), natfin_mth_wk_num DECIMAL(5,0), natfin_mth_num DECIMAL(5,0), natfin_month_nm STRING, natfin_mth_abbr_nm STRING, natf_mth_start_dt TIMESTAMP, natfin_mth_end_dt TIMESTAMP, natfin_qtr_num DECIMAL(5,0), natfin_qtr_nm STRING, natf_qtr_start_dt TIMESTAMP, natfin_qtr_end_dt TIMESTAMP, natf_year_day_num DECIMAL(5,0), natfin_year_wk_num DECIMAL(5,0), natfin_year_num DECIMAL(5,0), natfin_year_nm STRING, natf_year_start_dt TIMESTAMP, natfin_year_end_dt TIMESTAMP, natf_mlst_day_ind STRING, natf_qlst_day_ind STRING, natf_ylst_day_ind STRING, daylight_sav_ind STRING, created_batch_no DECIMAL(9,0), updated_batch_no DECIMAL(9,0), created_dt TIMESTAMP, updated_dt  TIMESTAMP   )

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC     create or replace temporary view dim_date__dbt_tmp as
# MAGIC SELECT DATE_SK             AS date_sk,
# MAGIC        GREG_DATE           AS greg_date,
# MAGIC        GREG_DAY_NM         AS greg_day_nm,
# MAGIC        GREG_DAY_ABBR_NM    AS greg_day_abbr_nm,
# MAGIC        GREG_WK_DAY_NUM     AS greg_wk_day_num,
# MAGIC        GREG_WK_START_DT    AS greg_wk_start_dt,
# MAGIC        GREG_WK_END_DT      AS greg_wk_end_dt,
# MAGIC        GREG_MTH_DAY_NUM    AS greg_mth_day_num,
# MAGIC        GREG_MTH_WK_NUM     AS greg_mth_wk_num,
# MAGIC        GREG_MTH_NUM        AS greg_mth_num,
# MAGIC        GREG_MONTH_NM       AS greg_month_nm,
# MAGIC        GREG_MTH_ABBR_NM    AS greg_mth_abbr_nm,
# MAGIC        GREG_MTH_START_DT   AS greg_mth_start_dt,
# MAGIC        GREG_MTH_END_DT     AS greg_mth_end_dt,
# MAGIC        GREG_QTR_NUM        AS greg_qtr_num,
# MAGIC        GREG_QTR_NM         AS greg_qtr_nm,
# MAGIC        GREG_QTR_START_DT   AS greg_qtr_start_dt,
# MAGIC        GREG_QTR_END_DT     AS greg_qtr_end_dt,
# MAGIC        GREG_YEAR_DAY_NUM   AS greg_year_day_num,
# MAGIC        GREG_YEAR_WK_NUM    AS greg_year_wk_num,
# MAGIC        GREG_YEAR_NUM       AS greg_year_num,
# MAGIC        GREG_YEAR_NM        AS greg_year_nm,
# MAGIC        GREG_YEAR_START_DT  AS greg_year_start_dt,
# MAGIC        GREG_YEAR_END_DT    AS greg_year_end_dt,
# MAGIC        GREG_MLST_DAY_IND   AS greg_mlst_day_ind,
# MAGIC        GREG_QLST_DAY_IND   AS greg_qlst_day_ind,
# MAGIC        GREG_YLST_DAY_IND   AS greg_ylst_day_ind,
# MAGIC        PROM_DATE           AS prom_date,
# MAGIC        PROM_DAY_NM         AS prom_day_nm,
# MAGIC        PROM_DAY_ABBR_NM    AS prom_day_abbr_nm,
# MAGIC        PROM_WK_DAY_NUM     AS prom_wk_day_num,
# MAGIC        PROM_WK_START_DT    AS prom_wk_start_dt,
# MAGIC        PROM_WK_END_DT      AS prom_wk_end_dt,
# MAGIC        PROM_MTH_DAY_NUM    AS prom_mth_day_num,
# MAGIC        PROM_MTH_WK_NUM     AS prom_mth_wk_num,
# MAGIC        PROM_MTH_NUM        AS prom_mth_num,
# MAGIC        PROM_MONTH_NM       AS prom_month_nm,
# MAGIC        PROM_MTH_ABBR_NM    AS prom_mth_abbr_nm,
# MAGIC        PROM_MTH_START_DT   AS prom_mth_start_dt,
# MAGIC        PROM_MTH_END_DT     AS prom_mth_end_dt,
# MAGIC        PROM_QTR_NUM        AS prom_qtr_num,
# MAGIC        PROM_QTR_NM         AS prom_qtr_nm,
# MAGIC        PROM_QTR_START_DT   AS prom_qtr_start_dt,
# MAGIC        PROM_QTR_END_DT     AS prom_qtr_end_dt,
# MAGIC        PROM_YEAR_DAY_NUM   AS prom_year_day_num,
# MAGIC        PROM_YEAR_WK_NUM    AS prom_year_wk_num,
# MAGIC        PROM_YEAR_NUM       AS prom_year_num,
# MAGIC        PROM_YEAR_NM        AS prom_year_nm,
# MAGIC        PROM_YEAR_START_DT  AS prom_year_start_dt,
# MAGIC        PROM_YEAR_END_DT    AS prom_year_end_dt,
# MAGIC        PROM_MLST_DAY_IND   AS prom_mlst_day_ind,
# MAGIC        PROM_QLST_DAY_IND   AS prom_qlst_day_ind,
# MAGIC        PROM_YLST_DAY_IND   AS prom_ylst_day_ind,
# MAGIC        FISC_DATE           AS fisc_date,
# MAGIC        FISC_DAY_NM         AS fisc_day_nm,
# MAGIC        FISC_DAY_ABBR_NM    AS fisc_day_abbr_nm,
# MAGIC        FISC_WK_DAY_NUM     AS fisc_wk_day_num,
# MAGIC        FISC_WK_START_DT    AS fisc_wk_start_dt,
# MAGIC        FISC_WK_END_DT      AS fisc_wk_end_dt,
# MAGIC        FISC_MTH_DAY_NUM    AS fisc_mth_day_num,
# MAGIC        FISC_MTH_WK_NUM     AS fisc_mth_wk_num,
# MAGIC        FISC_MTH_NUM        AS fisc_mth_num,
# MAGIC        FISC_MONTH_NM       AS fisc_month_nm,
# MAGIC        FISC_MTH_ABBR_NM    AS fisc_mth_abbr_nm,
# MAGIC        FISC_MTH_START_DT   AS fisc_mth_start_dt,
# MAGIC        FISC_MTH_END_DT     AS fisc_mth_end_dt,
# MAGIC        FISC_QTR_NUM        AS fisc_qtr_num,
# MAGIC        FISC_QTR_NM         AS fisc_qtr_nm,
# MAGIC        FISC_QTR_START_DT   AS fisc_qtr_start_dt,
# MAGIC        FISC_QTR_END_DT     AS fisc_qtr_end_dt,
# MAGIC        FISC_YEAR_DAY_NUM   AS fisc_year_day_num,
# MAGIC        FISC_YEAR_WK_NUM    AS fisc_year_wk_num,
# MAGIC        FISC_YEAR_NUM       AS fisc_year_num,
# MAGIC        FISC_YEAR_NM        AS fisc_year_nm,
# MAGIC        FISC_YEAR_START_DT  AS fisc_year_start_dt,
# MAGIC        FISC_YEAR_END_DT    AS fisc_year_end_dt,
# MAGIC        FISC_MLST_DAY_IND   AS fisc_mlst_day_ind,
# MAGIC        FISC_QLST_DAY_IND   AS fisc_qlst_day_ind,
# MAGIC        FISC_YLST_DAY_IND   AS fisc_ylst_day_ind,
# MAGIC        NATFIN_DATE         AS natfin_date,
# MAGIC        NATFIN_DAY_NM       AS natfin_day_nm,
# MAGIC        NATFIN_DAY_ABBR_NM  AS natfin_day_abbr_nm,
# MAGIC        NATFIN_WK_DAY_NUM   AS natfin_wk_day_num,
# MAGIC        NATFIN_WK_START_DT  AS natfin_wk_start_dt,
# MAGIC        NATFIN_WK_END_DT    AS natfin_wk_end_dt,
# MAGIC        NATFIN_MTH_DAY_NUM  AS natfin_mth_day_num,
# MAGIC        NATFIN_MTH_WK_NUM   AS natfin_mth_wk_num,
# MAGIC        NATFIN_MTH_NUM      AS natfin_mth_num,
# MAGIC        NATFIN_MONTH_NM     AS natfin_month_nm,
# MAGIC        NATFIN_MTH_ABBR_NM  AS natfin_mth_abbr_nm,
# MAGIC        NATF_MTH_START_DT   AS natf_mth_start_dt,
# MAGIC        NATFIN_MTH_END_DT   AS natfin_mth_end_dt,
# MAGIC        NATFIN_QTR_NUM      AS natfin_qtr_num,
# MAGIC        NATFIN_QTR_NM       AS natfin_qtr_nm,
# MAGIC        NATF_QTR_START_DT   AS natf_qtr_start_dt,
# MAGIC        NATFIN_QTR_END_DT   AS natfin_qtr_end_dt,
# MAGIC        NATF_YEAR_DAY_NUM   AS natf_year_day_num,
# MAGIC        NATFIN_YEAR_WK_NUM  AS natfin_year_wk_num,
# MAGIC        NATFIN_YEAR_NUM     AS natfin_year_num,
# MAGIC        NATFIN_YEAR_NM      AS natfin_year_nm,
# MAGIC        NATF_YEAR_START_DT  AS natf_year_start_dt,
# MAGIC        NATFIN_YEAR_END_DT  AS natfin_year_end_dt,
# MAGIC        NATF_MLST_DAY_IND   AS natf_mlst_day_ind,
# MAGIC        NATF_QLST_DAY_IND   AS natf_qlst_day_ind,
# MAGIC        NATF_YLST_DAY_IND   AS natf_ylst_day_ind,
# MAGIC        DAYLIGHT_SAV_IND    AS daylight_sav_ind,
# MAGIC        CREATED_BATCH_NO    AS created_batch_no,
# MAGIC        UPDATED_BATCH_NO    AS updated_batch_no,
# MAGIC        CREATED_DT          AS created_dt,
# MAGIC        UPDATED_DT          AS updated_dt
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
