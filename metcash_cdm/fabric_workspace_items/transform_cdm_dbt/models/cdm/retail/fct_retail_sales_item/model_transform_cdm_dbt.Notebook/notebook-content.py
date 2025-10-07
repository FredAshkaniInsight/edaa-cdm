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
        SET spark.sql.legacy.parquet.datetimeRebaseModeInWrite = LEGACY'''

for s in sql.split(';\n'):
    spark.sql(s)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


sql = '''
        SET spark.sql.legacy.parquet.datetimeRebaseModeInRead = LEGACY'''

for s in sql.split(';\n'):
    spark.sql(s)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


sql = '''
CREATE TABLE IF NOT EXISTS lh_cdm_cmn.fct_retail_sales_item (
          pk_hash_sk varchar(32),
          date_sk bigint,
          transaction_dt timestamp,
          store_sk bigint,
          basket_number bigint,
          till_number int,
          item_seq_num int,
          loyalty_card_no varchar(30),
          gtin_cd varchar(14),
          product_sk bigint,
          store_item_cd varchar(14),
          store_item_dsc varchar(100),
          sales_qty float,
          sales_excl_gst_xmt float,
          retail_price_excl_gst_amt float,
          sales_incl_gst_xmt float,
          cost_excl_gst_xmt float,
          cost_incl_gst_xmt float,
          gross_profit_excl_gst float,
          gross_profit_incl_gst float,
          cost_excl_gst_normalized float,
          promotion_ind varchar(10),
          rec_hash_key varchar(40),
          created_dt timestamp,
          created_batch_no int,
          created_by varchar(100),
          updated_dt timestamp,
          updated_batch_no int,
          updated_by varchar(100),
          source_system_cd varchar(8),
          fisc_yearperiod int,
          price_match_sk bigint,
          pm_programe_sk bigint,
          retail_price_incl_gst_amt float,
          gst_rate float,
          dq_flg varchar(1),
          price_compliance_flg varchar(1),
          store_department_cd varchar(16),
          store_department_nm varchar(100),
          pm_retail_price float,
          disc_amt_excl_gst float,
          earn_points int,
          store_extract_id bigint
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
    create or replace temporary view fct_retail_sales_item__dbt_tmp as
WITH incoming_data AS (
    SELECT *
    FROM lh_cdm_stg.HANA_FCT_RETAIL_SALES_ITEM
),
existing_data AS (
    SELECT *
    FROM lh_cdm_cmn.fct_retail_sales_item
)
SELECT
    id.pk_hash_sk,
    id.date_sk,
    id.transaction_dt,
    id.store_sk,
    id.basket_number,
    id.till_number,
    id.item_seq_num,
    id.loyalty_card_no,
    id.gtin_cd,
    id.product_sk,
    id.store_item_cd,
    id.store_item_dsc,
    id.sales_qty,
    id.sales_excl_gst_xmt,
    id.retail_price_excl_gst_amt,
    id.sales_incl_gst_xmt,
    id.cost_excl_gst_xmt,
    id.cost_incl_gst_xmt,
    id.gross_profit_excl_gst,
    id.gross_profit_incl_gst,
    id.cost_excl_gst_normalized,
    id.promotion_ind,
    id.rec_hash_key,
    id.created_dt,
    id.created_batch_no,
    id.created_by,
    id.updated_dt,
    id.updated_batch_no,
    id.updated_by,
    id.source_system_cd,
    id.fisc_yearperiod,
    id.price_match_sk,
    id.pm_programe_sk,
    id.retail_price_incl_gst_amt,
    id.gst_rate,
    id.dq_flg,
    id.price_compliance_flg,
    id.store_department_cd,
    id.store_department_nm,
    id.pm_retail_price,
    id.disc_amt_excl_gst,
    id.earn_points,
    id.store_extract_id
FROM incoming_data as id
LEFT JOIN existing_data as ed
    ON ed.pk_hash_sk = id.pk_hash_sk
WHERE IFNULL(ed.rec_hash_key, '') != IFNULL(id.rec_hash_key, '')'''

for s in sql.split(';\n'):
    spark.sql(s)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


sql = '''
  merge into lh_cdm_cmn.fct_retail_sales_item as DBT_INTERNAL_DEST
      using fct_retail_sales_item__dbt_tmp as DBT_INTERNAL_SOURCE
      on 
                  DBT_INTERNAL_SOURCE.pk_hash_sk = DBT_INTERNAL_DEST.pk_hash_sk
      when matched then update set
            pk_hash_sk = DBT_INTERNAL_SOURCE.pk_hash_sk,
            date_sk = DBT_INTERNAL_SOURCE.date_sk,
            transaction_dt = DBT_INTERNAL_SOURCE.transaction_dt,
            store_sk = DBT_INTERNAL_SOURCE.store_sk,
            basket_number = DBT_INTERNAL_SOURCE.basket_number,
            till_number = DBT_INTERNAL_SOURCE.till_number,
            item_seq_num = DBT_INTERNAL_SOURCE.item_seq_num,
            loyalty_card_no = DBT_INTERNAL_SOURCE.loyalty_card_no,
            gtin_cd = DBT_INTERNAL_SOURCE.gtin_cd,
            product_sk = DBT_INTERNAL_SOURCE.product_sk,
            store_item_cd = DBT_INTERNAL_SOURCE.store_item_cd,
            store_item_dsc = DBT_INTERNAL_SOURCE.store_item_dsc,
            sales_qty = DBT_INTERNAL_SOURCE.sales_qty,
            sales_excl_gst_xmt = DBT_INTERNAL_SOURCE.sales_excl_gst_xmt,
            retail_price_excl_gst_amt = DBT_INTERNAL_SOURCE.retail_price_excl_gst_amt,
            sales_incl_gst_xmt = DBT_INTERNAL_SOURCE.sales_incl_gst_xmt,
            cost_excl_gst_xmt = DBT_INTERNAL_SOURCE.cost_excl_gst_xmt,
            cost_incl_gst_xmt = DBT_INTERNAL_SOURCE.cost_incl_gst_xmt,
            gross_profit_excl_gst = DBT_INTERNAL_SOURCE.gross_profit_excl_gst,
            gross_profit_incl_gst = DBT_INTERNAL_SOURCE.gross_profit_incl_gst,
            cost_excl_gst_normalized = DBT_INTERNAL_SOURCE.cost_excl_gst_normalized,
            promotion_ind = DBT_INTERNAL_SOURCE.promotion_ind,
            rec_hash_key = DBT_INTERNAL_SOURCE.rec_hash_key,
            created_batch_no = DBT_INTERNAL_SOURCE.created_batch_no,
            updated_dt = DBT_INTERNAL_SOURCE.updated_dt,
            updated_batch_no = DBT_INTERNAL_SOURCE.updated_batch_no,
            updated_by = DBT_INTERNAL_SOURCE.updated_by,
            source_system_cd = DBT_INTERNAL_SOURCE.source_system_cd,
            fisc_yearperiod = DBT_INTERNAL_SOURCE.fisc_yearperiod,
            price_match_sk = DBT_INTERNAL_SOURCE.price_match_sk,
            pm_programe_sk = DBT_INTERNAL_SOURCE.pm_programe_sk,
            retail_price_incl_gst_amt = DBT_INTERNAL_SOURCE.retail_price_incl_gst_amt,
            gst_rate = DBT_INTERNAL_SOURCE.gst_rate,
            dq_flg = DBT_INTERNAL_SOURCE.dq_flg,
            price_compliance_flg = DBT_INTERNAL_SOURCE.price_compliance_flg,
            store_department_cd = DBT_INTERNAL_SOURCE.store_department_cd,
            store_department_nm = DBT_INTERNAL_SOURCE.store_department_nm,
            pm_retail_price = DBT_INTERNAL_SOURCE.pm_retail_price,
            disc_amt_excl_gst = DBT_INTERNAL_SOURCE.disc_amt_excl_gst,
            earn_points = DBT_INTERNAL_SOURCE.earn_points,
            store_extract_id = DBT_INTERNAL_SOURCE.store_extract_id
      when not matched then insert (pk_hash_sk, date_sk, transaction_dt, store_sk, basket_number, till_number, item_seq_num, loyalty_card_no, gtin_cd, product_sk, store_item_cd, store_item_dsc, sales_qty, sales_excl_gst_xmt, retail_price_excl_gst_amt, sales_incl_gst_xmt, cost_excl_gst_xmt, cost_incl_gst_xmt, gross_profit_excl_gst, gross_profit_incl_gst, cost_excl_gst_normalized, promotion_ind, rec_hash_key, created_dt, created_batch_no, created_by, updated_dt, updated_batch_no, updated_by, source_system_cd, fisc_yearperiod, price_match_sk, pm_programe_sk, retail_price_incl_gst_amt, gst_rate, dq_flg, price_compliance_flg, store_department_cd, store_department_nm, pm_retail_price, disc_amt_excl_gst, earn_points, store_extract_id)
      values (DBT_INTERNAL_SOURCE.pk_hash_sk, DBT_INTERNAL_SOURCE.date_sk, DBT_INTERNAL_SOURCE.transaction_dt, DBT_INTERNAL_SOURCE.store_sk, DBT_INTERNAL_SOURCE.basket_number, DBT_INTERNAL_SOURCE.till_number, DBT_INTERNAL_SOURCE.item_seq_num, DBT_INTERNAL_SOURCE.loyalty_card_no, DBT_INTERNAL_SOURCE.gtin_cd, DBT_INTERNAL_SOURCE.product_sk, DBT_INTERNAL_SOURCE.store_item_cd, DBT_INTERNAL_SOURCE.store_item_dsc, DBT_INTERNAL_SOURCE.sales_qty, DBT_INTERNAL_SOURCE.sales_excl_gst_xmt, DBT_INTERNAL_SOURCE.retail_price_excl_gst_amt, DBT_INTERNAL_SOURCE.sales_incl_gst_xmt, DBT_INTERNAL_SOURCE.cost_excl_gst_xmt, DBT_INTERNAL_SOURCE.cost_incl_gst_xmt, DBT_INTERNAL_SOURCE.gross_profit_excl_gst, DBT_INTERNAL_SOURCE.gross_profit_incl_gst, DBT_INTERNAL_SOURCE.cost_excl_gst_normalized, DBT_INTERNAL_SOURCE.promotion_ind, DBT_INTERNAL_SOURCE.rec_hash_key, DBT_INTERNAL_SOURCE.created_dt, DBT_INTERNAL_SOURCE.created_batch_no, DBT_INTERNAL_SOURCE.created_by, DBT_INTERNAL_SOURCE.updated_dt, DBT_INTERNAL_SOURCE.updated_batch_no, DBT_INTERNAL_SOURCE.updated_by, DBT_INTERNAL_SOURCE.source_system_cd, DBT_INTERNAL_SOURCE.fisc_yearperiod, DBT_INTERNAL_SOURCE.price_match_sk, DBT_INTERNAL_SOURCE.pm_programe_sk, DBT_INTERNAL_SOURCE.retail_price_incl_gst_amt, DBT_INTERNAL_SOURCE.gst_rate, DBT_INTERNAL_SOURCE.dq_flg, DBT_INTERNAL_SOURCE.price_compliance_flg, DBT_INTERNAL_SOURCE.store_department_cd, DBT_INTERNAL_SOURCE.store_department_nm, DBT_INTERNAL_SOURCE.pm_retail_price, DBT_INTERNAL_SOURCE.disc_amt_excl_gst, DBT_INTERNAL_SOURCE.earn_points, DBT_INTERNAL_SOURCE.store_extract_id)'''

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
# MAGIC         SET spark.sql.legacy.parquet.datetimeRebaseModeInWrite = LEGACY

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC         SET spark.sql.legacy.parquet.datetimeRebaseModeInRead = LEGACY

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC CREATE TABLE IF NOT EXISTS lh_cdm_cmn.fct_retail_sales_item (
# MAGIC           pk_hash_sk varchar(32),
# MAGIC           date_sk bigint,
# MAGIC           transaction_dt timestamp,
# MAGIC           store_sk bigint,
# MAGIC           basket_number bigint,
# MAGIC           till_number int,
# MAGIC           item_seq_num int,
# MAGIC           loyalty_card_no varchar(30),
# MAGIC           gtin_cd varchar(14),
# MAGIC           product_sk bigint,
# MAGIC           store_item_cd varchar(14),
# MAGIC           store_item_dsc varchar(100),
# MAGIC           sales_qty float,
# MAGIC           sales_excl_gst_xmt float,
# MAGIC           retail_price_excl_gst_amt float,
# MAGIC           sales_incl_gst_xmt float,
# MAGIC           cost_excl_gst_xmt float,
# MAGIC           cost_incl_gst_xmt float,
# MAGIC           gross_profit_excl_gst float,
# MAGIC           gross_profit_incl_gst float,
# MAGIC           cost_excl_gst_normalized float,
# MAGIC           promotion_ind varchar(10),
# MAGIC           rec_hash_key varchar(40),
# MAGIC           created_dt timestamp,
# MAGIC           created_batch_no int,
# MAGIC           created_by varchar(100),
# MAGIC           updated_dt timestamp,
# MAGIC           updated_batch_no int,
# MAGIC           updated_by varchar(100),
# MAGIC           source_system_cd varchar(8),
# MAGIC           fisc_yearperiod int,
# MAGIC           price_match_sk bigint,
# MAGIC           pm_programe_sk bigint,
# MAGIC           retail_price_incl_gst_amt float,
# MAGIC           gst_rate float,
# MAGIC           dq_flg varchar(1),
# MAGIC           price_compliance_flg varchar(1),
# MAGIC           store_department_cd varchar(16),
# MAGIC           store_department_nm varchar(100),
# MAGIC           pm_retail_price float,
# MAGIC           disc_amt_excl_gst float,
# MAGIC           earn_points int,
# MAGIC           store_extract_id bigint
# MAGIC       )

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC     create or replace temporary view fct_retail_sales_item__dbt_tmp as
# MAGIC WITH incoming_data AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_cdm_stg.HANA_FCT_RETAIL_SALES_ITEM
# MAGIC ),
# MAGIC existing_data AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_cdm_cmn.fct_retail_sales_item
# MAGIC )
# MAGIC SELECT
# MAGIC     id.pk_hash_sk,
# MAGIC     id.date_sk,
# MAGIC     id.transaction_dt,
# MAGIC     id.store_sk,
# MAGIC     id.basket_number,
# MAGIC     id.till_number,
# MAGIC     id.item_seq_num,
# MAGIC     id.loyalty_card_no,
# MAGIC     id.gtin_cd,
# MAGIC     id.product_sk,
# MAGIC     id.store_item_cd,
# MAGIC     id.store_item_dsc,
# MAGIC     id.sales_qty,
# MAGIC     id.sales_excl_gst_xmt,
# MAGIC     id.retail_price_excl_gst_amt,
# MAGIC     id.sales_incl_gst_xmt,
# MAGIC     id.cost_excl_gst_xmt,
# MAGIC     id.cost_incl_gst_xmt,
# MAGIC     id.gross_profit_excl_gst,
# MAGIC     id.gross_profit_incl_gst,
# MAGIC     id.cost_excl_gst_normalized,
# MAGIC     id.promotion_ind,
# MAGIC     id.rec_hash_key,
# MAGIC     id.created_dt,
# MAGIC     id.created_batch_no,
# MAGIC     id.created_by,
# MAGIC     id.updated_dt,
# MAGIC     id.updated_batch_no,
# MAGIC     id.updated_by,
# MAGIC     id.source_system_cd,
# MAGIC     id.fisc_yearperiod,
# MAGIC     id.price_match_sk,
# MAGIC     id.pm_programe_sk,
# MAGIC     id.retail_price_incl_gst_amt,
# MAGIC     id.gst_rate,
# MAGIC     id.dq_flg,
# MAGIC     id.price_compliance_flg,
# MAGIC     id.store_department_cd,
# MAGIC     id.store_department_nm,
# MAGIC     id.pm_retail_price,
# MAGIC     id.disc_amt_excl_gst,
# MAGIC     id.earn_points,
# MAGIC     id.store_extract_id
# MAGIC FROM incoming_data as id
# MAGIC LEFT JOIN existing_data as ed
# MAGIC     ON ed.pk_hash_sk = id.pk_hash_sk
# MAGIC WHERE IFNULL(ed.rec_hash_key, '') != IFNULL(id.rec_hash_key, '')

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC   merge into lh_cdm_cmn.fct_retail_sales_item as DBT_INTERNAL_DEST
# MAGIC       using fct_retail_sales_item__dbt_tmp as DBT_INTERNAL_SOURCE
# MAGIC       on 
# MAGIC                   DBT_INTERNAL_SOURCE.pk_hash_sk = DBT_INTERNAL_DEST.pk_hash_sk
# MAGIC       when matched then update set
# MAGIC             pk_hash_sk = DBT_INTERNAL_SOURCE.pk_hash_sk,
# MAGIC             date_sk = DBT_INTERNAL_SOURCE.date_sk,
# MAGIC             transaction_dt = DBT_INTERNAL_SOURCE.transaction_dt,
# MAGIC             store_sk = DBT_INTERNAL_SOURCE.store_sk,
# MAGIC             basket_number = DBT_INTERNAL_SOURCE.basket_number,
# MAGIC             till_number = DBT_INTERNAL_SOURCE.till_number,
# MAGIC             item_seq_num = DBT_INTERNAL_SOURCE.item_seq_num,
# MAGIC             loyalty_card_no = DBT_INTERNAL_SOURCE.loyalty_card_no,
# MAGIC             gtin_cd = DBT_INTERNAL_SOURCE.gtin_cd,
# MAGIC             product_sk = DBT_INTERNAL_SOURCE.product_sk,
# MAGIC             store_item_cd = DBT_INTERNAL_SOURCE.store_item_cd,
# MAGIC             store_item_dsc = DBT_INTERNAL_SOURCE.store_item_dsc,
# MAGIC             sales_qty = DBT_INTERNAL_SOURCE.sales_qty,
# MAGIC             sales_excl_gst_xmt = DBT_INTERNAL_SOURCE.sales_excl_gst_xmt,
# MAGIC             retail_price_excl_gst_amt = DBT_INTERNAL_SOURCE.retail_price_excl_gst_amt,
# MAGIC             sales_incl_gst_xmt = DBT_INTERNAL_SOURCE.sales_incl_gst_xmt,
# MAGIC             cost_excl_gst_xmt = DBT_INTERNAL_SOURCE.cost_excl_gst_xmt,
# MAGIC             cost_incl_gst_xmt = DBT_INTERNAL_SOURCE.cost_incl_gst_xmt,
# MAGIC             gross_profit_excl_gst = DBT_INTERNAL_SOURCE.gross_profit_excl_gst,
# MAGIC             gross_profit_incl_gst = DBT_INTERNAL_SOURCE.gross_profit_incl_gst,
# MAGIC             cost_excl_gst_normalized = DBT_INTERNAL_SOURCE.cost_excl_gst_normalized,
# MAGIC             promotion_ind = DBT_INTERNAL_SOURCE.promotion_ind,
# MAGIC             rec_hash_key = DBT_INTERNAL_SOURCE.rec_hash_key,
# MAGIC             created_batch_no = DBT_INTERNAL_SOURCE.created_batch_no,
# MAGIC             updated_dt = DBT_INTERNAL_SOURCE.updated_dt,
# MAGIC             updated_batch_no = DBT_INTERNAL_SOURCE.updated_batch_no,
# MAGIC             updated_by = DBT_INTERNAL_SOURCE.updated_by,
# MAGIC             source_system_cd = DBT_INTERNAL_SOURCE.source_system_cd,
# MAGIC             fisc_yearperiod = DBT_INTERNAL_SOURCE.fisc_yearperiod,
# MAGIC             price_match_sk = DBT_INTERNAL_SOURCE.price_match_sk,
# MAGIC             pm_programe_sk = DBT_INTERNAL_SOURCE.pm_programe_sk,
# MAGIC             retail_price_incl_gst_amt = DBT_INTERNAL_SOURCE.retail_price_incl_gst_amt,
# MAGIC             gst_rate = DBT_INTERNAL_SOURCE.gst_rate,
# MAGIC             dq_flg = DBT_INTERNAL_SOURCE.dq_flg,
# MAGIC             price_compliance_flg = DBT_INTERNAL_SOURCE.price_compliance_flg,
# MAGIC             store_department_cd = DBT_INTERNAL_SOURCE.store_department_cd,
# MAGIC             store_department_nm = DBT_INTERNAL_SOURCE.store_department_nm,
# MAGIC             pm_retail_price = DBT_INTERNAL_SOURCE.pm_retail_price,
# MAGIC             disc_amt_excl_gst = DBT_INTERNAL_SOURCE.disc_amt_excl_gst,
# MAGIC             earn_points = DBT_INTERNAL_SOURCE.earn_points,
# MAGIC             store_extract_id = DBT_INTERNAL_SOURCE.store_extract_id
# MAGIC       when not matched then insert (pk_hash_sk, date_sk, transaction_dt, store_sk, basket_number, till_number, item_seq_num, loyalty_card_no, gtin_cd, product_sk, store_item_cd, store_item_dsc, sales_qty, sales_excl_gst_xmt, retail_price_excl_gst_amt, sales_incl_gst_xmt, cost_excl_gst_xmt, cost_incl_gst_xmt, gross_profit_excl_gst, gross_profit_incl_gst, cost_excl_gst_normalized, promotion_ind, rec_hash_key, created_dt, created_batch_no, created_by, updated_dt, updated_batch_no, updated_by, source_system_cd, fisc_yearperiod, price_match_sk, pm_programe_sk, retail_price_incl_gst_amt, gst_rate, dq_flg, price_compliance_flg, store_department_cd, store_department_nm, pm_retail_price, disc_amt_excl_gst, earn_points, store_extract_id)
# MAGIC       values (DBT_INTERNAL_SOURCE.pk_hash_sk, DBT_INTERNAL_SOURCE.date_sk, DBT_INTERNAL_SOURCE.transaction_dt, DBT_INTERNAL_SOURCE.store_sk, DBT_INTERNAL_SOURCE.basket_number, DBT_INTERNAL_SOURCE.till_number, DBT_INTERNAL_SOURCE.item_seq_num, DBT_INTERNAL_SOURCE.loyalty_card_no, DBT_INTERNAL_SOURCE.gtin_cd, DBT_INTERNAL_SOURCE.product_sk, DBT_INTERNAL_SOURCE.store_item_cd, DBT_INTERNAL_SOURCE.store_item_dsc, DBT_INTERNAL_SOURCE.sales_qty, DBT_INTERNAL_SOURCE.sales_excl_gst_xmt, DBT_INTERNAL_SOURCE.retail_price_excl_gst_amt, DBT_INTERNAL_SOURCE.sales_incl_gst_xmt, DBT_INTERNAL_SOURCE.cost_excl_gst_xmt, DBT_INTERNAL_SOURCE.cost_incl_gst_xmt, DBT_INTERNAL_SOURCE.gross_profit_excl_gst, DBT_INTERNAL_SOURCE.gross_profit_incl_gst, DBT_INTERNAL_SOURCE.cost_excl_gst_normalized, DBT_INTERNAL_SOURCE.promotion_ind, DBT_INTERNAL_SOURCE.rec_hash_key, DBT_INTERNAL_SOURCE.created_dt, DBT_INTERNAL_SOURCE.created_batch_no, DBT_INTERNAL_SOURCE.created_by, DBT_INTERNAL_SOURCE.updated_dt, DBT_INTERNAL_SOURCE.updated_batch_no, DBT_INTERNAL_SOURCE.updated_by, DBT_INTERNAL_SOURCE.source_system_cd, DBT_INTERNAL_SOURCE.fisc_yearperiod, DBT_INTERNAL_SOURCE.price_match_sk, DBT_INTERNAL_SOURCE.pm_programe_sk, DBT_INTERNAL_SOURCE.retail_price_incl_gst_amt, DBT_INTERNAL_SOURCE.gst_rate, DBT_INTERNAL_SOURCE.dq_flg, DBT_INTERNAL_SOURCE.price_compliance_flg, DBT_INTERNAL_SOURCE.store_department_cd, DBT_INTERNAL_SOURCE.store_department_nm, DBT_INTERNAL_SOURCE.pm_retail_price, DBT_INTERNAL_SOURCE.disc_amt_excl_gst, DBT_INTERNAL_SOURCE.earn_points, DBT_INTERNAL_SOURCE.store_extract_id)

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }
