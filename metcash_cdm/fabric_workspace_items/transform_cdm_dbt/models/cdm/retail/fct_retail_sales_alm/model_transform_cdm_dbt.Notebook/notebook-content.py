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
CREATE TABLE IF NOT EXISTS lh_cdm_cmn.fct_retail_sales_alm (
          transaction_line_num decimal(10, 0),
          transaction_num decimal(10, 0),
          date_sk bigint,
          product_sk bigint,
          store_sk bigint,
          retail_location_sk bigint,
          branch_sk bigint,
          retail_product_sk bigint,
          supplier_sk bigint,
          time_sk decimal(10, 0),
          sales_qty decimal(15, 3),
          retail_price_incl_gst_amt decimal(15, 3),
          sales_gst_xmt decimal(15, 3),
          sales_excl_gst_xmt decimal(15, 3),
          sales_incl_gst_xmt decimal(15, 3),
          unit_cost_incl_gst_amt decimal(15, 3),
          cost_incl_gst_xmt decimal(15, 3),
          cost_excl_gst_xmt decimal(15, 3),
          pack_qty decimal(16, 4),
          litres_unit_qty decimal(15, 3),
          litres_qty decimal(15, 3),
          sales_rounding_amt decimal(15, 3),
          sales_discount_amt decimal(15, 3),
          extract_dtm timestamp,
          receipt_dt timestamp,
          transaction_tim varchar(8),
          retail_location_cd varchar(8),
          promotional_ind varchar(1),
          source_system_cd varchar(8),
          created_batch_no decimal(10, 0),
          updated_batch_no decimal(10, 0),
          created_by varchar(50),
          updated_by varchar(50),
          created_dt timestamp,
          updated_dt timestamp,
          pk_hash_sk varchar(40),
          fisc_year varchar(4),
          rec_hash_sk varchar(40)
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
    create or replace temporary view fct_retail_sales_alm__dbt_tmp as
SELECT
    transaction_line_num,
    transaction_num,
    date_sk,
    product_sk,
    store_sk,
    retail_location_sk,
    branch_sk,
    retail_product_sk,
    supplier_sk,
    time_sk,
    sales_qty,
    retail_price_incl_gst_amt,
    sales_gst_xmt,
    sales_excl_gst_xmt,
    sales_incl_gst_xmt,
    unit_cost_incl_gst_amt,
    cost_incl_gst_xmt,
    cost_excl_gst_xmt,
    pack_qty,
    litres_unit_qty,
    litres_qty,
    sales_rounding_amt,
    sales_discount_amt,
    extract_dtm,
    receipt_dt,
    transaction_tim,
    retail_location_cd,
    promotional_ind,
    source_system_cd,
    created_batch_no,
    updated_batch_no,
    created_by,
    updated_by,
    created_dt,
    updated_dt,
    pk_hash_sk,
    fisc_year,
    rec_hash_sk
FROM lh_cdm_stg.HANA_FCT_RETAIL_SALES_ALM
WHERE updated_dt > COALESCE((SELECT MAX(updated_dt) FROM lh_cdm_cmn.fct_retail_sales_alm), '1900-01-01')'''

for s in sql.split(';\n'):
    spark.sql(s)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


sql = '''
  merge into lh_cdm_cmn.fct_retail_sales_alm as DBT_INTERNAL_DEST
      using fct_retail_sales_alm__dbt_tmp as DBT_INTERNAL_SOURCE
      on 
                  DBT_INTERNAL_SOURCE.pk_hash_sk = DBT_INTERNAL_DEST.pk_hash_sk
      when matched then update set
            transaction_line_num = DBT_INTERNAL_SOURCE.transaction_line_num,
            transaction_num = DBT_INTERNAL_SOURCE.transaction_num,
            date_sk = DBT_INTERNAL_SOURCE.date_sk,
            product_sk = DBT_INTERNAL_SOURCE.product_sk,
            store_sk = DBT_INTERNAL_SOURCE.store_sk,
            retail_location_sk = DBT_INTERNAL_SOURCE.retail_location_sk,
            branch_sk = DBT_INTERNAL_SOURCE.branch_sk,
            retail_product_sk = DBT_INTERNAL_SOURCE.retail_product_sk,
            supplier_sk = DBT_INTERNAL_SOURCE.supplier_sk,
            time_sk = DBT_INTERNAL_SOURCE.time_sk,
            sales_qty = DBT_INTERNAL_SOURCE.sales_qty,
            retail_price_incl_gst_amt = DBT_INTERNAL_SOURCE.retail_price_incl_gst_amt,
            sales_gst_xmt = DBT_INTERNAL_SOURCE.sales_gst_xmt,
            sales_excl_gst_xmt = DBT_INTERNAL_SOURCE.sales_excl_gst_xmt,
            sales_incl_gst_xmt = DBT_INTERNAL_SOURCE.sales_incl_gst_xmt,
            unit_cost_incl_gst_amt = DBT_INTERNAL_SOURCE.unit_cost_incl_gst_amt,
            cost_incl_gst_xmt = DBT_INTERNAL_SOURCE.cost_incl_gst_xmt,
            cost_excl_gst_xmt = DBT_INTERNAL_SOURCE.cost_excl_gst_xmt,
            pack_qty = DBT_INTERNAL_SOURCE.pack_qty,
            litres_unit_qty = DBT_INTERNAL_SOURCE.litres_unit_qty,
            litres_qty = DBT_INTERNAL_SOURCE.litres_qty,
            sales_rounding_amt = DBT_INTERNAL_SOURCE.sales_rounding_amt,
            sales_discount_amt = DBT_INTERNAL_SOURCE.sales_discount_amt,
            extract_dtm = DBT_INTERNAL_SOURCE.extract_dtm,
            receipt_dt = DBT_INTERNAL_SOURCE.receipt_dt,
            transaction_tim = DBT_INTERNAL_SOURCE.transaction_tim,
            retail_location_cd = DBT_INTERNAL_SOURCE.retail_location_cd,
            promotional_ind = DBT_INTERNAL_SOURCE.promotional_ind,
            source_system_cd = DBT_INTERNAL_SOURCE.source_system_cd,
            created_batch_no = DBT_INTERNAL_SOURCE.created_batch_no,
            updated_batch_no = DBT_INTERNAL_SOURCE.updated_batch_no,
            updated_by = DBT_INTERNAL_SOURCE.updated_by,
            updated_dt = DBT_INTERNAL_SOURCE.updated_dt,
            pk_hash_sk = DBT_INTERNAL_SOURCE.pk_hash_sk,
            fisc_year = DBT_INTERNAL_SOURCE.fisc_year,
            rec_hash_sk = DBT_INTERNAL_SOURCE.rec_hash_sk
      when not matched then insert (transaction_line_num, transaction_num, date_sk, product_sk, store_sk, retail_location_sk, branch_sk, retail_product_sk, supplier_sk, time_sk, sales_qty, retail_price_incl_gst_amt, sales_gst_xmt, sales_excl_gst_xmt, sales_incl_gst_xmt, unit_cost_incl_gst_amt, cost_incl_gst_xmt, cost_excl_gst_xmt, pack_qty, litres_unit_qty, litres_qty, sales_rounding_amt, sales_discount_amt, extract_dtm, receipt_dt, transaction_tim, retail_location_cd, promotional_ind, source_system_cd, created_batch_no, updated_batch_no, created_by, updated_by, created_dt, updated_dt, pk_hash_sk, fisc_year, rec_hash_sk)
      values (DBT_INTERNAL_SOURCE.transaction_line_num, DBT_INTERNAL_SOURCE.transaction_num, DBT_INTERNAL_SOURCE.date_sk, DBT_INTERNAL_SOURCE.product_sk, DBT_INTERNAL_SOURCE.store_sk, DBT_INTERNAL_SOURCE.retail_location_sk, DBT_INTERNAL_SOURCE.branch_sk, DBT_INTERNAL_SOURCE.retail_product_sk, DBT_INTERNAL_SOURCE.supplier_sk, DBT_INTERNAL_SOURCE.time_sk, DBT_INTERNAL_SOURCE.sales_qty, DBT_INTERNAL_SOURCE.retail_price_incl_gst_amt, DBT_INTERNAL_SOURCE.sales_gst_xmt, DBT_INTERNAL_SOURCE.sales_excl_gst_xmt, DBT_INTERNAL_SOURCE.sales_incl_gst_xmt, DBT_INTERNAL_SOURCE.unit_cost_incl_gst_amt, DBT_INTERNAL_SOURCE.cost_incl_gst_xmt, DBT_INTERNAL_SOURCE.cost_excl_gst_xmt, DBT_INTERNAL_SOURCE.pack_qty, DBT_INTERNAL_SOURCE.litres_unit_qty, DBT_INTERNAL_SOURCE.litres_qty, DBT_INTERNAL_SOURCE.sales_rounding_amt, DBT_INTERNAL_SOURCE.sales_discount_amt, DBT_INTERNAL_SOURCE.extract_dtm, DBT_INTERNAL_SOURCE.receipt_dt, DBT_INTERNAL_SOURCE.transaction_tim, DBT_INTERNAL_SOURCE.retail_location_cd, DBT_INTERNAL_SOURCE.promotional_ind, DBT_INTERNAL_SOURCE.source_system_cd, DBT_INTERNAL_SOURCE.created_batch_no, DBT_INTERNAL_SOURCE.updated_batch_no, DBT_INTERNAL_SOURCE.created_by, DBT_INTERNAL_SOURCE.updated_by, DBT_INTERNAL_SOURCE.created_dt, DBT_INTERNAL_SOURCE.updated_dt, DBT_INTERNAL_SOURCE.pk_hash_sk, DBT_INTERNAL_SOURCE.fisc_year, DBT_INTERNAL_SOURCE.rec_hash_sk)'''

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
# MAGIC CREATE TABLE IF NOT EXISTS lh_cdm_cmn.fct_retail_sales_alm (
# MAGIC           transaction_line_num decimal(10, 0),
# MAGIC           transaction_num decimal(10, 0),
# MAGIC           date_sk bigint,
# MAGIC           product_sk bigint,
# MAGIC           store_sk bigint,
# MAGIC           retail_location_sk bigint,
# MAGIC           branch_sk bigint,
# MAGIC           retail_product_sk bigint,
# MAGIC           supplier_sk bigint,
# MAGIC           time_sk decimal(10, 0),
# MAGIC           sales_qty decimal(15, 3),
# MAGIC           retail_price_incl_gst_amt decimal(15, 3),
# MAGIC           sales_gst_xmt decimal(15, 3),
# MAGIC           sales_excl_gst_xmt decimal(15, 3),
# MAGIC           sales_incl_gst_xmt decimal(15, 3),
# MAGIC           unit_cost_incl_gst_amt decimal(15, 3),
# MAGIC           cost_incl_gst_xmt decimal(15, 3),
# MAGIC           cost_excl_gst_xmt decimal(15, 3),
# MAGIC           pack_qty decimal(16, 4),
# MAGIC           litres_unit_qty decimal(15, 3),
# MAGIC           litres_qty decimal(15, 3),
# MAGIC           sales_rounding_amt decimal(15, 3),
# MAGIC           sales_discount_amt decimal(15, 3),
# MAGIC           extract_dtm timestamp,
# MAGIC           receipt_dt timestamp,
# MAGIC           transaction_tim varchar(8),
# MAGIC           retail_location_cd varchar(8),
# MAGIC           promotional_ind varchar(1),
# MAGIC           source_system_cd varchar(8),
# MAGIC           created_batch_no decimal(10, 0),
# MAGIC           updated_batch_no decimal(10, 0),
# MAGIC           created_by varchar(50),
# MAGIC           updated_by varchar(50),
# MAGIC           created_dt timestamp,
# MAGIC           updated_dt timestamp,
# MAGIC           pk_hash_sk varchar(40),
# MAGIC           fisc_year varchar(4),
# MAGIC           rec_hash_sk varchar(40)
# MAGIC       )

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC     create or replace temporary view fct_retail_sales_alm__dbt_tmp as
# MAGIC SELECT
# MAGIC     transaction_line_num,
# MAGIC     transaction_num,
# MAGIC     date_sk,
# MAGIC     product_sk,
# MAGIC     store_sk,
# MAGIC     retail_location_sk,
# MAGIC     branch_sk,
# MAGIC     retail_product_sk,
# MAGIC     supplier_sk,
# MAGIC     time_sk,
# MAGIC     sales_qty,
# MAGIC     retail_price_incl_gst_amt,
# MAGIC     sales_gst_xmt,
# MAGIC     sales_excl_gst_xmt,
# MAGIC     sales_incl_gst_xmt,
# MAGIC     unit_cost_incl_gst_amt,
# MAGIC     cost_incl_gst_xmt,
# MAGIC     cost_excl_gst_xmt,
# MAGIC     pack_qty,
# MAGIC     litres_unit_qty,
# MAGIC     litres_qty,
# MAGIC     sales_rounding_amt,
# MAGIC     sales_discount_amt,
# MAGIC     extract_dtm,
# MAGIC     receipt_dt,
# MAGIC     transaction_tim,
# MAGIC     retail_location_cd,
# MAGIC     promotional_ind,
# MAGIC     source_system_cd,
# MAGIC     created_batch_no,
# MAGIC     updated_batch_no,
# MAGIC     created_by,
# MAGIC     updated_by,
# MAGIC     created_dt,
# MAGIC     updated_dt,
# MAGIC     pk_hash_sk,
# MAGIC     fisc_year,
# MAGIC     rec_hash_sk
# MAGIC FROM lh_cdm_stg.HANA_FCT_RETAIL_SALES_ALM
# MAGIC WHERE updated_dt > COALESCE((SELECT MAX(updated_dt) FROM lh_cdm_cmn.fct_retail_sales_alm), '1900-01-01')

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC   merge into lh_cdm_cmn.fct_retail_sales_alm as DBT_INTERNAL_DEST
# MAGIC       using fct_retail_sales_alm__dbt_tmp as DBT_INTERNAL_SOURCE
# MAGIC       on 
# MAGIC                   DBT_INTERNAL_SOURCE.pk_hash_sk = DBT_INTERNAL_DEST.pk_hash_sk
# MAGIC       when matched then update set
# MAGIC             transaction_line_num = DBT_INTERNAL_SOURCE.transaction_line_num,
# MAGIC             transaction_num = DBT_INTERNAL_SOURCE.transaction_num,
# MAGIC             date_sk = DBT_INTERNAL_SOURCE.date_sk,
# MAGIC             product_sk = DBT_INTERNAL_SOURCE.product_sk,
# MAGIC             store_sk = DBT_INTERNAL_SOURCE.store_sk,
# MAGIC             retail_location_sk = DBT_INTERNAL_SOURCE.retail_location_sk,
# MAGIC             branch_sk = DBT_INTERNAL_SOURCE.branch_sk,
# MAGIC             retail_product_sk = DBT_INTERNAL_SOURCE.retail_product_sk,
# MAGIC             supplier_sk = DBT_INTERNAL_SOURCE.supplier_sk,
# MAGIC             time_sk = DBT_INTERNAL_SOURCE.time_sk,
# MAGIC             sales_qty = DBT_INTERNAL_SOURCE.sales_qty,
# MAGIC             retail_price_incl_gst_amt = DBT_INTERNAL_SOURCE.retail_price_incl_gst_amt,
# MAGIC             sales_gst_xmt = DBT_INTERNAL_SOURCE.sales_gst_xmt,
# MAGIC             sales_excl_gst_xmt = DBT_INTERNAL_SOURCE.sales_excl_gst_xmt,
# MAGIC             sales_incl_gst_xmt = DBT_INTERNAL_SOURCE.sales_incl_gst_xmt,
# MAGIC             unit_cost_incl_gst_amt = DBT_INTERNAL_SOURCE.unit_cost_incl_gst_amt,
# MAGIC             cost_incl_gst_xmt = DBT_INTERNAL_SOURCE.cost_incl_gst_xmt,
# MAGIC             cost_excl_gst_xmt = DBT_INTERNAL_SOURCE.cost_excl_gst_xmt,
# MAGIC             pack_qty = DBT_INTERNAL_SOURCE.pack_qty,
# MAGIC             litres_unit_qty = DBT_INTERNAL_SOURCE.litres_unit_qty,
# MAGIC             litres_qty = DBT_INTERNAL_SOURCE.litres_qty,
# MAGIC             sales_rounding_amt = DBT_INTERNAL_SOURCE.sales_rounding_amt,
# MAGIC             sales_discount_amt = DBT_INTERNAL_SOURCE.sales_discount_amt,
# MAGIC             extract_dtm = DBT_INTERNAL_SOURCE.extract_dtm,
# MAGIC             receipt_dt = DBT_INTERNAL_SOURCE.receipt_dt,
# MAGIC             transaction_tim = DBT_INTERNAL_SOURCE.transaction_tim,
# MAGIC             retail_location_cd = DBT_INTERNAL_SOURCE.retail_location_cd,
# MAGIC             promotional_ind = DBT_INTERNAL_SOURCE.promotional_ind,
# MAGIC             source_system_cd = DBT_INTERNAL_SOURCE.source_system_cd,
# MAGIC             created_batch_no = DBT_INTERNAL_SOURCE.created_batch_no,
# MAGIC             updated_batch_no = DBT_INTERNAL_SOURCE.updated_batch_no,
# MAGIC             updated_by = DBT_INTERNAL_SOURCE.updated_by,
# MAGIC             updated_dt = DBT_INTERNAL_SOURCE.updated_dt,
# MAGIC             pk_hash_sk = DBT_INTERNAL_SOURCE.pk_hash_sk,
# MAGIC             fisc_year = DBT_INTERNAL_SOURCE.fisc_year,
# MAGIC             rec_hash_sk = DBT_INTERNAL_SOURCE.rec_hash_sk
# MAGIC       when not matched then insert (transaction_line_num, transaction_num, date_sk, product_sk, store_sk, retail_location_sk, branch_sk, retail_product_sk, supplier_sk, time_sk, sales_qty, retail_price_incl_gst_amt, sales_gst_xmt, sales_excl_gst_xmt, sales_incl_gst_xmt, unit_cost_incl_gst_amt, cost_incl_gst_xmt, cost_excl_gst_xmt, pack_qty, litres_unit_qty, litres_qty, sales_rounding_amt, sales_discount_amt, extract_dtm, receipt_dt, transaction_tim, retail_location_cd, promotional_ind, source_system_cd, created_batch_no, updated_batch_no, created_by, updated_by, created_dt, updated_dt, pk_hash_sk, fisc_year, rec_hash_sk)
# MAGIC       values (DBT_INTERNAL_SOURCE.transaction_line_num, DBT_INTERNAL_SOURCE.transaction_num, DBT_INTERNAL_SOURCE.date_sk, DBT_INTERNAL_SOURCE.product_sk, DBT_INTERNAL_SOURCE.store_sk, DBT_INTERNAL_SOURCE.retail_location_sk, DBT_INTERNAL_SOURCE.branch_sk, DBT_INTERNAL_SOURCE.retail_product_sk, DBT_INTERNAL_SOURCE.supplier_sk, DBT_INTERNAL_SOURCE.time_sk, DBT_INTERNAL_SOURCE.sales_qty, DBT_INTERNAL_SOURCE.retail_price_incl_gst_amt, DBT_INTERNAL_SOURCE.sales_gst_xmt, DBT_INTERNAL_SOURCE.sales_excl_gst_xmt, DBT_INTERNAL_SOURCE.sales_incl_gst_xmt, DBT_INTERNAL_SOURCE.unit_cost_incl_gst_amt, DBT_INTERNAL_SOURCE.cost_incl_gst_xmt, DBT_INTERNAL_SOURCE.cost_excl_gst_xmt, DBT_INTERNAL_SOURCE.pack_qty, DBT_INTERNAL_SOURCE.litres_unit_qty, DBT_INTERNAL_SOURCE.litres_qty, DBT_INTERNAL_SOURCE.sales_rounding_amt, DBT_INTERNAL_SOURCE.sales_discount_amt, DBT_INTERNAL_SOURCE.extract_dtm, DBT_INTERNAL_SOURCE.receipt_dt, DBT_INTERNAL_SOURCE.transaction_tim, DBT_INTERNAL_SOURCE.retail_location_cd, DBT_INTERNAL_SOURCE.promotional_ind, DBT_INTERNAL_SOURCE.source_system_cd, DBT_INTERNAL_SOURCE.created_batch_no, DBT_INTERNAL_SOURCE.updated_batch_no, DBT_INTERNAL_SOURCE.created_by, DBT_INTERNAL_SOURCE.updated_by, DBT_INTERNAL_SOURCE.created_dt, DBT_INTERNAL_SOURCE.updated_dt, DBT_INTERNAL_SOURCE.pk_hash_sk, DBT_INTERNAL_SOURCE.fisc_year, DBT_INTERNAL_SOURCE.rec_hash_sk)

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }
