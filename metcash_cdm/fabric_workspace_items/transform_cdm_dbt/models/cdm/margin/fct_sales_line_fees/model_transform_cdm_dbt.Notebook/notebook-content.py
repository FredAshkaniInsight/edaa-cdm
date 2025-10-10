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
CREATE TABLE IF NOT EXISTS lh_cdm_margin.fct_sales_line_fees (
          pk_hash_sk STRING,
          date_sk BIGINT,
          branch_sk BIGINT,
          customer_sk BIGINT,
          supplier_sk BIGINT,
          product_sk BIGINT,
          invoice_num STRING,
          invoice_line_num DECIMAL(5,0),
          invoice_type STRING,
          credit_ord_flg STRING,
          org_cl_ord STRING,
          type_of_data STRING,
          fees_cd STRING,
          fees_type STRING,
          fees_desc STRING,
          fees_long_desc STRING,
          dist_fee_incl STRING,
          allowance_type STRING,
          add_sub_flg STRING,
          catch_wght_cd STRING,
          fees_amount FLOAT,
          rfee_cd STRING,
          rfee_desc STRING,
          rfee_per_unit FLOAT,
          itm_price_bef_dfee FLOAT,
          dfee_ext_gst_tax FLOAT,
          inter_branch_cd STRING,
          internal_sales_ind STRING,
          item_type_cd STRING,
          ban_grp_cd STRING,
          account_num STRING,
          claim_ind STRING,
          year_month INT,
          extract_day_num INT,
          created_batch_no DECIMAL(10,0),
          updated_batch_no DECIMAL(10,0),
          created_dt TIMESTAMP,
          updated_dt TIMESTAMP,
          created_by STRING,
          updated_by STRING,
          source_system_cd INT,
          hdr_fee_ind STRING,
          branch_num STRING,
          customer_cd STRING,
          fisc_year INT,
          p_year INT,
          p_month INT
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
    create or replace temporary view fct_sales_line_fees__dbt_tmp as
SELECT 
    pk_hash_sk           AS pk_hash_sk,
    date_sk              AS date_sk,
    branch_sk            AS branch_sk,
    customer_sk          AS customer_sk,
    supplier_sk          AS supplier_sk,
    product_sk           AS product_sk,
    invoice_num          AS invoice_num,
    invoice_line_num     AS invoice_line_num,
    invoice_type         AS invoice_type,
    credit_ord_flg       AS credit_ord_flg,
    org_cl_ord           AS org_cl_ord,
    type_of_data         AS type_of_data,
    fees_cd              AS fees_cd,
    fees_type            AS fees_type,
    fees_desc            AS fees_desc,
    fees_long_desc       AS fees_long_desc,
    dist_fee_incl        AS dist_fee_incl,
    allowance_type       AS allowance_type,
    add_sub_flg          AS add_sub_flg,
    catch_wght_cd        AS catch_wght_cd,
    fees_amount          AS fees_amount,
    rfee_cd              AS rfee_cd,
    rfee_desc            AS rfee_desc,
    rfee_per_unit        AS rfee_per_unit,
    itm_price_bef_dfee   AS itm_price_bef_dfee,
    dfee_ext_gst_tax     AS dfee_ext_gst_tax,
    inter_branch_cd      AS inter_branch_cd,
    internal_sales_ind   AS internal_sales_ind,
    item_type_cd         AS item_type_cd,
    ban_grp_cd           AS ban_grp_cd,
    account_num          AS account_num,
    claim_ind            AS claim_ind,
    year_month           AS year_month,
    extract_day_num      AS extract_day_num,
    created_batch_no     AS created_batch_no,
    updated_batch_no     AS updated_batch_no,
    created_dt           AS created_dt,
    updated_dt           AS updated_dt,
    created_by           AS created_by,
    updated_by           AS updated_by,
    source_system_cd     AS source_system_cd,
    hdr_fee_ind          AS hdr_fee_ind,
    branch_num           AS branch_num,
    customer_cd          AS customer_cd,
    fisc_year            AS fisc_year,
    p_year               AS p_year,
    p_month              AS p_month
FROM  lh_cdm_stg.HANA_FCT_SALES_LINE_FEES'''

for s in sql.split(';\n'):
    spark.sql(s)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


sql = '''
  merge into lh_cdm_margin.fct_sales_line_fees as DBT_INTERNAL_DEST
      using fct_sales_line_fees__dbt_tmp as DBT_INTERNAL_SOURCE
      on 
                  DBT_INTERNAL_SOURCE.pk_hash_sk = DBT_INTERNAL_DEST.pk_hash_sk
      when matched then update set
            pk_hash_sk = DBT_INTERNAL_SOURCE.pk_hash_sk,
            date_sk = DBT_INTERNAL_SOURCE.date_sk,
            branch_sk = DBT_INTERNAL_SOURCE.branch_sk,
            customer_sk = DBT_INTERNAL_SOURCE.customer_sk,
            supplier_sk = DBT_INTERNAL_SOURCE.supplier_sk,
            product_sk = DBT_INTERNAL_SOURCE.product_sk,
            invoice_num = DBT_INTERNAL_SOURCE.invoice_num,
            invoice_line_num = DBT_INTERNAL_SOURCE.invoice_line_num,
            invoice_type = DBT_INTERNAL_SOURCE.invoice_type,
            credit_ord_flg = DBT_INTERNAL_SOURCE.credit_ord_flg,
            org_cl_ord = DBT_INTERNAL_SOURCE.org_cl_ord,
            type_of_data = DBT_INTERNAL_SOURCE.type_of_data,
            fees_cd = DBT_INTERNAL_SOURCE.fees_cd,
            fees_type = DBT_INTERNAL_SOURCE.fees_type,
            fees_desc = DBT_INTERNAL_SOURCE.fees_desc,
            fees_long_desc = DBT_INTERNAL_SOURCE.fees_long_desc,
            dist_fee_incl = DBT_INTERNAL_SOURCE.dist_fee_incl,
            allowance_type = DBT_INTERNAL_SOURCE.allowance_type,
            add_sub_flg = DBT_INTERNAL_SOURCE.add_sub_flg,
            catch_wght_cd = DBT_INTERNAL_SOURCE.catch_wght_cd,
            fees_amount = DBT_INTERNAL_SOURCE.fees_amount,
            rfee_cd = DBT_INTERNAL_SOURCE.rfee_cd,
            rfee_desc = DBT_INTERNAL_SOURCE.rfee_desc,
            rfee_per_unit = DBT_INTERNAL_SOURCE.rfee_per_unit,
            itm_price_bef_dfee = DBT_INTERNAL_SOURCE.itm_price_bef_dfee,
            dfee_ext_gst_tax = DBT_INTERNAL_SOURCE.dfee_ext_gst_tax,
            inter_branch_cd = DBT_INTERNAL_SOURCE.inter_branch_cd,
            internal_sales_ind = DBT_INTERNAL_SOURCE.internal_sales_ind,
            item_type_cd = DBT_INTERNAL_SOURCE.item_type_cd,
            ban_grp_cd = DBT_INTERNAL_SOURCE.ban_grp_cd,
            account_num = DBT_INTERNAL_SOURCE.account_num,
            claim_ind = DBT_INTERNAL_SOURCE.claim_ind,
            year_month = DBT_INTERNAL_SOURCE.year_month,
            extract_day_num = DBT_INTERNAL_SOURCE.extract_day_num,
            created_batch_no = DBT_INTERNAL_SOURCE.created_batch_no,
            updated_batch_no = DBT_INTERNAL_SOURCE.updated_batch_no,
            created_dt = DBT_INTERNAL_SOURCE.created_dt,
            updated_dt = DBT_INTERNAL_SOURCE.updated_dt,
            created_by = DBT_INTERNAL_SOURCE.created_by,
            updated_by = DBT_INTERNAL_SOURCE.updated_by,
            source_system_cd = DBT_INTERNAL_SOURCE.source_system_cd,
            hdr_fee_ind = DBT_INTERNAL_SOURCE.hdr_fee_ind,
            branch_num = DBT_INTERNAL_SOURCE.branch_num,
            customer_cd = DBT_INTERNAL_SOURCE.customer_cd,
            fisc_year = DBT_INTERNAL_SOURCE.fisc_year,
            p_year = DBT_INTERNAL_SOURCE.p_year,
            p_month = DBT_INTERNAL_SOURCE.p_month
      when not matched then insert (pk_hash_sk, date_sk, branch_sk, customer_sk, supplier_sk, product_sk, invoice_num, invoice_line_num, invoice_type, credit_ord_flg, org_cl_ord, type_of_data, fees_cd, fees_type, fees_desc, fees_long_desc, dist_fee_incl, allowance_type, add_sub_flg, catch_wght_cd, fees_amount, rfee_cd, rfee_desc, rfee_per_unit, itm_price_bef_dfee, dfee_ext_gst_tax, inter_branch_cd, internal_sales_ind, item_type_cd, ban_grp_cd, account_num, claim_ind, year_month, extract_day_num, created_batch_no, updated_batch_no, created_dt, updated_dt, created_by, updated_by, source_system_cd, hdr_fee_ind, branch_num, customer_cd, fisc_year, p_year, p_month)
      values (DBT_INTERNAL_SOURCE.pk_hash_sk, DBT_INTERNAL_SOURCE.date_sk, DBT_INTERNAL_SOURCE.branch_sk, DBT_INTERNAL_SOURCE.customer_sk, DBT_INTERNAL_SOURCE.supplier_sk, DBT_INTERNAL_SOURCE.product_sk, DBT_INTERNAL_SOURCE.invoice_num, DBT_INTERNAL_SOURCE.invoice_line_num, DBT_INTERNAL_SOURCE.invoice_type, DBT_INTERNAL_SOURCE.credit_ord_flg, DBT_INTERNAL_SOURCE.org_cl_ord, DBT_INTERNAL_SOURCE.type_of_data, DBT_INTERNAL_SOURCE.fees_cd, DBT_INTERNAL_SOURCE.fees_type, DBT_INTERNAL_SOURCE.fees_desc, DBT_INTERNAL_SOURCE.fees_long_desc, DBT_INTERNAL_SOURCE.dist_fee_incl, DBT_INTERNAL_SOURCE.allowance_type, DBT_INTERNAL_SOURCE.add_sub_flg, DBT_INTERNAL_SOURCE.catch_wght_cd, DBT_INTERNAL_SOURCE.fees_amount, DBT_INTERNAL_SOURCE.rfee_cd, DBT_INTERNAL_SOURCE.rfee_desc, DBT_INTERNAL_SOURCE.rfee_per_unit, DBT_INTERNAL_SOURCE.itm_price_bef_dfee, DBT_INTERNAL_SOURCE.dfee_ext_gst_tax, DBT_INTERNAL_SOURCE.inter_branch_cd, DBT_INTERNAL_SOURCE.internal_sales_ind, DBT_INTERNAL_SOURCE.item_type_cd, DBT_INTERNAL_SOURCE.ban_grp_cd, DBT_INTERNAL_SOURCE.account_num, DBT_INTERNAL_SOURCE.claim_ind, DBT_INTERNAL_SOURCE.year_month, DBT_INTERNAL_SOURCE.extract_day_num, DBT_INTERNAL_SOURCE.created_batch_no, DBT_INTERNAL_SOURCE.updated_batch_no, DBT_INTERNAL_SOURCE.created_dt, DBT_INTERNAL_SOURCE.updated_dt, DBT_INTERNAL_SOURCE.created_by, DBT_INTERNAL_SOURCE.updated_by, DBT_INTERNAL_SOURCE.source_system_cd, DBT_INTERNAL_SOURCE.hdr_fee_ind, DBT_INTERNAL_SOURCE.branch_num, DBT_INTERNAL_SOURCE.customer_cd, DBT_INTERNAL_SOURCE.fisc_year, DBT_INTERNAL_SOURCE.p_year, DBT_INTERNAL_SOURCE.p_month)'''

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
# MAGIC CREATE TABLE IF NOT EXISTS lh_cdm_margin.fct_sales_line_fees (
# MAGIC           pk_hash_sk STRING,
# MAGIC           date_sk BIGINT,
# MAGIC           branch_sk BIGINT,
# MAGIC           customer_sk BIGINT,
# MAGIC           supplier_sk BIGINT,
# MAGIC           product_sk BIGINT,
# MAGIC           invoice_num STRING,
# MAGIC           invoice_line_num DECIMAL(5,0),
# MAGIC           invoice_type STRING,
# MAGIC           credit_ord_flg STRING,
# MAGIC           org_cl_ord STRING,
# MAGIC           type_of_data STRING,
# MAGIC           fees_cd STRING,
# MAGIC           fees_type STRING,
# MAGIC           fees_desc STRING,
# MAGIC           fees_long_desc STRING,
# MAGIC           dist_fee_incl STRING,
# MAGIC           allowance_type STRING,
# MAGIC           add_sub_flg STRING,
# MAGIC           catch_wght_cd STRING,
# MAGIC           fees_amount FLOAT,
# MAGIC           rfee_cd STRING,
# MAGIC           rfee_desc STRING,
# MAGIC           rfee_per_unit FLOAT,
# MAGIC           itm_price_bef_dfee FLOAT,
# MAGIC           dfee_ext_gst_tax FLOAT,
# MAGIC           inter_branch_cd STRING,
# MAGIC           internal_sales_ind STRING,
# MAGIC           item_type_cd STRING,
# MAGIC           ban_grp_cd STRING,
# MAGIC           account_num STRING,
# MAGIC           claim_ind STRING,
# MAGIC           year_month INT,
# MAGIC           extract_day_num INT,
# MAGIC           created_batch_no DECIMAL(10,0),
# MAGIC           updated_batch_no DECIMAL(10,0),
# MAGIC           created_dt TIMESTAMP,
# MAGIC           updated_dt TIMESTAMP,
# MAGIC           created_by STRING,
# MAGIC           updated_by STRING,
# MAGIC           source_system_cd INT,
# MAGIC           hdr_fee_ind STRING,
# MAGIC           branch_num STRING,
# MAGIC           customer_cd STRING,
# MAGIC           fisc_year INT,
# MAGIC           p_year INT,
# MAGIC           p_month INT
# MAGIC       )

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC     create or replace temporary view fct_sales_line_fees__dbt_tmp as
# MAGIC SELECT 
# MAGIC     pk_hash_sk           AS pk_hash_sk,
# MAGIC     date_sk              AS date_sk,
# MAGIC     branch_sk            AS branch_sk,
# MAGIC     customer_sk          AS customer_sk,
# MAGIC     supplier_sk          AS supplier_sk,
# MAGIC     product_sk           AS product_sk,
# MAGIC     invoice_num          AS invoice_num,
# MAGIC     invoice_line_num     AS invoice_line_num,
# MAGIC     invoice_type         AS invoice_type,
# MAGIC     credit_ord_flg       AS credit_ord_flg,
# MAGIC     org_cl_ord           AS org_cl_ord,
# MAGIC     type_of_data         AS type_of_data,
# MAGIC     fees_cd              AS fees_cd,
# MAGIC     fees_type            AS fees_type,
# MAGIC     fees_desc            AS fees_desc,
# MAGIC     fees_long_desc       AS fees_long_desc,
# MAGIC     dist_fee_incl        AS dist_fee_incl,
# MAGIC     allowance_type       AS allowance_type,
# MAGIC     add_sub_flg          AS add_sub_flg,
# MAGIC     catch_wght_cd        AS catch_wght_cd,
# MAGIC     fees_amount          AS fees_amount,
# MAGIC     rfee_cd              AS rfee_cd,
# MAGIC     rfee_desc            AS rfee_desc,
# MAGIC     rfee_per_unit        AS rfee_per_unit,
# MAGIC     itm_price_bef_dfee   AS itm_price_bef_dfee,
# MAGIC     dfee_ext_gst_tax     AS dfee_ext_gst_tax,
# MAGIC     inter_branch_cd      AS inter_branch_cd,
# MAGIC     internal_sales_ind   AS internal_sales_ind,
# MAGIC     item_type_cd         AS item_type_cd,
# MAGIC     ban_grp_cd           AS ban_grp_cd,
# MAGIC     account_num          AS account_num,
# MAGIC     claim_ind            AS claim_ind,
# MAGIC     year_month           AS year_month,
# MAGIC     extract_day_num      AS extract_day_num,
# MAGIC     created_batch_no     AS created_batch_no,
# MAGIC     updated_batch_no     AS updated_batch_no,
# MAGIC     created_dt           AS created_dt,
# MAGIC     updated_dt           AS updated_dt,
# MAGIC     created_by           AS created_by,
# MAGIC     updated_by           AS updated_by,
# MAGIC     source_system_cd     AS source_system_cd,
# MAGIC     hdr_fee_ind          AS hdr_fee_ind,
# MAGIC     branch_num           AS branch_num,
# MAGIC     customer_cd          AS customer_cd,
# MAGIC     fisc_year            AS fisc_year,
# MAGIC     p_year               AS p_year,
# MAGIC     p_month              AS p_month
# MAGIC FROM  lh_cdm_stg.HANA_FCT_SALES_LINE_FEES

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC   merge into lh_cdm_margin.fct_sales_line_fees as DBT_INTERNAL_DEST
# MAGIC       using fct_sales_line_fees__dbt_tmp as DBT_INTERNAL_SOURCE
# MAGIC       on 
# MAGIC                   DBT_INTERNAL_SOURCE.pk_hash_sk = DBT_INTERNAL_DEST.pk_hash_sk
# MAGIC       when matched then update set
# MAGIC             pk_hash_sk = DBT_INTERNAL_SOURCE.pk_hash_sk,
# MAGIC             date_sk = DBT_INTERNAL_SOURCE.date_sk,
# MAGIC             branch_sk = DBT_INTERNAL_SOURCE.branch_sk,
# MAGIC             customer_sk = DBT_INTERNAL_SOURCE.customer_sk,
# MAGIC             supplier_sk = DBT_INTERNAL_SOURCE.supplier_sk,
# MAGIC             product_sk = DBT_INTERNAL_SOURCE.product_sk,
# MAGIC             invoice_num = DBT_INTERNAL_SOURCE.invoice_num,
# MAGIC             invoice_line_num = DBT_INTERNAL_SOURCE.invoice_line_num,
# MAGIC             invoice_type = DBT_INTERNAL_SOURCE.invoice_type,
# MAGIC             credit_ord_flg = DBT_INTERNAL_SOURCE.credit_ord_flg,
# MAGIC             org_cl_ord = DBT_INTERNAL_SOURCE.org_cl_ord,
# MAGIC             type_of_data = DBT_INTERNAL_SOURCE.type_of_data,
# MAGIC             fees_cd = DBT_INTERNAL_SOURCE.fees_cd,
# MAGIC             fees_type = DBT_INTERNAL_SOURCE.fees_type,
# MAGIC             fees_desc = DBT_INTERNAL_SOURCE.fees_desc,
# MAGIC             fees_long_desc = DBT_INTERNAL_SOURCE.fees_long_desc,
# MAGIC             dist_fee_incl = DBT_INTERNAL_SOURCE.dist_fee_incl,
# MAGIC             allowance_type = DBT_INTERNAL_SOURCE.allowance_type,
# MAGIC             add_sub_flg = DBT_INTERNAL_SOURCE.add_sub_flg,
# MAGIC             catch_wght_cd = DBT_INTERNAL_SOURCE.catch_wght_cd,
# MAGIC             fees_amount = DBT_INTERNAL_SOURCE.fees_amount,
# MAGIC             rfee_cd = DBT_INTERNAL_SOURCE.rfee_cd,
# MAGIC             rfee_desc = DBT_INTERNAL_SOURCE.rfee_desc,
# MAGIC             rfee_per_unit = DBT_INTERNAL_SOURCE.rfee_per_unit,
# MAGIC             itm_price_bef_dfee = DBT_INTERNAL_SOURCE.itm_price_bef_dfee,
# MAGIC             dfee_ext_gst_tax = DBT_INTERNAL_SOURCE.dfee_ext_gst_tax,
# MAGIC             inter_branch_cd = DBT_INTERNAL_SOURCE.inter_branch_cd,
# MAGIC             internal_sales_ind = DBT_INTERNAL_SOURCE.internal_sales_ind,
# MAGIC             item_type_cd = DBT_INTERNAL_SOURCE.item_type_cd,
# MAGIC             ban_grp_cd = DBT_INTERNAL_SOURCE.ban_grp_cd,
# MAGIC             account_num = DBT_INTERNAL_SOURCE.account_num,
# MAGIC             claim_ind = DBT_INTERNAL_SOURCE.claim_ind,
# MAGIC             year_month = DBT_INTERNAL_SOURCE.year_month,
# MAGIC             extract_day_num = DBT_INTERNAL_SOURCE.extract_day_num,
# MAGIC             created_batch_no = DBT_INTERNAL_SOURCE.created_batch_no,
# MAGIC             updated_batch_no = DBT_INTERNAL_SOURCE.updated_batch_no,
# MAGIC             created_dt = DBT_INTERNAL_SOURCE.created_dt,
# MAGIC             updated_dt = DBT_INTERNAL_SOURCE.updated_dt,
# MAGIC             created_by = DBT_INTERNAL_SOURCE.created_by,
# MAGIC             updated_by = DBT_INTERNAL_SOURCE.updated_by,
# MAGIC             source_system_cd = DBT_INTERNAL_SOURCE.source_system_cd,
# MAGIC             hdr_fee_ind = DBT_INTERNAL_SOURCE.hdr_fee_ind,
# MAGIC             branch_num = DBT_INTERNAL_SOURCE.branch_num,
# MAGIC             customer_cd = DBT_INTERNAL_SOURCE.customer_cd,
# MAGIC             fisc_year = DBT_INTERNAL_SOURCE.fisc_year,
# MAGIC             p_year = DBT_INTERNAL_SOURCE.p_year,
# MAGIC             p_month = DBT_INTERNAL_SOURCE.p_month
# MAGIC       when not matched then insert (pk_hash_sk, date_sk, branch_sk, customer_sk, supplier_sk, product_sk, invoice_num, invoice_line_num, invoice_type, credit_ord_flg, org_cl_ord, type_of_data, fees_cd, fees_type, fees_desc, fees_long_desc, dist_fee_incl, allowance_type, add_sub_flg, catch_wght_cd, fees_amount, rfee_cd, rfee_desc, rfee_per_unit, itm_price_bef_dfee, dfee_ext_gst_tax, inter_branch_cd, internal_sales_ind, item_type_cd, ban_grp_cd, account_num, claim_ind, year_month, extract_day_num, created_batch_no, updated_batch_no, created_dt, updated_dt, created_by, updated_by, source_system_cd, hdr_fee_ind, branch_num, customer_cd, fisc_year, p_year, p_month)
# MAGIC       values (DBT_INTERNAL_SOURCE.pk_hash_sk, DBT_INTERNAL_SOURCE.date_sk, DBT_INTERNAL_SOURCE.branch_sk, DBT_INTERNAL_SOURCE.customer_sk, DBT_INTERNAL_SOURCE.supplier_sk, DBT_INTERNAL_SOURCE.product_sk, DBT_INTERNAL_SOURCE.invoice_num, DBT_INTERNAL_SOURCE.invoice_line_num, DBT_INTERNAL_SOURCE.invoice_type, DBT_INTERNAL_SOURCE.credit_ord_flg, DBT_INTERNAL_SOURCE.org_cl_ord, DBT_INTERNAL_SOURCE.type_of_data, DBT_INTERNAL_SOURCE.fees_cd, DBT_INTERNAL_SOURCE.fees_type, DBT_INTERNAL_SOURCE.fees_desc, DBT_INTERNAL_SOURCE.fees_long_desc, DBT_INTERNAL_SOURCE.dist_fee_incl, DBT_INTERNAL_SOURCE.allowance_type, DBT_INTERNAL_SOURCE.add_sub_flg, DBT_INTERNAL_SOURCE.catch_wght_cd, DBT_INTERNAL_SOURCE.fees_amount, DBT_INTERNAL_SOURCE.rfee_cd, DBT_INTERNAL_SOURCE.rfee_desc, DBT_INTERNAL_SOURCE.rfee_per_unit, DBT_INTERNAL_SOURCE.itm_price_bef_dfee, DBT_INTERNAL_SOURCE.dfee_ext_gst_tax, DBT_INTERNAL_SOURCE.inter_branch_cd, DBT_INTERNAL_SOURCE.internal_sales_ind, DBT_INTERNAL_SOURCE.item_type_cd, DBT_INTERNAL_SOURCE.ban_grp_cd, DBT_INTERNAL_SOURCE.account_num, DBT_INTERNAL_SOURCE.claim_ind, DBT_INTERNAL_SOURCE.year_month, DBT_INTERNAL_SOURCE.extract_day_num, DBT_INTERNAL_SOURCE.created_batch_no, DBT_INTERNAL_SOURCE.updated_batch_no, DBT_INTERNAL_SOURCE.created_dt, DBT_INTERNAL_SOURCE.updated_dt, DBT_INTERNAL_SOURCE.created_by, DBT_INTERNAL_SOURCE.updated_by, DBT_INTERNAL_SOURCE.source_system_cd, DBT_INTERNAL_SOURCE.hdr_fee_ind, DBT_INTERNAL_SOURCE.branch_num, DBT_INTERNAL_SOURCE.customer_cd, DBT_INTERNAL_SOURCE.fisc_year, DBT_INTERNAL_SOURCE.p_year, DBT_INTERNAL_SOURCE.p_month)

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }
