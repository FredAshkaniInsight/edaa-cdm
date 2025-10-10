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
CREATE TABLE IF NOT EXISTS lh_cdm_logstc.fct_receipt_compliance (
          pk_hash_sk VARCHAR(32),
          date_sk BIGINT,
          branch_sk BIGINT,
          checklist_sk BIGINT,
          employee_sk BIGINT,
          supplier_sk BIGINT,
          appointment_num VARCHAR(32),
          po_num VARCHAR(32),
          po_created_dt TIMESTAMP,
          line_seq_num INT,
          product_cd VARCHAR(40),
          upc_cd VARCHAR(40),
          sscc_cd VARCHAR(40),
          free_txt VARCHAR(100),
          created_batch_no INT,
          updated_batch_no INT,
          created_dt TIMESTAMP,
          updated_dt TIMESTAMP,
          created_by VARCHAR(100),
          updated_by VARCHAR(100),
          source_system_cd INT,
          product_sk BIGINT,
          hash_key VARCHAR(32),
          udf1 VARCHAR(40),
          udf2 VARCHAR(40),
          udf3 VARCHAR(40),
          udf4 VARCHAR(40),
          udf5 VARCHAR(40),
          udf6 VARCHAR(40),
          udf7 VARCHAR(40),
          udf8 VARCHAR(40)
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
    create or replace temporary view fct_receipt_compliance__dbt_tmp as
SELECT
    DATE_SK          AS date_sk,
    BRANCH_SK        AS branch_sk,
    CHECKLIST_SK     AS checklist_sk,
    EMPLOYEE_SK      AS employee_sk,
    SUPPLIER_SK      AS supplier_sk,
    APPOINTMENT_NUM  AS appointment_num,
    PO_NUM           AS po_num,
    PO_CREATED_DT    AS po_created_dt,
    LINE_SEQ_NUM     AS line_seq_num,
    PRODUCT_CD       AS product_cd,
    UPC_CD           AS upc_cd,
    SSCC_CD          AS sscc_cd,
    FREE_TXT         AS free_txt,
    CREATED_BATCH_NO AS created_batch_no,
    UPDATED_BATCH_NO AS updated_batch_no,
    CREATED_DT       AS created_dt,
    UPDATED_DT       AS updated_dt,
    CREATED_BY       AS created_by,
    UPDATED_BY       AS updated_by,
    SOURCE_SYSTEM_CD AS source_system_cd,
    PRODUCT_SK       AS product_sk,
    PK_HASH_SK       AS pk_hash_sk,
    HASH_KEY         AS hash_key,
    UDF1             AS udf1,
    UDF2             AS udf2,
    UDF3             AS udf3,
    UDF4             AS udf4,
    UDF5             AS udf5,
    UDF6             AS udf6,
    UDF7             AS udf7,
    UDF8             AS udf8
FROM lh_cdm_stg.HANA_FCT_RECEIPT_COMPLIANCE'''

for s in sql.split(';\n'):
    spark.sql(s)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


sql = '''
  merge into lh_cdm_logstc.fct_receipt_compliance as DBT_INTERNAL_DEST
      using fct_receipt_compliance__dbt_tmp as DBT_INTERNAL_SOURCE
      on 
                  DBT_INTERNAL_SOURCE.pk_hash_sk = DBT_INTERNAL_DEST.pk_hash_sk
      when matched then update set
            pk_hash_sk = DBT_INTERNAL_SOURCE.pk_hash_sk,
            date_sk = DBT_INTERNAL_SOURCE.date_sk,
            branch_sk = DBT_INTERNAL_SOURCE.branch_sk,
            checklist_sk = DBT_INTERNAL_SOURCE.checklist_sk,
            employee_sk = DBT_INTERNAL_SOURCE.employee_sk,
            supplier_sk = DBT_INTERNAL_SOURCE.supplier_sk,
            appointment_num = DBT_INTERNAL_SOURCE.appointment_num,
            po_num = DBT_INTERNAL_SOURCE.po_num,
            po_created_dt = DBT_INTERNAL_SOURCE.po_created_dt,
            line_seq_num = DBT_INTERNAL_SOURCE.line_seq_num,
            product_cd = DBT_INTERNAL_SOURCE.product_cd,
            upc_cd = DBT_INTERNAL_SOURCE.upc_cd,
            sscc_cd = DBT_INTERNAL_SOURCE.sscc_cd,
            free_txt = DBT_INTERNAL_SOURCE.free_txt,
            created_batch_no = DBT_INTERNAL_SOURCE.created_batch_no,
            updated_batch_no = DBT_INTERNAL_SOURCE.updated_batch_no,
            created_dt = DBT_INTERNAL_SOURCE.created_dt,
            updated_dt = DBT_INTERNAL_SOURCE.updated_dt,
            created_by = DBT_INTERNAL_SOURCE.created_by,
            updated_by = DBT_INTERNAL_SOURCE.updated_by,
            source_system_cd = DBT_INTERNAL_SOURCE.source_system_cd,
            product_sk = DBT_INTERNAL_SOURCE.product_sk,
            hash_key = DBT_INTERNAL_SOURCE.hash_key,
            udf1 = DBT_INTERNAL_SOURCE.udf1,
            udf2 = DBT_INTERNAL_SOURCE.udf2,
            udf3 = DBT_INTERNAL_SOURCE.udf3,
            udf4 = DBT_INTERNAL_SOURCE.udf4,
            udf5 = DBT_INTERNAL_SOURCE.udf5,
            udf6 = DBT_INTERNAL_SOURCE.udf6,
            udf7 = DBT_INTERNAL_SOURCE.udf7,
            udf8 = DBT_INTERNAL_SOURCE.udf8
      when not matched then insert (pk_hash_sk, date_sk, branch_sk, checklist_sk, employee_sk, supplier_sk, appointment_num, po_num, po_created_dt, line_seq_num, product_cd, upc_cd, sscc_cd, free_txt, created_batch_no, updated_batch_no, created_dt, updated_dt, created_by, updated_by, source_system_cd, product_sk, hash_key, udf1, udf2, udf3, udf4, udf5, udf6, udf7, udf8)
      values (DBT_INTERNAL_SOURCE.pk_hash_sk, DBT_INTERNAL_SOURCE.date_sk, DBT_INTERNAL_SOURCE.branch_sk, DBT_INTERNAL_SOURCE.checklist_sk, DBT_INTERNAL_SOURCE.employee_sk, DBT_INTERNAL_SOURCE.supplier_sk, DBT_INTERNAL_SOURCE.appointment_num, DBT_INTERNAL_SOURCE.po_num, DBT_INTERNAL_SOURCE.po_created_dt, DBT_INTERNAL_SOURCE.line_seq_num, DBT_INTERNAL_SOURCE.product_cd, DBT_INTERNAL_SOURCE.upc_cd, DBT_INTERNAL_SOURCE.sscc_cd, DBT_INTERNAL_SOURCE.free_txt, DBT_INTERNAL_SOURCE.created_batch_no, DBT_INTERNAL_SOURCE.updated_batch_no, DBT_INTERNAL_SOURCE.created_dt, DBT_INTERNAL_SOURCE.updated_dt, DBT_INTERNAL_SOURCE.created_by, DBT_INTERNAL_SOURCE.updated_by, DBT_INTERNAL_SOURCE.source_system_cd, DBT_INTERNAL_SOURCE.product_sk, DBT_INTERNAL_SOURCE.hash_key, DBT_INTERNAL_SOURCE.udf1, DBT_INTERNAL_SOURCE.udf2, DBT_INTERNAL_SOURCE.udf3, DBT_INTERNAL_SOURCE.udf4, DBT_INTERNAL_SOURCE.udf5, DBT_INTERNAL_SOURCE.udf6, DBT_INTERNAL_SOURCE.udf7, DBT_INTERNAL_SOURCE.udf8)'''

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
# MAGIC CREATE TABLE IF NOT EXISTS lh_cdm_logstc.fct_receipt_compliance (
# MAGIC           pk_hash_sk VARCHAR(32),
# MAGIC           date_sk BIGINT,
# MAGIC           branch_sk BIGINT,
# MAGIC           checklist_sk BIGINT,
# MAGIC           employee_sk BIGINT,
# MAGIC           supplier_sk BIGINT,
# MAGIC           appointment_num VARCHAR(32),
# MAGIC           po_num VARCHAR(32),
# MAGIC           po_created_dt TIMESTAMP,
# MAGIC           line_seq_num INT,
# MAGIC           product_cd VARCHAR(40),
# MAGIC           upc_cd VARCHAR(40),
# MAGIC           sscc_cd VARCHAR(40),
# MAGIC           free_txt VARCHAR(100),
# MAGIC           created_batch_no INT,
# MAGIC           updated_batch_no INT,
# MAGIC           created_dt TIMESTAMP,
# MAGIC           updated_dt TIMESTAMP,
# MAGIC           created_by VARCHAR(100),
# MAGIC           updated_by VARCHAR(100),
# MAGIC           source_system_cd INT,
# MAGIC           product_sk BIGINT,
# MAGIC           hash_key VARCHAR(32),
# MAGIC           udf1 VARCHAR(40),
# MAGIC           udf2 VARCHAR(40),
# MAGIC           udf3 VARCHAR(40),
# MAGIC           udf4 VARCHAR(40),
# MAGIC           udf5 VARCHAR(40),
# MAGIC           udf6 VARCHAR(40),
# MAGIC           udf7 VARCHAR(40),
# MAGIC           udf8 VARCHAR(40)
# MAGIC       )

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC     create or replace temporary view fct_receipt_compliance__dbt_tmp as
# MAGIC SELECT
# MAGIC     DATE_SK          AS date_sk,
# MAGIC     BRANCH_SK        AS branch_sk,
# MAGIC     CHECKLIST_SK     AS checklist_sk,
# MAGIC     EMPLOYEE_SK      AS employee_sk,
# MAGIC     SUPPLIER_SK      AS supplier_sk,
# MAGIC     APPOINTMENT_NUM  AS appointment_num,
# MAGIC     PO_NUM           AS po_num,
# MAGIC     PO_CREATED_DT    AS po_created_dt,
# MAGIC     LINE_SEQ_NUM     AS line_seq_num,
# MAGIC     PRODUCT_CD       AS product_cd,
# MAGIC     UPC_CD           AS upc_cd,
# MAGIC     SSCC_CD          AS sscc_cd,
# MAGIC     FREE_TXT         AS free_txt,
# MAGIC     CREATED_BATCH_NO AS created_batch_no,
# MAGIC     UPDATED_BATCH_NO AS updated_batch_no,
# MAGIC     CREATED_DT       AS created_dt,
# MAGIC     UPDATED_DT       AS updated_dt,
# MAGIC     CREATED_BY       AS created_by,
# MAGIC     UPDATED_BY       AS updated_by,
# MAGIC     SOURCE_SYSTEM_CD AS source_system_cd,
# MAGIC     PRODUCT_SK       AS product_sk,
# MAGIC     PK_HASH_SK       AS pk_hash_sk,
# MAGIC     HASH_KEY         AS hash_key,
# MAGIC     UDF1             AS udf1,
# MAGIC     UDF2             AS udf2,
# MAGIC     UDF3             AS udf3,
# MAGIC     UDF4             AS udf4,
# MAGIC     UDF5             AS udf5,
# MAGIC     UDF6             AS udf6,
# MAGIC     UDF7             AS udf7,
# MAGIC     UDF8             AS udf8
# MAGIC FROM lh_cdm_stg.HANA_FCT_RECEIPT_COMPLIANCE

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC   merge into lh_cdm_logstc.fct_receipt_compliance as DBT_INTERNAL_DEST
# MAGIC       using fct_receipt_compliance__dbt_tmp as DBT_INTERNAL_SOURCE
# MAGIC       on 
# MAGIC                   DBT_INTERNAL_SOURCE.pk_hash_sk = DBT_INTERNAL_DEST.pk_hash_sk
# MAGIC       when matched then update set
# MAGIC             pk_hash_sk = DBT_INTERNAL_SOURCE.pk_hash_sk,
# MAGIC             date_sk = DBT_INTERNAL_SOURCE.date_sk,
# MAGIC             branch_sk = DBT_INTERNAL_SOURCE.branch_sk,
# MAGIC             checklist_sk = DBT_INTERNAL_SOURCE.checklist_sk,
# MAGIC             employee_sk = DBT_INTERNAL_SOURCE.employee_sk,
# MAGIC             supplier_sk = DBT_INTERNAL_SOURCE.supplier_sk,
# MAGIC             appointment_num = DBT_INTERNAL_SOURCE.appointment_num,
# MAGIC             po_num = DBT_INTERNAL_SOURCE.po_num,
# MAGIC             po_created_dt = DBT_INTERNAL_SOURCE.po_created_dt,
# MAGIC             line_seq_num = DBT_INTERNAL_SOURCE.line_seq_num,
# MAGIC             product_cd = DBT_INTERNAL_SOURCE.product_cd,
# MAGIC             upc_cd = DBT_INTERNAL_SOURCE.upc_cd,
# MAGIC             sscc_cd = DBT_INTERNAL_SOURCE.sscc_cd,
# MAGIC             free_txt = DBT_INTERNAL_SOURCE.free_txt,
# MAGIC             created_batch_no = DBT_INTERNAL_SOURCE.created_batch_no,
# MAGIC             updated_batch_no = DBT_INTERNAL_SOURCE.updated_batch_no,
# MAGIC             created_dt = DBT_INTERNAL_SOURCE.created_dt,
# MAGIC             updated_dt = DBT_INTERNAL_SOURCE.updated_dt,
# MAGIC             created_by = DBT_INTERNAL_SOURCE.created_by,
# MAGIC             updated_by = DBT_INTERNAL_SOURCE.updated_by,
# MAGIC             source_system_cd = DBT_INTERNAL_SOURCE.source_system_cd,
# MAGIC             product_sk = DBT_INTERNAL_SOURCE.product_sk,
# MAGIC             hash_key = DBT_INTERNAL_SOURCE.hash_key,
# MAGIC             udf1 = DBT_INTERNAL_SOURCE.udf1,
# MAGIC             udf2 = DBT_INTERNAL_SOURCE.udf2,
# MAGIC             udf3 = DBT_INTERNAL_SOURCE.udf3,
# MAGIC             udf4 = DBT_INTERNAL_SOURCE.udf4,
# MAGIC             udf5 = DBT_INTERNAL_SOURCE.udf5,
# MAGIC             udf6 = DBT_INTERNAL_SOURCE.udf6,
# MAGIC             udf7 = DBT_INTERNAL_SOURCE.udf7,
# MAGIC             udf8 = DBT_INTERNAL_SOURCE.udf8
# MAGIC       when not matched then insert (pk_hash_sk, date_sk, branch_sk, checklist_sk, employee_sk, supplier_sk, appointment_num, po_num, po_created_dt, line_seq_num, product_cd, upc_cd, sscc_cd, free_txt, created_batch_no, updated_batch_no, created_dt, updated_dt, created_by, updated_by, source_system_cd, product_sk, hash_key, udf1, udf2, udf3, udf4, udf5, udf6, udf7, udf8)
# MAGIC       values (DBT_INTERNAL_SOURCE.pk_hash_sk, DBT_INTERNAL_SOURCE.date_sk, DBT_INTERNAL_SOURCE.branch_sk, DBT_INTERNAL_SOURCE.checklist_sk, DBT_INTERNAL_SOURCE.employee_sk, DBT_INTERNAL_SOURCE.supplier_sk, DBT_INTERNAL_SOURCE.appointment_num, DBT_INTERNAL_SOURCE.po_num, DBT_INTERNAL_SOURCE.po_created_dt, DBT_INTERNAL_SOURCE.line_seq_num, DBT_INTERNAL_SOURCE.product_cd, DBT_INTERNAL_SOURCE.upc_cd, DBT_INTERNAL_SOURCE.sscc_cd, DBT_INTERNAL_SOURCE.free_txt, DBT_INTERNAL_SOURCE.created_batch_no, DBT_INTERNAL_SOURCE.updated_batch_no, DBT_INTERNAL_SOURCE.created_dt, DBT_INTERNAL_SOURCE.updated_dt, DBT_INTERNAL_SOURCE.created_by, DBT_INTERNAL_SOURCE.updated_by, DBT_INTERNAL_SOURCE.source_system_cd, DBT_INTERNAL_SOURCE.product_sk, DBT_INTERNAL_SOURCE.hash_key, DBT_INTERNAL_SOURCE.udf1, DBT_INTERNAL_SOURCE.udf2, DBT_INTERNAL_SOURCE.udf3, DBT_INTERNAL_SOURCE.udf4, DBT_INTERNAL_SOURCE.udf5, DBT_INTERNAL_SOURCE.udf6, DBT_INTERNAL_SOURCE.udf7, DBT_INTERNAL_SOURCE.udf8)

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }
