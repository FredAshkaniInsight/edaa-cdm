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
CREATE TABLE IF NOT EXISTS lh_cdm_logstc.fct_yard_appointment (
          pk_hash_key VARCHAR(40),
          date_sk BIGINT,
          branch_sk BIGINT,
          sub_vendor_sk BIGINT,
          supplier_sk BIGINT,
          time_sk BIGINT,
          po_num VARCHAR(20),
          po_created_dt TIMESTAMP,
          freight_entry_dtm TIMESTAMP,
          freight_exit_dtm TIMESTAMP,
          freight_duration_tim INT,
          appointment_id INT,
          original_appointment_dt INT,
          new_appointment_dtm TIMESTAMP,
          freight_nm VARCHAR(50),
          freight_rego_num VARCHAR(80),
          receipt_dtm TIMESTAMP,
          verify_dtm TIMESTAMP,
          arrival_dtm TIMESTAMP,
          departure_dtm TIMESTAMP,
          estimated_duration INT,
          estimated_pallets INT,
          reason_cd VARCHAR(20),
          reason_dsc VARCHAR(80),
          source_change_dtm TIMESTAMP,
          source_extract_dt TIMESTAMP,
          rec_hash_key VARCHAR(40),
          date_key INT,
          created_dt TIMESTAMP,
          created_by VARCHAR(80),
          created_batch_no INT,
          updated_dt TIMESTAMP,
          updated_by VARCHAR(80),
          updated_batch_no INT,
          source_system_cd INT,
          branch_num VARCHAR(20),
          supplier_cd VARCHAR(30),
          sub_vendor_cd VARCHAR(20),
          original_appointment_dtm TIMESTAMP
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
    create or replace temporary view fct_yard_appointment__dbt_tmp as
SELECT
    DATE_SK                  AS date_sk,
    BRANCH_SK                AS branch_sk,
    SUPPLIER_SK              AS supplier_sk,
    SUB_VENDOR_SK            AS sub_vendor_sk,
    TIME_SK                  AS time_sk,
    PO_NUM                   AS po_num,
    PO_CREATED_DT            AS po_created_dt,
    FREIGHT_ENTRY_DTM        AS freight_entry_dtm,
    FREIGHT_EXIT_DTM         AS freight_exit_dtm,
    FREIGHT_DURATION_TIM     AS freight_duration_tim,
    APPOINTMENT_ID           AS appointment_id,
    ORIGINAL_APPOINTMENT_DT  AS original_appointment_dt,
    NEW_APPOINTMENT_DTM      AS new_appointment_dtm,
    FREIGHT_NM               AS freight_nm,
    FREIGHT_REGO_NUM         AS freight_rego_num,
    RECEIPT_DTM              AS receipt_dtm,
    VERIFY_DTM               AS verify_dtm,
    ARRIVAL_DTM              AS arrival_dtm,
    DEPARTURE_DTM            AS departure_dtm,
    ESTIMATED_DURATION       AS estimated_duration,
    ESTIMATED_PALLETS        AS estimated_pallets,
    REASON_CD                AS reason_cd,
    REASON_DSC               AS reason_dsc,
    SOURCE_CHANGE_DTM        AS source_change_dtm,
    SOURCE_EXTRACT_DT        AS source_extract_dt,
    PK_HASH_KEY              AS pk_hash_key,
    REC_HASH_KEY             AS rec_hash_key,
    DATE_KEY                 AS date_key,
    CREATED_DT               AS created_dt,
    CREATED_BY               AS created_by,
    CREATED_BATCH_NO         AS created_batch_no,
    UPDATED_DT               AS updated_dt,
    UPDATED_BY               AS updated_by,
    UPDATED_BATCH_NO         AS updated_batch_no,
    SOURCE_SYSTEM_CD         AS source_system_cd,
    BRANCH_NUM               AS branch_num,
    SUPPLIER_CD              AS supplier_cd,
    SUB_VENDOR_CD            AS sub_vendor_cd,
    ORIGINAL_APPOINTMENT_DTM AS original_appointment_dtm
FROM lh_cdm_stg.HANA_FCT_YARD_APPOINTMENT'''

for s in sql.split(';\n'):
    spark.sql(s)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


sql = '''
  merge into lh_cdm_logstc.fct_yard_appointment as DBT_INTERNAL_DEST
      using fct_yard_appointment__dbt_tmp as DBT_INTERNAL_SOURCE
      on 
                  DBT_INTERNAL_SOURCE.pk_hash_key = DBT_INTERNAL_DEST.pk_hash_key
      when matched then update set
            pk_hash_key = DBT_INTERNAL_SOURCE.pk_hash_key,
            date_sk = DBT_INTERNAL_SOURCE.date_sk,
            branch_sk = DBT_INTERNAL_SOURCE.branch_sk,
            sub_vendor_sk = DBT_INTERNAL_SOURCE.sub_vendor_sk,
            supplier_sk = DBT_INTERNAL_SOURCE.supplier_sk,
            time_sk = DBT_INTERNAL_SOURCE.time_sk,
            po_num = DBT_INTERNAL_SOURCE.po_num,
            po_created_dt = DBT_INTERNAL_SOURCE.po_created_dt,
            freight_entry_dtm = DBT_INTERNAL_SOURCE.freight_entry_dtm,
            freight_exit_dtm = DBT_INTERNAL_SOURCE.freight_exit_dtm,
            freight_duration_tim = DBT_INTERNAL_SOURCE.freight_duration_tim,
            appointment_id = DBT_INTERNAL_SOURCE.appointment_id,
            original_appointment_dt = DBT_INTERNAL_SOURCE.original_appointment_dt,
            new_appointment_dtm = DBT_INTERNAL_SOURCE.new_appointment_dtm,
            freight_nm = DBT_INTERNAL_SOURCE.freight_nm,
            freight_rego_num = DBT_INTERNAL_SOURCE.freight_rego_num,
            receipt_dtm = DBT_INTERNAL_SOURCE.receipt_dtm,
            verify_dtm = DBT_INTERNAL_SOURCE.verify_dtm,
            arrival_dtm = DBT_INTERNAL_SOURCE.arrival_dtm,
            departure_dtm = DBT_INTERNAL_SOURCE.departure_dtm,
            estimated_duration = DBT_INTERNAL_SOURCE.estimated_duration,
            estimated_pallets = DBT_INTERNAL_SOURCE.estimated_pallets,
            reason_cd = DBT_INTERNAL_SOURCE.reason_cd,
            reason_dsc = DBT_INTERNAL_SOURCE.reason_dsc,
            source_change_dtm = DBT_INTERNAL_SOURCE.source_change_dtm,
            source_extract_dt = DBT_INTERNAL_SOURCE.source_extract_dt,
            rec_hash_key = DBT_INTERNAL_SOURCE.rec_hash_key,
            date_key = DBT_INTERNAL_SOURCE.date_key,
            created_dt = DBT_INTERNAL_SOURCE.created_dt,
            created_by = DBT_INTERNAL_SOURCE.created_by,
            created_batch_no = DBT_INTERNAL_SOURCE.created_batch_no,
            updated_dt = DBT_INTERNAL_SOURCE.updated_dt,
            updated_by = DBT_INTERNAL_SOURCE.updated_by,
            updated_batch_no = DBT_INTERNAL_SOURCE.updated_batch_no,
            source_system_cd = DBT_INTERNAL_SOURCE.source_system_cd,
            branch_num = DBT_INTERNAL_SOURCE.branch_num,
            supplier_cd = DBT_INTERNAL_SOURCE.supplier_cd,
            sub_vendor_cd = DBT_INTERNAL_SOURCE.sub_vendor_cd,
            original_appointment_dtm = DBT_INTERNAL_SOURCE.original_appointment_dtm
      when not matched then insert (pk_hash_key, date_sk, branch_sk, sub_vendor_sk, supplier_sk, time_sk, po_num, po_created_dt, freight_entry_dtm, freight_exit_dtm, freight_duration_tim, appointment_id, original_appointment_dt, new_appointment_dtm, freight_nm, freight_rego_num, receipt_dtm, verify_dtm, arrival_dtm, departure_dtm, estimated_duration, estimated_pallets, reason_cd, reason_dsc, source_change_dtm, source_extract_dt, rec_hash_key, date_key, created_dt, created_by, created_batch_no, updated_dt, updated_by, updated_batch_no, source_system_cd, branch_num, supplier_cd, sub_vendor_cd, original_appointment_dtm)
      values (DBT_INTERNAL_SOURCE.pk_hash_key, DBT_INTERNAL_SOURCE.date_sk, DBT_INTERNAL_SOURCE.branch_sk, DBT_INTERNAL_SOURCE.sub_vendor_sk, DBT_INTERNAL_SOURCE.supplier_sk, DBT_INTERNAL_SOURCE.time_sk, DBT_INTERNAL_SOURCE.po_num, DBT_INTERNAL_SOURCE.po_created_dt, DBT_INTERNAL_SOURCE.freight_entry_dtm, DBT_INTERNAL_SOURCE.freight_exit_dtm, DBT_INTERNAL_SOURCE.freight_duration_tim, DBT_INTERNAL_SOURCE.appointment_id, DBT_INTERNAL_SOURCE.original_appointment_dt, DBT_INTERNAL_SOURCE.new_appointment_dtm, DBT_INTERNAL_SOURCE.freight_nm, DBT_INTERNAL_SOURCE.freight_rego_num, DBT_INTERNAL_SOURCE.receipt_dtm, DBT_INTERNAL_SOURCE.verify_dtm, DBT_INTERNAL_SOURCE.arrival_dtm, DBT_INTERNAL_SOURCE.departure_dtm, DBT_INTERNAL_SOURCE.estimated_duration, DBT_INTERNAL_SOURCE.estimated_pallets, DBT_INTERNAL_SOURCE.reason_cd, DBT_INTERNAL_SOURCE.reason_dsc, DBT_INTERNAL_SOURCE.source_change_dtm, DBT_INTERNAL_SOURCE.source_extract_dt, DBT_INTERNAL_SOURCE.rec_hash_key, DBT_INTERNAL_SOURCE.date_key, DBT_INTERNAL_SOURCE.created_dt, DBT_INTERNAL_SOURCE.created_by, DBT_INTERNAL_SOURCE.created_batch_no, DBT_INTERNAL_SOURCE.updated_dt, DBT_INTERNAL_SOURCE.updated_by, DBT_INTERNAL_SOURCE.updated_batch_no, DBT_INTERNAL_SOURCE.source_system_cd, DBT_INTERNAL_SOURCE.branch_num, DBT_INTERNAL_SOURCE.supplier_cd, DBT_INTERNAL_SOURCE.sub_vendor_cd, DBT_INTERNAL_SOURCE.original_appointment_dtm)'''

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
# MAGIC CREATE TABLE IF NOT EXISTS lh_cdm_logstc.fct_yard_appointment (
# MAGIC           pk_hash_key VARCHAR(40),
# MAGIC           date_sk BIGINT,
# MAGIC           branch_sk BIGINT,
# MAGIC           sub_vendor_sk BIGINT,
# MAGIC           supplier_sk BIGINT,
# MAGIC           time_sk BIGINT,
# MAGIC           po_num VARCHAR(20),
# MAGIC           po_created_dt TIMESTAMP,
# MAGIC           freight_entry_dtm TIMESTAMP,
# MAGIC           freight_exit_dtm TIMESTAMP,
# MAGIC           freight_duration_tim INT,
# MAGIC           appointment_id INT,
# MAGIC           original_appointment_dt INT,
# MAGIC           new_appointment_dtm TIMESTAMP,
# MAGIC           freight_nm VARCHAR(50),
# MAGIC           freight_rego_num VARCHAR(80),
# MAGIC           receipt_dtm TIMESTAMP,
# MAGIC           verify_dtm TIMESTAMP,
# MAGIC           arrival_dtm TIMESTAMP,
# MAGIC           departure_dtm TIMESTAMP,
# MAGIC           estimated_duration INT,
# MAGIC           estimated_pallets INT,
# MAGIC           reason_cd VARCHAR(20),
# MAGIC           reason_dsc VARCHAR(80),
# MAGIC           source_change_dtm TIMESTAMP,
# MAGIC           source_extract_dt TIMESTAMP,
# MAGIC           rec_hash_key VARCHAR(40),
# MAGIC           date_key INT,
# MAGIC           created_dt TIMESTAMP,
# MAGIC           created_by VARCHAR(80),
# MAGIC           created_batch_no INT,
# MAGIC           updated_dt TIMESTAMP,
# MAGIC           updated_by VARCHAR(80),
# MAGIC           updated_batch_no INT,
# MAGIC           source_system_cd INT,
# MAGIC           branch_num VARCHAR(20),
# MAGIC           supplier_cd VARCHAR(30),
# MAGIC           sub_vendor_cd VARCHAR(20),
# MAGIC           original_appointment_dtm TIMESTAMP
# MAGIC       )

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC     create or replace temporary view fct_yard_appointment__dbt_tmp as
# MAGIC SELECT
# MAGIC     DATE_SK                  AS date_sk,
# MAGIC     BRANCH_SK                AS branch_sk,
# MAGIC     SUPPLIER_SK              AS supplier_sk,
# MAGIC     SUB_VENDOR_SK            AS sub_vendor_sk,
# MAGIC     TIME_SK                  AS time_sk,
# MAGIC     PO_NUM                   AS po_num,
# MAGIC     PO_CREATED_DT            AS po_created_dt,
# MAGIC     FREIGHT_ENTRY_DTM        AS freight_entry_dtm,
# MAGIC     FREIGHT_EXIT_DTM         AS freight_exit_dtm,
# MAGIC     FREIGHT_DURATION_TIM     AS freight_duration_tim,
# MAGIC     APPOINTMENT_ID           AS appointment_id,
# MAGIC     ORIGINAL_APPOINTMENT_DT  AS original_appointment_dt,
# MAGIC     NEW_APPOINTMENT_DTM      AS new_appointment_dtm,
# MAGIC     FREIGHT_NM               AS freight_nm,
# MAGIC     FREIGHT_REGO_NUM         AS freight_rego_num,
# MAGIC     RECEIPT_DTM              AS receipt_dtm,
# MAGIC     VERIFY_DTM               AS verify_dtm,
# MAGIC     ARRIVAL_DTM              AS arrival_dtm,
# MAGIC     DEPARTURE_DTM            AS departure_dtm,
# MAGIC     ESTIMATED_DURATION       AS estimated_duration,
# MAGIC     ESTIMATED_PALLETS        AS estimated_pallets,
# MAGIC     REASON_CD                AS reason_cd,
# MAGIC     REASON_DSC               AS reason_dsc,
# MAGIC     SOURCE_CHANGE_DTM        AS source_change_dtm,
# MAGIC     SOURCE_EXTRACT_DT        AS source_extract_dt,
# MAGIC     PK_HASH_KEY              AS pk_hash_key,
# MAGIC     REC_HASH_KEY             AS rec_hash_key,
# MAGIC     DATE_KEY                 AS date_key,
# MAGIC     CREATED_DT               AS created_dt,
# MAGIC     CREATED_BY               AS created_by,
# MAGIC     CREATED_BATCH_NO         AS created_batch_no,
# MAGIC     UPDATED_DT               AS updated_dt,
# MAGIC     UPDATED_BY               AS updated_by,
# MAGIC     UPDATED_BATCH_NO         AS updated_batch_no,
# MAGIC     SOURCE_SYSTEM_CD         AS source_system_cd,
# MAGIC     BRANCH_NUM               AS branch_num,
# MAGIC     SUPPLIER_CD              AS supplier_cd,
# MAGIC     SUB_VENDOR_CD            AS sub_vendor_cd,
# MAGIC     ORIGINAL_APPOINTMENT_DTM AS original_appointment_dtm
# MAGIC FROM lh_cdm_stg.HANA_FCT_YARD_APPOINTMENT

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC   merge into lh_cdm_logstc.fct_yard_appointment as DBT_INTERNAL_DEST
# MAGIC       using fct_yard_appointment__dbt_tmp as DBT_INTERNAL_SOURCE
# MAGIC       on 
# MAGIC                   DBT_INTERNAL_SOURCE.pk_hash_key = DBT_INTERNAL_DEST.pk_hash_key
# MAGIC       when matched then update set
# MAGIC             pk_hash_key = DBT_INTERNAL_SOURCE.pk_hash_key,
# MAGIC             date_sk = DBT_INTERNAL_SOURCE.date_sk,
# MAGIC             branch_sk = DBT_INTERNAL_SOURCE.branch_sk,
# MAGIC             sub_vendor_sk = DBT_INTERNAL_SOURCE.sub_vendor_sk,
# MAGIC             supplier_sk = DBT_INTERNAL_SOURCE.supplier_sk,
# MAGIC             time_sk = DBT_INTERNAL_SOURCE.time_sk,
# MAGIC             po_num = DBT_INTERNAL_SOURCE.po_num,
# MAGIC             po_created_dt = DBT_INTERNAL_SOURCE.po_created_dt,
# MAGIC             freight_entry_dtm = DBT_INTERNAL_SOURCE.freight_entry_dtm,
# MAGIC             freight_exit_dtm = DBT_INTERNAL_SOURCE.freight_exit_dtm,
# MAGIC             freight_duration_tim = DBT_INTERNAL_SOURCE.freight_duration_tim,
# MAGIC             appointment_id = DBT_INTERNAL_SOURCE.appointment_id,
# MAGIC             original_appointment_dt = DBT_INTERNAL_SOURCE.original_appointment_dt,
# MAGIC             new_appointment_dtm = DBT_INTERNAL_SOURCE.new_appointment_dtm,
# MAGIC             freight_nm = DBT_INTERNAL_SOURCE.freight_nm,
# MAGIC             freight_rego_num = DBT_INTERNAL_SOURCE.freight_rego_num,
# MAGIC             receipt_dtm = DBT_INTERNAL_SOURCE.receipt_dtm,
# MAGIC             verify_dtm = DBT_INTERNAL_SOURCE.verify_dtm,
# MAGIC             arrival_dtm = DBT_INTERNAL_SOURCE.arrival_dtm,
# MAGIC             departure_dtm = DBT_INTERNAL_SOURCE.departure_dtm,
# MAGIC             estimated_duration = DBT_INTERNAL_SOURCE.estimated_duration,
# MAGIC             estimated_pallets = DBT_INTERNAL_SOURCE.estimated_pallets,
# MAGIC             reason_cd = DBT_INTERNAL_SOURCE.reason_cd,
# MAGIC             reason_dsc = DBT_INTERNAL_SOURCE.reason_dsc,
# MAGIC             source_change_dtm = DBT_INTERNAL_SOURCE.source_change_dtm,
# MAGIC             source_extract_dt = DBT_INTERNAL_SOURCE.source_extract_dt,
# MAGIC             rec_hash_key = DBT_INTERNAL_SOURCE.rec_hash_key,
# MAGIC             date_key = DBT_INTERNAL_SOURCE.date_key,
# MAGIC             created_dt = DBT_INTERNAL_SOURCE.created_dt,
# MAGIC             created_by = DBT_INTERNAL_SOURCE.created_by,
# MAGIC             created_batch_no = DBT_INTERNAL_SOURCE.created_batch_no,
# MAGIC             updated_dt = DBT_INTERNAL_SOURCE.updated_dt,
# MAGIC             updated_by = DBT_INTERNAL_SOURCE.updated_by,
# MAGIC             updated_batch_no = DBT_INTERNAL_SOURCE.updated_batch_no,
# MAGIC             source_system_cd = DBT_INTERNAL_SOURCE.source_system_cd,
# MAGIC             branch_num = DBT_INTERNAL_SOURCE.branch_num,
# MAGIC             supplier_cd = DBT_INTERNAL_SOURCE.supplier_cd,
# MAGIC             sub_vendor_cd = DBT_INTERNAL_SOURCE.sub_vendor_cd,
# MAGIC             original_appointment_dtm = DBT_INTERNAL_SOURCE.original_appointment_dtm
# MAGIC       when not matched then insert (pk_hash_key, date_sk, branch_sk, sub_vendor_sk, supplier_sk, time_sk, po_num, po_created_dt, freight_entry_dtm, freight_exit_dtm, freight_duration_tim, appointment_id, original_appointment_dt, new_appointment_dtm, freight_nm, freight_rego_num, receipt_dtm, verify_dtm, arrival_dtm, departure_dtm, estimated_duration, estimated_pallets, reason_cd, reason_dsc, source_change_dtm, source_extract_dt, rec_hash_key, date_key, created_dt, created_by, created_batch_no, updated_dt, updated_by, updated_batch_no, source_system_cd, branch_num, supplier_cd, sub_vendor_cd, original_appointment_dtm)
# MAGIC       values (DBT_INTERNAL_SOURCE.pk_hash_key, DBT_INTERNAL_SOURCE.date_sk, DBT_INTERNAL_SOURCE.branch_sk, DBT_INTERNAL_SOURCE.sub_vendor_sk, DBT_INTERNAL_SOURCE.supplier_sk, DBT_INTERNAL_SOURCE.time_sk, DBT_INTERNAL_SOURCE.po_num, DBT_INTERNAL_SOURCE.po_created_dt, DBT_INTERNAL_SOURCE.freight_entry_dtm, DBT_INTERNAL_SOURCE.freight_exit_dtm, DBT_INTERNAL_SOURCE.freight_duration_tim, DBT_INTERNAL_SOURCE.appointment_id, DBT_INTERNAL_SOURCE.original_appointment_dt, DBT_INTERNAL_SOURCE.new_appointment_dtm, DBT_INTERNAL_SOURCE.freight_nm, DBT_INTERNAL_SOURCE.freight_rego_num, DBT_INTERNAL_SOURCE.receipt_dtm, DBT_INTERNAL_SOURCE.verify_dtm, DBT_INTERNAL_SOURCE.arrival_dtm, DBT_INTERNAL_SOURCE.departure_dtm, DBT_INTERNAL_SOURCE.estimated_duration, DBT_INTERNAL_SOURCE.estimated_pallets, DBT_INTERNAL_SOURCE.reason_cd, DBT_INTERNAL_SOURCE.reason_dsc, DBT_INTERNAL_SOURCE.source_change_dtm, DBT_INTERNAL_SOURCE.source_extract_dt, DBT_INTERNAL_SOURCE.rec_hash_key, DBT_INTERNAL_SOURCE.date_key, DBT_INTERNAL_SOURCE.created_dt, DBT_INTERNAL_SOURCE.created_by, DBT_INTERNAL_SOURCE.created_batch_no, DBT_INTERNAL_SOURCE.updated_dt, DBT_INTERNAL_SOURCE.updated_by, DBT_INTERNAL_SOURCE.updated_batch_no, DBT_INTERNAL_SOURCE.source_system_cd, DBT_INTERNAL_SOURCE.branch_num, DBT_INTERNAL_SOURCE.supplier_cd, DBT_INTERNAL_SOURCE.sub_vendor_cd, DBT_INTERNAL_SOURCE.original_appointment_dtm)

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }
