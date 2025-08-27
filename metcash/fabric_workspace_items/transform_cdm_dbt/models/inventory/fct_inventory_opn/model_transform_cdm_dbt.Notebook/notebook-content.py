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
        CREATE TABLE IF NOT EXISTS fct_inventory_opn (
  DATE_SK BIGINT,
  BRANCH_SK BIGINT,
  PRODUCT_SK BIGINT,
  EMPLOYEE_SK BIGINT,
  SUPPLIER_SK BIGINT,
  BRANCH_NUMBER STRING,
  FILE_CREATED_DATE TIMESTAMP,
  DISTRIBUTION_CENTER_CD DECIMAL(3,0),
  WAREHOUSE_CD DECIMAL(3,0),
  ACCOUNTING_DEPARTMENT STRING,
  PRODUCT_CD STRING,
  PRODUCT_DESCRIPTION STRING,
  SUPPLIER_CD STRING,
  STOCK_CONTROLLER_CD STRING,
  CODE_DATED_FLAG STRING,
  RETAILER_CASE_WEIGHT DOUBLE,
  OUTER_WEIGHT DOUBLE,
  INNER_WEIGHT DOUBLE,
  UNIT_WEIGHT DOUBLE,
  UNITS_PER_RETAILER_CASE DOUBLE,
  UNITS_PER_OUTER DOUBLE,
  UNITS_PER_INNER DOUBLE,
  UNITS_PER_PALLET DOUBLE,
  STORAGE_HI DOUBLE,
  STORAGE_TI DOUBLE,
  SUPPLIER_HI DOUBLE,
  SUPPLIER_TI DOUBLE,
  STD_COST_PER_RETAIL_CASE DOUBLE,
  KNAPP_SUGGESTED_UNITS_TOTE DOUBLE,
  KNAPP_SUGGESTED_INNERS_TOTE DOUBLE,
  KNAPP_SUGGESTED_OUTERS_TOTE DOUBLE,
  CYCLE_COUNT_CLASSIFICATION STRING,
  CATCH_WEIGHT_FLAG STRING,
  RANDOM_WEIGHT_FLAG STRING,
  PRODUCT_STATUS STRING,
  PENDING_DELETE_FLAG STRING,
  TEMPORARY_PRODUCT_CD STRING,
  TEMPORARY_PRODUCT_FLAG STRING,
  FINAL_PRODUCT_CD STRING,
  SLOT_LOCATION_ID STRING,
  SLOT_UOM STRING,
  LOCATION_USAGE_CD STRING,
  LICENSE_PLATE_NUMBER STRING,
  INVENTORY_POSITION_CATG_CD STRING,
  INVENTORY_STATUS_CD STRING,
  PALLET_PLACEMENT_DTIM TIMESTAMP,
  PALLET_CATCH_WEIGHT DOUBLE,
  PO_NUMBER STRING,
  RECEIPT_NUMBER DECIMAL(10,0),
  RECEIVED_DTIM TIMESTAMP,
  RECEIVED_DT TIMESTAMP,
  CODE_DATE TIMESTAMP,
  PRODUCT_AGE_DAYS DECIMAL(3,0),
  TOT_STOCK_HAND_RETAILER_CASE DOUBLE,
  TOT_STOCK_HAND_OUTERS DOUBLE,
  TOT_STOCK_HAND_INNERS DOUBLE,
  TOT_STOCK_HAND_UNITS DOUBLE,
  TOTAL_STOCK_VALUE DOUBLE,
  QTY_STOCK_ON_HAND_OUTERS DOUBLE,
  QTY_STOCK_ON_HAND_INNERS DOUBLE,
  QTY_STOCK_ON_HAND_UNITS DOUBLE,
  DESPATCH_LIMIT_DAYS DECIMAL(3,0),
  LAST_DATE_TO_DESPATCH TIMESTAMP,
  DAYS_LEFT_TO_DESPATCH DECIMAL(10,0),
  BUS_PILLAR_CD STRING,
  BRANCH_ACTIVE_FLAG STRING,
  PK_HASH_SK STRING,
  CREATED_BATCH_NO DECIMAL(10,0),
  CREATED_DT TIMESTAMP,
  CREATED_BY STRING,
  SOURCE_SYSTEM_CD INT,
  UPDATED_DT TIMESTAMP,
  SHIPPER_CASE_COST_AMT DOUBLE,
  P_YEAR INT,
  P_MONTH INT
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
        create or replace table lh_cdm_cmn.fct_inventory_opn
      as
SELECT 
    DATE_SK                       AS date_sk,
    BRANCH_SK                     AS branch_sk,
    PRODUCT_SK                    AS product_sk,
    EMPLOYEE_SK                   AS employee_sk,
    SUPPLIER_SK                   AS supplier_sk,
    BRANCH_NUMBER                 AS branch_number,
    FILE_CREATED_DATE             AS file_created_date,
    DISTRIBUTION_CENTER_CD        AS distribution_center_cd,
    WAREHOUSE_CD                  AS warehouse_cd,
    ACCOUNTING_DEPARTMENT         AS accounting_department,
    PRODUCT_CD                    AS product_cd,
    PRODUCT_DESCRIPTION           AS product_description,
    SUPPLIER_CD                   AS supplier_cd,
    STOCK_CONTROLLER_CD           AS stock_controller_cd,
    CODE_DATED_FLAG               AS code_dated_flag,
    RETAILER_CASE_WEIGHT          AS retailer_case_weight,
    OUTER_WEIGHT                  AS outer_weight,
    INNER_WEIGHT                  AS inner_weight,
    UNIT_WEIGHT                   AS unit_weight,
    UNITS_PER_RETAILER_CASE       AS units_per_retailer_case,
    UNITS_PER_OUTER               AS units_per_outer,
    UNITS_PER_INNER               AS units_per_inner,
    UNITS_PER_PALLET              AS units_per_pallet,
    STORAGE_HI                    AS storage_hi,
    STORAGE_TI                    AS storage_ti,
    SUPPLIER_HI                   AS supplier_hi,
    SUPPLIER_TI                   AS supplier_ti,
    STD_COST_PER_RETAIL_CASE      AS std_cost_per_retail_case,
    KNAPP_SUGGESTED_UNITS_TOTE    AS knapp_suggested_units_tote,
    KNAPP_SUGGESTED_INNERS_TOTE   AS knapp_suggested_inners_tote,
    KNAPP_SUGGESTED_OUTERS_TOTE   AS knapp_suggested_outers_tote,
    CYCLE_COUNT_CLASSIFICATION    AS cycle_count_classification,
    CATCH_WEIGHT_FLAG             AS catch_weight_flag,
    RANDOM_WEIGHT_FLAG            AS random_weight_flag,
    PRODUCT_STATUS                AS product_status,
    PENDING_DELETE_FLAG           AS pending_delete_flag,
    TEMPORARY_PRODUCT_CD          AS temporary_product_cd,
    TEMPORARY_PRODUCT_FLAG        AS temporary_product_flag,
    FINAL_PRODUCT_CD              AS final_product_cd,
    SLOT_LOCATION_ID              AS slot_location_id,
    SLOT_UOM                      AS slot_uom,
    LOCATION_USAGE_CD             AS location_usage_cd,
    LICENSE_PLATE_NUMBER          AS license_plate_number,
    INVENTORY_POSITION_CATG_CD    AS inventory_position_catg_cd,
    INVENTORY_STATUS_CD           AS inventory_status_cd,
    PALLET_PLACEMENT_DTIM         AS pallet_placement_dtim,
    PALLET_CATCH_WEIGHT           AS pallet_catch_weight,
    PO_NUMBER                     AS po_number,
    RECEIPT_NUMBER                AS receipt_number,
    RECEIVED_DTIM                 AS received_dtim,
    RECEIVED_DT                   AS received_dt,
    CODE_DATE                     AS code_date,
    PRODUCT_AGE_DAYS              AS product_age_days,
    TOT_STOCK_HAND_RETAILER_CASE  AS tot_stock_hand_retailer_case,
    TOT_STOCK_HAND_OUTERS         AS tot_stock_hand_outers,
    TOT_STOCK_HAND_INNERS         AS tot_stock_hand_inners,
    TOT_STOCK_HAND_UNITS          AS tot_stock_hand_units,
    TOTAL_STOCK_VALUE             AS total_stock_value,
    QTY_STOCK_ON_HAND_OUTERS      AS qty_stock_on_hand_outers,
    QTY_STOCK_ON_HAND_INNERS      AS qty_stock_on_hand_inners,
    QTY_STOCK_ON_HAND_UNITS       AS qty_stock_on_hand_units,
    DESPATCH_LIMIT_DAYS           AS despatch_limit_days,
    LAST_DATE_TO_DESPATCH         AS last_date_to_despatch,
    DAYS_LEFT_TO_DESPATCH         AS days_left_to_despatch,
    BUS_PILLAR_CD                 AS bus_pillar_cd,
    BRANCH_ACTIVE_FLAG            AS branch_active_flag,
    PK_HASH_SK                    AS pk_hash_sk,
    CREATED_BATCH_NO              AS created_batch_no,
    CREATED_DT                    AS created_dt,
    CREATED_BY                    AS created_by,
    SOURCE_SYSTEM_CD              AS source_system_cd,
    UPDATED_DT                    AS updated_dt,
    SHIPPER_CASE_COST_AMT         AS shipper_case_cost_amt,
    P_YEAR                        AS p_year,
    P_MONTH                       AS p_month
FROM 
    lh_cdm_stg.HANA_FCT_INVENTORY_OPN'''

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
# MAGIC         CREATE TABLE IF NOT EXISTS fct_inventory_opn (
# MAGIC   DATE_SK BIGINT,
# MAGIC   BRANCH_SK BIGINT,
# MAGIC   PRODUCT_SK BIGINT,
# MAGIC   EMPLOYEE_SK BIGINT,
# MAGIC   SUPPLIER_SK BIGINT,
# MAGIC   BRANCH_NUMBER STRING,
# MAGIC   FILE_CREATED_DATE TIMESTAMP,
# MAGIC   DISTRIBUTION_CENTER_CD DECIMAL(3,0),
# MAGIC   WAREHOUSE_CD DECIMAL(3,0),
# MAGIC   ACCOUNTING_DEPARTMENT STRING,
# MAGIC   PRODUCT_CD STRING,
# MAGIC   PRODUCT_DESCRIPTION STRING,
# MAGIC   SUPPLIER_CD STRING,
# MAGIC   STOCK_CONTROLLER_CD STRING,
# MAGIC   CODE_DATED_FLAG STRING,
# MAGIC   RETAILER_CASE_WEIGHT DOUBLE,
# MAGIC   OUTER_WEIGHT DOUBLE,
# MAGIC   INNER_WEIGHT DOUBLE,
# MAGIC   UNIT_WEIGHT DOUBLE,
# MAGIC   UNITS_PER_RETAILER_CASE DOUBLE,
# MAGIC   UNITS_PER_OUTER DOUBLE,
# MAGIC   UNITS_PER_INNER DOUBLE,
# MAGIC   UNITS_PER_PALLET DOUBLE,
# MAGIC   STORAGE_HI DOUBLE,
# MAGIC   STORAGE_TI DOUBLE,
# MAGIC   SUPPLIER_HI DOUBLE,
# MAGIC   SUPPLIER_TI DOUBLE,
# MAGIC   STD_COST_PER_RETAIL_CASE DOUBLE,
# MAGIC   KNAPP_SUGGESTED_UNITS_TOTE DOUBLE,
# MAGIC   KNAPP_SUGGESTED_INNERS_TOTE DOUBLE,
# MAGIC   KNAPP_SUGGESTED_OUTERS_TOTE DOUBLE,
# MAGIC   CYCLE_COUNT_CLASSIFICATION STRING,
# MAGIC   CATCH_WEIGHT_FLAG STRING,
# MAGIC   RANDOM_WEIGHT_FLAG STRING,
# MAGIC   PRODUCT_STATUS STRING,
# MAGIC   PENDING_DELETE_FLAG STRING,
# MAGIC   TEMPORARY_PRODUCT_CD STRING,
# MAGIC   TEMPORARY_PRODUCT_FLAG STRING,
# MAGIC   FINAL_PRODUCT_CD STRING,
# MAGIC   SLOT_LOCATION_ID STRING,
# MAGIC   SLOT_UOM STRING,
# MAGIC   LOCATION_USAGE_CD STRING,
# MAGIC   LICENSE_PLATE_NUMBER STRING,
# MAGIC   INVENTORY_POSITION_CATG_CD STRING,
# MAGIC   INVENTORY_STATUS_CD STRING,
# MAGIC   PALLET_PLACEMENT_DTIM TIMESTAMP,
# MAGIC   PALLET_CATCH_WEIGHT DOUBLE,
# MAGIC   PO_NUMBER STRING,
# MAGIC   RECEIPT_NUMBER DECIMAL(10,0),
# MAGIC   RECEIVED_DTIM TIMESTAMP,
# MAGIC   RECEIVED_DT TIMESTAMP,
# MAGIC   CODE_DATE TIMESTAMP,
# MAGIC   PRODUCT_AGE_DAYS DECIMAL(3,0),
# MAGIC   TOT_STOCK_HAND_RETAILER_CASE DOUBLE,
# MAGIC   TOT_STOCK_HAND_OUTERS DOUBLE,
# MAGIC   TOT_STOCK_HAND_INNERS DOUBLE,
# MAGIC   TOT_STOCK_HAND_UNITS DOUBLE,
# MAGIC   TOTAL_STOCK_VALUE DOUBLE,
# MAGIC   QTY_STOCK_ON_HAND_OUTERS DOUBLE,
# MAGIC   QTY_STOCK_ON_HAND_INNERS DOUBLE,
# MAGIC   QTY_STOCK_ON_HAND_UNITS DOUBLE,
# MAGIC   DESPATCH_LIMIT_DAYS DECIMAL(3,0),
# MAGIC   LAST_DATE_TO_DESPATCH TIMESTAMP,
# MAGIC   DAYS_LEFT_TO_DESPATCH DECIMAL(10,0),
# MAGIC   BUS_PILLAR_CD STRING,
# MAGIC   BRANCH_ACTIVE_FLAG STRING,
# MAGIC   PK_HASH_SK STRING,
# MAGIC   CREATED_BATCH_NO DECIMAL(10,0),
# MAGIC   CREATED_DT TIMESTAMP,
# MAGIC   CREATED_BY STRING,
# MAGIC   SOURCE_SYSTEM_CD INT,
# MAGIC   UPDATED_DT TIMESTAMP,
# MAGIC   SHIPPER_CASE_COST_AMT DOUBLE,
# MAGIC   P_YEAR INT,
# MAGIC   P_MONTH INT
# MAGIC   )

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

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
# MAGIC         create or replace table lh_cdm_cmn.fct_inventory_opn
# MAGIC       as
# MAGIC SELECT 
# MAGIC     DATE_SK                       AS date_sk,
# MAGIC     BRANCH_SK                     AS branch_sk,
# MAGIC     PRODUCT_SK                    AS product_sk,
# MAGIC     EMPLOYEE_SK                   AS employee_sk,
# MAGIC     SUPPLIER_SK                   AS supplier_sk,
# MAGIC     BRANCH_NUMBER                 AS branch_number,
# MAGIC     FILE_CREATED_DATE             AS file_created_date,
# MAGIC     DISTRIBUTION_CENTER_CD        AS distribution_center_cd,
# MAGIC     WAREHOUSE_CD                  AS warehouse_cd,
# MAGIC     ACCOUNTING_DEPARTMENT         AS accounting_department,
# MAGIC     PRODUCT_CD                    AS product_cd,
# MAGIC     PRODUCT_DESCRIPTION           AS product_description,
# MAGIC     SUPPLIER_CD                   AS supplier_cd,
# MAGIC     STOCK_CONTROLLER_CD           AS stock_controller_cd,
# MAGIC     CODE_DATED_FLAG               AS code_dated_flag,
# MAGIC     RETAILER_CASE_WEIGHT          AS retailer_case_weight,
# MAGIC     OUTER_WEIGHT                  AS outer_weight,
# MAGIC     INNER_WEIGHT                  AS inner_weight,
# MAGIC     UNIT_WEIGHT                   AS unit_weight,
# MAGIC     UNITS_PER_RETAILER_CASE       AS units_per_retailer_case,
# MAGIC     UNITS_PER_OUTER               AS units_per_outer,
# MAGIC     UNITS_PER_INNER               AS units_per_inner,
# MAGIC     UNITS_PER_PALLET              AS units_per_pallet,
# MAGIC     STORAGE_HI                    AS storage_hi,
# MAGIC     STORAGE_TI                    AS storage_ti,
# MAGIC     SUPPLIER_HI                   AS supplier_hi,
# MAGIC     SUPPLIER_TI                   AS supplier_ti,
# MAGIC     STD_COST_PER_RETAIL_CASE      AS std_cost_per_retail_case,
# MAGIC     KNAPP_SUGGESTED_UNITS_TOTE    AS knapp_suggested_units_tote,
# MAGIC     KNAPP_SUGGESTED_INNERS_TOTE   AS knapp_suggested_inners_tote,
# MAGIC     KNAPP_SUGGESTED_OUTERS_TOTE   AS knapp_suggested_outers_tote,
# MAGIC     CYCLE_COUNT_CLASSIFICATION    AS cycle_count_classification,
# MAGIC     CATCH_WEIGHT_FLAG             AS catch_weight_flag,
# MAGIC     RANDOM_WEIGHT_FLAG            AS random_weight_flag,
# MAGIC     PRODUCT_STATUS                AS product_status,
# MAGIC     PENDING_DELETE_FLAG           AS pending_delete_flag,
# MAGIC     TEMPORARY_PRODUCT_CD          AS temporary_product_cd,
# MAGIC     TEMPORARY_PRODUCT_FLAG        AS temporary_product_flag,
# MAGIC     FINAL_PRODUCT_CD              AS final_product_cd,
# MAGIC     SLOT_LOCATION_ID              AS slot_location_id,
# MAGIC     SLOT_UOM                      AS slot_uom,
# MAGIC     LOCATION_USAGE_CD             AS location_usage_cd,
# MAGIC     LICENSE_PLATE_NUMBER          AS license_plate_number,
# MAGIC     INVENTORY_POSITION_CATG_CD    AS inventory_position_catg_cd,
# MAGIC     INVENTORY_STATUS_CD           AS inventory_status_cd,
# MAGIC     PALLET_PLACEMENT_DTIM         AS pallet_placement_dtim,
# MAGIC     PALLET_CATCH_WEIGHT           AS pallet_catch_weight,
# MAGIC     PO_NUMBER                     AS po_number,
# MAGIC     RECEIPT_NUMBER                AS receipt_number,
# MAGIC     RECEIVED_DTIM                 AS received_dtim,
# MAGIC     RECEIVED_DT                   AS received_dt,
# MAGIC     CODE_DATE                     AS code_date,
# MAGIC     PRODUCT_AGE_DAYS              AS product_age_days,
# MAGIC     TOT_STOCK_HAND_RETAILER_CASE  AS tot_stock_hand_retailer_case,
# MAGIC     TOT_STOCK_HAND_OUTERS         AS tot_stock_hand_outers,
# MAGIC     TOT_STOCK_HAND_INNERS         AS tot_stock_hand_inners,
# MAGIC     TOT_STOCK_HAND_UNITS          AS tot_stock_hand_units,
# MAGIC     TOTAL_STOCK_VALUE             AS total_stock_value,
# MAGIC     QTY_STOCK_ON_HAND_OUTERS      AS qty_stock_on_hand_outers,
# MAGIC     QTY_STOCK_ON_HAND_INNERS      AS qty_stock_on_hand_inners,
# MAGIC     QTY_STOCK_ON_HAND_UNITS       AS qty_stock_on_hand_units,
# MAGIC     DESPATCH_LIMIT_DAYS           AS despatch_limit_days,
# MAGIC     LAST_DATE_TO_DESPATCH         AS last_date_to_despatch,
# MAGIC     DAYS_LEFT_TO_DESPATCH         AS days_left_to_despatch,
# MAGIC     BUS_PILLAR_CD                 AS bus_pillar_cd,
# MAGIC     BRANCH_ACTIVE_FLAG            AS branch_active_flag,
# MAGIC     PK_HASH_SK                    AS pk_hash_sk,
# MAGIC     CREATED_BATCH_NO              AS created_batch_no,
# MAGIC     CREATED_DT                    AS created_dt,
# MAGIC     CREATED_BY                    AS created_by,
# MAGIC     SOURCE_SYSTEM_CD              AS source_system_cd,
# MAGIC     UPDATED_DT                    AS updated_dt,
# MAGIC     SHIPPER_CASE_COST_AMT         AS shipper_case_cost_amt,
# MAGIC     P_YEAR                        AS p_year,
# MAGIC     P_MONTH                       AS p_month
# MAGIC FROM 
# MAGIC     lh_cdm_stg.HANA_FCT_INVENTORY_OPN

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }
