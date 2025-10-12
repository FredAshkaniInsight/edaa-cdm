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
CREATE TABLE IF NOT EXISTS lh_cdm_invtry.fct_inventory_opn (
          date_sk BIGINT,
          branch_sk BIGINT,
          product_sk BIGINT,
          employee_sk BIGINT,
          supplier_sk BIGINT,
          branch_number STRING,
          file_created_date TIMESTAMP,
          distribution_center_cd DECIMAL(3,0),
          warehouse_cd DECIMAL(3,0),
          accounting_department STRING,
          product_cd STRING,
          product_description STRING,
          supplier_cd STRING,
          stock_controller_cd STRING,
          code_dated_flag STRING,
          retailer_case_weight DOUBLE,
          outer_weight DOUBLE,
          inner_weight DOUBLE,
          unit_weight DOUBLE,
          units_per_retailer_case DOUBLE,
          units_per_outer DOUBLE,
          units_per_inner DOUBLE,
          units_per_pallet DOUBLE,
          storage_hi DOUBLE,
          storage_ti DOUBLE,
          supplier_hi DOUBLE,
          supplier_ti DOUBLE,
          std_cost_per_retail_case DOUBLE,
          knapp_suggested_units_tote DOUBLE,
          knapp_suggested_inners_tote DOUBLE,
          knapp_suggested_outers_tote DOUBLE,
          cycle_count_classification STRING,
          catch_weight_flag STRING,
          random_weight_flag STRING,
          product_status STRING,
          pending_delete_flag STRING,
          temporary_product_cd STRING,
          temporary_product_flag STRING,
          final_product_cd STRING,
          slot_location_id STRING,
          slot_uom STRING,
          location_usage_cd STRING,
          license_plate_number STRING,
          inventory_position_catg_cd STRING,
          inventory_status_cd STRING,
          pallet_placement_dtim TIMESTAMP,
          pallet_catch_weight DOUBLE,
          po_number STRING,
          receipt_number DECIMAL(10,0),
          received_dtim TIMESTAMP,
          received_dt TIMESTAMP,
          code_date TIMESTAMP,
          product_age_days DECIMAL(3,0),
          tot_stock_hand_retailer_case DOUBLE,
          tot_stock_hand_outers DOUBLE,
          tot_stock_hand_inners DOUBLE,
          tot_stock_hand_units DOUBLE,
          total_stock_value DOUBLE,
          qty_stock_on_hand_outers DOUBLE,
          qty_stock_on_hand_inners DOUBLE,
          qty_stock_on_hand_units DOUBLE,
          despatch_limit_days DECIMAL(3,0),
          last_date_to_despatch TIMESTAMP,
          days_left_to_despatch DECIMAL(10,0),
          bus_pillar_cd STRING,
          branch_active_flag STRING,
          pk_hash_sk STRING,
          created_batch_no DECIMAL(10,0),
          created_dt TIMESTAMP,
          created_by STRING,
          source_system_cd INT,
          updated_dt TIMESTAMP,
          shipper_case_cost_amt DOUBLE,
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
    create or replace temporary view fct_inventory_opn__dbt_tmp as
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
    lh_cdm_stg.HANA_FCT_INVENTORY_OPN
WHERE UPDATED_DT > (SELECT COALESCE(MAX(updated_dt), '1900-01-01') FROM lh_cdm_invtry.fct_inventory_opn)'''

for s in sql.split(';\n'):
    spark.sql(s)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


sql = '''
  merge into lh_cdm_invtry.fct_inventory_opn as DBT_INTERNAL_DEST
      using fct_inventory_opn__dbt_tmp as DBT_INTERNAL_SOURCE
      on 
                  DBT_INTERNAL_SOURCE.PK_HASH_SK = DBT_INTERNAL_DEST.PK_HASH_SK
      when matched then update set
            date_sk = DBT_INTERNAL_SOURCE.date_sk,
            branch_sk = DBT_INTERNAL_SOURCE.branch_sk,
            product_sk = DBT_INTERNAL_SOURCE.product_sk,
            employee_sk = DBT_INTERNAL_SOURCE.employee_sk,
            supplier_sk = DBT_INTERNAL_SOURCE.supplier_sk,
            branch_number = DBT_INTERNAL_SOURCE.branch_number,
            file_created_date = DBT_INTERNAL_SOURCE.file_created_date,
            distribution_center_cd = DBT_INTERNAL_SOURCE.distribution_center_cd,
            warehouse_cd = DBT_INTERNAL_SOURCE.warehouse_cd,
            accounting_department = DBT_INTERNAL_SOURCE.accounting_department,
            product_cd = DBT_INTERNAL_SOURCE.product_cd,
            product_description = DBT_INTERNAL_SOURCE.product_description,
            supplier_cd = DBT_INTERNAL_SOURCE.supplier_cd,
            stock_controller_cd = DBT_INTERNAL_SOURCE.stock_controller_cd,
            code_dated_flag = DBT_INTERNAL_SOURCE.code_dated_flag,
            retailer_case_weight = DBT_INTERNAL_SOURCE.retailer_case_weight,
            outer_weight = DBT_INTERNAL_SOURCE.outer_weight,
            inner_weight = DBT_INTERNAL_SOURCE.inner_weight,
            unit_weight = DBT_INTERNAL_SOURCE.unit_weight,
            units_per_retailer_case = DBT_INTERNAL_SOURCE.units_per_retailer_case,
            units_per_outer = DBT_INTERNAL_SOURCE.units_per_outer,
            units_per_inner = DBT_INTERNAL_SOURCE.units_per_inner,
            units_per_pallet = DBT_INTERNAL_SOURCE.units_per_pallet,
            storage_hi = DBT_INTERNAL_SOURCE.storage_hi,
            storage_ti = DBT_INTERNAL_SOURCE.storage_ti,
            supplier_hi = DBT_INTERNAL_SOURCE.supplier_hi,
            supplier_ti = DBT_INTERNAL_SOURCE.supplier_ti,
            std_cost_per_retail_case = DBT_INTERNAL_SOURCE.std_cost_per_retail_case,
            knapp_suggested_units_tote = DBT_INTERNAL_SOURCE.knapp_suggested_units_tote,
            knapp_suggested_inners_tote = DBT_INTERNAL_SOURCE.knapp_suggested_inners_tote,
            knapp_suggested_outers_tote = DBT_INTERNAL_SOURCE.knapp_suggested_outers_tote,
            cycle_count_classification = DBT_INTERNAL_SOURCE.cycle_count_classification,
            catch_weight_flag = DBT_INTERNAL_SOURCE.catch_weight_flag,
            random_weight_flag = DBT_INTERNAL_SOURCE.random_weight_flag,
            product_status = DBT_INTERNAL_SOURCE.product_status,
            pending_delete_flag = DBT_INTERNAL_SOURCE.pending_delete_flag,
            temporary_product_cd = DBT_INTERNAL_SOURCE.temporary_product_cd,
            temporary_product_flag = DBT_INTERNAL_SOURCE.temporary_product_flag,
            final_product_cd = DBT_INTERNAL_SOURCE.final_product_cd,
            slot_location_id = DBT_INTERNAL_SOURCE.slot_location_id,
            slot_uom = DBT_INTERNAL_SOURCE.slot_uom,
            location_usage_cd = DBT_INTERNAL_SOURCE.location_usage_cd,
            license_plate_number = DBT_INTERNAL_SOURCE.license_plate_number,
            inventory_position_catg_cd = DBT_INTERNAL_SOURCE.inventory_position_catg_cd,
            inventory_status_cd = DBT_INTERNAL_SOURCE.inventory_status_cd,
            pallet_placement_dtim = DBT_INTERNAL_SOURCE.pallet_placement_dtim,
            pallet_catch_weight = DBT_INTERNAL_SOURCE.pallet_catch_weight,
            po_number = DBT_INTERNAL_SOURCE.po_number,
            receipt_number = DBT_INTERNAL_SOURCE.receipt_number,
            received_dtim = DBT_INTERNAL_SOURCE.received_dtim,
            received_dt = DBT_INTERNAL_SOURCE.received_dt,
            code_date = DBT_INTERNAL_SOURCE.code_date,
            product_age_days = DBT_INTERNAL_SOURCE.product_age_days,
            tot_stock_hand_retailer_case = DBT_INTERNAL_SOURCE.tot_stock_hand_retailer_case,
            tot_stock_hand_outers = DBT_INTERNAL_SOURCE.tot_stock_hand_outers,
            tot_stock_hand_inners = DBT_INTERNAL_SOURCE.tot_stock_hand_inners,
            tot_stock_hand_units = DBT_INTERNAL_SOURCE.tot_stock_hand_units,
            total_stock_value = DBT_INTERNAL_SOURCE.total_stock_value,
            qty_stock_on_hand_outers = DBT_INTERNAL_SOURCE.qty_stock_on_hand_outers,
            qty_stock_on_hand_inners = DBT_INTERNAL_SOURCE.qty_stock_on_hand_inners,
            qty_stock_on_hand_units = DBT_INTERNAL_SOURCE.qty_stock_on_hand_units,
            despatch_limit_days = DBT_INTERNAL_SOURCE.despatch_limit_days,
            last_date_to_despatch = DBT_INTERNAL_SOURCE.last_date_to_despatch,
            days_left_to_despatch = DBT_INTERNAL_SOURCE.days_left_to_despatch,
            bus_pillar_cd = DBT_INTERNAL_SOURCE.bus_pillar_cd,
            branch_active_flag = DBT_INTERNAL_SOURCE.branch_active_flag,
            pk_hash_sk = DBT_INTERNAL_SOURCE.pk_hash_sk,
            created_batch_no = DBT_INTERNAL_SOURCE.created_batch_no,
            created_dt = DBT_INTERNAL_SOURCE.created_dt,
            created_by = DBT_INTERNAL_SOURCE.created_by,
            source_system_cd = DBT_INTERNAL_SOURCE.source_system_cd,
            updated_dt = DBT_INTERNAL_SOURCE.updated_dt,
            shipper_case_cost_amt = DBT_INTERNAL_SOURCE.shipper_case_cost_amt,
            p_year = DBT_INTERNAL_SOURCE.p_year,
            p_month = DBT_INTERNAL_SOURCE.p_month
      when not matched then insert (date_sk, branch_sk, product_sk, employee_sk, supplier_sk, branch_number, file_created_date, distribution_center_cd, warehouse_cd, accounting_department, product_cd, product_description, supplier_cd, stock_controller_cd, code_dated_flag, retailer_case_weight, outer_weight, inner_weight, unit_weight, units_per_retailer_case, units_per_outer, units_per_inner, units_per_pallet, storage_hi, storage_ti, supplier_hi, supplier_ti, std_cost_per_retail_case, knapp_suggested_units_tote, knapp_suggested_inners_tote, knapp_suggested_outers_tote, cycle_count_classification, catch_weight_flag, random_weight_flag, product_status, pending_delete_flag, temporary_product_cd, temporary_product_flag, final_product_cd, slot_location_id, slot_uom, location_usage_cd, license_plate_number, inventory_position_catg_cd, inventory_status_cd, pallet_placement_dtim, pallet_catch_weight, po_number, receipt_number, received_dtim, received_dt, code_date, product_age_days, tot_stock_hand_retailer_case, tot_stock_hand_outers, tot_stock_hand_inners, tot_stock_hand_units, total_stock_value, qty_stock_on_hand_outers, qty_stock_on_hand_inners, qty_stock_on_hand_units, despatch_limit_days, last_date_to_despatch, days_left_to_despatch, bus_pillar_cd, branch_active_flag, pk_hash_sk, created_batch_no, created_dt, created_by, source_system_cd, updated_dt, shipper_case_cost_amt, p_year, p_month)
      values (DBT_INTERNAL_SOURCE.date_sk, DBT_INTERNAL_SOURCE.branch_sk, DBT_INTERNAL_SOURCE.product_sk, DBT_INTERNAL_SOURCE.employee_sk, DBT_INTERNAL_SOURCE.supplier_sk, DBT_INTERNAL_SOURCE.branch_number, DBT_INTERNAL_SOURCE.file_created_date, DBT_INTERNAL_SOURCE.distribution_center_cd, DBT_INTERNAL_SOURCE.warehouse_cd, DBT_INTERNAL_SOURCE.accounting_department, DBT_INTERNAL_SOURCE.product_cd, DBT_INTERNAL_SOURCE.product_description, DBT_INTERNAL_SOURCE.supplier_cd, DBT_INTERNAL_SOURCE.stock_controller_cd, DBT_INTERNAL_SOURCE.code_dated_flag, DBT_INTERNAL_SOURCE.retailer_case_weight, DBT_INTERNAL_SOURCE.outer_weight, DBT_INTERNAL_SOURCE.inner_weight, DBT_INTERNAL_SOURCE.unit_weight, DBT_INTERNAL_SOURCE.units_per_retailer_case, DBT_INTERNAL_SOURCE.units_per_outer, DBT_INTERNAL_SOURCE.units_per_inner, DBT_INTERNAL_SOURCE.units_per_pallet, DBT_INTERNAL_SOURCE.storage_hi, DBT_INTERNAL_SOURCE.storage_ti, DBT_INTERNAL_SOURCE.supplier_hi, DBT_INTERNAL_SOURCE.supplier_ti, DBT_INTERNAL_SOURCE.std_cost_per_retail_case, DBT_INTERNAL_SOURCE.knapp_suggested_units_tote, DBT_INTERNAL_SOURCE.knapp_suggested_inners_tote, DBT_INTERNAL_SOURCE.knapp_suggested_outers_tote, DBT_INTERNAL_SOURCE.cycle_count_classification, DBT_INTERNAL_SOURCE.catch_weight_flag, DBT_INTERNAL_SOURCE.random_weight_flag, DBT_INTERNAL_SOURCE.product_status, DBT_INTERNAL_SOURCE.pending_delete_flag, DBT_INTERNAL_SOURCE.temporary_product_cd, DBT_INTERNAL_SOURCE.temporary_product_flag, DBT_INTERNAL_SOURCE.final_product_cd, DBT_INTERNAL_SOURCE.slot_location_id, DBT_INTERNAL_SOURCE.slot_uom, DBT_INTERNAL_SOURCE.location_usage_cd, DBT_INTERNAL_SOURCE.license_plate_number, DBT_INTERNAL_SOURCE.inventory_position_catg_cd, DBT_INTERNAL_SOURCE.inventory_status_cd, DBT_INTERNAL_SOURCE.pallet_placement_dtim, DBT_INTERNAL_SOURCE.pallet_catch_weight, DBT_INTERNAL_SOURCE.po_number, DBT_INTERNAL_SOURCE.receipt_number, DBT_INTERNAL_SOURCE.received_dtim, DBT_INTERNAL_SOURCE.received_dt, DBT_INTERNAL_SOURCE.code_date, DBT_INTERNAL_SOURCE.product_age_days, DBT_INTERNAL_SOURCE.tot_stock_hand_retailer_case, DBT_INTERNAL_SOURCE.tot_stock_hand_outers, DBT_INTERNAL_SOURCE.tot_stock_hand_inners, DBT_INTERNAL_SOURCE.tot_stock_hand_units, DBT_INTERNAL_SOURCE.total_stock_value, DBT_INTERNAL_SOURCE.qty_stock_on_hand_outers, DBT_INTERNAL_SOURCE.qty_stock_on_hand_inners, DBT_INTERNAL_SOURCE.qty_stock_on_hand_units, DBT_INTERNAL_SOURCE.despatch_limit_days, DBT_INTERNAL_SOURCE.last_date_to_despatch, DBT_INTERNAL_SOURCE.days_left_to_despatch, DBT_INTERNAL_SOURCE.bus_pillar_cd, DBT_INTERNAL_SOURCE.branch_active_flag, DBT_INTERNAL_SOURCE.pk_hash_sk, DBT_INTERNAL_SOURCE.created_batch_no, DBT_INTERNAL_SOURCE.created_dt, DBT_INTERNAL_SOURCE.created_by, DBT_INTERNAL_SOURCE.source_system_cd, DBT_INTERNAL_SOURCE.updated_dt, DBT_INTERNAL_SOURCE.shipper_case_cost_amt, DBT_INTERNAL_SOURCE.p_year, DBT_INTERNAL_SOURCE.p_month)'''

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
# MAGIC CREATE TABLE IF NOT EXISTS lh_cdm_invtry.fct_inventory_opn (
# MAGIC           date_sk BIGINT,
# MAGIC           branch_sk BIGINT,
# MAGIC           product_sk BIGINT,
# MAGIC           employee_sk BIGINT,
# MAGIC           supplier_sk BIGINT,
# MAGIC           branch_number STRING,
# MAGIC           file_created_date TIMESTAMP,
# MAGIC           distribution_center_cd DECIMAL(3,0),
# MAGIC           warehouse_cd DECIMAL(3,0),
# MAGIC           accounting_department STRING,
# MAGIC           product_cd STRING,
# MAGIC           product_description STRING,
# MAGIC           supplier_cd STRING,
# MAGIC           stock_controller_cd STRING,
# MAGIC           code_dated_flag STRING,
# MAGIC           retailer_case_weight DOUBLE,
# MAGIC           outer_weight DOUBLE,
# MAGIC           inner_weight DOUBLE,
# MAGIC           unit_weight DOUBLE,
# MAGIC           units_per_retailer_case DOUBLE,
# MAGIC           units_per_outer DOUBLE,
# MAGIC           units_per_inner DOUBLE,
# MAGIC           units_per_pallet DOUBLE,
# MAGIC           storage_hi DOUBLE,
# MAGIC           storage_ti DOUBLE,
# MAGIC           supplier_hi DOUBLE,
# MAGIC           supplier_ti DOUBLE,
# MAGIC           std_cost_per_retail_case DOUBLE,
# MAGIC           knapp_suggested_units_tote DOUBLE,
# MAGIC           knapp_suggested_inners_tote DOUBLE,
# MAGIC           knapp_suggested_outers_tote DOUBLE,
# MAGIC           cycle_count_classification STRING,
# MAGIC           catch_weight_flag STRING,
# MAGIC           random_weight_flag STRING,
# MAGIC           product_status STRING,
# MAGIC           pending_delete_flag STRING,
# MAGIC           temporary_product_cd STRING,
# MAGIC           temporary_product_flag STRING,
# MAGIC           final_product_cd STRING,
# MAGIC           slot_location_id STRING,
# MAGIC           slot_uom STRING,
# MAGIC           location_usage_cd STRING,
# MAGIC           license_plate_number STRING,
# MAGIC           inventory_position_catg_cd STRING,
# MAGIC           inventory_status_cd STRING,
# MAGIC           pallet_placement_dtim TIMESTAMP,
# MAGIC           pallet_catch_weight DOUBLE,
# MAGIC           po_number STRING,
# MAGIC           receipt_number DECIMAL(10,0),
# MAGIC           received_dtim TIMESTAMP,
# MAGIC           received_dt TIMESTAMP,
# MAGIC           code_date TIMESTAMP,
# MAGIC           product_age_days DECIMAL(3,0),
# MAGIC           tot_stock_hand_retailer_case DOUBLE,
# MAGIC           tot_stock_hand_outers DOUBLE,
# MAGIC           tot_stock_hand_inners DOUBLE,
# MAGIC           tot_stock_hand_units DOUBLE,
# MAGIC           total_stock_value DOUBLE,
# MAGIC           qty_stock_on_hand_outers DOUBLE,
# MAGIC           qty_stock_on_hand_inners DOUBLE,
# MAGIC           qty_stock_on_hand_units DOUBLE,
# MAGIC           despatch_limit_days DECIMAL(3,0),
# MAGIC           last_date_to_despatch TIMESTAMP,
# MAGIC           days_left_to_despatch DECIMAL(10,0),
# MAGIC           bus_pillar_cd STRING,
# MAGIC           branch_active_flag STRING,
# MAGIC           pk_hash_sk STRING,
# MAGIC           created_batch_no DECIMAL(10,0),
# MAGIC           created_dt TIMESTAMP,
# MAGIC           created_by STRING,
# MAGIC           source_system_cd INT,
# MAGIC           updated_dt TIMESTAMP,
# MAGIC           shipper_case_cost_amt DOUBLE,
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
# MAGIC     create or replace temporary view fct_inventory_opn__dbt_tmp as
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
# MAGIC WHERE UPDATED_DT > (SELECT COALESCE(MAX(updated_dt), '1900-01-01') FROM lh_cdm_invtry.fct_inventory_opn)

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC   merge into lh_cdm_invtry.fct_inventory_opn as DBT_INTERNAL_DEST
# MAGIC       using fct_inventory_opn__dbt_tmp as DBT_INTERNAL_SOURCE
# MAGIC       on 
# MAGIC                   DBT_INTERNAL_SOURCE.PK_HASH_SK = DBT_INTERNAL_DEST.PK_HASH_SK
# MAGIC       when matched then update set
# MAGIC             date_sk = DBT_INTERNAL_SOURCE.date_sk,
# MAGIC             branch_sk = DBT_INTERNAL_SOURCE.branch_sk,
# MAGIC             product_sk = DBT_INTERNAL_SOURCE.product_sk,
# MAGIC             employee_sk = DBT_INTERNAL_SOURCE.employee_sk,
# MAGIC             supplier_sk = DBT_INTERNAL_SOURCE.supplier_sk,
# MAGIC             branch_number = DBT_INTERNAL_SOURCE.branch_number,
# MAGIC             file_created_date = DBT_INTERNAL_SOURCE.file_created_date,
# MAGIC             distribution_center_cd = DBT_INTERNAL_SOURCE.distribution_center_cd,
# MAGIC             warehouse_cd = DBT_INTERNAL_SOURCE.warehouse_cd,
# MAGIC             accounting_department = DBT_INTERNAL_SOURCE.accounting_department,
# MAGIC             product_cd = DBT_INTERNAL_SOURCE.product_cd,
# MAGIC             product_description = DBT_INTERNAL_SOURCE.product_description,
# MAGIC             supplier_cd = DBT_INTERNAL_SOURCE.supplier_cd,
# MAGIC             stock_controller_cd = DBT_INTERNAL_SOURCE.stock_controller_cd,
# MAGIC             code_dated_flag = DBT_INTERNAL_SOURCE.code_dated_flag,
# MAGIC             retailer_case_weight = DBT_INTERNAL_SOURCE.retailer_case_weight,
# MAGIC             outer_weight = DBT_INTERNAL_SOURCE.outer_weight,
# MAGIC             inner_weight = DBT_INTERNAL_SOURCE.inner_weight,
# MAGIC             unit_weight = DBT_INTERNAL_SOURCE.unit_weight,
# MAGIC             units_per_retailer_case = DBT_INTERNAL_SOURCE.units_per_retailer_case,
# MAGIC             units_per_outer = DBT_INTERNAL_SOURCE.units_per_outer,
# MAGIC             units_per_inner = DBT_INTERNAL_SOURCE.units_per_inner,
# MAGIC             units_per_pallet = DBT_INTERNAL_SOURCE.units_per_pallet,
# MAGIC             storage_hi = DBT_INTERNAL_SOURCE.storage_hi,
# MAGIC             storage_ti = DBT_INTERNAL_SOURCE.storage_ti,
# MAGIC             supplier_hi = DBT_INTERNAL_SOURCE.supplier_hi,
# MAGIC             supplier_ti = DBT_INTERNAL_SOURCE.supplier_ti,
# MAGIC             std_cost_per_retail_case = DBT_INTERNAL_SOURCE.std_cost_per_retail_case,
# MAGIC             knapp_suggested_units_tote = DBT_INTERNAL_SOURCE.knapp_suggested_units_tote,
# MAGIC             knapp_suggested_inners_tote = DBT_INTERNAL_SOURCE.knapp_suggested_inners_tote,
# MAGIC             knapp_suggested_outers_tote = DBT_INTERNAL_SOURCE.knapp_suggested_outers_tote,
# MAGIC             cycle_count_classification = DBT_INTERNAL_SOURCE.cycle_count_classification,
# MAGIC             catch_weight_flag = DBT_INTERNAL_SOURCE.catch_weight_flag,
# MAGIC             random_weight_flag = DBT_INTERNAL_SOURCE.random_weight_flag,
# MAGIC             product_status = DBT_INTERNAL_SOURCE.product_status,
# MAGIC             pending_delete_flag = DBT_INTERNAL_SOURCE.pending_delete_flag,
# MAGIC             temporary_product_cd = DBT_INTERNAL_SOURCE.temporary_product_cd,
# MAGIC             temporary_product_flag = DBT_INTERNAL_SOURCE.temporary_product_flag,
# MAGIC             final_product_cd = DBT_INTERNAL_SOURCE.final_product_cd,
# MAGIC             slot_location_id = DBT_INTERNAL_SOURCE.slot_location_id,
# MAGIC             slot_uom = DBT_INTERNAL_SOURCE.slot_uom,
# MAGIC             location_usage_cd = DBT_INTERNAL_SOURCE.location_usage_cd,
# MAGIC             license_plate_number = DBT_INTERNAL_SOURCE.license_plate_number,
# MAGIC             inventory_position_catg_cd = DBT_INTERNAL_SOURCE.inventory_position_catg_cd,
# MAGIC             inventory_status_cd = DBT_INTERNAL_SOURCE.inventory_status_cd,
# MAGIC             pallet_placement_dtim = DBT_INTERNAL_SOURCE.pallet_placement_dtim,
# MAGIC             pallet_catch_weight = DBT_INTERNAL_SOURCE.pallet_catch_weight,
# MAGIC             po_number = DBT_INTERNAL_SOURCE.po_number,
# MAGIC             receipt_number = DBT_INTERNAL_SOURCE.receipt_number,
# MAGIC             received_dtim = DBT_INTERNAL_SOURCE.received_dtim,
# MAGIC             received_dt = DBT_INTERNAL_SOURCE.received_dt,
# MAGIC             code_date = DBT_INTERNAL_SOURCE.code_date,
# MAGIC             product_age_days = DBT_INTERNAL_SOURCE.product_age_days,
# MAGIC             tot_stock_hand_retailer_case = DBT_INTERNAL_SOURCE.tot_stock_hand_retailer_case,
# MAGIC             tot_stock_hand_outers = DBT_INTERNAL_SOURCE.tot_stock_hand_outers,
# MAGIC             tot_stock_hand_inners = DBT_INTERNAL_SOURCE.tot_stock_hand_inners,
# MAGIC             tot_stock_hand_units = DBT_INTERNAL_SOURCE.tot_stock_hand_units,
# MAGIC             total_stock_value = DBT_INTERNAL_SOURCE.total_stock_value,
# MAGIC             qty_stock_on_hand_outers = DBT_INTERNAL_SOURCE.qty_stock_on_hand_outers,
# MAGIC             qty_stock_on_hand_inners = DBT_INTERNAL_SOURCE.qty_stock_on_hand_inners,
# MAGIC             qty_stock_on_hand_units = DBT_INTERNAL_SOURCE.qty_stock_on_hand_units,
# MAGIC             despatch_limit_days = DBT_INTERNAL_SOURCE.despatch_limit_days,
# MAGIC             last_date_to_despatch = DBT_INTERNAL_SOURCE.last_date_to_despatch,
# MAGIC             days_left_to_despatch = DBT_INTERNAL_SOURCE.days_left_to_despatch,
# MAGIC             bus_pillar_cd = DBT_INTERNAL_SOURCE.bus_pillar_cd,
# MAGIC             branch_active_flag = DBT_INTERNAL_SOURCE.branch_active_flag,
# MAGIC             pk_hash_sk = DBT_INTERNAL_SOURCE.pk_hash_sk,
# MAGIC             created_batch_no = DBT_INTERNAL_SOURCE.created_batch_no,
# MAGIC             created_dt = DBT_INTERNAL_SOURCE.created_dt,
# MAGIC             created_by = DBT_INTERNAL_SOURCE.created_by,
# MAGIC             source_system_cd = DBT_INTERNAL_SOURCE.source_system_cd,
# MAGIC             updated_dt = DBT_INTERNAL_SOURCE.updated_dt,
# MAGIC             shipper_case_cost_amt = DBT_INTERNAL_SOURCE.shipper_case_cost_amt,
# MAGIC             p_year = DBT_INTERNAL_SOURCE.p_year,
# MAGIC             p_month = DBT_INTERNAL_SOURCE.p_month
# MAGIC       when not matched then insert (date_sk, branch_sk, product_sk, employee_sk, supplier_sk, branch_number, file_created_date, distribution_center_cd, warehouse_cd, accounting_department, product_cd, product_description, supplier_cd, stock_controller_cd, code_dated_flag, retailer_case_weight, outer_weight, inner_weight, unit_weight, units_per_retailer_case, units_per_outer, units_per_inner, units_per_pallet, storage_hi, storage_ti, supplier_hi, supplier_ti, std_cost_per_retail_case, knapp_suggested_units_tote, knapp_suggested_inners_tote, knapp_suggested_outers_tote, cycle_count_classification, catch_weight_flag, random_weight_flag, product_status, pending_delete_flag, temporary_product_cd, temporary_product_flag, final_product_cd, slot_location_id, slot_uom, location_usage_cd, license_plate_number, inventory_position_catg_cd, inventory_status_cd, pallet_placement_dtim, pallet_catch_weight, po_number, receipt_number, received_dtim, received_dt, code_date, product_age_days, tot_stock_hand_retailer_case, tot_stock_hand_outers, tot_stock_hand_inners, tot_stock_hand_units, total_stock_value, qty_stock_on_hand_outers, qty_stock_on_hand_inners, qty_stock_on_hand_units, despatch_limit_days, last_date_to_despatch, days_left_to_despatch, bus_pillar_cd, branch_active_flag, pk_hash_sk, created_batch_no, created_dt, created_by, source_system_cd, updated_dt, shipper_case_cost_amt, p_year, p_month)
# MAGIC       values (DBT_INTERNAL_SOURCE.date_sk, DBT_INTERNAL_SOURCE.branch_sk, DBT_INTERNAL_SOURCE.product_sk, DBT_INTERNAL_SOURCE.employee_sk, DBT_INTERNAL_SOURCE.supplier_sk, DBT_INTERNAL_SOURCE.branch_number, DBT_INTERNAL_SOURCE.file_created_date, DBT_INTERNAL_SOURCE.distribution_center_cd, DBT_INTERNAL_SOURCE.warehouse_cd, DBT_INTERNAL_SOURCE.accounting_department, DBT_INTERNAL_SOURCE.product_cd, DBT_INTERNAL_SOURCE.product_description, DBT_INTERNAL_SOURCE.supplier_cd, DBT_INTERNAL_SOURCE.stock_controller_cd, DBT_INTERNAL_SOURCE.code_dated_flag, DBT_INTERNAL_SOURCE.retailer_case_weight, DBT_INTERNAL_SOURCE.outer_weight, DBT_INTERNAL_SOURCE.inner_weight, DBT_INTERNAL_SOURCE.unit_weight, DBT_INTERNAL_SOURCE.units_per_retailer_case, DBT_INTERNAL_SOURCE.units_per_outer, DBT_INTERNAL_SOURCE.units_per_inner, DBT_INTERNAL_SOURCE.units_per_pallet, DBT_INTERNAL_SOURCE.storage_hi, DBT_INTERNAL_SOURCE.storage_ti, DBT_INTERNAL_SOURCE.supplier_hi, DBT_INTERNAL_SOURCE.supplier_ti, DBT_INTERNAL_SOURCE.std_cost_per_retail_case, DBT_INTERNAL_SOURCE.knapp_suggested_units_tote, DBT_INTERNAL_SOURCE.knapp_suggested_inners_tote, DBT_INTERNAL_SOURCE.knapp_suggested_outers_tote, DBT_INTERNAL_SOURCE.cycle_count_classification, DBT_INTERNAL_SOURCE.catch_weight_flag, DBT_INTERNAL_SOURCE.random_weight_flag, DBT_INTERNAL_SOURCE.product_status, DBT_INTERNAL_SOURCE.pending_delete_flag, DBT_INTERNAL_SOURCE.temporary_product_cd, DBT_INTERNAL_SOURCE.temporary_product_flag, DBT_INTERNAL_SOURCE.final_product_cd, DBT_INTERNAL_SOURCE.slot_location_id, DBT_INTERNAL_SOURCE.slot_uom, DBT_INTERNAL_SOURCE.location_usage_cd, DBT_INTERNAL_SOURCE.license_plate_number, DBT_INTERNAL_SOURCE.inventory_position_catg_cd, DBT_INTERNAL_SOURCE.inventory_status_cd, DBT_INTERNAL_SOURCE.pallet_placement_dtim, DBT_INTERNAL_SOURCE.pallet_catch_weight, DBT_INTERNAL_SOURCE.po_number, DBT_INTERNAL_SOURCE.receipt_number, DBT_INTERNAL_SOURCE.received_dtim, DBT_INTERNAL_SOURCE.received_dt, DBT_INTERNAL_SOURCE.code_date, DBT_INTERNAL_SOURCE.product_age_days, DBT_INTERNAL_SOURCE.tot_stock_hand_retailer_case, DBT_INTERNAL_SOURCE.tot_stock_hand_outers, DBT_INTERNAL_SOURCE.tot_stock_hand_inners, DBT_INTERNAL_SOURCE.tot_stock_hand_units, DBT_INTERNAL_SOURCE.total_stock_value, DBT_INTERNAL_SOURCE.qty_stock_on_hand_outers, DBT_INTERNAL_SOURCE.qty_stock_on_hand_inners, DBT_INTERNAL_SOURCE.qty_stock_on_hand_units, DBT_INTERNAL_SOURCE.despatch_limit_days, DBT_INTERNAL_SOURCE.last_date_to_despatch, DBT_INTERNAL_SOURCE.days_left_to_despatch, DBT_INTERNAL_SOURCE.bus_pillar_cd, DBT_INTERNAL_SOURCE.branch_active_flag, DBT_INTERNAL_SOURCE.pk_hash_sk, DBT_INTERNAL_SOURCE.created_batch_no, DBT_INTERNAL_SOURCE.created_dt, DBT_INTERNAL_SOURCE.created_by, DBT_INTERNAL_SOURCE.source_system_cd, DBT_INTERNAL_SOURCE.updated_dt, DBT_INTERNAL_SOURCE.shipper_case_cost_amt, DBT_INTERNAL_SOURCE.p_year, DBT_INTERNAL_SOURCE.p_month)

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }
