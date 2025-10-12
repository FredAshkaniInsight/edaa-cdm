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
CREATE TABLE IF NOT EXISTS lh_cdm_invtry.fct_inventory_fin (
          date_sk BIGINT,
          branch_sk BIGINT,
          product_sk BIGINT,
          employee_sk BIGINT,
          supplier_sk BIGINT,
          pk_hash_sk STRING,
          branch_num STRING,
          alm_warehouse_number STRING,
          contract_warehouse_flag STRING,
          supplier_cd STRING,
          sub_vendor_code DECIMAL(3,0),
          stock_controller_code STRING,
          product_cd STRING,
          product_status_flag STRING,
          suspend_delete_flag STRING,
          deletion_date DECIMAL(8,0),
          discontinued_date DECIMAL(8,0),
          catch_weight_flag STRING,
          random_weight_flag STRING,
          code_dated_flag STRING,
          private_label_code STRING,
          product_unit_size STRING,
          broken_case_flag STRING,
          broken_case_order_multiple DECIMAL(5,0),
          units_per_retailer_case FLOAT,
          units_per_outer FLOAT,
          units_per_inner FLOAT,
          retailer_case_weight_kgs FLOAT,
          retailer_case_cube_m FLOAT,
          retailer_case_depth_m FLOAT,
          retailer_case_height_m FLOAT,
          retailer_case_width_m FLOAT,
          product_sub_range_code STRING,
          buying_master_pack DECIMAL(4,0),
          buying_status STRING,
          buy_in_pallet_layer_case STRING,
          product_grade STRING,
          cool_code STRING,
          cool_code_level STRING,
          australian_made_and_grown_flag STRING,
          slot_location_1 STRING,
          slot_location_1_area STRING,
          slot_location_2 STRING,
          slot_location_2_area STRING,
          alm_bonus_stock_flag STRING,
          wet_applicable_flag STRING,
          trade_show_only_flag STRING,
          slow_moving_product_flag STRING,
          temporary_product_code STRING,
          supplier_product_code STRING,
          substitute_product_code STRING,
          parent_product STRING,
          order_split_category_code STRING,
          metcash_item_type STRING,
          food_non_food_flag STRING,
          charge_through_product_flag STRING,
          contract_bottle_flag STRING,
          consumer_units_per_tradeable_unit STRING,
          receiving_limit_days DECIMAL(3,0),
          common_srp STRING,
          strata_margin STRING,
          total_stock_on_hand_in_cases FLOAT,
          total_stock_on_hand_in_units FLOAT,
          bus_pillar_cd STRING,
          created_batch_no DECIMAL(10,0),
          created_dt TIMESTAMP,
          created_by STRING,
          source_system_cd INT,
          final_product_code STRING,
          temporary_product_flag STRING,
          file_created_date TIMESTAMP,
          product_pack_size DECIMAL(4,0),
          storage_ti DECIMAL(2,0),
          storage_hi DECIMAL(2,0),
          supplier_ti DECIMAL(2,0),
          supplier_hi DECIMAL(2,0),
          cds_levy_per_unit FLOAT,
          despatch_limit_days DECIMAL(3,0),
          market_cost_per_retailer_case FLOAT,
          standard_cost_per_retailer_case FLOAT,
          new_line_base_srp FLOAT,
          qty_stock_on_hand_in_broken_cases DECIMAL(7,0),
          qty_stock_on_hand_in_cases DECIMAL(7,0),
          total_stock_on_hand_value FLOAT,
          units_per_pallet FLOAT,
          branch_active_flag STRING,
          updated_dt TIMESTAMP,
          stock_on_order_case_qty FLOAT,
          reserved_stock_qty FLOAT,
          deal_cost_amt FLOAT,
          duty_free_cost_amt FLOAT,
          retained_cost_amt FLOAT,
          ordering_unit_cd STRING,
          total_stock_on_order_case_value FLOAT,
          total_reserved_cost_value FLOAT,
          employee_cd STRING,
          fisc_year INT,
          duty_unit_tax_amount FLOAT,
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
    create or replace temporary view fct_inventory_fin__dbt_tmp as
SELECT
    DATE_SK                           AS date_sk,
    BRANCH_SK                         AS branch_sk,
    PRODUCT_SK                        AS product_sk,
    EMPLOYEE_SK                       AS employee_sk,
    SUPPLIER_SK                       AS supplier_sk,
    PK_HASH_SK                        AS pk_hash_sk,
    FISC_YEAR                         AS fisc_year,
    DUTY_UNIT_TAX_AMOUNT              AS duty_unit_tax_amount,
    P_YEAR                            AS p_year,
    P_MONTH                           AS p_month,
    DUTY_FREE_COST_AMT                AS duty_free_cost_amt,
    RETAINED_COST_AMT                 AS retained_cost_amt,
    ORDERING_UNIT_CD                  AS ordering_unit_cd,
    TOTAL_STOCK_ON_ORDER_CASE_VALUE   AS total_stock_on_order_case_value,
    TOTAL_RESERVED_COST_VALUE         AS total_reserved_cost_value,
    EMPLOYEE_CD                       AS employee_cd,
    UNITS_PER_PALLET                  AS units_per_pallet,
    BRANCH_ACTIVE_FLAG                AS branch_active_flag,
    UPDATED_DT                        AS updated_dt,
    STOCK_ON_ORDER_CASE_QTY           AS stock_on_order_case_qty,
    RESERVED_STOCK_QTY                AS reserved_stock_qty,
    DEAL_COST_AMT                     AS deal_cost_amt,
    MARKET_COST_PER_RETAILER_CASE     AS market_cost_per_retailer_case,
    STANDARD_COST_PER_RETAILER_CASE   AS standard_cost_per_retailer_case,
    NEW_LINE_BASE_SRP                 AS new_line_base_srp,
    QTY_STOCK_ON_HAND_IN_BROKEN_CASES AS qty_stock_on_hand_in_broken_cases,
    QTY_STOCK_ON_HAND_IN_CASES        AS qty_stock_on_hand_in_cases,
    TOTAL_STOCK_ON_HAND_VALUE         AS total_stock_on_hand_value,
    STORAGE_TI                        AS storage_ti,
    STORAGE_HI                        AS storage_hi,
    SUPPLIER_TI                       AS supplier_ti,
    SUPPLIER_HI                       AS supplier_hi,
    CDS_LEVY_PER_UNIT                 AS cds_levy_per_unit,
    DESPATCH_LIMIT_DAYS               AS despatch_limit_days,
    CREATED_BY                        AS created_by,
    SOURCE_SYSTEM_CD                  AS source_system_cd,
    FINAL_PRODUCT_CODE                AS final_product_code,
    TEMPORARY_PRODUCT_FLAG            AS temporary_product_flag,
    FILE_CREATED_DATE                 AS file_created_date,
    PRODUCT_PACK_SIZE                 AS product_pack_size,
    STRATA_MARGIN                     AS strata_margin,
    TOTAL_STOCK_ON_HAND_IN_CASES      AS total_stock_on_hand_in_cases,
    TOTAL_STOCK_ON_HAND_IN_UNITS      AS total_stock_on_hand_in_units,
    BUS_PILLAR_CD                     AS bus_pillar_cd,
    CREATED_BATCH_NO                  AS created_batch_no,
    CREATED_DT                        AS created_dt,
    FOOD_NON_FOOD_FLAG                AS food_non_food_flag,
    CHARGE_THROUGH_PRODUCT_FLAG       AS charge_through_product_flag,
    CONTRACT_BOTTLE_FLAG              AS contract_bottle_flag,
    CONSUMER_UNITS_PER_TRADEABLE_UNIT AS consumer_units_per_tradeable_unit,
    RECEIVING_LIMIT_DAYS              AS receiving_limit_days,
    COMMON_SRP                        AS common_srp,
    TEMPORARY_PRODUCT_CODE            AS temporary_product_code,
    SUPPLIER_PRODUCT_CODE             AS supplier_product_code,
    SUBSTITUTE_PRODUCT_CODE           AS substitute_product_code,
    PARENT_PRODUCT                    AS parent_product,
    ORDER_SPLIT_CATEGORY_CODE         AS order_split_category_code,
    METCASH_ITEM_TYPE                 AS metcash_item_type,
    SLOT_LOCATION_2                   AS slot_location_2,
    SLOT_LOCATION_2_AREA              AS slot_location_2_area,
    ALM_BONUS_STOCK_FLAG              AS alm_bonus_stock_flag,
    WET_APPLICABLE_FLAG               AS wet_applicable_flag,
    TRADE_SHOW_ONLY_FLAG              AS trade_show_only_flag,
    SLOW_MOVING_PRODUCT_FLAG          AS slow_moving_product_flag,
    PRODUCT_GRADE                     AS product_grade,
    COOL_CODE                         AS cool_code,
    COOL_CODE_LEVEL                   AS cool_code_level,
    AUSTRALIAN_MADE_AND_GROWN_FLAG    AS australian_made_and_grown_flag,
    SLOT_LOCATION_1                   AS slot_location_1,
    SLOT_LOCATION_1_AREA              AS slot_location_1_area,
    RETAILER_CASE_HEIGHT_M            AS retailer_case_height_m,
    RETAILER_CASE_WIDTH_M             AS retailer_case_width_m,
    PRODUCT_SUB_RANGE_CODE            AS product_sub_range_code,
    BUYING_MASTER_PACK                AS buying_master_pack,
    BUYING_STATUS                     AS buying_status,
    BUY_IN_PALLET_LAYER_CASE          AS buy_in_pallet_layer_case,
    UNITS_PER_RETAILER_CASE           AS units_per_retailer_case,
    UNITS_PER_OUTER                   AS units_per_outer,
    UNITS_PER_INNER                   AS units_per_inner,
    RETAILER_CASE_WEIGHT_KGS          AS retailer_case_weight_kgs,
    RETAILER_CASE_CUBE_M              AS retailer_case_cube_m,
    RETAILER_CASE_DEPTH_M             AS retailer_case_depth_m,
    RANDOM_WEIGHT_FLAG                AS random_weight_flag,
    CODE_DATED_FLAG                   AS code_dated_flag,
    PRIVATE_LABEL_CODE                AS private_label_code,
    PRODUCT_UNIT_SIZE                 AS product_unit_size,
    BROKEN_CASE_FLAG                  AS broken_case_flag,
    BROKEN_CASE_ORDER_MULTIPLE        AS broken_case_order_multiple,
    PRODUCT_CD                        AS product_cd,
    PRODUCT_STATUS_FLAG               AS product_status_flag,
    SUSPEND_DELETE_FLAG               AS suspend_delete_flag,
    DELETION_DATE                     AS deletion_date,
    DISCONTINUED_DATE                 AS discontinued_date,
    CATCH_WEIGHT_FLAG                 AS catch_weight_flag,
    BRANCH_NUM                        AS branch_num,
    ALM_WAREHOUSE_NUMBER              AS alm_warehouse_number,
    CONTRACT_WAREHOUSE_FLAG           AS contract_warehouse_flag,
    SUPPLIER_CD                       AS supplier_cd,
    SUB_VENDOR_CODE                   AS sub_vendor_code,
    STOCK_CONTROLLER_CODE             AS stock_controller_code
FROM
    lh_cdm_stg.HANA_FCT_INVENTORY_FIN
WHERE UPDATED_DT > (SELECT COALESCE(MAX(updated_dt), '1900-01-01') FROM lh_cdm_invtry.fct_inventory_fin)'''

for s in sql.split(';\n'):
    spark.sql(s)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


sql = '''
  merge into lh_cdm_invtry.fct_inventory_fin as DBT_INTERNAL_DEST
      using fct_inventory_fin__dbt_tmp as DBT_INTERNAL_SOURCE
      on 
                  DBT_INTERNAL_SOURCE.pk_hash_sk = DBT_INTERNAL_DEST.pk_hash_sk
      when matched then update set
            date_sk = DBT_INTERNAL_SOURCE.date_sk,
            branch_sk = DBT_INTERNAL_SOURCE.branch_sk,
            product_sk = DBT_INTERNAL_SOURCE.product_sk,
            employee_sk = DBT_INTERNAL_SOURCE.employee_sk,
            supplier_sk = DBT_INTERNAL_SOURCE.supplier_sk,
            pk_hash_sk = DBT_INTERNAL_SOURCE.pk_hash_sk,
            branch_num = DBT_INTERNAL_SOURCE.branch_num,
            alm_warehouse_number = DBT_INTERNAL_SOURCE.alm_warehouse_number,
            contract_warehouse_flag = DBT_INTERNAL_SOURCE.contract_warehouse_flag,
            supplier_cd = DBT_INTERNAL_SOURCE.supplier_cd,
            sub_vendor_code = DBT_INTERNAL_SOURCE.sub_vendor_code,
            stock_controller_code = DBT_INTERNAL_SOURCE.stock_controller_code,
            product_cd = DBT_INTERNAL_SOURCE.product_cd,
            product_status_flag = DBT_INTERNAL_SOURCE.product_status_flag,
            suspend_delete_flag = DBT_INTERNAL_SOURCE.suspend_delete_flag,
            deletion_date = DBT_INTERNAL_SOURCE.deletion_date,
            discontinued_date = DBT_INTERNAL_SOURCE.discontinued_date,
            catch_weight_flag = DBT_INTERNAL_SOURCE.catch_weight_flag,
            random_weight_flag = DBT_INTERNAL_SOURCE.random_weight_flag,
            code_dated_flag = DBT_INTERNAL_SOURCE.code_dated_flag,
            private_label_code = DBT_INTERNAL_SOURCE.private_label_code,
            product_unit_size = DBT_INTERNAL_SOURCE.product_unit_size,
            broken_case_flag = DBT_INTERNAL_SOURCE.broken_case_flag,
            broken_case_order_multiple = DBT_INTERNAL_SOURCE.broken_case_order_multiple,
            units_per_retailer_case = DBT_INTERNAL_SOURCE.units_per_retailer_case,
            units_per_outer = DBT_INTERNAL_SOURCE.units_per_outer,
            units_per_inner = DBT_INTERNAL_SOURCE.units_per_inner,
            retailer_case_weight_kgs = DBT_INTERNAL_SOURCE.retailer_case_weight_kgs,
            retailer_case_cube_m = DBT_INTERNAL_SOURCE.retailer_case_cube_m,
            retailer_case_depth_m = DBT_INTERNAL_SOURCE.retailer_case_depth_m,
            retailer_case_height_m = DBT_INTERNAL_SOURCE.retailer_case_height_m,
            retailer_case_width_m = DBT_INTERNAL_SOURCE.retailer_case_width_m,
            product_sub_range_code = DBT_INTERNAL_SOURCE.product_sub_range_code,
            buying_master_pack = DBT_INTERNAL_SOURCE.buying_master_pack,
            buying_status = DBT_INTERNAL_SOURCE.buying_status,
            buy_in_pallet_layer_case = DBT_INTERNAL_SOURCE.buy_in_pallet_layer_case,
            product_grade = DBT_INTERNAL_SOURCE.product_grade,
            cool_code = DBT_INTERNAL_SOURCE.cool_code,
            cool_code_level = DBT_INTERNAL_SOURCE.cool_code_level,
            australian_made_and_grown_flag = DBT_INTERNAL_SOURCE.australian_made_and_grown_flag,
            slot_location_1 = DBT_INTERNAL_SOURCE.slot_location_1,
            slot_location_1_area = DBT_INTERNAL_SOURCE.slot_location_1_area,
            slot_location_2 = DBT_INTERNAL_SOURCE.slot_location_2,
            slot_location_2_area = DBT_INTERNAL_SOURCE.slot_location_2_area,
            alm_bonus_stock_flag = DBT_INTERNAL_SOURCE.alm_bonus_stock_flag,
            wet_applicable_flag = DBT_INTERNAL_SOURCE.wet_applicable_flag,
            trade_show_only_flag = DBT_INTERNAL_SOURCE.trade_show_only_flag,
            slow_moving_product_flag = DBT_INTERNAL_SOURCE.slow_moving_product_flag,
            temporary_product_code = DBT_INTERNAL_SOURCE.temporary_product_code,
            supplier_product_code = DBT_INTERNAL_SOURCE.supplier_product_code,
            substitute_product_code = DBT_INTERNAL_SOURCE.substitute_product_code,
            parent_product = DBT_INTERNAL_SOURCE.parent_product,
            order_split_category_code = DBT_INTERNAL_SOURCE.order_split_category_code,
            metcash_item_type = DBT_INTERNAL_SOURCE.metcash_item_type,
            food_non_food_flag = DBT_INTERNAL_SOURCE.food_non_food_flag,
            charge_through_product_flag = DBT_INTERNAL_SOURCE.charge_through_product_flag,
            contract_bottle_flag = DBT_INTERNAL_SOURCE.contract_bottle_flag,
            consumer_units_per_tradeable_unit = DBT_INTERNAL_SOURCE.consumer_units_per_tradeable_unit,
            receiving_limit_days = DBT_INTERNAL_SOURCE.receiving_limit_days,
            common_srp = DBT_INTERNAL_SOURCE.common_srp,
            strata_margin = DBT_INTERNAL_SOURCE.strata_margin,
            total_stock_on_hand_in_cases = DBT_INTERNAL_SOURCE.total_stock_on_hand_in_cases,
            total_stock_on_hand_in_units = DBT_INTERNAL_SOURCE.total_stock_on_hand_in_units,
            bus_pillar_cd = DBT_INTERNAL_SOURCE.bus_pillar_cd,
            created_batch_no = DBT_INTERNAL_SOURCE.created_batch_no,
            created_dt = DBT_INTERNAL_SOURCE.created_dt,
            created_by = DBT_INTERNAL_SOURCE.created_by,
            source_system_cd = DBT_INTERNAL_SOURCE.source_system_cd,
            final_product_code = DBT_INTERNAL_SOURCE.final_product_code,
            temporary_product_flag = DBT_INTERNAL_SOURCE.temporary_product_flag,
            file_created_date = DBT_INTERNAL_SOURCE.file_created_date,
            product_pack_size = DBT_INTERNAL_SOURCE.product_pack_size,
            storage_ti = DBT_INTERNAL_SOURCE.storage_ti,
            storage_hi = DBT_INTERNAL_SOURCE.storage_hi,
            supplier_ti = DBT_INTERNAL_SOURCE.supplier_ti,
            supplier_hi = DBT_INTERNAL_SOURCE.supplier_hi,
            cds_levy_per_unit = DBT_INTERNAL_SOURCE.cds_levy_per_unit,
            despatch_limit_days = DBT_INTERNAL_SOURCE.despatch_limit_days,
            market_cost_per_retailer_case = DBT_INTERNAL_SOURCE.market_cost_per_retailer_case,
            standard_cost_per_retailer_case = DBT_INTERNAL_SOURCE.standard_cost_per_retailer_case,
            new_line_base_srp = DBT_INTERNAL_SOURCE.new_line_base_srp,
            qty_stock_on_hand_in_broken_cases = DBT_INTERNAL_SOURCE.qty_stock_on_hand_in_broken_cases,
            qty_stock_on_hand_in_cases = DBT_INTERNAL_SOURCE.qty_stock_on_hand_in_cases,
            total_stock_on_hand_value = DBT_INTERNAL_SOURCE.total_stock_on_hand_value,
            units_per_pallet = DBT_INTERNAL_SOURCE.units_per_pallet,
            branch_active_flag = DBT_INTERNAL_SOURCE.branch_active_flag,
            updated_dt = DBT_INTERNAL_SOURCE.updated_dt,
            stock_on_order_case_qty = DBT_INTERNAL_SOURCE.stock_on_order_case_qty,
            reserved_stock_qty = DBT_INTERNAL_SOURCE.reserved_stock_qty,
            deal_cost_amt = DBT_INTERNAL_SOURCE.deal_cost_amt,
            duty_free_cost_amt = DBT_INTERNAL_SOURCE.duty_free_cost_amt,
            retained_cost_amt = DBT_INTERNAL_SOURCE.retained_cost_amt,
            ordering_unit_cd = DBT_INTERNAL_SOURCE.ordering_unit_cd,
            total_stock_on_order_case_value = DBT_INTERNAL_SOURCE.total_stock_on_order_case_value,
            total_reserved_cost_value = DBT_INTERNAL_SOURCE.total_reserved_cost_value,
            employee_cd = DBT_INTERNAL_SOURCE.employee_cd,
            fisc_year = DBT_INTERNAL_SOURCE.fisc_year,
            duty_unit_tax_amount = DBT_INTERNAL_SOURCE.duty_unit_tax_amount,
            p_year = DBT_INTERNAL_SOURCE.p_year,
            p_month = DBT_INTERNAL_SOURCE.p_month
      when not matched then insert (date_sk, branch_sk, product_sk, employee_sk, supplier_sk, pk_hash_sk, branch_num, alm_warehouse_number, contract_warehouse_flag, supplier_cd, sub_vendor_code, stock_controller_code, product_cd, product_status_flag, suspend_delete_flag, deletion_date, discontinued_date, catch_weight_flag, random_weight_flag, code_dated_flag, private_label_code, product_unit_size, broken_case_flag, broken_case_order_multiple, units_per_retailer_case, units_per_outer, units_per_inner, retailer_case_weight_kgs, retailer_case_cube_m, retailer_case_depth_m, retailer_case_height_m, retailer_case_width_m, product_sub_range_code, buying_master_pack, buying_status, buy_in_pallet_layer_case, product_grade, cool_code, cool_code_level, australian_made_and_grown_flag, slot_location_1, slot_location_1_area, slot_location_2, slot_location_2_area, alm_bonus_stock_flag, wet_applicable_flag, trade_show_only_flag, slow_moving_product_flag, temporary_product_code, supplier_product_code, substitute_product_code, parent_product, order_split_category_code, metcash_item_type, food_non_food_flag, charge_through_product_flag, contract_bottle_flag, consumer_units_per_tradeable_unit, receiving_limit_days, common_srp, strata_margin, total_stock_on_hand_in_cases, total_stock_on_hand_in_units, bus_pillar_cd, created_batch_no, created_dt, created_by, source_system_cd, final_product_code, temporary_product_flag, file_created_date, product_pack_size, storage_ti, storage_hi, supplier_ti, supplier_hi, cds_levy_per_unit, despatch_limit_days, market_cost_per_retailer_case, standard_cost_per_retailer_case, new_line_base_srp, qty_stock_on_hand_in_broken_cases, qty_stock_on_hand_in_cases, total_stock_on_hand_value, units_per_pallet, branch_active_flag, updated_dt, stock_on_order_case_qty, reserved_stock_qty, deal_cost_amt, duty_free_cost_amt, retained_cost_amt, ordering_unit_cd, total_stock_on_order_case_value, total_reserved_cost_value, employee_cd, fisc_year, duty_unit_tax_amount, p_year, p_month)
      values (DBT_INTERNAL_SOURCE.date_sk, DBT_INTERNAL_SOURCE.branch_sk, DBT_INTERNAL_SOURCE.product_sk, DBT_INTERNAL_SOURCE.employee_sk, DBT_INTERNAL_SOURCE.supplier_sk, DBT_INTERNAL_SOURCE.pk_hash_sk, DBT_INTERNAL_SOURCE.branch_num, DBT_INTERNAL_SOURCE.alm_warehouse_number, DBT_INTERNAL_SOURCE.contract_warehouse_flag, DBT_INTERNAL_SOURCE.supplier_cd, DBT_INTERNAL_SOURCE.sub_vendor_code, DBT_INTERNAL_SOURCE.stock_controller_code, DBT_INTERNAL_SOURCE.product_cd, DBT_INTERNAL_SOURCE.product_status_flag, DBT_INTERNAL_SOURCE.suspend_delete_flag, DBT_INTERNAL_SOURCE.deletion_date, DBT_INTERNAL_SOURCE.discontinued_date, DBT_INTERNAL_SOURCE.catch_weight_flag, DBT_INTERNAL_SOURCE.random_weight_flag, DBT_INTERNAL_SOURCE.code_dated_flag, DBT_INTERNAL_SOURCE.private_label_code, DBT_INTERNAL_SOURCE.product_unit_size, DBT_INTERNAL_SOURCE.broken_case_flag, DBT_INTERNAL_SOURCE.broken_case_order_multiple, DBT_INTERNAL_SOURCE.units_per_retailer_case, DBT_INTERNAL_SOURCE.units_per_outer, DBT_INTERNAL_SOURCE.units_per_inner, DBT_INTERNAL_SOURCE.retailer_case_weight_kgs, DBT_INTERNAL_SOURCE.retailer_case_cube_m, DBT_INTERNAL_SOURCE.retailer_case_depth_m, DBT_INTERNAL_SOURCE.retailer_case_height_m, DBT_INTERNAL_SOURCE.retailer_case_width_m, DBT_INTERNAL_SOURCE.product_sub_range_code, DBT_INTERNAL_SOURCE.buying_master_pack, DBT_INTERNAL_SOURCE.buying_status, DBT_INTERNAL_SOURCE.buy_in_pallet_layer_case, DBT_INTERNAL_SOURCE.product_grade, DBT_INTERNAL_SOURCE.cool_code, DBT_INTERNAL_SOURCE.cool_code_level, DBT_INTERNAL_SOURCE.australian_made_and_grown_flag, DBT_INTERNAL_SOURCE.slot_location_1, DBT_INTERNAL_SOURCE.slot_location_1_area, DBT_INTERNAL_SOURCE.slot_location_2, DBT_INTERNAL_SOURCE.slot_location_2_area, DBT_INTERNAL_SOURCE.alm_bonus_stock_flag, DBT_INTERNAL_SOURCE.wet_applicable_flag, DBT_INTERNAL_SOURCE.trade_show_only_flag, DBT_INTERNAL_SOURCE.slow_moving_product_flag, DBT_INTERNAL_SOURCE.temporary_product_code, DBT_INTERNAL_SOURCE.supplier_product_code, DBT_INTERNAL_SOURCE.substitute_product_code, DBT_INTERNAL_SOURCE.parent_product, DBT_INTERNAL_SOURCE.order_split_category_code, DBT_INTERNAL_SOURCE.metcash_item_type, DBT_INTERNAL_SOURCE.food_non_food_flag, DBT_INTERNAL_SOURCE.charge_through_product_flag, DBT_INTERNAL_SOURCE.contract_bottle_flag, DBT_INTERNAL_SOURCE.consumer_units_per_tradeable_unit, DBT_INTERNAL_SOURCE.receiving_limit_days, DBT_INTERNAL_SOURCE.common_srp, DBT_INTERNAL_SOURCE.strata_margin, DBT_INTERNAL_SOURCE.total_stock_on_hand_in_cases, DBT_INTERNAL_SOURCE.total_stock_on_hand_in_units, DBT_INTERNAL_SOURCE.bus_pillar_cd, DBT_INTERNAL_SOURCE.created_batch_no, DBT_INTERNAL_SOURCE.created_dt, DBT_INTERNAL_SOURCE.created_by, DBT_INTERNAL_SOURCE.source_system_cd, DBT_INTERNAL_SOURCE.final_product_code, DBT_INTERNAL_SOURCE.temporary_product_flag, DBT_INTERNAL_SOURCE.file_created_date, DBT_INTERNAL_SOURCE.product_pack_size, DBT_INTERNAL_SOURCE.storage_ti, DBT_INTERNAL_SOURCE.storage_hi, DBT_INTERNAL_SOURCE.supplier_ti, DBT_INTERNAL_SOURCE.supplier_hi, DBT_INTERNAL_SOURCE.cds_levy_per_unit, DBT_INTERNAL_SOURCE.despatch_limit_days, DBT_INTERNAL_SOURCE.market_cost_per_retailer_case, DBT_INTERNAL_SOURCE.standard_cost_per_retailer_case, DBT_INTERNAL_SOURCE.new_line_base_srp, DBT_INTERNAL_SOURCE.qty_stock_on_hand_in_broken_cases, DBT_INTERNAL_SOURCE.qty_stock_on_hand_in_cases, DBT_INTERNAL_SOURCE.total_stock_on_hand_value, DBT_INTERNAL_SOURCE.units_per_pallet, DBT_INTERNAL_SOURCE.branch_active_flag, DBT_INTERNAL_SOURCE.updated_dt, DBT_INTERNAL_SOURCE.stock_on_order_case_qty, DBT_INTERNAL_SOURCE.reserved_stock_qty, DBT_INTERNAL_SOURCE.deal_cost_amt, DBT_INTERNAL_SOURCE.duty_free_cost_amt, DBT_INTERNAL_SOURCE.retained_cost_amt, DBT_INTERNAL_SOURCE.ordering_unit_cd, DBT_INTERNAL_SOURCE.total_stock_on_order_case_value, DBT_INTERNAL_SOURCE.total_reserved_cost_value, DBT_INTERNAL_SOURCE.employee_cd, DBT_INTERNAL_SOURCE.fisc_year, DBT_INTERNAL_SOURCE.duty_unit_tax_amount, DBT_INTERNAL_SOURCE.p_year, DBT_INTERNAL_SOURCE.p_month)'''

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
# MAGIC CREATE TABLE IF NOT EXISTS lh_cdm_invtry.fct_inventory_fin (
# MAGIC           date_sk BIGINT,
# MAGIC           branch_sk BIGINT,
# MAGIC           product_sk BIGINT,
# MAGIC           employee_sk BIGINT,
# MAGIC           supplier_sk BIGINT,
# MAGIC           pk_hash_sk STRING,
# MAGIC           branch_num STRING,
# MAGIC           alm_warehouse_number STRING,
# MAGIC           contract_warehouse_flag STRING,
# MAGIC           supplier_cd STRING,
# MAGIC           sub_vendor_code DECIMAL(3,0),
# MAGIC           stock_controller_code STRING,
# MAGIC           product_cd STRING,
# MAGIC           product_status_flag STRING,
# MAGIC           suspend_delete_flag STRING,
# MAGIC           deletion_date DECIMAL(8,0),
# MAGIC           discontinued_date DECIMAL(8,0),
# MAGIC           catch_weight_flag STRING,
# MAGIC           random_weight_flag STRING,
# MAGIC           code_dated_flag STRING,
# MAGIC           private_label_code STRING,
# MAGIC           product_unit_size STRING,
# MAGIC           broken_case_flag STRING,
# MAGIC           broken_case_order_multiple DECIMAL(5,0),
# MAGIC           units_per_retailer_case FLOAT,
# MAGIC           units_per_outer FLOAT,
# MAGIC           units_per_inner FLOAT,
# MAGIC           retailer_case_weight_kgs FLOAT,
# MAGIC           retailer_case_cube_m FLOAT,
# MAGIC           retailer_case_depth_m FLOAT,
# MAGIC           retailer_case_height_m FLOAT,
# MAGIC           retailer_case_width_m FLOAT,
# MAGIC           product_sub_range_code STRING,
# MAGIC           buying_master_pack DECIMAL(4,0),
# MAGIC           buying_status STRING,
# MAGIC           buy_in_pallet_layer_case STRING,
# MAGIC           product_grade STRING,
# MAGIC           cool_code STRING,
# MAGIC           cool_code_level STRING,
# MAGIC           australian_made_and_grown_flag STRING,
# MAGIC           slot_location_1 STRING,
# MAGIC           slot_location_1_area STRING,
# MAGIC           slot_location_2 STRING,
# MAGIC           slot_location_2_area STRING,
# MAGIC           alm_bonus_stock_flag STRING,
# MAGIC           wet_applicable_flag STRING,
# MAGIC           trade_show_only_flag STRING,
# MAGIC           slow_moving_product_flag STRING,
# MAGIC           temporary_product_code STRING,
# MAGIC           supplier_product_code STRING,
# MAGIC           substitute_product_code STRING,
# MAGIC           parent_product STRING,
# MAGIC           order_split_category_code STRING,
# MAGIC           metcash_item_type STRING,
# MAGIC           food_non_food_flag STRING,
# MAGIC           charge_through_product_flag STRING,
# MAGIC           contract_bottle_flag STRING,
# MAGIC           consumer_units_per_tradeable_unit STRING,
# MAGIC           receiving_limit_days DECIMAL(3,0),
# MAGIC           common_srp STRING,
# MAGIC           strata_margin STRING,
# MAGIC           total_stock_on_hand_in_cases FLOAT,
# MAGIC           total_stock_on_hand_in_units FLOAT,
# MAGIC           bus_pillar_cd STRING,
# MAGIC           created_batch_no DECIMAL(10,0),
# MAGIC           created_dt TIMESTAMP,
# MAGIC           created_by STRING,
# MAGIC           source_system_cd INT,
# MAGIC           final_product_code STRING,
# MAGIC           temporary_product_flag STRING,
# MAGIC           file_created_date TIMESTAMP,
# MAGIC           product_pack_size DECIMAL(4,0),
# MAGIC           storage_ti DECIMAL(2,0),
# MAGIC           storage_hi DECIMAL(2,0),
# MAGIC           supplier_ti DECIMAL(2,0),
# MAGIC           supplier_hi DECIMAL(2,0),
# MAGIC           cds_levy_per_unit FLOAT,
# MAGIC           despatch_limit_days DECIMAL(3,0),
# MAGIC           market_cost_per_retailer_case FLOAT,
# MAGIC           standard_cost_per_retailer_case FLOAT,
# MAGIC           new_line_base_srp FLOAT,
# MAGIC           qty_stock_on_hand_in_broken_cases DECIMAL(7,0),
# MAGIC           qty_stock_on_hand_in_cases DECIMAL(7,0),
# MAGIC           total_stock_on_hand_value FLOAT,
# MAGIC           units_per_pallet FLOAT,
# MAGIC           branch_active_flag STRING,
# MAGIC           updated_dt TIMESTAMP,
# MAGIC           stock_on_order_case_qty FLOAT,
# MAGIC           reserved_stock_qty FLOAT,
# MAGIC           deal_cost_amt FLOAT,
# MAGIC           duty_free_cost_amt FLOAT,
# MAGIC           retained_cost_amt FLOAT,
# MAGIC           ordering_unit_cd STRING,
# MAGIC           total_stock_on_order_case_value FLOAT,
# MAGIC           total_reserved_cost_value FLOAT,
# MAGIC           employee_cd STRING,
# MAGIC           fisc_year INT,
# MAGIC           duty_unit_tax_amount FLOAT,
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
# MAGIC     create or replace temporary view fct_inventory_fin__dbt_tmp as
# MAGIC SELECT
# MAGIC     DATE_SK                           AS date_sk,
# MAGIC     BRANCH_SK                         AS branch_sk,
# MAGIC     PRODUCT_SK                        AS product_sk,
# MAGIC     EMPLOYEE_SK                       AS employee_sk,
# MAGIC     SUPPLIER_SK                       AS supplier_sk,
# MAGIC     PK_HASH_SK                        AS pk_hash_sk,
# MAGIC     FISC_YEAR                         AS fisc_year,
# MAGIC     DUTY_UNIT_TAX_AMOUNT              AS duty_unit_tax_amount,
# MAGIC     P_YEAR                            AS p_year,
# MAGIC     P_MONTH                           AS p_month,
# MAGIC     DUTY_FREE_COST_AMT                AS duty_free_cost_amt,
# MAGIC     RETAINED_COST_AMT                 AS retained_cost_amt,
# MAGIC     ORDERING_UNIT_CD                  AS ordering_unit_cd,
# MAGIC     TOTAL_STOCK_ON_ORDER_CASE_VALUE   AS total_stock_on_order_case_value,
# MAGIC     TOTAL_RESERVED_COST_VALUE         AS total_reserved_cost_value,
# MAGIC     EMPLOYEE_CD                       AS employee_cd,
# MAGIC     UNITS_PER_PALLET                  AS units_per_pallet,
# MAGIC     BRANCH_ACTIVE_FLAG                AS branch_active_flag,
# MAGIC     UPDATED_DT                        AS updated_dt,
# MAGIC     STOCK_ON_ORDER_CASE_QTY           AS stock_on_order_case_qty,
# MAGIC     RESERVED_STOCK_QTY                AS reserved_stock_qty,
# MAGIC     DEAL_COST_AMT                     AS deal_cost_amt,
# MAGIC     MARKET_COST_PER_RETAILER_CASE     AS market_cost_per_retailer_case,
# MAGIC     STANDARD_COST_PER_RETAILER_CASE   AS standard_cost_per_retailer_case,
# MAGIC     NEW_LINE_BASE_SRP                 AS new_line_base_srp,
# MAGIC     QTY_STOCK_ON_HAND_IN_BROKEN_CASES AS qty_stock_on_hand_in_broken_cases,
# MAGIC     QTY_STOCK_ON_HAND_IN_CASES        AS qty_stock_on_hand_in_cases,
# MAGIC     TOTAL_STOCK_ON_HAND_VALUE         AS total_stock_on_hand_value,
# MAGIC     STORAGE_TI                        AS storage_ti,
# MAGIC     STORAGE_HI                        AS storage_hi,
# MAGIC     SUPPLIER_TI                       AS supplier_ti,
# MAGIC     SUPPLIER_HI                       AS supplier_hi,
# MAGIC     CDS_LEVY_PER_UNIT                 AS cds_levy_per_unit,
# MAGIC     DESPATCH_LIMIT_DAYS               AS despatch_limit_days,
# MAGIC     CREATED_BY                        AS created_by,
# MAGIC     SOURCE_SYSTEM_CD                  AS source_system_cd,
# MAGIC     FINAL_PRODUCT_CODE                AS final_product_code,
# MAGIC     TEMPORARY_PRODUCT_FLAG            AS temporary_product_flag,
# MAGIC     FILE_CREATED_DATE                 AS file_created_date,
# MAGIC     PRODUCT_PACK_SIZE                 AS product_pack_size,
# MAGIC     STRATA_MARGIN                     AS strata_margin,
# MAGIC     TOTAL_STOCK_ON_HAND_IN_CASES      AS total_stock_on_hand_in_cases,
# MAGIC     TOTAL_STOCK_ON_HAND_IN_UNITS      AS total_stock_on_hand_in_units,
# MAGIC     BUS_PILLAR_CD                     AS bus_pillar_cd,
# MAGIC     CREATED_BATCH_NO                  AS created_batch_no,
# MAGIC     CREATED_DT                        AS created_dt,
# MAGIC     FOOD_NON_FOOD_FLAG                AS food_non_food_flag,
# MAGIC     CHARGE_THROUGH_PRODUCT_FLAG       AS charge_through_product_flag,
# MAGIC     CONTRACT_BOTTLE_FLAG              AS contract_bottle_flag,
# MAGIC     CONSUMER_UNITS_PER_TRADEABLE_UNIT AS consumer_units_per_tradeable_unit,
# MAGIC     RECEIVING_LIMIT_DAYS              AS receiving_limit_days,
# MAGIC     COMMON_SRP                        AS common_srp,
# MAGIC     TEMPORARY_PRODUCT_CODE            AS temporary_product_code,
# MAGIC     SUPPLIER_PRODUCT_CODE             AS supplier_product_code,
# MAGIC     SUBSTITUTE_PRODUCT_CODE           AS substitute_product_code,
# MAGIC     PARENT_PRODUCT                    AS parent_product,
# MAGIC     ORDER_SPLIT_CATEGORY_CODE         AS order_split_category_code,
# MAGIC     METCASH_ITEM_TYPE                 AS metcash_item_type,
# MAGIC     SLOT_LOCATION_2                   AS slot_location_2,
# MAGIC     SLOT_LOCATION_2_AREA              AS slot_location_2_area,
# MAGIC     ALM_BONUS_STOCK_FLAG              AS alm_bonus_stock_flag,
# MAGIC     WET_APPLICABLE_FLAG               AS wet_applicable_flag,
# MAGIC     TRADE_SHOW_ONLY_FLAG              AS trade_show_only_flag,
# MAGIC     SLOW_MOVING_PRODUCT_FLAG          AS slow_moving_product_flag,
# MAGIC     PRODUCT_GRADE                     AS product_grade,
# MAGIC     COOL_CODE                         AS cool_code,
# MAGIC     COOL_CODE_LEVEL                   AS cool_code_level,
# MAGIC     AUSTRALIAN_MADE_AND_GROWN_FLAG    AS australian_made_and_grown_flag,
# MAGIC     SLOT_LOCATION_1                   AS slot_location_1,
# MAGIC     SLOT_LOCATION_1_AREA              AS slot_location_1_area,
# MAGIC     RETAILER_CASE_HEIGHT_M            AS retailer_case_height_m,
# MAGIC     RETAILER_CASE_WIDTH_M             AS retailer_case_width_m,
# MAGIC     PRODUCT_SUB_RANGE_CODE            AS product_sub_range_code,
# MAGIC     BUYING_MASTER_PACK                AS buying_master_pack,
# MAGIC     BUYING_STATUS                     AS buying_status,
# MAGIC     BUY_IN_PALLET_LAYER_CASE          AS buy_in_pallet_layer_case,
# MAGIC     UNITS_PER_RETAILER_CASE           AS units_per_retailer_case,
# MAGIC     UNITS_PER_OUTER                   AS units_per_outer,
# MAGIC     UNITS_PER_INNER                   AS units_per_inner,
# MAGIC     RETAILER_CASE_WEIGHT_KGS          AS retailer_case_weight_kgs,
# MAGIC     RETAILER_CASE_CUBE_M              AS retailer_case_cube_m,
# MAGIC     RETAILER_CASE_DEPTH_M             AS retailer_case_depth_m,
# MAGIC     RANDOM_WEIGHT_FLAG                AS random_weight_flag,
# MAGIC     CODE_DATED_FLAG                   AS code_dated_flag,
# MAGIC     PRIVATE_LABEL_CODE                AS private_label_code,
# MAGIC     PRODUCT_UNIT_SIZE                 AS product_unit_size,
# MAGIC     BROKEN_CASE_FLAG                  AS broken_case_flag,
# MAGIC     BROKEN_CASE_ORDER_MULTIPLE        AS broken_case_order_multiple,
# MAGIC     PRODUCT_CD                        AS product_cd,
# MAGIC     PRODUCT_STATUS_FLAG               AS product_status_flag,
# MAGIC     SUSPEND_DELETE_FLAG               AS suspend_delete_flag,
# MAGIC     DELETION_DATE                     AS deletion_date,
# MAGIC     DISCONTINUED_DATE                 AS discontinued_date,
# MAGIC     CATCH_WEIGHT_FLAG                 AS catch_weight_flag,
# MAGIC     BRANCH_NUM                        AS branch_num,
# MAGIC     ALM_WAREHOUSE_NUMBER              AS alm_warehouse_number,
# MAGIC     CONTRACT_WAREHOUSE_FLAG           AS contract_warehouse_flag,
# MAGIC     SUPPLIER_CD                       AS supplier_cd,
# MAGIC     SUB_VENDOR_CODE                   AS sub_vendor_code,
# MAGIC     STOCK_CONTROLLER_CODE             AS stock_controller_code
# MAGIC FROM
# MAGIC     lh_cdm_stg.HANA_FCT_INVENTORY_FIN
# MAGIC WHERE UPDATED_DT > (SELECT COALESCE(MAX(updated_dt), '1900-01-01') FROM lh_cdm_invtry.fct_inventory_fin)

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC   merge into lh_cdm_invtry.fct_inventory_fin as DBT_INTERNAL_DEST
# MAGIC       using fct_inventory_fin__dbt_tmp as DBT_INTERNAL_SOURCE
# MAGIC       on 
# MAGIC                   DBT_INTERNAL_SOURCE.pk_hash_sk = DBT_INTERNAL_DEST.pk_hash_sk
# MAGIC       when matched then update set
# MAGIC             date_sk = DBT_INTERNAL_SOURCE.date_sk,
# MAGIC             branch_sk = DBT_INTERNAL_SOURCE.branch_sk,
# MAGIC             product_sk = DBT_INTERNAL_SOURCE.product_sk,
# MAGIC             employee_sk = DBT_INTERNAL_SOURCE.employee_sk,
# MAGIC             supplier_sk = DBT_INTERNAL_SOURCE.supplier_sk,
# MAGIC             pk_hash_sk = DBT_INTERNAL_SOURCE.pk_hash_sk,
# MAGIC             branch_num = DBT_INTERNAL_SOURCE.branch_num,
# MAGIC             alm_warehouse_number = DBT_INTERNAL_SOURCE.alm_warehouse_number,
# MAGIC             contract_warehouse_flag = DBT_INTERNAL_SOURCE.contract_warehouse_flag,
# MAGIC             supplier_cd = DBT_INTERNAL_SOURCE.supplier_cd,
# MAGIC             sub_vendor_code = DBT_INTERNAL_SOURCE.sub_vendor_code,
# MAGIC             stock_controller_code = DBT_INTERNAL_SOURCE.stock_controller_code,
# MAGIC             product_cd = DBT_INTERNAL_SOURCE.product_cd,
# MAGIC             product_status_flag = DBT_INTERNAL_SOURCE.product_status_flag,
# MAGIC             suspend_delete_flag = DBT_INTERNAL_SOURCE.suspend_delete_flag,
# MAGIC             deletion_date = DBT_INTERNAL_SOURCE.deletion_date,
# MAGIC             discontinued_date = DBT_INTERNAL_SOURCE.discontinued_date,
# MAGIC             catch_weight_flag = DBT_INTERNAL_SOURCE.catch_weight_flag,
# MAGIC             random_weight_flag = DBT_INTERNAL_SOURCE.random_weight_flag,
# MAGIC             code_dated_flag = DBT_INTERNAL_SOURCE.code_dated_flag,
# MAGIC             private_label_code = DBT_INTERNAL_SOURCE.private_label_code,
# MAGIC             product_unit_size = DBT_INTERNAL_SOURCE.product_unit_size,
# MAGIC             broken_case_flag = DBT_INTERNAL_SOURCE.broken_case_flag,
# MAGIC             broken_case_order_multiple = DBT_INTERNAL_SOURCE.broken_case_order_multiple,
# MAGIC             units_per_retailer_case = DBT_INTERNAL_SOURCE.units_per_retailer_case,
# MAGIC             units_per_outer = DBT_INTERNAL_SOURCE.units_per_outer,
# MAGIC             units_per_inner = DBT_INTERNAL_SOURCE.units_per_inner,
# MAGIC             retailer_case_weight_kgs = DBT_INTERNAL_SOURCE.retailer_case_weight_kgs,
# MAGIC             retailer_case_cube_m = DBT_INTERNAL_SOURCE.retailer_case_cube_m,
# MAGIC             retailer_case_depth_m = DBT_INTERNAL_SOURCE.retailer_case_depth_m,
# MAGIC             retailer_case_height_m = DBT_INTERNAL_SOURCE.retailer_case_height_m,
# MAGIC             retailer_case_width_m = DBT_INTERNAL_SOURCE.retailer_case_width_m,
# MAGIC             product_sub_range_code = DBT_INTERNAL_SOURCE.product_sub_range_code,
# MAGIC             buying_master_pack = DBT_INTERNAL_SOURCE.buying_master_pack,
# MAGIC             buying_status = DBT_INTERNAL_SOURCE.buying_status,
# MAGIC             buy_in_pallet_layer_case = DBT_INTERNAL_SOURCE.buy_in_pallet_layer_case,
# MAGIC             product_grade = DBT_INTERNAL_SOURCE.product_grade,
# MAGIC             cool_code = DBT_INTERNAL_SOURCE.cool_code,
# MAGIC             cool_code_level = DBT_INTERNAL_SOURCE.cool_code_level,
# MAGIC             australian_made_and_grown_flag = DBT_INTERNAL_SOURCE.australian_made_and_grown_flag,
# MAGIC             slot_location_1 = DBT_INTERNAL_SOURCE.slot_location_1,
# MAGIC             slot_location_1_area = DBT_INTERNAL_SOURCE.slot_location_1_area,
# MAGIC             slot_location_2 = DBT_INTERNAL_SOURCE.slot_location_2,
# MAGIC             slot_location_2_area = DBT_INTERNAL_SOURCE.slot_location_2_area,
# MAGIC             alm_bonus_stock_flag = DBT_INTERNAL_SOURCE.alm_bonus_stock_flag,
# MAGIC             wet_applicable_flag = DBT_INTERNAL_SOURCE.wet_applicable_flag,
# MAGIC             trade_show_only_flag = DBT_INTERNAL_SOURCE.trade_show_only_flag,
# MAGIC             slow_moving_product_flag = DBT_INTERNAL_SOURCE.slow_moving_product_flag,
# MAGIC             temporary_product_code = DBT_INTERNAL_SOURCE.temporary_product_code,
# MAGIC             supplier_product_code = DBT_INTERNAL_SOURCE.supplier_product_code,
# MAGIC             substitute_product_code = DBT_INTERNAL_SOURCE.substitute_product_code,
# MAGIC             parent_product = DBT_INTERNAL_SOURCE.parent_product,
# MAGIC             order_split_category_code = DBT_INTERNAL_SOURCE.order_split_category_code,
# MAGIC             metcash_item_type = DBT_INTERNAL_SOURCE.metcash_item_type,
# MAGIC             food_non_food_flag = DBT_INTERNAL_SOURCE.food_non_food_flag,
# MAGIC             charge_through_product_flag = DBT_INTERNAL_SOURCE.charge_through_product_flag,
# MAGIC             contract_bottle_flag = DBT_INTERNAL_SOURCE.contract_bottle_flag,
# MAGIC             consumer_units_per_tradeable_unit = DBT_INTERNAL_SOURCE.consumer_units_per_tradeable_unit,
# MAGIC             receiving_limit_days = DBT_INTERNAL_SOURCE.receiving_limit_days,
# MAGIC             common_srp = DBT_INTERNAL_SOURCE.common_srp,
# MAGIC             strata_margin = DBT_INTERNAL_SOURCE.strata_margin,
# MAGIC             total_stock_on_hand_in_cases = DBT_INTERNAL_SOURCE.total_stock_on_hand_in_cases,
# MAGIC             total_stock_on_hand_in_units = DBT_INTERNAL_SOURCE.total_stock_on_hand_in_units,
# MAGIC             bus_pillar_cd = DBT_INTERNAL_SOURCE.bus_pillar_cd,
# MAGIC             created_batch_no = DBT_INTERNAL_SOURCE.created_batch_no,
# MAGIC             created_dt = DBT_INTERNAL_SOURCE.created_dt,
# MAGIC             created_by = DBT_INTERNAL_SOURCE.created_by,
# MAGIC             source_system_cd = DBT_INTERNAL_SOURCE.source_system_cd,
# MAGIC             final_product_code = DBT_INTERNAL_SOURCE.final_product_code,
# MAGIC             temporary_product_flag = DBT_INTERNAL_SOURCE.temporary_product_flag,
# MAGIC             file_created_date = DBT_INTERNAL_SOURCE.file_created_date,
# MAGIC             product_pack_size = DBT_INTERNAL_SOURCE.product_pack_size,
# MAGIC             storage_ti = DBT_INTERNAL_SOURCE.storage_ti,
# MAGIC             storage_hi = DBT_INTERNAL_SOURCE.storage_hi,
# MAGIC             supplier_ti = DBT_INTERNAL_SOURCE.supplier_ti,
# MAGIC             supplier_hi = DBT_INTERNAL_SOURCE.supplier_hi,
# MAGIC             cds_levy_per_unit = DBT_INTERNAL_SOURCE.cds_levy_per_unit,
# MAGIC             despatch_limit_days = DBT_INTERNAL_SOURCE.despatch_limit_days,
# MAGIC             market_cost_per_retailer_case = DBT_INTERNAL_SOURCE.market_cost_per_retailer_case,
# MAGIC             standard_cost_per_retailer_case = DBT_INTERNAL_SOURCE.standard_cost_per_retailer_case,
# MAGIC             new_line_base_srp = DBT_INTERNAL_SOURCE.new_line_base_srp,
# MAGIC             qty_stock_on_hand_in_broken_cases = DBT_INTERNAL_SOURCE.qty_stock_on_hand_in_broken_cases,
# MAGIC             qty_stock_on_hand_in_cases = DBT_INTERNAL_SOURCE.qty_stock_on_hand_in_cases,
# MAGIC             total_stock_on_hand_value = DBT_INTERNAL_SOURCE.total_stock_on_hand_value,
# MAGIC             units_per_pallet = DBT_INTERNAL_SOURCE.units_per_pallet,
# MAGIC             branch_active_flag = DBT_INTERNAL_SOURCE.branch_active_flag,
# MAGIC             updated_dt = DBT_INTERNAL_SOURCE.updated_dt,
# MAGIC             stock_on_order_case_qty = DBT_INTERNAL_SOURCE.stock_on_order_case_qty,
# MAGIC             reserved_stock_qty = DBT_INTERNAL_SOURCE.reserved_stock_qty,
# MAGIC             deal_cost_amt = DBT_INTERNAL_SOURCE.deal_cost_amt,
# MAGIC             duty_free_cost_amt = DBT_INTERNAL_SOURCE.duty_free_cost_amt,
# MAGIC             retained_cost_amt = DBT_INTERNAL_SOURCE.retained_cost_amt,
# MAGIC             ordering_unit_cd = DBT_INTERNAL_SOURCE.ordering_unit_cd,
# MAGIC             total_stock_on_order_case_value = DBT_INTERNAL_SOURCE.total_stock_on_order_case_value,
# MAGIC             total_reserved_cost_value = DBT_INTERNAL_SOURCE.total_reserved_cost_value,
# MAGIC             employee_cd = DBT_INTERNAL_SOURCE.employee_cd,
# MAGIC             fisc_year = DBT_INTERNAL_SOURCE.fisc_year,
# MAGIC             duty_unit_tax_amount = DBT_INTERNAL_SOURCE.duty_unit_tax_amount,
# MAGIC             p_year = DBT_INTERNAL_SOURCE.p_year,
# MAGIC             p_month = DBT_INTERNAL_SOURCE.p_month
# MAGIC       when not matched then insert (date_sk, branch_sk, product_sk, employee_sk, supplier_sk, pk_hash_sk, branch_num, alm_warehouse_number, contract_warehouse_flag, supplier_cd, sub_vendor_code, stock_controller_code, product_cd, product_status_flag, suspend_delete_flag, deletion_date, discontinued_date, catch_weight_flag, random_weight_flag, code_dated_flag, private_label_code, product_unit_size, broken_case_flag, broken_case_order_multiple, units_per_retailer_case, units_per_outer, units_per_inner, retailer_case_weight_kgs, retailer_case_cube_m, retailer_case_depth_m, retailer_case_height_m, retailer_case_width_m, product_sub_range_code, buying_master_pack, buying_status, buy_in_pallet_layer_case, product_grade, cool_code, cool_code_level, australian_made_and_grown_flag, slot_location_1, slot_location_1_area, slot_location_2, slot_location_2_area, alm_bonus_stock_flag, wet_applicable_flag, trade_show_only_flag, slow_moving_product_flag, temporary_product_code, supplier_product_code, substitute_product_code, parent_product, order_split_category_code, metcash_item_type, food_non_food_flag, charge_through_product_flag, contract_bottle_flag, consumer_units_per_tradeable_unit, receiving_limit_days, common_srp, strata_margin, total_stock_on_hand_in_cases, total_stock_on_hand_in_units, bus_pillar_cd, created_batch_no, created_dt, created_by, source_system_cd, final_product_code, temporary_product_flag, file_created_date, product_pack_size, storage_ti, storage_hi, supplier_ti, supplier_hi, cds_levy_per_unit, despatch_limit_days, market_cost_per_retailer_case, standard_cost_per_retailer_case, new_line_base_srp, qty_stock_on_hand_in_broken_cases, qty_stock_on_hand_in_cases, total_stock_on_hand_value, units_per_pallet, branch_active_flag, updated_dt, stock_on_order_case_qty, reserved_stock_qty, deal_cost_amt, duty_free_cost_amt, retained_cost_amt, ordering_unit_cd, total_stock_on_order_case_value, total_reserved_cost_value, employee_cd, fisc_year, duty_unit_tax_amount, p_year, p_month)
# MAGIC       values (DBT_INTERNAL_SOURCE.date_sk, DBT_INTERNAL_SOURCE.branch_sk, DBT_INTERNAL_SOURCE.product_sk, DBT_INTERNAL_SOURCE.employee_sk, DBT_INTERNAL_SOURCE.supplier_sk, DBT_INTERNAL_SOURCE.pk_hash_sk, DBT_INTERNAL_SOURCE.branch_num, DBT_INTERNAL_SOURCE.alm_warehouse_number, DBT_INTERNAL_SOURCE.contract_warehouse_flag, DBT_INTERNAL_SOURCE.supplier_cd, DBT_INTERNAL_SOURCE.sub_vendor_code, DBT_INTERNAL_SOURCE.stock_controller_code, DBT_INTERNAL_SOURCE.product_cd, DBT_INTERNAL_SOURCE.product_status_flag, DBT_INTERNAL_SOURCE.suspend_delete_flag, DBT_INTERNAL_SOURCE.deletion_date, DBT_INTERNAL_SOURCE.discontinued_date, DBT_INTERNAL_SOURCE.catch_weight_flag, DBT_INTERNAL_SOURCE.random_weight_flag, DBT_INTERNAL_SOURCE.code_dated_flag, DBT_INTERNAL_SOURCE.private_label_code, DBT_INTERNAL_SOURCE.product_unit_size, DBT_INTERNAL_SOURCE.broken_case_flag, DBT_INTERNAL_SOURCE.broken_case_order_multiple, DBT_INTERNAL_SOURCE.units_per_retailer_case, DBT_INTERNAL_SOURCE.units_per_outer, DBT_INTERNAL_SOURCE.units_per_inner, DBT_INTERNAL_SOURCE.retailer_case_weight_kgs, DBT_INTERNAL_SOURCE.retailer_case_cube_m, DBT_INTERNAL_SOURCE.retailer_case_depth_m, DBT_INTERNAL_SOURCE.retailer_case_height_m, DBT_INTERNAL_SOURCE.retailer_case_width_m, DBT_INTERNAL_SOURCE.product_sub_range_code, DBT_INTERNAL_SOURCE.buying_master_pack, DBT_INTERNAL_SOURCE.buying_status, DBT_INTERNAL_SOURCE.buy_in_pallet_layer_case, DBT_INTERNAL_SOURCE.product_grade, DBT_INTERNAL_SOURCE.cool_code, DBT_INTERNAL_SOURCE.cool_code_level, DBT_INTERNAL_SOURCE.australian_made_and_grown_flag, DBT_INTERNAL_SOURCE.slot_location_1, DBT_INTERNAL_SOURCE.slot_location_1_area, DBT_INTERNAL_SOURCE.slot_location_2, DBT_INTERNAL_SOURCE.slot_location_2_area, DBT_INTERNAL_SOURCE.alm_bonus_stock_flag, DBT_INTERNAL_SOURCE.wet_applicable_flag, DBT_INTERNAL_SOURCE.trade_show_only_flag, DBT_INTERNAL_SOURCE.slow_moving_product_flag, DBT_INTERNAL_SOURCE.temporary_product_code, DBT_INTERNAL_SOURCE.supplier_product_code, DBT_INTERNAL_SOURCE.substitute_product_code, DBT_INTERNAL_SOURCE.parent_product, DBT_INTERNAL_SOURCE.order_split_category_code, DBT_INTERNAL_SOURCE.metcash_item_type, DBT_INTERNAL_SOURCE.food_non_food_flag, DBT_INTERNAL_SOURCE.charge_through_product_flag, DBT_INTERNAL_SOURCE.contract_bottle_flag, DBT_INTERNAL_SOURCE.consumer_units_per_tradeable_unit, DBT_INTERNAL_SOURCE.receiving_limit_days, DBT_INTERNAL_SOURCE.common_srp, DBT_INTERNAL_SOURCE.strata_margin, DBT_INTERNAL_SOURCE.total_stock_on_hand_in_cases, DBT_INTERNAL_SOURCE.total_stock_on_hand_in_units, DBT_INTERNAL_SOURCE.bus_pillar_cd, DBT_INTERNAL_SOURCE.created_batch_no, DBT_INTERNAL_SOURCE.created_dt, DBT_INTERNAL_SOURCE.created_by, DBT_INTERNAL_SOURCE.source_system_cd, DBT_INTERNAL_SOURCE.final_product_code, DBT_INTERNAL_SOURCE.temporary_product_flag, DBT_INTERNAL_SOURCE.file_created_date, DBT_INTERNAL_SOURCE.product_pack_size, DBT_INTERNAL_SOURCE.storage_ti, DBT_INTERNAL_SOURCE.storage_hi, DBT_INTERNAL_SOURCE.supplier_ti, DBT_INTERNAL_SOURCE.supplier_hi, DBT_INTERNAL_SOURCE.cds_levy_per_unit, DBT_INTERNAL_SOURCE.despatch_limit_days, DBT_INTERNAL_SOURCE.market_cost_per_retailer_case, DBT_INTERNAL_SOURCE.standard_cost_per_retailer_case, DBT_INTERNAL_SOURCE.new_line_base_srp, DBT_INTERNAL_SOURCE.qty_stock_on_hand_in_broken_cases, DBT_INTERNAL_SOURCE.qty_stock_on_hand_in_cases, DBT_INTERNAL_SOURCE.total_stock_on_hand_value, DBT_INTERNAL_SOURCE.units_per_pallet, DBT_INTERNAL_SOURCE.branch_active_flag, DBT_INTERNAL_SOURCE.updated_dt, DBT_INTERNAL_SOURCE.stock_on_order_case_qty, DBT_INTERNAL_SOURCE.reserved_stock_qty, DBT_INTERNAL_SOURCE.deal_cost_amt, DBT_INTERNAL_SOURCE.duty_free_cost_amt, DBT_INTERNAL_SOURCE.retained_cost_amt, DBT_INTERNAL_SOURCE.ordering_unit_cd, DBT_INTERNAL_SOURCE.total_stock_on_order_case_value, DBT_INTERNAL_SOURCE.total_reserved_cost_value, DBT_INTERNAL_SOURCE.employee_cd, DBT_INTERNAL_SOURCE.fisc_year, DBT_INTERNAL_SOURCE.duty_unit_tax_amount, DBT_INTERNAL_SOURCE.p_year, DBT_INTERNAL_SOURCE.p_month)

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }
