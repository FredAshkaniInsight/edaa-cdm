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
        create or replace table lh_cdm_cmn.ref_itemcritical_fields
      as
SELECT
    SRC_FILE_NM              AS src_file_nm,
    DIVISION                 AS division,
    LOCATION                 AS location,
    WAREHOUSE                AS warehouse,
    PRODUCT_SK               AS product_sk,
    ITEM_NUMBER              AS item_number,
    ITEM_DESCRIPTION         AS item_description,
    ITEM_SIZE                AS item_size,
    PAYTO_VENDOR             AS payto_vendor,
    PAYTO_VENDOR_NAME        AS payto_vendor_name,
    BUYFROM_VENDOR           AS buyfrom_vendor,
    BUYFROM_VENDOR_NAME      AS buyfrom_vendor_name,
    SUB_VENDOR               AS sub_vendor,
    MLC                      AS mlc,
    MSC                      AS msc,
    CLASS_DESCRIPTION        AS class_description,
    COMMODITY_DESC           AS commodity_desc,
    SUB_COMMODITY_DESC       AS sub_commodity_desc,
    NATIONAL_CAT_MANAGER     AS national_cat_manager,
    STATE_CAT_MANAGER        AS state_cat_manager,
    INNER                    AS inner,
    APN                      AS apn,
    TUN                      AS tun,
    PLU_CODE                 AS plu_code,
    REGISTER_DEPARTMENT      AS register_department,
    BRAND_CODE               AS brand_code,
    PRIVATE_LABEL_CODE       AS private_label_code,
    SUNDRY_ITEM_CODE         AS sundry_item_code,
    ITEM_SUBRANGE            AS item_subrange,
    ITEM_SUBRANGE_DESC       AS item_subrange_desc,
    ITEM_PACK                AS item_pack,
    ITEM_MASTER_PACK         AS item_master_pack,
    LUC_SRP_PACK             AS luc_srp_pack,
    ITEM_STATUS              AS item_status,
    ACTIVE_RECORD_CODE       AS active_record_code,
    ALM_STATUS               AS alm_status,
    METCASH_ITEM_TYPE        AS metcash_item_type,
    ORDER_SPLIT_CATEGORY     AS order_split_category,
    DRY_CHILL_FROZEN_FLG     AS dry_chill_frozen_flg,
    TRADE_SHOW_ONLY_ITEM     AS trade_show_only_item,
    LEGACY_PRODUCT_GRADE     AS legacy_product_grade,
    ITEM_ALLOC_OVERRIDE      AS item_alloc_override,
    ALLOW_ZERO_COST          AS allow_zero_cost,
    VTTG_CODE                AS vttg_code,
    PROFORMA_COST            AS proforma_cost,
    MARKET_COST              AS market_cost,
    ACTUAL_COST              AS actual_cost,
    PO_LIST_COST             AS po_list_cost,
    CASE
        WHEN ACT_MKT_SPRD_CALC_CD = 'U' 
            THEN FORMAT_NUMBER(ACT_MKT_SPREAD_CALC, 4)
        ELSE concat(FORMAT_NUMBER(ACT_MKT_SPREAD_CALC * 100, 2), '%')
    END                      AS act_mkt_sprd_calc,
    ACT_MKT_SPRD_CALC_CD     AS act_mkt_sprd_calc_cd,
    GST_CODE                 AS gst_code,
    CONSUMER_GST_EXEMPT      AS consumer_gst_exempt,
    METCASH_LEVY_TYPE        AS metcash_levy_type,
    BROKEN_CASE_CODE         AS broken_case_code,
    BC_ORDER_MULTIPLE        AS bc_order_multiple,
    MAX_ORDER_QTY            AS max_order_qty,
    SOH_CASE_QTY             AS soh_case_qty,
    SOH_UNIT_QTY             AS soh_unit_qty,
    SLOT_LOCATION            AS slot_location,
    WAREHOUSE_AREA_ID        AS warehouse_area_id,
    NON_STOCK_FLAG           AS non_stock_flag,
    CATCH_WEIGHT_FLAG        AS catch_weight_flag,
    RANDOM_WEIGHT_FLAG       AS random_weight_flag,
    ITEM_WEIGHT              AS item_weight,
    OUTER_NET_WEIGHT         AS outer_net_weight,
    CASE
        WHEN BUYER_NUMBER IS NULL THEN '-'
        ELSE BUYER_NUMBER
    END                      AS buyer_number,
    STOCK_CONTROL_BUY_CD     AS stock_control_buy_cd,
    SLOW_MOVING_ITEM_FLG     AS slow_moving_item_flg,
    RATABLE_ITEM_FLAG        AS ratable_item_flag,
    DIST_FEE_CATAGORY        AS dist_fee_catagory,
    FRESH_FLAG               AS fresh_flag,
    TEMP_ITEM_NUMBER         AS temp_item_number,
    SUBSTITUTE_ITEM_NO       AS substitute_item_no,
    SECURITY_ITEM            AS security_item,
    PARENT_ITEM_NUMBER       AS parent_item_number,
    IMPORTED_GOODS           AS imported_goods,
    CODE_DATE                AS code_date,
    PACKED_ON_DATE_IND       AS packed_on_date_ind,
    INCREMENTAL_DAYS         AS incremental_days,
    MAX_SHELF_DAYS           AS max_shelf_days,
    RECEIVING_LIMIT          AS receiving_limit,
    DISPATCH_LIMIT           AS dispatch_limit,
    CIGS_SLEEVE_CONTENTS     AS cigs_sleeve_contents,
    UNIT_PRICING_REQUIRD     AS unit_pricing_requirrd,
    UNIT_PRICING_SIZE        AS unit_pricing_size,
    UNIT_OF_MEASURE          AS unit_of_measure,
    SUBCOMMODITY_UOM         AS subcommodity_uom,
    EXT_RANGING_FLAG         AS ext_ranging_flag,
    INV_SPLIT_CAT_CODE       AS inv_split_cat_code,
    AUS_MADE_AND_GROWN       AS aus_made_and_grown,
    NDC_ITEM_FLAG            AS ndc_item_flag,
    NDC_LIQUID_ITEM_FLAG     AS ndc_liquid_item_flag,
    BARGAIN_BUY_ITEM_FLG     AS bargain_buy_item_flg,
    ITEM_DELETE_DATE         AS item_delete_date,
    SPLIT_PACK_SUPPORT       AS split_pack_support,
    CONTAINER_DEP_ITEM       AS container_dep_item,
    CONSUMER_PACK_MAT        AS consumer_pack_mat,
    CON_PACK_MAT_DESC        AS con_pack_mat_desc,
    CON_UNITS_PER_INNER      AS con_units_per_inner,
    CDS_SUPPLIER_REGNNO      AS cds_supplier_regnno,
    CDS_CONTAINER_REGNNO     AS cds_container_regnno,
    CDS_LEVY                 AS cds_levy,
    CONTRACT_BOTTLE_FLG      AS contract_bottle_flg,
    EXTRACT_DATE             AS extract_date,
    CREATED_DT               AS created_dt,
    CREATED_BY               AS created_by,
    UPDATED_DT               AS updated_dt,
    UPDATED_BY               AS updated_by,
    REC_COUNTER              AS rec_counter
FROM
    lh_cdm_stg.PE_REPORT_K48
WHERE
    EXTRACT_DATE = (
        SELECT MAX(EXTRACT_DATE)
        FROM lh_cdm_stg.PE_REPORT_K48
    )
    AND PRODUCT_SK IS NOT NULL'''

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
# MAGIC         create or replace table lh_cdm_cmn.ref_itemcritical_fields
# MAGIC       as
# MAGIC SELECT
# MAGIC     SRC_FILE_NM              AS src_file_nm,
# MAGIC     DIVISION                 AS division,
# MAGIC     LOCATION                 AS location,
# MAGIC     WAREHOUSE                AS warehouse,
# MAGIC     PRODUCT_SK               AS product_sk,
# MAGIC     ITEM_NUMBER              AS item_number,
# MAGIC     ITEM_DESCRIPTION         AS item_description,
# MAGIC     ITEM_SIZE                AS item_size,
# MAGIC     PAYTO_VENDOR             AS payto_vendor,
# MAGIC     PAYTO_VENDOR_NAME        AS payto_vendor_name,
# MAGIC     BUYFROM_VENDOR           AS buyfrom_vendor,
# MAGIC     BUYFROM_VENDOR_NAME      AS buyfrom_vendor_name,
# MAGIC     SUB_VENDOR               AS sub_vendor,
# MAGIC     MLC                      AS mlc,
# MAGIC     MSC                      AS msc,
# MAGIC     CLASS_DESCRIPTION        AS class_description,
# MAGIC     COMMODITY_DESC           AS commodity_desc,
# MAGIC     SUB_COMMODITY_DESC       AS sub_commodity_desc,
# MAGIC     NATIONAL_CAT_MANAGER     AS national_cat_manager,
# MAGIC     STATE_CAT_MANAGER        AS state_cat_manager,
# MAGIC     INNER                    AS inner,
# MAGIC     APN                      AS apn,
# MAGIC     TUN                      AS tun,
# MAGIC     PLU_CODE                 AS plu_code,
# MAGIC     REGISTER_DEPARTMENT      AS register_department,
# MAGIC     BRAND_CODE               AS brand_code,
# MAGIC     PRIVATE_LABEL_CODE       AS private_label_code,
# MAGIC     SUNDRY_ITEM_CODE         AS sundry_item_code,
# MAGIC     ITEM_SUBRANGE            AS item_subrange,
# MAGIC     ITEM_SUBRANGE_DESC       AS item_subrange_desc,
# MAGIC     ITEM_PACK                AS item_pack,
# MAGIC     ITEM_MASTER_PACK         AS item_master_pack,
# MAGIC     LUC_SRP_PACK             AS luc_srp_pack,
# MAGIC     ITEM_STATUS              AS item_status,
# MAGIC     ACTIVE_RECORD_CODE       AS active_record_code,
# MAGIC     ALM_STATUS               AS alm_status,
# MAGIC     METCASH_ITEM_TYPE        AS metcash_item_type,
# MAGIC     ORDER_SPLIT_CATEGORY     AS order_split_category,
# MAGIC     DRY_CHILL_FROZEN_FLG     AS dry_chill_frozen_flg,
# MAGIC     TRADE_SHOW_ONLY_ITEM     AS trade_show_only_item,
# MAGIC     LEGACY_PRODUCT_GRADE     AS legacy_product_grade,
# MAGIC     ITEM_ALLOC_OVERRIDE      AS item_alloc_override,
# MAGIC     ALLOW_ZERO_COST          AS allow_zero_cost,
# MAGIC     VTTG_CODE                AS vttg_code,
# MAGIC     PROFORMA_COST            AS proforma_cost,
# MAGIC     MARKET_COST              AS market_cost,
# MAGIC     ACTUAL_COST              AS actual_cost,
# MAGIC     PO_LIST_COST             AS po_list_cost,
# MAGIC     CASE
# MAGIC         WHEN ACT_MKT_SPRD_CALC_CD = 'U' 
# MAGIC             THEN FORMAT_NUMBER(ACT_MKT_SPREAD_CALC, 4)
# MAGIC         ELSE concat(FORMAT_NUMBER(ACT_MKT_SPREAD_CALC * 100, 2), '%')
# MAGIC     END                      AS act_mkt_sprd_calc,
# MAGIC     ACT_MKT_SPRD_CALC_CD     AS act_mkt_sprd_calc_cd,
# MAGIC     GST_CODE                 AS gst_code,
# MAGIC     CONSUMER_GST_EXEMPT      AS consumer_gst_exempt,
# MAGIC     METCASH_LEVY_TYPE        AS metcash_levy_type,
# MAGIC     BROKEN_CASE_CODE         AS broken_case_code,
# MAGIC     BC_ORDER_MULTIPLE        AS bc_order_multiple,
# MAGIC     MAX_ORDER_QTY            AS max_order_qty,
# MAGIC     SOH_CASE_QTY             AS soh_case_qty,
# MAGIC     SOH_UNIT_QTY             AS soh_unit_qty,
# MAGIC     SLOT_LOCATION            AS slot_location,
# MAGIC     WAREHOUSE_AREA_ID        AS warehouse_area_id,
# MAGIC     NON_STOCK_FLAG           AS non_stock_flag,
# MAGIC     CATCH_WEIGHT_FLAG        AS catch_weight_flag,
# MAGIC     RANDOM_WEIGHT_FLAG       AS random_weight_flag,
# MAGIC     ITEM_WEIGHT              AS item_weight,
# MAGIC     OUTER_NET_WEIGHT         AS outer_net_weight,
# MAGIC     CASE
# MAGIC         WHEN BUYER_NUMBER IS NULL THEN '-'
# MAGIC         ELSE BUYER_NUMBER
# MAGIC     END                      AS buyer_number,
# MAGIC     STOCK_CONTROL_BUY_CD     AS stock_control_buy_cd,
# MAGIC     SLOW_MOVING_ITEM_FLG     AS slow_moving_item_flg,
# MAGIC     RATABLE_ITEM_FLAG        AS ratable_item_flag,
# MAGIC     DIST_FEE_CATAGORY        AS dist_fee_catagory,
# MAGIC     FRESH_FLAG               AS fresh_flag,
# MAGIC     TEMP_ITEM_NUMBER         AS temp_item_number,
# MAGIC     SUBSTITUTE_ITEM_NO       AS substitute_item_no,
# MAGIC     SECURITY_ITEM            AS security_item,
# MAGIC     PARENT_ITEM_NUMBER       AS parent_item_number,
# MAGIC     IMPORTED_GOODS           AS imported_goods,
# MAGIC     CODE_DATE                AS code_date,
# MAGIC     PACKED_ON_DATE_IND       AS packed_on_date_ind,
# MAGIC     INCREMENTAL_DAYS         AS incremental_days,
# MAGIC     MAX_SHELF_DAYS           AS max_shelf_days,
# MAGIC     RECEIVING_LIMIT          AS receiving_limit,
# MAGIC     DISPATCH_LIMIT           AS dispatch_limit,
# MAGIC     CIGS_SLEEVE_CONTENTS     AS cigs_sleeve_contents,
# MAGIC     UNIT_PRICING_REQUIRD     AS unit_pricing_requirrd,
# MAGIC     UNIT_PRICING_SIZE        AS unit_pricing_size,
# MAGIC     UNIT_OF_MEASURE          AS unit_of_measure,
# MAGIC     SUBCOMMODITY_UOM         AS subcommodity_uom,
# MAGIC     EXT_RANGING_FLAG         AS ext_ranging_flag,
# MAGIC     INV_SPLIT_CAT_CODE       AS inv_split_cat_code,
# MAGIC     AUS_MADE_AND_GROWN       AS aus_made_and_grown,
# MAGIC     NDC_ITEM_FLAG            AS ndc_item_flag,
# MAGIC     NDC_LIQUID_ITEM_FLAG     AS ndc_liquid_item_flag,
# MAGIC     BARGAIN_BUY_ITEM_FLG     AS bargain_buy_item_flg,
# MAGIC     ITEM_DELETE_DATE         AS item_delete_date,
# MAGIC     SPLIT_PACK_SUPPORT       AS split_pack_support,
# MAGIC     CONTAINER_DEP_ITEM       AS container_dep_item,
# MAGIC     CONSUMER_PACK_MAT        AS consumer_pack_mat,
# MAGIC     CON_PACK_MAT_DESC        AS con_pack_mat_desc,
# MAGIC     CON_UNITS_PER_INNER      AS con_units_per_inner,
# MAGIC     CDS_SUPPLIER_REGNNO      AS cds_supplier_regnno,
# MAGIC     CDS_CONTAINER_REGNNO     AS cds_container_regnno,
# MAGIC     CDS_LEVY                 AS cds_levy,
# MAGIC     CONTRACT_BOTTLE_FLG      AS contract_bottle_flg,
# MAGIC     EXTRACT_DATE             AS extract_date,
# MAGIC     CREATED_DT               AS created_dt,
# MAGIC     CREATED_BY               AS created_by,
# MAGIC     UPDATED_DT               AS updated_dt,
# MAGIC     UPDATED_BY               AS updated_by,
# MAGIC     REC_COUNTER              AS rec_counter
# MAGIC FROM
# MAGIC     lh_cdm_stg.PE_REPORT_K48
# MAGIC WHERE
# MAGIC     EXTRACT_DATE = (
# MAGIC         SELECT MAX(EXTRACT_DATE)
# MAGIC         FROM lh_cdm_stg.PE_REPORT_K48
# MAGIC     )
# MAGIC     AND PRODUCT_SK IS NOT NULL

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }
