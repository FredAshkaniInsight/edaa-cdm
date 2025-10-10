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
CREATE TABLE IF NOT EXISTS lh_cdm_margin.fct_sales_invoice_details (
          pk_hash_sk string,
          date_sk bigint,
          location_sk bigint,
          customer_sk bigint,
          item_sk bigint,
          vendor_sk bigint,
          dataareaid string,
          order_num string,
          line_sequence_num decimal(10,0),
          invoice_num string,
          invoice_line_num string,
          order_origin_cd string,
          inter_branch_typ string,
          promotion_price_ind string,
          cases_supplied_qty double,
          cost_case_rate double,
          extended_litreage_qty double,
          extended_weight_qty double,
          gross_case_xmt double,
          gross_ordered_qty double,
          nett_supplied_qty double,
          standard_sales_case_qty double,
          warehouse_sales_xmt double,
          standard_sales_unit_qty double,
          broken_case_flg string,
          invoice_pricing_dt timestamp,
          cigarette_sleeve_count_qty double,
          warehouse_cogs_xmt double,
          banner_group_cd string,
          extract_day_num decimal(10,0),
          fulfillment_cd string,
          fulfillment_dsc string,
          invoice_page_num string,
          invoice_typ string,
          item_type_cd string,
          order_typ string,
          original_order_typ string,
          original_product_cd string,
          parcel_buy_group_cd string,
          qda_bonus_stock_ind string,
          qda_level_cd string,
          src_fulfillment_cd string,
          substitue_product_cd string,
          underbond_sale_invoice_ind string,
          actual_deal_rate double,
          actual_group_allow_amt double,
          actual_price_override_amt double,
          actual_promotion_deal_amt double,
          actual_universal_deal_amt double,
          adjusted_qty double,
          available_deal_rate double,
          base_case_rate double,
          broken_load_xmt double,
          cch_vendor_xmt double,
          claim_vendor_xmt double,
          deli_weight_sh_qty double,
          duty_case_rate_amt double,
          duty_free_cost_case_rate_amt double,
          duty_per_lt_alcohol_rate_amt double,
          extended_milk_litreage_qty double,
          funded_claim_xmt double,
          gca_claimable_xmt double,
          gca_non_claimable_xmt double,
          duty_free_cost_xmt double,
          gross_case_rate double,
          group_allowance_amt double,
          margin_xmt double,
          milk_levy_xmt double,
          mpo_allowance_xmt double,
          units_per_case double,
          promo_retail_price double,
          qda_actual_amt double,
          qda_claimable_amt double,
          rebate_retail_unit_amt double,
          rebate_retail_unit_xmt double,
          recoverable_price_override_amt double,
          recoverable_promotion_deal_amt double,
          recoverable_universal_deal_amt double,
          retail_case_rate double,
          sco_allowance_xmt double,
          shorten_buy_income_xmt double,
          standard_cost_case_rate_amt double,
          standard_cost_xmt double,
          strata_markup_amt double,
          total_cost_xmt double,
          ullage_rebate_xmt double,
          ullage_allowance_xmt double,
          unfunded_claim_xmt double,
          vendor_price_match_xmt double,
          wholesale_price_amt double,
          warehouse_sales_fee_xmt double,
          standard_units_per_case double,
          internal_sales_ind string,
          cds_item_ind string,
          prod_mat_cd string,
          prod_mat_nm string,
          consumer_unit_qty int,
          price_override_amt double,
          price_override_cd string,
          deleted_flg string,
          orig_ordered_qty double,
          wet_amt double,
          gst_amt double,
          luc_excl_gst_xmt double,
          fisc_year int,
          hist_contract_bottler_flg string,
          cust_account string,
          invoice_line_number decimal(10,0),
          memo_code string,
          item_substitute_flag string,
          order_number_line decimal(10,0),
          category_code string,
          order_pricing_code string,
          extended_catch_weight double,
          order_line_amount double,
          invoice_amount double,
          extended_non_inventory_sales double,
          is_bonus_item string,
          met_credit_check_sales_order string,
          met_sales_order_type string,
          normal_price double,
          claim_amount double,
          sales_created_by string,
          sales_created_date_time timestamp,
          currency_code string,
          customer_ref string,
          customer_po_ref string,
          dataarea_id string,
          event_id string,
          inter_company_posted int,
          inter_company_purch_id string,
          met_route string,
          met_route_stop int,
          sales_modified_by string,
          sales_rep_name string,
          order_processing_status string,
          sales_responsible_id string,
          receipt_date_confirmed timestamp,
          receipt_date_requested timestamp,
          sales_name string,
          sales_status string,
          shipping_date_confirmed timestamp,
          shipping_date_requested timestamp,
          discount_amount double,
          unit_price double,
          qty_ordered double,
          sales_unit string,
          sales_unit_weight double,
          sold_units_sales_order double,
          tax_item_group string,
          invoice_created_date_time timestamp,
          transfer_order_number string,
          substitution_code int,
          wet_xmt double,
          gst_xmt double,
          gst_rate double,
          wet_rate double,
          header_line_charges double,
          line_charge double,
          extended_gross_sales double,
          sink_modified_on timestamp,
          created_dt timestamp,
          updated_dt timestamp,
          created_batch_no int,
          created_by string,
          updated_batch_no int,
          updated_by string,
          source_system_cd int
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
    create or replace temporary view fct_sales_invoice_details__dbt_tmp as
WITH wm AS (
    SELECT
        COALESCE(
            MAX(CASE WHEN source_system_cd <> 20 THEN created_dt END),
            TIMESTAMP('1900-01-01')
        ) AS wm_hana_created_dt,
        COALESCE(
            MAX(CASE WHEN source_system_cd = 20 THEN sink_modified_on END),
            TIMESTAMP('1900-01-01')
        ) AS wm_d365_sink_mod
    FROM lh_cdm_margin.fct_sales_invoice_details
),
fct_sales_invoice_line_item AS (
    SELECT *
    FROM lh_cdm_stg.HANA_FCT_SALES_INVOICE_LINE_ITEM
    WHERE created_dt > (SELECT wm_hana_created_dt FROM wm)
),
d365_fct_sales_invoice_line_item AS (
    SELECT *
    FROM lh_cdm_int.fct_sales_invoice_details_d365
    WHERE sink_modified_on > (SELECT wm_d365_sink_mod FROM wm)
)
SELECT 
    pk_hash_sk,
    date_sk,
    branch_sk AS location_sk,
    customer_sk,
    product_sk AS item_sk,
    supplier_sk AS vendor_sk,
    NULL AS dataareaid,
    order_num,
    line_sequence_num,
    invoice_num,
    invoice_line_num,
    order_origin_cd,
    inter_branch_typ,
    promotion_price_ind,
    cases_supplied_qty,
    cost_case_rate,
    extended_litreage_qty,
    extended_weight_qty,
    gross_case_xmt,
    gross_ordered_qty,
    nett_supplied_qty,
    standard_sales_case_qty,
    warehouse_sales_xmt,
    standard_sales_unit_qty,
    broken_case_flg,
    invoice_pricing_dt,
    cigarette_sleeve_count_qty,
    warehouse_cogs_xmt,
    banner_group_cd,
    extract_day_num,
    fulfillment_cd,
    fulfillment_dsc,
    invoice_page_num,
    invoice_typ,
    item_type_cd,
    order_typ,
    original_order_typ,
    original_product_cd,
    parcel_buy_group_cd,
    qda_bonus_stock_ind,
    qda_level_cd,
    src_fulfillment_cd,
    substitue_product_cd,
    underbond_sale_invoice_ind,
    actual_deal_rate,
    actual_group_allow_amt,
    actual_price_override_amt,
    actual_promotion_deal_amt,
    actual_universal_deal_amt,
    adjusted_qty,
    available_deal_rate,
    base_case_rate,
    broken_load_xmt,
    cch_vendor_xmt,
    claim_vendor_xmt,
    deli_weight_sh_qty,
    duty_case_rate_amt,
    duty_free_cost_case_rate_amt,
    duty_per_lt_alcohol_rate_amt,
    extended_milk_litreage_qty,
    funded_claim_xmt,
    gca_claimable_xmt,
    gca_non_claimable_xmt,
    duty_free_cost_xmt,
    gross_case_rate,
    group_allowance_amt,
    margin_xmt,
    milk_levy_xmt,
    mpo_allowance_xmt,
    units_per_case,
    promo_retail_price,
    qda_actual_amt,
    qda_claimable_amt,
    rebate_retail_unit_amt,
    rebate_retail_unit_xmt,
    recoverable_price_override_amt,
    recoverable_promotion_deal_amt,
    recoverable_universal_deal_amt,
    retail_case_rate,
    sco_allowance_xmt,
    shorten_buy_income_xmt,
    standard_cost_case_rate_amt,
    standard_cost_xmt,
    strata_markup_amt,
    total_cost_xmt,
    ullage_rebate_xmt,
    ullage_allowance_xmt,
    unfunded_claim_xmt,
    vendor_price_match_xmt,
    wholesale_price_amt,
    warehouse_sales_fee_xmt,
    standard_units_per_case,
    internal_sales_ind,
    cds_item_ind,
    prod_mat_cd,
    prod_mat_nm,
    consumer_unit_qty,
    price_override_amt,
    price_override_cd,
    deleted_flg,
    orig_ordered_qty,
    wet_amt,
    gst_amt,
    luc_excl_gst_xmt,
    fisc_year,
    hist_contract_bottler_flg,
    wet_xmt,
    gst_xmt,
    NULL AS cust_account,
    NULL AS invoice_line_number,
    NULL AS memo_code,
    NULL AS item_substitute_flag,
    NULL AS order_number_line,
    NULL AS category_code,
    NULL AS order_pricing_code,
    NULL AS extended_catch_weight,
    NULL AS order_line_amount,
    NULL AS invoice_amount,
    NULL AS extended_non_inventory_sales,
    NULL AS is_bonus_item,
    NULL AS met_credit_check_sales_order,
    NULL AS met_sales_order_type,
    NULL AS normal_price,
    NULL AS claim_amount,
    NULL AS sales_created_by,
    NULL AS sales_created_date_time,
    NULL AS currency_code,
    NULL AS customer_ref,
    NULL AS customer_po_ref,
    NULL AS dataarea_id,
    NULL AS event_id,
    NULL AS inter_company_posted,
    NULL AS inter_company_purch_id,
    NULL AS met_route,
    NULL AS met_route_stop,
    NULL AS sales_modified_by,
    NULL AS sales_rep_name,
    NULL AS order_processing_status,
    NULL AS sales_responsible_id,
    NULL AS receipt_date_confirmed,
    NULL AS receipt_date_requested,
    NULL AS sales_name,
    NULL AS sales_status,
    NULL AS shipping_date_confirmed,
    NULL AS shipping_date_requested,
    NULL AS discount_amount,
    NULL AS unit_price,
    NULL AS qty_ordered,
    NULL AS sales_unit,
    NULL AS sales_unit_weight,
    NULL AS sold_units_sales_order,
    NULL AS tax_item_group,
    NULL AS invoice_created_date_time,
    NULL AS transfer_order_number,
    NULL AS substitution_code,
    NULL AS gst_rate,
    NULL AS wet_rate,
    NULL AS header_line_charges,
    NULL AS line_charge,
    NULL AS extended_gross_sales,
    CAST(NULL AS TIMESTAMP) AS sink_modified_on,
    created_dt,
    updated_dt,
    created_batch_no,
    created_by,
    updated_batch_no,
    updated_by,
    source_system_cd
FROM fct_sales_invoice_line_item
UNION ALL
SELECT 
    pk_hash_sk,
    date_sk,
    location_sk,
    customer_sk,
    item_sk,
    vendor_sk,
    dataareaid,
    order_num,
    line_sequence_num,
    invoice_num,
    invoice_line_num,
    order_origin_cd,
    inter_branch_typ,
    promotion_price_ind,
    cases_supplied_qty,
    cost_case_rate,
    extended_litreage_qty,
    extended_weight_qty,
    gross_case_xmt,
    gross_ordered_qty,
    nett_supplied_qty,
    standard_sales_case_qty,
    warehouse_sales_xmt,
    standard_sales_unit_qty,
    broken_case_flg,
    invoice_pricing_dt,
    cigarette_sleeve_count_qty,
    warehouse_cogs_xmt,
    banner_group_cd,
    extract_day_num,
    fulfillment_cd,
    fulfillment_dsc,
    invoice_page_num,
    invoice_typ,
    item_type_cd,
    order_typ,
    original_order_typ,
    original_product_cd,
    parcel_buy_group_cd,
    qda_bonus_stock_ind,
    qda_level_cd,
    src_fulfillment_cd,
    substitue_product_cd,
    underbond_sale_invoice_ind,
    actual_deal_rate,
    actual_group_allow_amt,
    actual_price_override_amt,
    actual_promotion_deal_amt,
    actual_universal_deal_amt,
    adjusted_qty,
    available_deal_rate,
    base_case_rate,
    broken_load_xmt,
    cch_vendor_xmt,
    claim_vendor_xmt,
    deli_weight_sh_qty,
    duty_case_rate_amt,
    duty_free_cost_case_rate_amt,
    duty_per_lt_alcohol_rate_amt,
    extended_milk_litreage_qty,
    funded_claim_xmt,
    gca_claimable_xmt,
    gca_non_claimable_xmt,
    duty_free_cost_xmt,
    gross_case_rate,
    group_allowance_amt,
    margin_xmt,
    milk_levy_xmt,
    mpo_allowance_xmt,
    units_per_case,
    promo_retail_price,
    qda_actual_amt,
    qda_claimable_amt,
    rebate_retail_unit_amt,
    rebate_retail_unit_xmt,
    recoverable_price_override_amt,
    recoverable_promotion_deal_amt,
    recoverable_universal_deal_amt,
    retail_case_rate,
    sco_allowance_xmt,
    shorten_buy_income_xmt,
    standard_cost_case_rate_amt,
    standard_cost_xmt,
    strata_markup_amt,
    total_cost_xmt,
    ullage_rebate_xmt,
    ullage_allowance_xmt,
    unfunded_claim_xmt,
    vendor_price_match_xmt,
    wholesale_price_amt,
    warehouse_sales_fee_xmt,
    standard_units_per_case,
    internal_sales_ind,
    cds_item_ind,
    prod_mat_cd,
    prod_mat_nm,
    consumer_unit_qty,
    price_override_amt,
    price_override_cd,
    deleted_flg,
    orig_ordered_qty,
    wet_amt,
    gst_amt,
    luc_excl_gst_xmt,
    fisc_year,
    hist_contract_bottler_flg,
    wet_xmt,
    gst_xmt,
    cust_account,
    invoice_line_number,
    memo_code,
    item_substitute_flag,
    order_number_line,
    category_code,
    order_pricing_code,
    extended_catch_weight,
    order_line_amount,
    invoice_amount,
    extended_non_inventory_sales,
    is_bonus_item,
    met_credit_check_sales_order,
    met_sales_order_type,
    normal_price,
    claim_amount,
    sales_created_by,
    sales_created_date_time,
    currency_code,
    customer_ref,
    customer_po_ref,
    dataarea_id,
    event_id,
    inter_company_posted,
    inter_company_purch_id,
    met_route,
    met_route_stop,
    sales_modified_by,
    sales_rep_name,
    order_processing_status,
    sales_responsible_id,
    receipt_date_confirmed,
    receipt_date_requested,
    sales_name,
    sales_status,
    shipping_date_confirmed,
    shipping_date_requested,
    discount_amount,
    unit_price,
    qty_ordered,
    sales_unit,
    sales_unit_weight,
    sold_units_sales_order,
    tax_item_group,
    invoice_created_date_time,
    transfer_order_number,
    substitution_code,
    gst_rate,
    wet_rate,
    header_line_charges,
    line_charge,
    extended_gross_sales,
    sink_modified_on,
    created_dt,
    updated_dt,
    created_batch_no,
    created_by,
    updated_batch_no,
    updated_by,
    source_system_cd
FROM d365_fct_sales_invoice_line_item'''

for s in sql.split(';\n'):
    spark.sql(s)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


sql = '''
    insert into table lh_cdm_margin.fct_sales_invoice_details (pk_hash_sk, date_sk, location_sk, customer_sk, item_sk, vendor_sk, dataareaid, order_num, line_sequence_num, invoice_num, invoice_line_num, order_origin_cd, inter_branch_typ, promotion_price_ind, cases_supplied_qty, cost_case_rate, extended_litreage_qty, extended_weight_qty, gross_case_xmt, gross_ordered_qty, nett_supplied_qty, standard_sales_case_qty, warehouse_sales_xmt, standard_sales_unit_qty, broken_case_flg, invoice_pricing_dt, cigarette_sleeve_count_qty, warehouse_cogs_xmt, banner_group_cd, extract_day_num, fulfillment_cd, fulfillment_dsc, invoice_page_num, invoice_typ, item_type_cd, order_typ, original_order_typ, original_product_cd, parcel_buy_group_cd, qda_bonus_stock_ind, qda_level_cd, src_fulfillment_cd, substitue_product_cd, underbond_sale_invoice_ind, actual_deal_rate, actual_group_allow_amt, actual_price_override_amt, actual_promotion_deal_amt, actual_universal_deal_amt, adjusted_qty, available_deal_rate, base_case_rate, broken_load_xmt, cch_vendor_xmt, claim_vendor_xmt, deli_weight_sh_qty, duty_case_rate_amt, duty_free_cost_case_rate_amt, duty_per_lt_alcohol_rate_amt, extended_milk_litreage_qty, funded_claim_xmt, gca_claimable_xmt, gca_non_claimable_xmt, duty_free_cost_xmt, gross_case_rate, group_allowance_amt, margin_xmt, milk_levy_xmt, mpo_allowance_xmt, units_per_case, promo_retail_price, qda_actual_amt, qda_claimable_amt, rebate_retail_unit_amt, rebate_retail_unit_xmt, recoverable_price_override_amt, recoverable_promotion_deal_amt, recoverable_universal_deal_amt, retail_case_rate, sco_allowance_xmt, shorten_buy_income_xmt, standard_cost_case_rate_amt, standard_cost_xmt, strata_markup_amt, total_cost_xmt, ullage_rebate_xmt, ullage_allowance_xmt, unfunded_claim_xmt, vendor_price_match_xmt, wholesale_price_amt, warehouse_sales_fee_xmt, standard_units_per_case, internal_sales_ind, cds_item_ind, prod_mat_cd, prod_mat_nm, consumer_unit_qty, price_override_amt, price_override_cd, deleted_flg, orig_ordered_qty, wet_amt, gst_amt, luc_excl_gst_xmt, fisc_year, hist_contract_bottler_flg, cust_account, invoice_line_number, memo_code, item_substitute_flag, order_number_line, category_code, order_pricing_code, extended_catch_weight, order_line_amount, invoice_amount, extended_non_inventory_sales, is_bonus_item, met_credit_check_sales_order, met_sales_order_type, normal_price, claim_amount, sales_created_by, sales_created_date_time, currency_code, customer_ref, customer_po_ref, dataarea_id, event_id, inter_company_posted, inter_company_purch_id, met_route, met_route_stop, sales_modified_by, sales_rep_name, order_processing_status, sales_responsible_id, receipt_date_confirmed, receipt_date_requested, sales_name, sales_status, shipping_date_confirmed, shipping_date_requested, discount_amount, unit_price, qty_ordered, sales_unit, sales_unit_weight, sold_units_sales_order, tax_item_group, invoice_created_date_time, transfer_order_number, substitution_code, wet_xmt, gst_xmt, gst_rate, wet_rate, header_line_charges, line_charge, extended_gross_sales, sink_modified_on, created_dt, updated_dt, created_batch_no, created_by, updated_batch_no, updated_by, source_system_cd)
    select pk_hash_sk, date_sk, location_sk, customer_sk, item_sk, vendor_sk, dataareaid, order_num, line_sequence_num, invoice_num, invoice_line_num, order_origin_cd, inter_branch_typ, promotion_price_ind, cases_supplied_qty, cost_case_rate, extended_litreage_qty, extended_weight_qty, gross_case_xmt, gross_ordered_qty, nett_supplied_qty, standard_sales_case_qty, warehouse_sales_xmt, standard_sales_unit_qty, broken_case_flg, invoice_pricing_dt, cigarette_sleeve_count_qty, warehouse_cogs_xmt, banner_group_cd, extract_day_num, fulfillment_cd, fulfillment_dsc, invoice_page_num, invoice_typ, item_type_cd, order_typ, original_order_typ, original_product_cd, parcel_buy_group_cd, qda_bonus_stock_ind, qda_level_cd, src_fulfillment_cd, substitue_product_cd, underbond_sale_invoice_ind, actual_deal_rate, actual_group_allow_amt, actual_price_override_amt, actual_promotion_deal_amt, actual_universal_deal_amt, adjusted_qty, available_deal_rate, base_case_rate, broken_load_xmt, cch_vendor_xmt, claim_vendor_xmt, deli_weight_sh_qty, duty_case_rate_amt, duty_free_cost_case_rate_amt, duty_per_lt_alcohol_rate_amt, extended_milk_litreage_qty, funded_claim_xmt, gca_claimable_xmt, gca_non_claimable_xmt, duty_free_cost_xmt, gross_case_rate, group_allowance_amt, margin_xmt, milk_levy_xmt, mpo_allowance_xmt, units_per_case, promo_retail_price, qda_actual_amt, qda_claimable_amt, rebate_retail_unit_amt, rebate_retail_unit_xmt, recoverable_price_override_amt, recoverable_promotion_deal_amt, recoverable_universal_deal_amt, retail_case_rate, sco_allowance_xmt, shorten_buy_income_xmt, standard_cost_case_rate_amt, standard_cost_xmt, strata_markup_amt, total_cost_xmt, ullage_rebate_xmt, ullage_allowance_xmt, unfunded_claim_xmt, vendor_price_match_xmt, wholesale_price_amt, warehouse_sales_fee_xmt, standard_units_per_case, internal_sales_ind, cds_item_ind, prod_mat_cd, prod_mat_nm, consumer_unit_qty, price_override_amt, price_override_cd, deleted_flg, orig_ordered_qty, wet_amt, gst_amt, luc_excl_gst_xmt, fisc_year, hist_contract_bottler_flg, cust_account, invoice_line_number, memo_code, item_substitute_flag, order_number_line, category_code, order_pricing_code, extended_catch_weight, order_line_amount, invoice_amount, extended_non_inventory_sales, is_bonus_item, met_credit_check_sales_order, met_sales_order_type, normal_price, claim_amount, sales_created_by, sales_created_date_time, currency_code, customer_ref, customer_po_ref, dataarea_id, event_id, inter_company_posted, inter_company_purch_id, met_route, met_route_stop, sales_modified_by, sales_rep_name, order_processing_status, sales_responsible_id, receipt_date_confirmed, receipt_date_requested, sales_name, sales_status, shipping_date_confirmed, shipping_date_requested, discount_amount, unit_price, qty_ordered, sales_unit, sales_unit_weight, sold_units_sales_order, tax_item_group, invoice_created_date_time, transfer_order_number, substitution_code, wet_xmt, gst_xmt, gst_rate, wet_rate, header_line_charges, line_charge, extended_gross_sales, sink_modified_on, created_dt, updated_dt, created_batch_no, created_by, updated_batch_no, updated_by, source_system_cd from fct_sales_invoice_details__dbt_tmp'''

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
# MAGIC CREATE TABLE IF NOT EXISTS lh_cdm_margin.fct_sales_invoice_details (
# MAGIC           pk_hash_sk string,
# MAGIC           date_sk bigint,
# MAGIC           location_sk bigint,
# MAGIC           customer_sk bigint,
# MAGIC           item_sk bigint,
# MAGIC           vendor_sk bigint,
# MAGIC           dataareaid string,
# MAGIC           order_num string,
# MAGIC           line_sequence_num decimal(10,0),
# MAGIC           invoice_num string,
# MAGIC           invoice_line_num string,
# MAGIC           order_origin_cd string,
# MAGIC           inter_branch_typ string,
# MAGIC           promotion_price_ind string,
# MAGIC           cases_supplied_qty double,
# MAGIC           cost_case_rate double,
# MAGIC           extended_litreage_qty double,
# MAGIC           extended_weight_qty double,
# MAGIC           gross_case_xmt double,
# MAGIC           gross_ordered_qty double,
# MAGIC           nett_supplied_qty double,
# MAGIC           standard_sales_case_qty double,
# MAGIC           warehouse_sales_xmt double,
# MAGIC           standard_sales_unit_qty double,
# MAGIC           broken_case_flg string,
# MAGIC           invoice_pricing_dt timestamp,
# MAGIC           cigarette_sleeve_count_qty double,
# MAGIC           warehouse_cogs_xmt double,
# MAGIC           banner_group_cd string,
# MAGIC           extract_day_num decimal(10,0),
# MAGIC           fulfillment_cd string,
# MAGIC           fulfillment_dsc string,
# MAGIC           invoice_page_num string,
# MAGIC           invoice_typ string,
# MAGIC           item_type_cd string,
# MAGIC           order_typ string,
# MAGIC           original_order_typ string,
# MAGIC           original_product_cd string,
# MAGIC           parcel_buy_group_cd string,
# MAGIC           qda_bonus_stock_ind string,
# MAGIC           qda_level_cd string,
# MAGIC           src_fulfillment_cd string,
# MAGIC           substitue_product_cd string,
# MAGIC           underbond_sale_invoice_ind string,
# MAGIC           actual_deal_rate double,
# MAGIC           actual_group_allow_amt double,
# MAGIC           actual_price_override_amt double,
# MAGIC           actual_promotion_deal_amt double,
# MAGIC           actual_universal_deal_amt double,
# MAGIC           adjusted_qty double,
# MAGIC           available_deal_rate double,
# MAGIC           base_case_rate double,
# MAGIC           broken_load_xmt double,
# MAGIC           cch_vendor_xmt double,
# MAGIC           claim_vendor_xmt double,
# MAGIC           deli_weight_sh_qty double,
# MAGIC           duty_case_rate_amt double,
# MAGIC           duty_free_cost_case_rate_amt double,
# MAGIC           duty_per_lt_alcohol_rate_amt double,
# MAGIC           extended_milk_litreage_qty double,
# MAGIC           funded_claim_xmt double,
# MAGIC           gca_claimable_xmt double,
# MAGIC           gca_non_claimable_xmt double,
# MAGIC           duty_free_cost_xmt double,
# MAGIC           gross_case_rate double,
# MAGIC           group_allowance_amt double,
# MAGIC           margin_xmt double,
# MAGIC           milk_levy_xmt double,
# MAGIC           mpo_allowance_xmt double,
# MAGIC           units_per_case double,
# MAGIC           promo_retail_price double,
# MAGIC           qda_actual_amt double,
# MAGIC           qda_claimable_amt double,
# MAGIC           rebate_retail_unit_amt double,
# MAGIC           rebate_retail_unit_xmt double,
# MAGIC           recoverable_price_override_amt double,
# MAGIC           recoverable_promotion_deal_amt double,
# MAGIC           recoverable_universal_deal_amt double,
# MAGIC           retail_case_rate double,
# MAGIC           sco_allowance_xmt double,
# MAGIC           shorten_buy_income_xmt double,
# MAGIC           standard_cost_case_rate_amt double,
# MAGIC           standard_cost_xmt double,
# MAGIC           strata_markup_amt double,
# MAGIC           total_cost_xmt double,
# MAGIC           ullage_rebate_xmt double,
# MAGIC           ullage_allowance_xmt double,
# MAGIC           unfunded_claim_xmt double,
# MAGIC           vendor_price_match_xmt double,
# MAGIC           wholesale_price_amt double,
# MAGIC           warehouse_sales_fee_xmt double,
# MAGIC           standard_units_per_case double,
# MAGIC           internal_sales_ind string,
# MAGIC           cds_item_ind string,
# MAGIC           prod_mat_cd string,
# MAGIC           prod_mat_nm string,
# MAGIC           consumer_unit_qty int,
# MAGIC           price_override_amt double,
# MAGIC           price_override_cd string,
# MAGIC           deleted_flg string,
# MAGIC           orig_ordered_qty double,
# MAGIC           wet_amt double,
# MAGIC           gst_amt double,
# MAGIC           luc_excl_gst_xmt double,
# MAGIC           fisc_year int,
# MAGIC           hist_contract_bottler_flg string,
# MAGIC           cust_account string,
# MAGIC           invoice_line_number decimal(10,0),
# MAGIC           memo_code string,
# MAGIC           item_substitute_flag string,
# MAGIC           order_number_line decimal(10,0),
# MAGIC           category_code string,
# MAGIC           order_pricing_code string,
# MAGIC           extended_catch_weight double,
# MAGIC           order_line_amount double,
# MAGIC           invoice_amount double,
# MAGIC           extended_non_inventory_sales double,
# MAGIC           is_bonus_item string,
# MAGIC           met_credit_check_sales_order string,
# MAGIC           met_sales_order_type string,
# MAGIC           normal_price double,
# MAGIC           claim_amount double,
# MAGIC           sales_created_by string,
# MAGIC           sales_created_date_time timestamp,
# MAGIC           currency_code string,
# MAGIC           customer_ref string,
# MAGIC           customer_po_ref string,
# MAGIC           dataarea_id string,
# MAGIC           event_id string,
# MAGIC           inter_company_posted int,
# MAGIC           inter_company_purch_id string,
# MAGIC           met_route string,
# MAGIC           met_route_stop int,
# MAGIC           sales_modified_by string,
# MAGIC           sales_rep_name string,
# MAGIC           order_processing_status string,
# MAGIC           sales_responsible_id string,
# MAGIC           receipt_date_confirmed timestamp,
# MAGIC           receipt_date_requested timestamp,
# MAGIC           sales_name string,
# MAGIC           sales_status string,
# MAGIC           shipping_date_confirmed timestamp,
# MAGIC           shipping_date_requested timestamp,
# MAGIC           discount_amount double,
# MAGIC           unit_price double,
# MAGIC           qty_ordered double,
# MAGIC           sales_unit string,
# MAGIC           sales_unit_weight double,
# MAGIC           sold_units_sales_order double,
# MAGIC           tax_item_group string,
# MAGIC           invoice_created_date_time timestamp,
# MAGIC           transfer_order_number string,
# MAGIC           substitution_code int,
# MAGIC           wet_xmt double,
# MAGIC           gst_xmt double,
# MAGIC           gst_rate double,
# MAGIC           wet_rate double,
# MAGIC           header_line_charges double,
# MAGIC           line_charge double,
# MAGIC           extended_gross_sales double,
# MAGIC           sink_modified_on timestamp,
# MAGIC           created_dt timestamp,
# MAGIC           updated_dt timestamp,
# MAGIC           created_batch_no int,
# MAGIC           created_by string,
# MAGIC           updated_batch_no int,
# MAGIC           updated_by string,
# MAGIC           source_system_cd int
# MAGIC       )

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC     create or replace temporary view fct_sales_invoice_details__dbt_tmp as
# MAGIC WITH wm AS (
# MAGIC     SELECT
# MAGIC         COALESCE(
# MAGIC             MAX(CASE WHEN source_system_cd <> 20 THEN created_dt END),
# MAGIC             TIMESTAMP('1900-01-01')
# MAGIC         ) AS wm_hana_created_dt,
# MAGIC         COALESCE(
# MAGIC             MAX(CASE WHEN source_system_cd = 20 THEN sink_modified_on END),
# MAGIC             TIMESTAMP('1900-01-01')
# MAGIC         ) AS wm_d365_sink_mod
# MAGIC     FROM lh_cdm_margin.fct_sales_invoice_details
# MAGIC ),
# MAGIC fct_sales_invoice_line_item AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_cdm_stg.HANA_FCT_SALES_INVOICE_LINE_ITEM
# MAGIC     WHERE created_dt > (SELECT wm_hana_created_dt FROM wm)
# MAGIC ),
# MAGIC d365_fct_sales_invoice_line_item AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_cdm_int.fct_sales_invoice_details_d365
# MAGIC     WHERE sink_modified_on > (SELECT wm_d365_sink_mod FROM wm)
# MAGIC )
# MAGIC SELECT 
# MAGIC     pk_hash_sk,
# MAGIC     date_sk,
# MAGIC     branch_sk AS location_sk,
# MAGIC     customer_sk,
# MAGIC     product_sk AS item_sk,
# MAGIC     supplier_sk AS vendor_sk,
# MAGIC     NULL AS dataareaid,
# MAGIC     order_num,
# MAGIC     line_sequence_num,
# MAGIC     invoice_num,
# MAGIC     invoice_line_num,
# MAGIC     order_origin_cd,
# MAGIC     inter_branch_typ,
# MAGIC     promotion_price_ind,
# MAGIC     cases_supplied_qty,
# MAGIC     cost_case_rate,
# MAGIC     extended_litreage_qty,
# MAGIC     extended_weight_qty,
# MAGIC     gross_case_xmt,
# MAGIC     gross_ordered_qty,
# MAGIC     nett_supplied_qty,
# MAGIC     standard_sales_case_qty,
# MAGIC     warehouse_sales_xmt,
# MAGIC     standard_sales_unit_qty,
# MAGIC     broken_case_flg,
# MAGIC     invoice_pricing_dt,
# MAGIC     cigarette_sleeve_count_qty,
# MAGIC     warehouse_cogs_xmt,
# MAGIC     banner_group_cd,
# MAGIC     extract_day_num,
# MAGIC     fulfillment_cd,
# MAGIC     fulfillment_dsc,
# MAGIC     invoice_page_num,
# MAGIC     invoice_typ,
# MAGIC     item_type_cd,
# MAGIC     order_typ,
# MAGIC     original_order_typ,
# MAGIC     original_product_cd,
# MAGIC     parcel_buy_group_cd,
# MAGIC     qda_bonus_stock_ind,
# MAGIC     qda_level_cd,
# MAGIC     src_fulfillment_cd,
# MAGIC     substitue_product_cd,
# MAGIC     underbond_sale_invoice_ind,
# MAGIC     actual_deal_rate,
# MAGIC     actual_group_allow_amt,
# MAGIC     actual_price_override_amt,
# MAGIC     actual_promotion_deal_amt,
# MAGIC     actual_universal_deal_amt,
# MAGIC     adjusted_qty,
# MAGIC     available_deal_rate,
# MAGIC     base_case_rate,
# MAGIC     broken_load_xmt,
# MAGIC     cch_vendor_xmt,
# MAGIC     claim_vendor_xmt,
# MAGIC     deli_weight_sh_qty,
# MAGIC     duty_case_rate_amt,
# MAGIC     duty_free_cost_case_rate_amt,
# MAGIC     duty_per_lt_alcohol_rate_amt,
# MAGIC     extended_milk_litreage_qty,
# MAGIC     funded_claim_xmt,
# MAGIC     gca_claimable_xmt,
# MAGIC     gca_non_claimable_xmt,
# MAGIC     duty_free_cost_xmt,
# MAGIC     gross_case_rate,
# MAGIC     group_allowance_amt,
# MAGIC     margin_xmt,
# MAGIC     milk_levy_xmt,
# MAGIC     mpo_allowance_xmt,
# MAGIC     units_per_case,
# MAGIC     promo_retail_price,
# MAGIC     qda_actual_amt,
# MAGIC     qda_claimable_amt,
# MAGIC     rebate_retail_unit_amt,
# MAGIC     rebate_retail_unit_xmt,
# MAGIC     recoverable_price_override_amt,
# MAGIC     recoverable_promotion_deal_amt,
# MAGIC     recoverable_universal_deal_amt,
# MAGIC     retail_case_rate,
# MAGIC     sco_allowance_xmt,
# MAGIC     shorten_buy_income_xmt,
# MAGIC     standard_cost_case_rate_amt,
# MAGIC     standard_cost_xmt,
# MAGIC     strata_markup_amt,
# MAGIC     total_cost_xmt,
# MAGIC     ullage_rebate_xmt,
# MAGIC     ullage_allowance_xmt,
# MAGIC     unfunded_claim_xmt,
# MAGIC     vendor_price_match_xmt,
# MAGIC     wholesale_price_amt,
# MAGIC     warehouse_sales_fee_xmt,
# MAGIC     standard_units_per_case,
# MAGIC     internal_sales_ind,
# MAGIC     cds_item_ind,
# MAGIC     prod_mat_cd,
# MAGIC     prod_mat_nm,
# MAGIC     consumer_unit_qty,
# MAGIC     price_override_amt,
# MAGIC     price_override_cd,
# MAGIC     deleted_flg,
# MAGIC     orig_ordered_qty,
# MAGIC     wet_amt,
# MAGIC     gst_amt,
# MAGIC     luc_excl_gst_xmt,
# MAGIC     fisc_year,
# MAGIC     hist_contract_bottler_flg,
# MAGIC     wet_xmt,
# MAGIC     gst_xmt,
# MAGIC     NULL AS cust_account,
# MAGIC     NULL AS invoice_line_number,
# MAGIC     NULL AS memo_code,
# MAGIC     NULL AS item_substitute_flag,
# MAGIC     NULL AS order_number_line,
# MAGIC     NULL AS category_code,
# MAGIC     NULL AS order_pricing_code,
# MAGIC     NULL AS extended_catch_weight,
# MAGIC     NULL AS order_line_amount,
# MAGIC     NULL AS invoice_amount,
# MAGIC     NULL AS extended_non_inventory_sales,
# MAGIC     NULL AS is_bonus_item,
# MAGIC     NULL AS met_credit_check_sales_order,
# MAGIC     NULL AS met_sales_order_type,
# MAGIC     NULL AS normal_price,
# MAGIC     NULL AS claim_amount,
# MAGIC     NULL AS sales_created_by,
# MAGIC     NULL AS sales_created_date_time,
# MAGIC     NULL AS currency_code,
# MAGIC     NULL AS customer_ref,
# MAGIC     NULL AS customer_po_ref,
# MAGIC     NULL AS dataarea_id,
# MAGIC     NULL AS event_id,
# MAGIC     NULL AS inter_company_posted,
# MAGIC     NULL AS inter_company_purch_id,
# MAGIC     NULL AS met_route,
# MAGIC     NULL AS met_route_stop,
# MAGIC     NULL AS sales_modified_by,
# MAGIC     NULL AS sales_rep_name,
# MAGIC     NULL AS order_processing_status,
# MAGIC     NULL AS sales_responsible_id,
# MAGIC     NULL AS receipt_date_confirmed,
# MAGIC     NULL AS receipt_date_requested,
# MAGIC     NULL AS sales_name,
# MAGIC     NULL AS sales_status,
# MAGIC     NULL AS shipping_date_confirmed,
# MAGIC     NULL AS shipping_date_requested,
# MAGIC     NULL AS discount_amount,
# MAGIC     NULL AS unit_price,
# MAGIC     NULL AS qty_ordered,
# MAGIC     NULL AS sales_unit,
# MAGIC     NULL AS sales_unit_weight,
# MAGIC     NULL AS sold_units_sales_order,
# MAGIC     NULL AS tax_item_group,
# MAGIC     NULL AS invoice_created_date_time,
# MAGIC     NULL AS transfer_order_number,
# MAGIC     NULL AS substitution_code,
# MAGIC     NULL AS gst_rate,
# MAGIC     NULL AS wet_rate,
# MAGIC     NULL AS header_line_charges,
# MAGIC     NULL AS line_charge,
# MAGIC     NULL AS extended_gross_sales,
# MAGIC     CAST(NULL AS TIMESTAMP) AS sink_modified_on,
# MAGIC     created_dt,
# MAGIC     updated_dt,
# MAGIC     created_batch_no,
# MAGIC     created_by,
# MAGIC     updated_batch_no,
# MAGIC     updated_by,
# MAGIC     source_system_cd
# MAGIC FROM fct_sales_invoice_line_item
# MAGIC UNION ALL
# MAGIC SELECT 
# MAGIC     pk_hash_sk,
# MAGIC     date_sk,
# MAGIC     location_sk,
# MAGIC     customer_sk,
# MAGIC     item_sk,
# MAGIC     vendor_sk,
# MAGIC     dataareaid,
# MAGIC     order_num,
# MAGIC     line_sequence_num,
# MAGIC     invoice_num,
# MAGIC     invoice_line_num,
# MAGIC     order_origin_cd,
# MAGIC     inter_branch_typ,
# MAGIC     promotion_price_ind,
# MAGIC     cases_supplied_qty,
# MAGIC     cost_case_rate,
# MAGIC     extended_litreage_qty,
# MAGIC     extended_weight_qty,
# MAGIC     gross_case_xmt,
# MAGIC     gross_ordered_qty,
# MAGIC     nett_supplied_qty,
# MAGIC     standard_sales_case_qty,
# MAGIC     warehouse_sales_xmt,
# MAGIC     standard_sales_unit_qty,
# MAGIC     broken_case_flg,
# MAGIC     invoice_pricing_dt,
# MAGIC     cigarette_sleeve_count_qty,
# MAGIC     warehouse_cogs_xmt,
# MAGIC     banner_group_cd,
# MAGIC     extract_day_num,
# MAGIC     fulfillment_cd,
# MAGIC     fulfillment_dsc,
# MAGIC     invoice_page_num,
# MAGIC     invoice_typ,
# MAGIC     item_type_cd,
# MAGIC     order_typ,
# MAGIC     original_order_typ,
# MAGIC     original_product_cd,
# MAGIC     parcel_buy_group_cd,
# MAGIC     qda_bonus_stock_ind,
# MAGIC     qda_level_cd,
# MAGIC     src_fulfillment_cd,
# MAGIC     substitue_product_cd,
# MAGIC     underbond_sale_invoice_ind,
# MAGIC     actual_deal_rate,
# MAGIC     actual_group_allow_amt,
# MAGIC     actual_price_override_amt,
# MAGIC     actual_promotion_deal_amt,
# MAGIC     actual_universal_deal_amt,
# MAGIC     adjusted_qty,
# MAGIC     available_deal_rate,
# MAGIC     base_case_rate,
# MAGIC     broken_load_xmt,
# MAGIC     cch_vendor_xmt,
# MAGIC     claim_vendor_xmt,
# MAGIC     deli_weight_sh_qty,
# MAGIC     duty_case_rate_amt,
# MAGIC     duty_free_cost_case_rate_amt,
# MAGIC     duty_per_lt_alcohol_rate_amt,
# MAGIC     extended_milk_litreage_qty,
# MAGIC     funded_claim_xmt,
# MAGIC     gca_claimable_xmt,
# MAGIC     gca_non_claimable_xmt,
# MAGIC     duty_free_cost_xmt,
# MAGIC     gross_case_rate,
# MAGIC     group_allowance_amt,
# MAGIC     margin_xmt,
# MAGIC     milk_levy_xmt,
# MAGIC     mpo_allowance_xmt,
# MAGIC     units_per_case,
# MAGIC     promo_retail_price,
# MAGIC     qda_actual_amt,
# MAGIC     qda_claimable_amt,
# MAGIC     rebate_retail_unit_amt,
# MAGIC     rebate_retail_unit_xmt,
# MAGIC     recoverable_price_override_amt,
# MAGIC     recoverable_promotion_deal_amt,
# MAGIC     recoverable_universal_deal_amt,
# MAGIC     retail_case_rate,
# MAGIC     sco_allowance_xmt,
# MAGIC     shorten_buy_income_xmt,
# MAGIC     standard_cost_case_rate_amt,
# MAGIC     standard_cost_xmt,
# MAGIC     strata_markup_amt,
# MAGIC     total_cost_xmt,
# MAGIC     ullage_rebate_xmt,
# MAGIC     ullage_allowance_xmt,
# MAGIC     unfunded_claim_xmt,
# MAGIC     vendor_price_match_xmt,
# MAGIC     wholesale_price_amt,
# MAGIC     warehouse_sales_fee_xmt,
# MAGIC     standard_units_per_case,
# MAGIC     internal_sales_ind,
# MAGIC     cds_item_ind,
# MAGIC     prod_mat_cd,
# MAGIC     prod_mat_nm,
# MAGIC     consumer_unit_qty,
# MAGIC     price_override_amt,
# MAGIC     price_override_cd,
# MAGIC     deleted_flg,
# MAGIC     orig_ordered_qty,
# MAGIC     wet_amt,
# MAGIC     gst_amt,
# MAGIC     luc_excl_gst_xmt,
# MAGIC     fisc_year,
# MAGIC     hist_contract_bottler_flg,
# MAGIC     wet_xmt,
# MAGIC     gst_xmt,
# MAGIC     cust_account,
# MAGIC     invoice_line_number,
# MAGIC     memo_code,
# MAGIC     item_substitute_flag,
# MAGIC     order_number_line,
# MAGIC     category_code,
# MAGIC     order_pricing_code,
# MAGIC     extended_catch_weight,
# MAGIC     order_line_amount,
# MAGIC     invoice_amount,
# MAGIC     extended_non_inventory_sales,
# MAGIC     is_bonus_item,
# MAGIC     met_credit_check_sales_order,
# MAGIC     met_sales_order_type,
# MAGIC     normal_price,
# MAGIC     claim_amount,
# MAGIC     sales_created_by,
# MAGIC     sales_created_date_time,
# MAGIC     currency_code,
# MAGIC     customer_ref,
# MAGIC     customer_po_ref,
# MAGIC     dataarea_id,
# MAGIC     event_id,
# MAGIC     inter_company_posted,
# MAGIC     inter_company_purch_id,
# MAGIC     met_route,
# MAGIC     met_route_stop,
# MAGIC     sales_modified_by,
# MAGIC     sales_rep_name,
# MAGIC     order_processing_status,
# MAGIC     sales_responsible_id,
# MAGIC     receipt_date_confirmed,
# MAGIC     receipt_date_requested,
# MAGIC     sales_name,
# MAGIC     sales_status,
# MAGIC     shipping_date_confirmed,
# MAGIC     shipping_date_requested,
# MAGIC     discount_amount,
# MAGIC     unit_price,
# MAGIC     qty_ordered,
# MAGIC     sales_unit,
# MAGIC     sales_unit_weight,
# MAGIC     sold_units_sales_order,
# MAGIC     tax_item_group,
# MAGIC     invoice_created_date_time,
# MAGIC     transfer_order_number,
# MAGIC     substitution_code,
# MAGIC     gst_rate,
# MAGIC     wet_rate,
# MAGIC     header_line_charges,
# MAGIC     line_charge,
# MAGIC     extended_gross_sales,
# MAGIC     sink_modified_on,
# MAGIC     created_dt,
# MAGIC     updated_dt,
# MAGIC     created_batch_no,
# MAGIC     created_by,
# MAGIC     updated_batch_no,
# MAGIC     updated_by,
# MAGIC     source_system_cd
# MAGIC FROM d365_fct_sales_invoice_line_item

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC     insert into table lh_cdm_margin.fct_sales_invoice_details (pk_hash_sk, date_sk, location_sk, customer_sk, item_sk, vendor_sk, dataareaid, order_num, line_sequence_num, invoice_num, invoice_line_num, order_origin_cd, inter_branch_typ, promotion_price_ind, cases_supplied_qty, cost_case_rate, extended_litreage_qty, extended_weight_qty, gross_case_xmt, gross_ordered_qty, nett_supplied_qty, standard_sales_case_qty, warehouse_sales_xmt, standard_sales_unit_qty, broken_case_flg, invoice_pricing_dt, cigarette_sleeve_count_qty, warehouse_cogs_xmt, banner_group_cd, extract_day_num, fulfillment_cd, fulfillment_dsc, invoice_page_num, invoice_typ, item_type_cd, order_typ, original_order_typ, original_product_cd, parcel_buy_group_cd, qda_bonus_stock_ind, qda_level_cd, src_fulfillment_cd, substitue_product_cd, underbond_sale_invoice_ind, actual_deal_rate, actual_group_allow_amt, actual_price_override_amt, actual_promotion_deal_amt, actual_universal_deal_amt, adjusted_qty, available_deal_rate, base_case_rate, broken_load_xmt, cch_vendor_xmt, claim_vendor_xmt, deli_weight_sh_qty, duty_case_rate_amt, duty_free_cost_case_rate_amt, duty_per_lt_alcohol_rate_amt, extended_milk_litreage_qty, funded_claim_xmt, gca_claimable_xmt, gca_non_claimable_xmt, duty_free_cost_xmt, gross_case_rate, group_allowance_amt, margin_xmt, milk_levy_xmt, mpo_allowance_xmt, units_per_case, promo_retail_price, qda_actual_amt, qda_claimable_amt, rebate_retail_unit_amt, rebate_retail_unit_xmt, recoverable_price_override_amt, recoverable_promotion_deal_amt, recoverable_universal_deal_amt, retail_case_rate, sco_allowance_xmt, shorten_buy_income_xmt, standard_cost_case_rate_amt, standard_cost_xmt, strata_markup_amt, total_cost_xmt, ullage_rebate_xmt, ullage_allowance_xmt, unfunded_claim_xmt, vendor_price_match_xmt, wholesale_price_amt, warehouse_sales_fee_xmt, standard_units_per_case, internal_sales_ind, cds_item_ind, prod_mat_cd, prod_mat_nm, consumer_unit_qty, price_override_amt, price_override_cd, deleted_flg, orig_ordered_qty, wet_amt, gst_amt, luc_excl_gst_xmt, fisc_year, hist_contract_bottler_flg, cust_account, invoice_line_number, memo_code, item_substitute_flag, order_number_line, category_code, order_pricing_code, extended_catch_weight, order_line_amount, invoice_amount, extended_non_inventory_sales, is_bonus_item, met_credit_check_sales_order, met_sales_order_type, normal_price, claim_amount, sales_created_by, sales_created_date_time, currency_code, customer_ref, customer_po_ref, dataarea_id, event_id, inter_company_posted, inter_company_purch_id, met_route, met_route_stop, sales_modified_by, sales_rep_name, order_processing_status, sales_responsible_id, receipt_date_confirmed, receipt_date_requested, sales_name, sales_status, shipping_date_confirmed, shipping_date_requested, discount_amount, unit_price, qty_ordered, sales_unit, sales_unit_weight, sold_units_sales_order, tax_item_group, invoice_created_date_time, transfer_order_number, substitution_code, wet_xmt, gst_xmt, gst_rate, wet_rate, header_line_charges, line_charge, extended_gross_sales, sink_modified_on, created_dt, updated_dt, created_batch_no, created_by, updated_batch_no, updated_by, source_system_cd)
# MAGIC     select pk_hash_sk, date_sk, location_sk, customer_sk, item_sk, vendor_sk, dataareaid, order_num, line_sequence_num, invoice_num, invoice_line_num, order_origin_cd, inter_branch_typ, promotion_price_ind, cases_supplied_qty, cost_case_rate, extended_litreage_qty, extended_weight_qty, gross_case_xmt, gross_ordered_qty, nett_supplied_qty, standard_sales_case_qty, warehouse_sales_xmt, standard_sales_unit_qty, broken_case_flg, invoice_pricing_dt, cigarette_sleeve_count_qty, warehouse_cogs_xmt, banner_group_cd, extract_day_num, fulfillment_cd, fulfillment_dsc, invoice_page_num, invoice_typ, item_type_cd, order_typ, original_order_typ, original_product_cd, parcel_buy_group_cd, qda_bonus_stock_ind, qda_level_cd, src_fulfillment_cd, substitue_product_cd, underbond_sale_invoice_ind, actual_deal_rate, actual_group_allow_amt, actual_price_override_amt, actual_promotion_deal_amt, actual_universal_deal_amt, adjusted_qty, available_deal_rate, base_case_rate, broken_load_xmt, cch_vendor_xmt, claim_vendor_xmt, deli_weight_sh_qty, duty_case_rate_amt, duty_free_cost_case_rate_amt, duty_per_lt_alcohol_rate_amt, extended_milk_litreage_qty, funded_claim_xmt, gca_claimable_xmt, gca_non_claimable_xmt, duty_free_cost_xmt, gross_case_rate, group_allowance_amt, margin_xmt, milk_levy_xmt, mpo_allowance_xmt, units_per_case, promo_retail_price, qda_actual_amt, qda_claimable_amt, rebate_retail_unit_amt, rebate_retail_unit_xmt, recoverable_price_override_amt, recoverable_promotion_deal_amt, recoverable_universal_deal_amt, retail_case_rate, sco_allowance_xmt, shorten_buy_income_xmt, standard_cost_case_rate_amt, standard_cost_xmt, strata_markup_amt, total_cost_xmt, ullage_rebate_xmt, ullage_allowance_xmt, unfunded_claim_xmt, vendor_price_match_xmt, wholesale_price_amt, warehouse_sales_fee_xmt, standard_units_per_case, internal_sales_ind, cds_item_ind, prod_mat_cd, prod_mat_nm, consumer_unit_qty, price_override_amt, price_override_cd, deleted_flg, orig_ordered_qty, wet_amt, gst_amt, luc_excl_gst_xmt, fisc_year, hist_contract_bottler_flg, cust_account, invoice_line_number, memo_code, item_substitute_flag, order_number_line, category_code, order_pricing_code, extended_catch_weight, order_line_amount, invoice_amount, extended_non_inventory_sales, is_bonus_item, met_credit_check_sales_order, met_sales_order_type, normal_price, claim_amount, sales_created_by, sales_created_date_time, currency_code, customer_ref, customer_po_ref, dataarea_id, event_id, inter_company_posted, inter_company_purch_id, met_route, met_route_stop, sales_modified_by, sales_rep_name, order_processing_status, sales_responsible_id, receipt_date_confirmed, receipt_date_requested, sales_name, sales_status, shipping_date_confirmed, shipping_date_requested, discount_amount, unit_price, qty_ordered, sales_unit, sales_unit_weight, sold_units_sales_order, tax_item_group, invoice_created_date_time, transfer_order_number, substitution_code, wet_xmt, gst_xmt, gst_rate, wet_rate, header_line_charges, line_charge, extended_gross_sales, sink_modified_on, created_dt, updated_dt, created_batch_no, created_by, updated_batch_no, updated_by, source_system_cd from fct_sales_invoice_details__dbt_tmp

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }
