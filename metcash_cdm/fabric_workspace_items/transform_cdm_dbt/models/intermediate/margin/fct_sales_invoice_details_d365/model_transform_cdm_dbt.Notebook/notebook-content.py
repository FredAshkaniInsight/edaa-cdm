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
CREATE TABLE IF NOT EXISTS lh_cdm_int.fct_sales_invoice_details_d365 (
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
    create or replace temporary view fct_sales_invoice_details_d365__dbt_tmp as
WITH custinvoicetrans AS (
    SELECT *
    FROM lh_sc_d365.custinvoicetrans
    WHERE 
        dataareaid IN (1000, 2000)
        AND sinkmodifiedon > (SELECT COALESCE(MAX(sink_modified_on), '1900-01-01') FROM lh_cdm_int.fct_sales_invoice_details_d365)
), 
custinvoicejour AS (
    SELECT *
    FROM lh_sc_d365.custinvoicejour
    WHERE 
        dataareaid IN (1000, 2000)
),
salestable AS (
    SELECT *
    FROM lh_sc_d365.salestable
    WHERE dataareaid IN (1000, 2000)
        AND salesstatus = 3
        AND metsalesordertype IS NOT NULL
        AND metsalesordertype NOT IN ('CHARGE THROUGH','')
),
salesline AS (
    SELECT *
    FROM lh_sc_d365.salesline
    WHERE dataareaid IN (1000, 2000)
),
hcmworker AS (
    SELECT *
    FROM lh_sc_d365.hcmworker
    WHERE dataareaid IN (1000, 2000)
),
dirpartytable AS (
    SELECT *
    FROM lh_sc_d365.dirpartytable
    WHERE dataareaid IN (1000, 2000)
),
logisticspostaladdress AS (
    SELECT *
    FROM lh_sc_d365.logisticspostaladdress
    WHERE dataareaid IN (1000, 2000)
),
markuptrans AS (
    SELECT *
    FROM lh_sc_d365.markuptrans
    WHERE dataareaid IN (1000, 2000)
),
metsalesline AS (
    SELECT *
    FROM lh_sc_d365.metsalesline
    WHERE dataareaid IN (1000, 2000)
),
metsalestable AS (
    SELECT *
    FROM lh_sc_d365.metsalestable
    WHERE dataareaid IN (1000, 2000)
),
taxtrans AS (
    SELECT *
    FROM lh_sc_d365.taxtrans
    WHERE dataareaid IN (1000, 2000)
),
taxtable AS (
    SELECT *
    FROM lh_sc_d365.taxtable
    WHERE dataareaid IN (1000, 2000)
),
dim_item AS (
    SELECT *
    FROM lh_cdm_cmn.dim_item
    WHERE active_flag = 'Y'
),
dim_customer AS (
    SELECT *
    FROM lh_cdm_cmn.dim_customer
    WHERE active_flag = 'Y'
),
dim_location AS (
    SELECT *
    FROM lh_cdm_cmn.dim_location
    WHERE active_flag = 'Y'
),
dim_vendor AS (
    SELECT *
    FROM lh_cdm_cmn.dim_vendor
    WHERE active_flag = 'Y'
),
final AS (
    SELECT
        SHA2(CONCAT(COALESCE(CAST(cit.dataareaid AS STRING), '_null'), '||', COALESCE(CAST(st.salesid AS STRING), '_null'), '||', COALESCE(CAST(cit.invoiceid AS STRING), '_null'), '||', COALESCE(CAST(cit.linenum AS STRING), '_null')), 256) AS pk_hash_sk,
        CASE 
        WHEN cij.invoicedate IS NULL THEN 19000101
        ELSE CAST(DATE_FORMAT(cij.invoicedate, 'yyyyMMdd') AS INT)
    END AS date_sk,
        COALESCE(dl.location_sk, -1) AS location_sk,
        COALESCE(dc.customer_sk, -1) AS customer_sk,
        COALESCE(di.item_sk, -1) AS item_sk,
        COALESCE(dv.vendor_sk, -1) AS vendor_sk,
        cit.dataareaid AS dataareaid,
        st.salesid AS order_num,
        sl.linenum AS line_sequence_num,
        cit.invoiceid AS invoice_num,
        cit.linenum AS invoice_line_num,
        st.salesoriginid AS order_origin_cd,
        st.intercompanyorder AS inter_branch_typ,
        CASE WHEN cit.linedisc = 0 THEN 'N' 
             ELSE 'Y' 
        END AS promotion_price_ind,
        cit.qty AS cases_supplied_qty,
        msl.valueofduty AS cost_case_rate,
        cit.metlitres AS extended_litreage_qty,
        cit.metgrossweight AS extended_weight_qty,
        cit.lineamount + cit.taxamount AS gross_case_xmt,
        CASE WHEN sl.pdscwqty = 0 THEN cit.qty
             ELSE sl.pdscwqty
        END AS gross_ordered_qty,
        CASE WHEN cit.pdscwqty = 0 THEN cit.qty 
             ELSE cit.pdscwqty 
        END AS nett_supplied_qty,
        CASE WHEN cit.salesunit = 'EA' THEN cit.qty
             WHEN cit.pdscwqty <> 0 THEN cit.pdscwqty
             ELSE 0 
        END AS standard_sales_case_qty,
        cit.lineamount AS warehouse_sales_xmt,
        CASE WHEN cit.salesunit = 'EA' THEN 0 
             ELSE cit.qty 
        END AS standard_sales_unit_qty,
        CASE WHEN sl.metbrokencaseforclaims = 0 THEN 'No'
             ELSE 'Yes' 
        END AS broken_case_flg,
        cij.invoicedate AS invoice_pricing_dt,
        cit.qty * COALESCE(di.cigs_sleeve_contents, 0) AS cigarette_sleeve_count_qty,
        cit.inventqty * COALESCE(di.standard_cost_per_retailer_case, 0) AS warehouse_cogs_xmt,
        COALESCE((SELECT SUM(ttrans.taxamount)
         FROM taxtrans ttrans
         JOIN taxtable tt 
           ON ttrans.taxcode = tt.taxcode 
           AND ttrans.dataareaid = tt.dataareaid
         WHERE ttrans.inventtransid = cit.inventtransid
           AND ttrans.dataareaid = cit.dataareaid
           AND tt.taxaccountgroup = 'WET'), 0) AS wet_xmt,
        COALESCE((SELECT SUM(ttrans.taxamount)
         FROM taxtrans ttrans
         JOIN taxtable tt 
           ON ttrans.taxcode = tt.taxcode 
           AND ttrans.dataareaid = tt.dataareaid
         WHERE ttrans.inventtransid = cit.inventtransid
           AND ttrans.dataareaid = cit.dataareaid
           AND tt.taxaccountgroup = 'GST'), 0) AS gst_xmt,
        st.custaccount AS cust_account,
        cit.linenum AS invoice_line_number,
        CASE WHEN msl.substitutioncode = 0 THEN 'N' 
             ELSE 'Y' 
        END AS item_substitute_flag,
        sl.linenum AS order_number_line,
        sl.salescategory AS category_code,
        CAST(NULL AS STRING) AS order_pricing_code,
        cit.pdscwqty AS extended_catch_weight,
        sl.lineamount AS order_line_amount,
        cij.invoiceamount AS invoice_amount,
        cit.lineamount AS extended_non_inventory_sales,
        CASE WHEN sl.isfreeitemline = 0 THEN 'No'
             WHEN sl.isfreeitemline = 1 THEN 'Yes'
        END AS is_bonus_item,
        st.metcreditchecksalesorder AS met_credit_check_sales_order,
        st.metsalesordertype AS met_sales_order_type,
        CAST(NULL AS STRING) AS normal_price,
        CAST(NULL AS STRING) AS claim_amount,
        st.createdby AS sales_created_by,
        st.createddatetime AS sales_created_date_time,
        st.currencycode AS currency_code,
        cij.customerref AS customer_ref,
        st.customerref AS customer_po_ref,
        cit.dataareaid AS dataarea_id,
        mst.eventid AS event_id,
        cij.intercompanyposted AS inter_company_posted,
        cij.intercompanypurchid AS inter_company_purch_id,
        st.metroute AS met_route,
        st.metroutestopnum AS met_route_stop,
        st.modifiedby AS sales_modified_by,
        dpt.name AS sales_rep_name,
        CASE mst.orderprocessingstatus
            WHEN 0 THEN 'None'
            WHEN 1 THEN 'IOM Sync Completed'
            WHEN 2 THEN 'Ready For Pricing'
            WHEN 3 THEN 'Pricing Completed'
            WHEN 4 THEN 'Optimisation Completed'
            WHEN 5 THEN 'Pending Processing'
            WHEN 6 THEN 'Ready For Invoicing'
            ELSE 'Unknown'
        END AS order_processing_status,
        hw.personnelnumber AS sales_responsible_id,
        st.receiptdateconfirmed AS receipt_date_confirmed,
        st.receiptdaterequested AS receipt_date_requested,
        st.salesname AS sales_name,
        'Invoiced' AS sales_status,
        st.shippingdateconfirmed AS shipping_date_confirmed,
        st.shippingdaterequested AS shipping_date_requested,
        cit.discamount AS discount_amount,
        sl.salesprice AS unit_price,
        sl.qtyordered AS qty_ordered,
        sl.salesunit AS sales_unit,
        msl.salesunitweight AS sales_unit_weight,
        sl.salesqty AS sold_units_sales_order,
        cit.taxitemgroup AS tax_item_group,
        cij.createddatetime AS invoice_created_date_time,
        msl.transferordernumber AS transfer_order_number,
        msl.substitutioncode AS substitution_code,
        (SELECT MAX(ttrans.taxvalue)
         FROM taxtrans ttrans
         JOIN taxtable tt 
           ON ttrans.taxcode = tt.taxcode 
           AND ttrans.dataareaid = tt.dataareaid
         WHERE ttrans.inventtransid = cit.inventtransid
           AND ttrans.dataareaid = cit.dataareaid
           AND tt.taxaccountgroup = 'GST') AS gst_rate,
        (SELECT MAX(ttrans.taxvalue)
         FROM taxtrans ttrans
         JOIN taxtable tt 
           ON ttrans.taxcode = tt.taxcode 
           AND ttrans.dataareaid = tt.dataareaid
         WHERE ttrans.inventtransid = cit.inventtransid
           AND ttrans.dataareaid = cit.dataareaid
           AND tt.taxaccountgroup = 'WET') AS wet_rate,
        COALESCE((SELECT SUM(value) 
         FROM markuptrans mt 
         WHERE mt.transtableid = st.tableid 
           AND mt.transrecid = st.recid 
           AND mt.dataareaid = st.dataareaid), 0) +
        COALESCE((SELECT SUM(value) 
         FROM markuptrans mt 
         WHERE mt.transtableid = sl.tableid 
           AND mt.transrecid = sl.recid 
           AND mt.dataareaid = sl.dataareaid), 0) AS header_line_charges,
        COALESCE((SELECT SUM(value) 
         FROM markuptrans mt 
         WHERE mt.transtableid = sl.tableid 
           AND mt.transrecid = sl.recid 
           AND mt.dataareaid = sl.dataareaid), 0) AS line_charge,
        sl.salesqty * sl.salesprice AS extended_gross_sales,
        di.item_pack AS units_per_case,
        di.prod_mat_nm,
        CASE cij.custgroup WHEN 'MT11' THEN 'Y' ELSE 'N' END AS internal_sales_ind,
        CAST(NULL AS STRING) AS memo_code, -- waiting on business Iteration 2 missing field
        CAST(NULL AS DOUBLE) AS standard_cost_case_rate_amt, -- di.ActualCost Iteration 2 missing item field
        CAST(NULL AS STRING) AS cds_item_ind,           -- di.IsCdsItem Iteration 2 missing item field
        CAST(NULL AS STRING) AS prod_mat_cd, -- di.CDSMaterialType Iteration 2 missing item field
        CAST(NULL AS INT) AS consumer_unit_qty,         -- di.ConsUnitPerTradeUnit Iteration 2 missing item field
        CAST(NULL AS STRING) AS hist_contract_bottler_flg, -- di.ContractBottling Iteration 2 missing item field
        CAST(NULL AS STRING) AS banner_group_cd,
        CAST(NULL AS STRING) AS fulfillment_cd,
        CAST(NULL AS STRING) AS fulfillment_dsc,
        CAST(NULL AS STRING) AS invoice_page_num,
        CAST(NULL AS STRING) AS invoice_typ,
        CAST(NULL AS STRING) AS item_type_cd,
        CAST(NULL AS STRING) AS order_typ,
        CAST(NULL AS STRING) AS original_order_typ,
        CAST(NULL AS STRING) AS original_product_cd,
        CAST(NULL AS STRING) AS parcel_buy_group_cd,
        CAST(NULL AS STRING) AS qda_bonus_stock_ind,
        CAST(NULL AS STRING) AS qda_level_cd,
        CAST(NULL AS STRING) AS src_fulfillment_cd,
        CAST(NULL AS STRING) AS substitue_product_cd,
        CAST(NULL AS STRING) AS underbond_sale_invoice_ind,
        CAST(NULL AS DOUBLE) AS actual_deal_rate,
        CAST(NULL AS DOUBLE) AS actual_group_allow_amt,
        CAST(NULL AS DOUBLE) AS actual_price_override_amt,
        CAST(NULL AS DOUBLE) AS actual_promotion_deal_amt,
        CAST(NULL AS DOUBLE) AS actual_universal_deal_amt,
        CAST(NULL AS DOUBLE) AS adjusted_qty,
        CAST(NULL AS DOUBLE) AS available_deal_rate,
        CAST(NULL AS DOUBLE) AS base_case_rate,
        CAST(NULL AS DOUBLE) AS broken_load_xmt,
        CAST(NULL AS DOUBLE) AS cch_vendor_xmt,
        CAST(NULL AS DOUBLE) AS claim_vendor_xmt,
        CAST(NULL AS DOUBLE) AS deli_weight_sh_qty,
        CAST(NULL AS DOUBLE) AS duty_case_rate_amt,
        CAST(NULL AS DOUBLE) AS duty_free_cost_case_rate_amt,
        CAST(NULL AS DOUBLE) AS duty_per_lt_alcohol_rate_amt,
        CAST(NULL AS DOUBLE) AS extended_milk_litreage_qty,
        CAST(NULL AS DOUBLE) AS funded_claim_xmt,
        CAST(NULL AS DOUBLE) AS gca_claimable_xmt,
        CAST(NULL AS DOUBLE) AS gca_non_claimable_xmt,
        CAST(NULL AS DOUBLE) AS duty_free_cost_xmt,
        CAST(NULL AS DOUBLE) AS gross_case_rate,
        CAST(NULL AS DOUBLE) AS group_allowance_amt,
        CAST(NULL AS DOUBLE) AS margin_xmt,
        CAST(NULL AS DOUBLE) AS milk_levy_xmt,
        CAST(NULL AS DOUBLE) AS mpo_allowance_xmt,
        CAST(NULL AS DOUBLE) AS promo_retail_price,
        CAST(NULL AS DOUBLE) AS qda_actual_amt,
        CAST(NULL AS DOUBLE) AS qda_claimable_amt,
        CAST(NULL AS DOUBLE) AS rebate_retail_unit_amt,
        CAST(NULL AS DOUBLE) AS rebate_retail_unit_xmt,
        CAST(NULL AS DOUBLE) AS recoverable_price_override_amt,
        CAST(NULL AS DOUBLE) AS recoverable_promotion_deal_amt,
        CAST(NULL AS DOUBLE) AS recoverable_universal_deal_amt,
        CAST(NULL AS DOUBLE) AS retail_case_rate,
        CAST(NULL AS DOUBLE) AS sco_allowance_xmt,
        CAST(NULL AS DOUBLE) AS shorten_buy_income_xmt,
        CAST(NULL AS DOUBLE) AS standard_cost_xmt,
        CAST(NULL AS DOUBLE) AS strata_markup_amt,
        CAST(NULL AS DOUBLE) AS total_cost_xmt,
        CAST(NULL AS DOUBLE) AS ullage_rebate_xmt,
        CAST(NULL AS DOUBLE) AS ullage_allowance_xmt,
        CAST(NULL AS DOUBLE) AS unfunded_claim_xmt,
        CAST(NULL AS DOUBLE) AS vendor_price_match_xmt,
        CAST(NULL AS DOUBLE) AS wholesale_price_amt,
        CAST(NULL AS DOUBLE) AS warehouse_sales_fee_xmt,
        CAST(NULL AS DOUBLE) AS standard_units_per_case,
        CAST(NULL AS DOUBLE) AS price_override_amt,
        CAST(NULL AS STRING) AS price_override_cd,
        CAST(NULL AS STRING) AS deleted_flg,
        CAST(NULL AS DOUBLE) AS orig_ordered_qty,
        CAST(NULL AS DOUBLE) AS wet_amt,
        CAST(NULL AS DOUBLE) AS gst_amt,
        CAST(NULL AS DOUBLE) AS luc_excl_gst_xmt,
        CAST(NULL AS INT) AS fisc_year,
        CAST(NULL AS DECIMAL(10,0)) AS extract_day_num,
        -- System Columns
        cit.sinkmodifiedon AS sink_modified_on,
        CURRENT_TIMESTAMP() AS created_dt,
        CURRENT_TIMESTAMP() AS updated_dt, 
        CAST(NULL AS INT) AS created_batch_no,
        'MANUAL' AS created_by,
        CAST(NULL AS INT) AS updated_batch_no,
        'MANUAL' AS updated_by,
        20 AS source_system_cd
    FROM custinvoicetrans cit
    JOIN custinvoicejour cij
        ON cij.invoiceid = cit.invoiceid 
        AND cij.dataareaid = cit.dataareaid
    JOIN salesline sl 
        ON sl.inventtransid = cit.inventtransid 
        AND sl.dataareaid = cit.dataareaid
    JOIN salestable st 
        ON st.salesid = sl.salesid 
        AND st.dataareaid = sl.dataareaid
    LEFT JOIN hcmworker hw 
        ON hw.recid = st.workersalesresponsible 
        AND hw.dataareaid = st.dataareaid
    LEFT JOIN dirpartytable dpt 
        ON dpt.recid = hw.person 
        AND dpt.dataareaid = hw.dataareaid
    LEFT JOIN logisticspostaladdress lpa 
        ON st.deliverypostaladdress = lpa.recid 
        AND lpa.dataareaid = st.dataareaid
    LEFT JOIN metsalesline msl 
        ON msl.salesline = sl.recid 
        AND msl.dataareaid = sl.dataareaid
    LEFT JOIN metsalestable mst 
        ON mst.salestable = st.recid 
        AND mst.dataareaid = st.dataareaid
    LEFT JOIN dim_item di 
        ON di.product_cd = cit.itemid 
        AND di.brch_num = cij.inventlocationid
        --AND di.dataareaid = cit.dataareaid
        AND di.source_system_cd IN (1, 20)
    LEFT JOIN dim_customer dc
        ON dc.customer_cd = st.custaccount
        AND dc.warehouse = st.inventlocationid
        AND dc.dataareaid = st.dataareaid
    LEFT JOIN dim_location dl
        ON dl.branch_num = st.inventlocationid
        AND dl.dataarea_id = cit.dataareaid
    LEFT JOIN dim_vendor dv
        ON dv.supplier_cd = sl.sourcingvendaccount
        AND dv.assigned_wh = st.inventlocationid
)
SELECT *
FROM final'''

for s in sql.split(';\n'):
    spark.sql(s)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


sql = '''
    insert into table lh_cdm_int.fct_sales_invoice_details_d365 (pk_hash_sk, date_sk, location_sk, customer_sk, item_sk, vendor_sk, dataareaid, order_num, line_sequence_num, invoice_num, invoice_line_num, order_origin_cd, inter_branch_typ, promotion_price_ind, cases_supplied_qty, cost_case_rate, extended_litreage_qty, extended_weight_qty, gross_case_xmt, gross_ordered_qty, nett_supplied_qty, standard_sales_case_qty, warehouse_sales_xmt, standard_sales_unit_qty, broken_case_flg, invoice_pricing_dt, cigarette_sleeve_count_qty, warehouse_cogs_xmt, banner_group_cd, extract_day_num, fulfillment_cd, fulfillment_dsc, invoice_page_num, invoice_typ, item_type_cd, order_typ, original_order_typ, original_product_cd, parcel_buy_group_cd, qda_bonus_stock_ind, qda_level_cd, src_fulfillment_cd, substitue_product_cd, underbond_sale_invoice_ind, actual_deal_rate, actual_group_allow_amt, actual_price_override_amt, actual_promotion_deal_amt, actual_universal_deal_amt, adjusted_qty, available_deal_rate, base_case_rate, broken_load_xmt, cch_vendor_xmt, claim_vendor_xmt, deli_weight_sh_qty, duty_case_rate_amt, duty_free_cost_case_rate_amt, duty_per_lt_alcohol_rate_amt, extended_milk_litreage_qty, funded_claim_xmt, gca_claimable_xmt, gca_non_claimable_xmt, duty_free_cost_xmt, gross_case_rate, group_allowance_amt, margin_xmt, milk_levy_xmt, mpo_allowance_xmt, units_per_case, promo_retail_price, qda_actual_amt, qda_claimable_amt, rebate_retail_unit_amt, rebate_retail_unit_xmt, recoverable_price_override_amt, recoverable_promotion_deal_amt, recoverable_universal_deal_amt, retail_case_rate, sco_allowance_xmt, shorten_buy_income_xmt, standard_cost_case_rate_amt, standard_cost_xmt, strata_markup_amt, total_cost_xmt, ullage_rebate_xmt, ullage_allowance_xmt, unfunded_claim_xmt, vendor_price_match_xmt, wholesale_price_amt, warehouse_sales_fee_xmt, standard_units_per_case, internal_sales_ind, cds_item_ind, prod_mat_cd, prod_mat_nm, consumer_unit_qty, price_override_amt, price_override_cd, deleted_flg, orig_ordered_qty, wet_amt, gst_amt, luc_excl_gst_xmt, fisc_year, hist_contract_bottler_flg, cust_account, invoice_line_number, memo_code, item_substitute_flag, order_number_line, category_code, order_pricing_code, extended_catch_weight, order_line_amount, invoice_amount, extended_non_inventory_sales, is_bonus_item, met_credit_check_sales_order, met_sales_order_type, normal_price, claim_amount, sales_created_by, sales_created_date_time, currency_code, customer_ref, customer_po_ref, dataarea_id, event_id, inter_company_posted, inter_company_purch_id, met_route, met_route_stop, sales_modified_by, sales_rep_name, order_processing_status, sales_responsible_id, receipt_date_confirmed, receipt_date_requested, sales_name, sales_status, shipping_date_confirmed, shipping_date_requested, discount_amount, unit_price, qty_ordered, sales_unit, sales_unit_weight, sold_units_sales_order, tax_item_group, invoice_created_date_time, transfer_order_number, substitution_code, wet_xmt, gst_xmt, gst_rate, wet_rate, header_line_charges, line_charge, extended_gross_sales, sink_modified_on, created_dt, updated_dt, created_batch_no, created_by, updated_batch_no, updated_by, source_system_cd)
    select pk_hash_sk, date_sk, location_sk, customer_sk, item_sk, vendor_sk, dataareaid, order_num, line_sequence_num, invoice_num, invoice_line_num, order_origin_cd, inter_branch_typ, promotion_price_ind, cases_supplied_qty, cost_case_rate, extended_litreage_qty, extended_weight_qty, gross_case_xmt, gross_ordered_qty, nett_supplied_qty, standard_sales_case_qty, warehouse_sales_xmt, standard_sales_unit_qty, broken_case_flg, invoice_pricing_dt, cigarette_sleeve_count_qty, warehouse_cogs_xmt, banner_group_cd, extract_day_num, fulfillment_cd, fulfillment_dsc, invoice_page_num, invoice_typ, item_type_cd, order_typ, original_order_typ, original_product_cd, parcel_buy_group_cd, qda_bonus_stock_ind, qda_level_cd, src_fulfillment_cd, substitue_product_cd, underbond_sale_invoice_ind, actual_deal_rate, actual_group_allow_amt, actual_price_override_amt, actual_promotion_deal_amt, actual_universal_deal_amt, adjusted_qty, available_deal_rate, base_case_rate, broken_load_xmt, cch_vendor_xmt, claim_vendor_xmt, deli_weight_sh_qty, duty_case_rate_amt, duty_free_cost_case_rate_amt, duty_per_lt_alcohol_rate_amt, extended_milk_litreage_qty, funded_claim_xmt, gca_claimable_xmt, gca_non_claimable_xmt, duty_free_cost_xmt, gross_case_rate, group_allowance_amt, margin_xmt, milk_levy_xmt, mpo_allowance_xmt, units_per_case, promo_retail_price, qda_actual_amt, qda_claimable_amt, rebate_retail_unit_amt, rebate_retail_unit_xmt, recoverable_price_override_amt, recoverable_promotion_deal_amt, recoverable_universal_deal_amt, retail_case_rate, sco_allowance_xmt, shorten_buy_income_xmt, standard_cost_case_rate_amt, standard_cost_xmt, strata_markup_amt, total_cost_xmt, ullage_rebate_xmt, ullage_allowance_xmt, unfunded_claim_xmt, vendor_price_match_xmt, wholesale_price_amt, warehouse_sales_fee_xmt, standard_units_per_case, internal_sales_ind, cds_item_ind, prod_mat_cd, prod_mat_nm, consumer_unit_qty, price_override_amt, price_override_cd, deleted_flg, orig_ordered_qty, wet_amt, gst_amt, luc_excl_gst_xmt, fisc_year, hist_contract_bottler_flg, cust_account, invoice_line_number, memo_code, item_substitute_flag, order_number_line, category_code, order_pricing_code, extended_catch_weight, order_line_amount, invoice_amount, extended_non_inventory_sales, is_bonus_item, met_credit_check_sales_order, met_sales_order_type, normal_price, claim_amount, sales_created_by, sales_created_date_time, currency_code, customer_ref, customer_po_ref, dataarea_id, event_id, inter_company_posted, inter_company_purch_id, met_route, met_route_stop, sales_modified_by, sales_rep_name, order_processing_status, sales_responsible_id, receipt_date_confirmed, receipt_date_requested, sales_name, sales_status, shipping_date_confirmed, shipping_date_requested, discount_amount, unit_price, qty_ordered, sales_unit, sales_unit_weight, sold_units_sales_order, tax_item_group, invoice_created_date_time, transfer_order_number, substitution_code, wet_xmt, gst_xmt, gst_rate, wet_rate, header_line_charges, line_charge, extended_gross_sales, sink_modified_on, created_dt, updated_dt, created_batch_no, created_by, updated_batch_no, updated_by, source_system_cd from fct_sales_invoice_details_d365__dbt_tmp'''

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
# MAGIC CREATE TABLE IF NOT EXISTS lh_cdm_int.fct_sales_invoice_details_d365 (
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
# MAGIC     create or replace temporary view fct_sales_invoice_details_d365__dbt_tmp as
# MAGIC WITH custinvoicetrans AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_d365.custinvoicetrans
# MAGIC     WHERE 
# MAGIC         dataareaid IN (1000, 2000)
# MAGIC         AND sinkmodifiedon > (SELECT COALESCE(MAX(sink_modified_on), '1900-01-01') FROM lh_cdm_int.fct_sales_invoice_details_d365)
# MAGIC ), 
# MAGIC custinvoicejour AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_d365.custinvoicejour
# MAGIC     WHERE 
# MAGIC         dataareaid IN (1000, 2000)
# MAGIC ),
# MAGIC salestable AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_d365.salestable
# MAGIC     WHERE dataareaid IN (1000, 2000)
# MAGIC         AND salesstatus = 3
# MAGIC         AND metsalesordertype IS NOT NULL
# MAGIC         AND metsalesordertype NOT IN ('CHARGE THROUGH','')
# MAGIC ),
# MAGIC salesline AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_d365.salesline
# MAGIC     WHERE dataareaid IN (1000, 2000)
# MAGIC ),
# MAGIC hcmworker AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_d365.hcmworker
# MAGIC     WHERE dataareaid IN (1000, 2000)
# MAGIC ),
# MAGIC dirpartytable AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_d365.dirpartytable
# MAGIC     WHERE dataareaid IN (1000, 2000)
# MAGIC ),
# MAGIC logisticspostaladdress AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_d365.logisticspostaladdress
# MAGIC     WHERE dataareaid IN (1000, 2000)
# MAGIC ),
# MAGIC markuptrans AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_d365.markuptrans
# MAGIC     WHERE dataareaid IN (1000, 2000)
# MAGIC ),
# MAGIC metsalesline AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_d365.metsalesline
# MAGIC     WHERE dataareaid IN (1000, 2000)
# MAGIC ),
# MAGIC metsalestable AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_d365.metsalestable
# MAGIC     WHERE dataareaid IN (1000, 2000)
# MAGIC ),
# MAGIC taxtrans AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_d365.taxtrans
# MAGIC     WHERE dataareaid IN (1000, 2000)
# MAGIC ),
# MAGIC taxtable AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_d365.taxtable
# MAGIC     WHERE dataareaid IN (1000, 2000)
# MAGIC ),
# MAGIC dim_item AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_cdm_cmn.dim_item
# MAGIC     WHERE active_flag = 'Y'
# MAGIC ),
# MAGIC dim_customer AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_cdm_cmn.dim_customer
# MAGIC     WHERE active_flag = 'Y'
# MAGIC ),
# MAGIC dim_location AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_cdm_cmn.dim_location
# MAGIC     WHERE active_flag = 'Y'
# MAGIC ),
# MAGIC dim_vendor AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_cdm_cmn.dim_vendor
# MAGIC     WHERE active_flag = 'Y'
# MAGIC ),
# MAGIC final AS (
# MAGIC     SELECT
# MAGIC         SHA2(CONCAT(COALESCE(CAST(cit.dataareaid AS STRING), '_null'), '||', COALESCE(CAST(st.salesid AS STRING), '_null'), '||', COALESCE(CAST(cit.invoiceid AS STRING), '_null'), '||', COALESCE(CAST(cit.linenum AS STRING), '_null')), 256) AS pk_hash_sk,
# MAGIC         CASE 
# MAGIC         WHEN cij.invoicedate IS NULL THEN 19000101
# MAGIC         ELSE CAST(DATE_FORMAT(cij.invoicedate, 'yyyyMMdd') AS INT)
# MAGIC     END AS date_sk,
# MAGIC         COALESCE(dl.location_sk, -1) AS location_sk,
# MAGIC         COALESCE(dc.customer_sk, -1) AS customer_sk,
# MAGIC         COALESCE(di.item_sk, -1) AS item_sk,
# MAGIC         COALESCE(dv.vendor_sk, -1) AS vendor_sk,
# MAGIC         cit.dataareaid AS dataareaid,
# MAGIC         st.salesid AS order_num,
# MAGIC         sl.linenum AS line_sequence_num,
# MAGIC         cit.invoiceid AS invoice_num,
# MAGIC         cit.linenum AS invoice_line_num,
# MAGIC         st.salesoriginid AS order_origin_cd,
# MAGIC         st.intercompanyorder AS inter_branch_typ,
# MAGIC         CASE WHEN cit.linedisc = 0 THEN 'N' 
# MAGIC              ELSE 'Y' 
# MAGIC         END AS promotion_price_ind,
# MAGIC         cit.qty AS cases_supplied_qty,
# MAGIC         msl.valueofduty AS cost_case_rate,
# MAGIC         cit.metlitres AS extended_litreage_qty,
# MAGIC         cit.metgrossweight AS extended_weight_qty,
# MAGIC         cit.lineamount + cit.taxamount AS gross_case_xmt,
# MAGIC         CASE WHEN sl.pdscwqty = 0 THEN cit.qty
# MAGIC              ELSE sl.pdscwqty
# MAGIC         END AS gross_ordered_qty,
# MAGIC         CASE WHEN cit.pdscwqty = 0 THEN cit.qty 
# MAGIC              ELSE cit.pdscwqty 
# MAGIC         END AS nett_supplied_qty,
# MAGIC         CASE WHEN cit.salesunit = 'EA' THEN cit.qty
# MAGIC              WHEN cit.pdscwqty <> 0 THEN cit.pdscwqty
# MAGIC              ELSE 0 
# MAGIC         END AS standard_sales_case_qty,
# MAGIC         cit.lineamount AS warehouse_sales_xmt,
# MAGIC         CASE WHEN cit.salesunit = 'EA' THEN 0 
# MAGIC              ELSE cit.qty 
# MAGIC         END AS standard_sales_unit_qty,
# MAGIC         CASE WHEN sl.metbrokencaseforclaims = 0 THEN 'No'
# MAGIC              ELSE 'Yes' 
# MAGIC         END AS broken_case_flg,
# MAGIC         cij.invoicedate AS invoice_pricing_dt,
# MAGIC         cit.qty * COALESCE(di.cigs_sleeve_contents, 0) AS cigarette_sleeve_count_qty,
# MAGIC         cit.inventqty * COALESCE(di.standard_cost_per_retailer_case, 0) AS warehouse_cogs_xmt,
# MAGIC         COALESCE((SELECT SUM(ttrans.taxamount)
# MAGIC          FROM taxtrans ttrans
# MAGIC          JOIN taxtable tt 
# MAGIC            ON ttrans.taxcode = tt.taxcode 
# MAGIC            AND ttrans.dataareaid = tt.dataareaid
# MAGIC          WHERE ttrans.inventtransid = cit.inventtransid
# MAGIC            AND ttrans.dataareaid = cit.dataareaid
# MAGIC            AND tt.taxaccountgroup = 'WET'), 0) AS wet_xmt,
# MAGIC         COALESCE((SELECT SUM(ttrans.taxamount)
# MAGIC          FROM taxtrans ttrans
# MAGIC          JOIN taxtable tt 
# MAGIC            ON ttrans.taxcode = tt.taxcode 
# MAGIC            AND ttrans.dataareaid = tt.dataareaid
# MAGIC          WHERE ttrans.inventtransid = cit.inventtransid
# MAGIC            AND ttrans.dataareaid = cit.dataareaid
# MAGIC            AND tt.taxaccountgroup = 'GST'), 0) AS gst_xmt,
# MAGIC         st.custaccount AS cust_account,
# MAGIC         cit.linenum AS invoice_line_number,
# MAGIC         CASE WHEN msl.substitutioncode = 0 THEN 'N' 
# MAGIC              ELSE 'Y' 
# MAGIC         END AS item_substitute_flag,
# MAGIC         sl.linenum AS order_number_line,
# MAGIC         sl.salescategory AS category_code,
# MAGIC         CAST(NULL AS STRING) AS order_pricing_code,
# MAGIC         cit.pdscwqty AS extended_catch_weight,
# MAGIC         sl.lineamount AS order_line_amount,
# MAGIC         cij.invoiceamount AS invoice_amount,
# MAGIC         cit.lineamount AS extended_non_inventory_sales,
# MAGIC         CASE WHEN sl.isfreeitemline = 0 THEN 'No'
# MAGIC              WHEN sl.isfreeitemline = 1 THEN 'Yes'
# MAGIC         END AS is_bonus_item,
# MAGIC         st.metcreditchecksalesorder AS met_credit_check_sales_order,
# MAGIC         st.metsalesordertype AS met_sales_order_type,
# MAGIC         CAST(NULL AS STRING) AS normal_price,
# MAGIC         CAST(NULL AS STRING) AS claim_amount,
# MAGIC         st.createdby AS sales_created_by,
# MAGIC         st.createddatetime AS sales_created_date_time,
# MAGIC         st.currencycode AS currency_code,
# MAGIC         cij.customerref AS customer_ref,
# MAGIC         st.customerref AS customer_po_ref,
# MAGIC         cit.dataareaid AS dataarea_id,
# MAGIC         mst.eventid AS event_id,
# MAGIC         cij.intercompanyposted AS inter_company_posted,
# MAGIC         cij.intercompanypurchid AS inter_company_purch_id,
# MAGIC         st.metroute AS met_route,
# MAGIC         st.metroutestopnum AS met_route_stop,
# MAGIC         st.modifiedby AS sales_modified_by,
# MAGIC         dpt.name AS sales_rep_name,
# MAGIC         CASE mst.orderprocessingstatus
# MAGIC             WHEN 0 THEN 'None'
# MAGIC             WHEN 1 THEN 'IOM Sync Completed'
# MAGIC             WHEN 2 THEN 'Ready For Pricing'
# MAGIC             WHEN 3 THEN 'Pricing Completed'
# MAGIC             WHEN 4 THEN 'Optimisation Completed'
# MAGIC             WHEN 5 THEN 'Pending Processing'
# MAGIC             WHEN 6 THEN 'Ready For Invoicing'
# MAGIC             ELSE 'Unknown'
# MAGIC         END AS order_processing_status,
# MAGIC         hw.personnelnumber AS sales_responsible_id,
# MAGIC         st.receiptdateconfirmed AS receipt_date_confirmed,
# MAGIC         st.receiptdaterequested AS receipt_date_requested,
# MAGIC         st.salesname AS sales_name,
# MAGIC         'Invoiced' AS sales_status,
# MAGIC         st.shippingdateconfirmed AS shipping_date_confirmed,
# MAGIC         st.shippingdaterequested AS shipping_date_requested,
# MAGIC         cit.discamount AS discount_amount,
# MAGIC         sl.salesprice AS unit_price,
# MAGIC         sl.qtyordered AS qty_ordered,
# MAGIC         sl.salesunit AS sales_unit,
# MAGIC         msl.salesunitweight AS sales_unit_weight,
# MAGIC         sl.salesqty AS sold_units_sales_order,
# MAGIC         cit.taxitemgroup AS tax_item_group,
# MAGIC         cij.createddatetime AS invoice_created_date_time,
# MAGIC         msl.transferordernumber AS transfer_order_number,
# MAGIC         msl.substitutioncode AS substitution_code,
# MAGIC         (SELECT MAX(ttrans.taxvalue)
# MAGIC          FROM taxtrans ttrans
# MAGIC          JOIN taxtable tt 
# MAGIC            ON ttrans.taxcode = tt.taxcode 
# MAGIC            AND ttrans.dataareaid = tt.dataareaid
# MAGIC          WHERE ttrans.inventtransid = cit.inventtransid
# MAGIC            AND ttrans.dataareaid = cit.dataareaid
# MAGIC            AND tt.taxaccountgroup = 'GST') AS gst_rate,
# MAGIC         (SELECT MAX(ttrans.taxvalue)
# MAGIC          FROM taxtrans ttrans
# MAGIC          JOIN taxtable tt 
# MAGIC            ON ttrans.taxcode = tt.taxcode 
# MAGIC            AND ttrans.dataareaid = tt.dataareaid
# MAGIC          WHERE ttrans.inventtransid = cit.inventtransid
# MAGIC            AND ttrans.dataareaid = cit.dataareaid
# MAGIC            AND tt.taxaccountgroup = 'WET') AS wet_rate,
# MAGIC         COALESCE((SELECT SUM(value) 
# MAGIC          FROM markuptrans mt 
# MAGIC          WHERE mt.transtableid = st.tableid 
# MAGIC            AND mt.transrecid = st.recid 
# MAGIC            AND mt.dataareaid = st.dataareaid), 0) +
# MAGIC         COALESCE((SELECT SUM(value) 
# MAGIC          FROM markuptrans mt 
# MAGIC          WHERE mt.transtableid = sl.tableid 
# MAGIC            AND mt.transrecid = sl.recid 
# MAGIC            AND mt.dataareaid = sl.dataareaid), 0) AS header_line_charges,
# MAGIC         COALESCE((SELECT SUM(value) 
# MAGIC          FROM markuptrans mt 
# MAGIC          WHERE mt.transtableid = sl.tableid 
# MAGIC            AND mt.transrecid = sl.recid 
# MAGIC            AND mt.dataareaid = sl.dataareaid), 0) AS line_charge,
# MAGIC         sl.salesqty * sl.salesprice AS extended_gross_sales,
# MAGIC         di.item_pack AS units_per_case,
# MAGIC         di.prod_mat_nm,
# MAGIC         CASE cij.custgroup WHEN 'MT11' THEN 'Y' ELSE 'N' END AS internal_sales_ind,
# MAGIC         CAST(NULL AS STRING) AS memo_code, -- waiting on business Iteration 2 missing field
# MAGIC         CAST(NULL AS DOUBLE) AS standard_cost_case_rate_amt, -- di.ActualCost Iteration 2 missing item field
# MAGIC         CAST(NULL AS STRING) AS cds_item_ind,           -- di.IsCdsItem Iteration 2 missing item field
# MAGIC         CAST(NULL AS STRING) AS prod_mat_cd, -- di.CDSMaterialType Iteration 2 missing item field
# MAGIC         CAST(NULL AS INT) AS consumer_unit_qty,         -- di.ConsUnitPerTradeUnit Iteration 2 missing item field
# MAGIC         CAST(NULL AS STRING) AS hist_contract_bottler_flg, -- di.ContractBottling Iteration 2 missing item field
# MAGIC         CAST(NULL AS STRING) AS banner_group_cd,
# MAGIC         CAST(NULL AS STRING) AS fulfillment_cd,
# MAGIC         CAST(NULL AS STRING) AS fulfillment_dsc,
# MAGIC         CAST(NULL AS STRING) AS invoice_page_num,
# MAGIC         CAST(NULL AS STRING) AS invoice_typ,
# MAGIC         CAST(NULL AS STRING) AS item_type_cd,
# MAGIC         CAST(NULL AS STRING) AS order_typ,
# MAGIC         CAST(NULL AS STRING) AS original_order_typ,
# MAGIC         CAST(NULL AS STRING) AS original_product_cd,
# MAGIC         CAST(NULL AS STRING) AS parcel_buy_group_cd,
# MAGIC         CAST(NULL AS STRING) AS qda_bonus_stock_ind,
# MAGIC         CAST(NULL AS STRING) AS qda_level_cd,
# MAGIC         CAST(NULL AS STRING) AS src_fulfillment_cd,
# MAGIC         CAST(NULL AS STRING) AS substitue_product_cd,
# MAGIC         CAST(NULL AS STRING) AS underbond_sale_invoice_ind,
# MAGIC         CAST(NULL AS DOUBLE) AS actual_deal_rate,
# MAGIC         CAST(NULL AS DOUBLE) AS actual_group_allow_amt,
# MAGIC         CAST(NULL AS DOUBLE) AS actual_price_override_amt,
# MAGIC         CAST(NULL AS DOUBLE) AS actual_promotion_deal_amt,
# MAGIC         CAST(NULL AS DOUBLE) AS actual_universal_deal_amt,
# MAGIC         CAST(NULL AS DOUBLE) AS adjusted_qty,
# MAGIC         CAST(NULL AS DOUBLE) AS available_deal_rate,
# MAGIC         CAST(NULL AS DOUBLE) AS base_case_rate,
# MAGIC         CAST(NULL AS DOUBLE) AS broken_load_xmt,
# MAGIC         CAST(NULL AS DOUBLE) AS cch_vendor_xmt,
# MAGIC         CAST(NULL AS DOUBLE) AS claim_vendor_xmt,
# MAGIC         CAST(NULL AS DOUBLE) AS deli_weight_sh_qty,
# MAGIC         CAST(NULL AS DOUBLE) AS duty_case_rate_amt,
# MAGIC         CAST(NULL AS DOUBLE) AS duty_free_cost_case_rate_amt,
# MAGIC         CAST(NULL AS DOUBLE) AS duty_per_lt_alcohol_rate_amt,
# MAGIC         CAST(NULL AS DOUBLE) AS extended_milk_litreage_qty,
# MAGIC         CAST(NULL AS DOUBLE) AS funded_claim_xmt,
# MAGIC         CAST(NULL AS DOUBLE) AS gca_claimable_xmt,
# MAGIC         CAST(NULL AS DOUBLE) AS gca_non_claimable_xmt,
# MAGIC         CAST(NULL AS DOUBLE) AS duty_free_cost_xmt,
# MAGIC         CAST(NULL AS DOUBLE) AS gross_case_rate,
# MAGIC         CAST(NULL AS DOUBLE) AS group_allowance_amt,
# MAGIC         CAST(NULL AS DOUBLE) AS margin_xmt,
# MAGIC         CAST(NULL AS DOUBLE) AS milk_levy_xmt,
# MAGIC         CAST(NULL AS DOUBLE) AS mpo_allowance_xmt,
# MAGIC         CAST(NULL AS DOUBLE) AS promo_retail_price,
# MAGIC         CAST(NULL AS DOUBLE) AS qda_actual_amt,
# MAGIC         CAST(NULL AS DOUBLE) AS qda_claimable_amt,
# MAGIC         CAST(NULL AS DOUBLE) AS rebate_retail_unit_amt,
# MAGIC         CAST(NULL AS DOUBLE) AS rebate_retail_unit_xmt,
# MAGIC         CAST(NULL AS DOUBLE) AS recoverable_price_override_amt,
# MAGIC         CAST(NULL AS DOUBLE) AS recoverable_promotion_deal_amt,
# MAGIC         CAST(NULL AS DOUBLE) AS recoverable_universal_deal_amt,
# MAGIC         CAST(NULL AS DOUBLE) AS retail_case_rate,
# MAGIC         CAST(NULL AS DOUBLE) AS sco_allowance_xmt,
# MAGIC         CAST(NULL AS DOUBLE) AS shorten_buy_income_xmt,
# MAGIC         CAST(NULL AS DOUBLE) AS standard_cost_xmt,
# MAGIC         CAST(NULL AS DOUBLE) AS strata_markup_amt,
# MAGIC         CAST(NULL AS DOUBLE) AS total_cost_xmt,
# MAGIC         CAST(NULL AS DOUBLE) AS ullage_rebate_xmt,
# MAGIC         CAST(NULL AS DOUBLE) AS ullage_allowance_xmt,
# MAGIC         CAST(NULL AS DOUBLE) AS unfunded_claim_xmt,
# MAGIC         CAST(NULL AS DOUBLE) AS vendor_price_match_xmt,
# MAGIC         CAST(NULL AS DOUBLE) AS wholesale_price_amt,
# MAGIC         CAST(NULL AS DOUBLE) AS warehouse_sales_fee_xmt,
# MAGIC         CAST(NULL AS DOUBLE) AS standard_units_per_case,
# MAGIC         CAST(NULL AS DOUBLE) AS price_override_amt,
# MAGIC         CAST(NULL AS STRING) AS price_override_cd,
# MAGIC         CAST(NULL AS STRING) AS deleted_flg,
# MAGIC         CAST(NULL AS DOUBLE) AS orig_ordered_qty,
# MAGIC         CAST(NULL AS DOUBLE) AS wet_amt,
# MAGIC         CAST(NULL AS DOUBLE) AS gst_amt,
# MAGIC         CAST(NULL AS DOUBLE) AS luc_excl_gst_xmt,
# MAGIC         CAST(NULL AS INT) AS fisc_year,
# MAGIC         CAST(NULL AS DECIMAL(10,0)) AS extract_day_num,
# MAGIC         -- System Columns
# MAGIC         cit.sinkmodifiedon AS sink_modified_on,
# MAGIC         CURRENT_TIMESTAMP() AS created_dt,
# MAGIC         CURRENT_TIMESTAMP() AS updated_dt, 
# MAGIC         CAST(NULL AS INT) AS created_batch_no,
# MAGIC         'MANUAL' AS created_by,
# MAGIC         CAST(NULL AS INT) AS updated_batch_no,
# MAGIC         'MANUAL' AS updated_by,
# MAGIC         20 AS source_system_cd
# MAGIC     FROM custinvoicetrans cit
# MAGIC     JOIN custinvoicejour cij
# MAGIC         ON cij.invoiceid = cit.invoiceid 
# MAGIC         AND cij.dataareaid = cit.dataareaid
# MAGIC     JOIN salesline sl 
# MAGIC         ON sl.inventtransid = cit.inventtransid 
# MAGIC         AND sl.dataareaid = cit.dataareaid
# MAGIC     JOIN salestable st 
# MAGIC         ON st.salesid = sl.salesid 
# MAGIC         AND st.dataareaid = sl.dataareaid
# MAGIC     LEFT JOIN hcmworker hw 
# MAGIC         ON hw.recid = st.workersalesresponsible 
# MAGIC         AND hw.dataareaid = st.dataareaid
# MAGIC     LEFT JOIN dirpartytable dpt 
# MAGIC         ON dpt.recid = hw.person 
# MAGIC         AND dpt.dataareaid = hw.dataareaid
# MAGIC     LEFT JOIN logisticspostaladdress lpa 
# MAGIC         ON st.deliverypostaladdress = lpa.recid 
# MAGIC         AND lpa.dataareaid = st.dataareaid
# MAGIC     LEFT JOIN metsalesline msl 
# MAGIC         ON msl.salesline = sl.recid 
# MAGIC         AND msl.dataareaid = sl.dataareaid
# MAGIC     LEFT JOIN metsalestable mst 
# MAGIC         ON mst.salestable = st.recid 
# MAGIC         AND mst.dataareaid = st.dataareaid
# MAGIC     LEFT JOIN dim_item di 
# MAGIC         ON di.product_cd = cit.itemid 
# MAGIC         AND di.brch_num = cij.inventlocationid
# MAGIC         --AND di.dataareaid = cit.dataareaid
# MAGIC         AND di.source_system_cd IN (1, 20)
# MAGIC     LEFT JOIN dim_customer dc
# MAGIC         ON dc.customer_cd = st.custaccount
# MAGIC         AND dc.warehouse = st.inventlocationid
# MAGIC         AND dc.dataareaid = st.dataareaid
# MAGIC     LEFT JOIN dim_location dl
# MAGIC         ON dl.branch_num = st.inventlocationid
# MAGIC         AND dl.dataarea_id = cit.dataareaid
# MAGIC     LEFT JOIN dim_vendor dv
# MAGIC         ON dv.supplier_cd = sl.sourcingvendaccount
# MAGIC         AND dv.assigned_wh = st.inventlocationid
# MAGIC )
# MAGIC SELECT *
# MAGIC FROM final

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC     insert into table lh_cdm_int.fct_sales_invoice_details_d365 (pk_hash_sk, date_sk, location_sk, customer_sk, item_sk, vendor_sk, dataareaid, order_num, line_sequence_num, invoice_num, invoice_line_num, order_origin_cd, inter_branch_typ, promotion_price_ind, cases_supplied_qty, cost_case_rate, extended_litreage_qty, extended_weight_qty, gross_case_xmt, gross_ordered_qty, nett_supplied_qty, standard_sales_case_qty, warehouse_sales_xmt, standard_sales_unit_qty, broken_case_flg, invoice_pricing_dt, cigarette_sleeve_count_qty, warehouse_cogs_xmt, banner_group_cd, extract_day_num, fulfillment_cd, fulfillment_dsc, invoice_page_num, invoice_typ, item_type_cd, order_typ, original_order_typ, original_product_cd, parcel_buy_group_cd, qda_bonus_stock_ind, qda_level_cd, src_fulfillment_cd, substitue_product_cd, underbond_sale_invoice_ind, actual_deal_rate, actual_group_allow_amt, actual_price_override_amt, actual_promotion_deal_amt, actual_universal_deal_amt, adjusted_qty, available_deal_rate, base_case_rate, broken_load_xmt, cch_vendor_xmt, claim_vendor_xmt, deli_weight_sh_qty, duty_case_rate_amt, duty_free_cost_case_rate_amt, duty_per_lt_alcohol_rate_amt, extended_milk_litreage_qty, funded_claim_xmt, gca_claimable_xmt, gca_non_claimable_xmt, duty_free_cost_xmt, gross_case_rate, group_allowance_amt, margin_xmt, milk_levy_xmt, mpo_allowance_xmt, units_per_case, promo_retail_price, qda_actual_amt, qda_claimable_amt, rebate_retail_unit_amt, rebate_retail_unit_xmt, recoverable_price_override_amt, recoverable_promotion_deal_amt, recoverable_universal_deal_amt, retail_case_rate, sco_allowance_xmt, shorten_buy_income_xmt, standard_cost_case_rate_amt, standard_cost_xmt, strata_markup_amt, total_cost_xmt, ullage_rebate_xmt, ullage_allowance_xmt, unfunded_claim_xmt, vendor_price_match_xmt, wholesale_price_amt, warehouse_sales_fee_xmt, standard_units_per_case, internal_sales_ind, cds_item_ind, prod_mat_cd, prod_mat_nm, consumer_unit_qty, price_override_amt, price_override_cd, deleted_flg, orig_ordered_qty, wet_amt, gst_amt, luc_excl_gst_xmt, fisc_year, hist_contract_bottler_flg, cust_account, invoice_line_number, memo_code, item_substitute_flag, order_number_line, category_code, order_pricing_code, extended_catch_weight, order_line_amount, invoice_amount, extended_non_inventory_sales, is_bonus_item, met_credit_check_sales_order, met_sales_order_type, normal_price, claim_amount, sales_created_by, sales_created_date_time, currency_code, customer_ref, customer_po_ref, dataarea_id, event_id, inter_company_posted, inter_company_purch_id, met_route, met_route_stop, sales_modified_by, sales_rep_name, order_processing_status, sales_responsible_id, receipt_date_confirmed, receipt_date_requested, sales_name, sales_status, shipping_date_confirmed, shipping_date_requested, discount_amount, unit_price, qty_ordered, sales_unit, sales_unit_weight, sold_units_sales_order, tax_item_group, invoice_created_date_time, transfer_order_number, substitution_code, wet_xmt, gst_xmt, gst_rate, wet_rate, header_line_charges, line_charge, extended_gross_sales, sink_modified_on, created_dt, updated_dt, created_batch_no, created_by, updated_batch_no, updated_by, source_system_cd)
# MAGIC     select pk_hash_sk, date_sk, location_sk, customer_sk, item_sk, vendor_sk, dataareaid, order_num, line_sequence_num, invoice_num, invoice_line_num, order_origin_cd, inter_branch_typ, promotion_price_ind, cases_supplied_qty, cost_case_rate, extended_litreage_qty, extended_weight_qty, gross_case_xmt, gross_ordered_qty, nett_supplied_qty, standard_sales_case_qty, warehouse_sales_xmt, standard_sales_unit_qty, broken_case_flg, invoice_pricing_dt, cigarette_sleeve_count_qty, warehouse_cogs_xmt, banner_group_cd, extract_day_num, fulfillment_cd, fulfillment_dsc, invoice_page_num, invoice_typ, item_type_cd, order_typ, original_order_typ, original_product_cd, parcel_buy_group_cd, qda_bonus_stock_ind, qda_level_cd, src_fulfillment_cd, substitue_product_cd, underbond_sale_invoice_ind, actual_deal_rate, actual_group_allow_amt, actual_price_override_amt, actual_promotion_deal_amt, actual_universal_deal_amt, adjusted_qty, available_deal_rate, base_case_rate, broken_load_xmt, cch_vendor_xmt, claim_vendor_xmt, deli_weight_sh_qty, duty_case_rate_amt, duty_free_cost_case_rate_amt, duty_per_lt_alcohol_rate_amt, extended_milk_litreage_qty, funded_claim_xmt, gca_claimable_xmt, gca_non_claimable_xmt, duty_free_cost_xmt, gross_case_rate, group_allowance_amt, margin_xmt, milk_levy_xmt, mpo_allowance_xmt, units_per_case, promo_retail_price, qda_actual_amt, qda_claimable_amt, rebate_retail_unit_amt, rebate_retail_unit_xmt, recoverable_price_override_amt, recoverable_promotion_deal_amt, recoverable_universal_deal_amt, retail_case_rate, sco_allowance_xmt, shorten_buy_income_xmt, standard_cost_case_rate_amt, standard_cost_xmt, strata_markup_amt, total_cost_xmt, ullage_rebate_xmt, ullage_allowance_xmt, unfunded_claim_xmt, vendor_price_match_xmt, wholesale_price_amt, warehouse_sales_fee_xmt, standard_units_per_case, internal_sales_ind, cds_item_ind, prod_mat_cd, prod_mat_nm, consumer_unit_qty, price_override_amt, price_override_cd, deleted_flg, orig_ordered_qty, wet_amt, gst_amt, luc_excl_gst_xmt, fisc_year, hist_contract_bottler_flg, cust_account, invoice_line_number, memo_code, item_substitute_flag, order_number_line, category_code, order_pricing_code, extended_catch_weight, order_line_amount, invoice_amount, extended_non_inventory_sales, is_bonus_item, met_credit_check_sales_order, met_sales_order_type, normal_price, claim_amount, sales_created_by, sales_created_date_time, currency_code, customer_ref, customer_po_ref, dataarea_id, event_id, inter_company_posted, inter_company_purch_id, met_route, met_route_stop, sales_modified_by, sales_rep_name, order_processing_status, sales_responsible_id, receipt_date_confirmed, receipt_date_requested, sales_name, sales_status, shipping_date_confirmed, shipping_date_requested, discount_amount, unit_price, qty_ordered, sales_unit, sales_unit_weight, sold_units_sales_order, tax_item_group, invoice_created_date_time, transfer_order_number, substitution_code, wet_xmt, gst_xmt, gst_rate, wet_rate, header_line_charges, line_charge, extended_gross_sales, sink_modified_on, created_dt, updated_dt, created_batch_no, created_by, updated_batch_no, updated_by, source_system_cd from fct_sales_invoice_details_d365__dbt_tmp

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }
