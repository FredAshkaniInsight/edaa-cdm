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
CREATE TABLE IF NOT EXISTS lh_cdm_margin.fct_fees_line_d365 (
          date_sk BIGINT,
          location_sk BIGINT,
          customer_sk BIGINT,
          vendor_sk BIGINT,
          item_sk BIGINT,
          data_area_id STRING,
          sales_id STRING,
          sales_line_number BIGINT,
          invoice_id STRING,
          invoice_line_number DECIMAL(38,0),
          credit_ord_flg STRING,
          fee_or_allowance_flag STRING,
          code_type_flag STRING,
          rate_code STRING,
          rate_code_description STRING,
          fee_amount FLOAT,
          fee_code STRING,
          fee_code_description STRING,
          item_type STRING,
          customer_group_code STRING,
          module_category STRING,
          order_type STRING,
          markup_code STRING,
          fee_line_num STRING,
          markup_text STRING,
          tax_amount STRING,
          tax_group STRING,
          item_tax_group STRING,
          original_charge STRING,
          original_value STRING,
          charges_value STRING,
          is_advanced_line_prorated STRING,
          auto_charge STRING,
          broker_contract_fee STRING,
          is_overridden_line STRING,
          override_flag STRING,
          charges_method STRING,
          document_status STRING,
          markup_category STRING,
          component_code STRING,
          code_type_flag_master STRING,
          distribution_fee_type STRING,
          fee_rate STRING,
          include_in_sales_flag STRING,
          include_in_price_flag STRING,
          gross_net_weight_flag STRING,
          gst_code STRING,
          price_match_fee_flag STRING,
          exclude_from_min_del_fee_calc STRING,
          variable_rate_flag STRING,
          fee_ratable_flag STRING,
          fee_taxable_flag STRING,
          code_type_flag_description STRING,
          created_dt TIMESTAMP,
          created_by STRING,
          sink_modified_on TIMESTAMP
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
    create or replace temporary view fct_fees_line_d365__dbt_tmp as
WITH salestable_cte AS (
    SELECT *
    FROM lh_sc_d365.salestable
),
salesline_cte AS (
    SELECT *
    FROM lh_sc_d365.salesline
),
custinvoicejour_cte AS (
    SELECT *
    FROM lh_sc_d365.custinvoicejour
),
custinvoicetrans_cte AS (
    SELECT *
    FROM lh_sc_d365.custinvoicetrans
),
markuptrans_cte AS (
    SELECT *
     FROM lh_sc_d365.markuptrans 
),
metsaleslinepricecomponent_cte AS (
    SELECT *
    FROM lh_sc_d365.metsaleslinepricecomponent
),
pe_fee_ref_cte AS (
    SELECT *
    FROM lh_sc_perep.PE_FEE_REF
),
globaloptionsetmetadata_cte AS (
    SELECT *
    FROM lh_sc_d365.GlobalOptionsetMetadata
),
dim_customer_cte AS (
    SELECT *
    FROM lh_cdm_cmn.dim_customer
    WHERE active_flag = 'Y'
),
dim_item_cte AS (
    SELECT *
    FROM lh_cdm_cmn.dim_item
    WHERE active_flag = 'Y'
),
dim_location_cte AS (
    SELECT *
    FROM lh_cdm_cmn.dim_location
    WHERE active_flag = 'Y'
),
dim_date_cte AS (
    SELECT *
    FROM lh_cdm_cmn.dim_date
),
dim_vendor_cte AS (
    SELECT *
    FROM lh_cdm_cmn.dim_vendor
    WHERE active_flag = 'Y'
),
final AS(
SELECT
    NULL                                        AS pk_hash_sk,
    cdl_d.date_sk                               AS date_sk,
    cdl_l.location_sk                           AS location_sk,
    cdl_c.customer_sk                           AS customer_sk,
    cdl_v.vendor_sk                             AS vendor_sk,
    sl.itemid                                   AS item_sk,
    st.dataareaid                               AS data_area_id,
    st.salesid                                  AS sales_id,
    sl.linenum                                  AS sales_line_number,
    cij.invoiceid                               AS invoice_id,
    cit.linenum                                 AS invoice_line_number,
    CASE WHEN st.metcreditchecksalesorder = 1 THEN 'Yes'
         WHEN st.metcreditchecksalesorder = 0 THEN 'No'
    END                                         AS credit_ord_flg,
    'FEE'                                       AS fee_or_allowance_flag,
    pfr.CodeTypeFlag                            AS code_type_flag,
    pfr.RateCode                                AS rate_code,
    pfr.RateCodeDescription                     AS rate_code_description,      
    mt.value                                    AS fee_amount,
    pfr.FeeCode                                 AS fee_code,
    pfr.FeeCodeDescription                      AS fee_code_description,
    cdl_i.item_type_cd                          AS item_type,
    st.custgroup                                AS customer_group_code,
    CASE WHEN mt.modulecategory = 0 THEN 'Heading'
         WHEN mt.modulecategory = 1 THEN 'Line'
    END                                         AS module_category,
    st.salestype                                AS order_type,
    mt.markupcode                               AS markup_code,
    mt.linenum                                  AS fee_line_num,
    mt.txt                                      AS markup_text,
    mt.taxamount                                AS tax_amount,
    mt.taxgroup                                 AS tax_group,
    mt.taxitemgroup                             AS item_tax_group,
    mt.mcroriginalmiscchargevalue               AS original_charge,
    mt.previousoverriddenfieldvalue             AS original_value,
    mt.previousvalue                            AS charges_value,
    mt.isadvancedlineprorated                   AS is_advanced_line_prorated,
    CASE WHEN mt.isautocharge = 1 THEN 'Yes'
         WHEN mt.isautocharge = 0 THEN 'No'
    END                                         AS auto_charge,
    CASE WHEN mt.mcrbrokercontractfee = 1 THEN 'Yes'
         WHEN mt.mcrbrokercontractfee = 0 THEN 'No'
    END                                         AS broker_contract_fee,
    CASE WHEN mt.isoverriddenline = 1 THEN 'Yes'
         WHEN mt.isoverriddenline = 0 THEN 'No'
    END                                         AS is_overridden_line,
    CASE WHEN mt.mcrmiscchargeoverride = 1 THEN 'Yes'
         WHEN mt.mcrmiscchargeoverride = 0 THEN 'No'
    END                                         AS override_flag,
    gom_cm.localizedlabel                       AS charges_method,
    gom_ds.localizedlabel                       AS document_status,
    gom_mc.localizedlabel                       AS markup_category,
    NULL                                        AS component_code, -- check this . Missing in new file upload
    pfr.CodeTypeFlag_Master                     AS code_type_flag_master,
    pfr.DistributionFeeType                     AS distribution_fee_type,
    pfr.FeeRate                                 AS fee_rate,
    pfr.IncludeinSalesFlag                      AS include_in_sales_flag,
    pfr.IncludeinPriceFlag                      AS include_in_price_flag,
    pfr.GrossNetWeightFlag                      AS gross_net_weight_flag,
    pfr.GSTCode                                 AS gst_code,
    pfr.PriceMatchFeeFlag                       AS price_match_fee_flag,
    pfr.ExcludeFromMinDelFeeCalc                AS exclude_from_min_del_fee_calc,
    pfr.VariableRateFlag                        AS variable_rate_flag,
    pfr.FeeRatableFlag                          AS fee_ratable_flag,
    pfr.FeeTaxableFlag                          AS fee_taxable_flag,
    pfr.CodeTypeFlagDescription                 AS code_type_flag_description,
    mt.createddatetime                          AS created_dt,
    mt.createdby                                AS created_by,
    GREATEST(
         COALESCE(st.sinkmodifiedon, TIMESTAMP('1900-01-01')),
         COALESCE(sl.sinkmodifiedon, TIMESTAMP('1900-01-01'))
        )                                       AS sink_modified_on
FROM salestable_cte st
LEFT JOIN salesline_cte sl
       ON st.salesid = sl.salesid
      AND st.dataareaid = sl.dataareaid
LEFT JOIN custinvoicejour_cte cij
       ON cij.salesid = st.salesid
      AND cij.dataareaid = st.dataareaid
LEFT JOIN custinvoicetrans_cte cit
       ON cit.inventtransid = sl.inventtransid
      AND cit.dataareaid = sl.dataareaid
LEFT JOIN markuptrans_cte mt
       ON mt.transtableid = sl.tableid
      AND mt.transrecid = sl.recid
      AND mt.linenum IS NOT NULL
LEFT JOIN metsaleslinepricecomponent_cte mslpc
       ON sl.inventtransid = mslpc.inventtransid
      AND sl.dataareaid = mslpc.dataareaid
LEFT JOIN pe_fee_ref_cte pfr
       ON st.inventlocationid = pfr.LocationId
      AND mslpc.pricecoderef = pfr.RateCode
      AND mslpc.feecode = pfr.FeeCode
LEFT JOIN globaloptionsetmetadata_cte gom_cm
       ON gom_cm.entityname = 'markuptrans'
      AND gom_cm.optionsetname = 'metchargesmethod'
      AND gom_cm.option = mt.metchargesmethod
LEFT JOIN globaloptionsetmetadata_cte gom_ds
       ON gom_ds.entityname = 'markuptrans'
      AND gom_ds.optionsetname = 'documentstatus'
      AND gom_ds.option = mt.documentstatus
LEFT JOIN globaloptionsetmetadata_cte gom_mc
       ON gom_mc.entityname = 'markuptrans'
      AND gom_mc.optionsetname = 'markupcategory'
      AND gom_mc.option = mt.markupcategory
LEFT JOIN dim_customer_cte cdl_c
       ON st.custaccount = cdl_c.customer_cd
      AND st.inventlocationid = cdl_c.warehouse
      AND cdl_c.dataareaid = st.dataareaid
LEFT JOIN dim_item_cte cdl_i
       ON cij.inventlocationid = cdl_i.brch_num
      AND cit.itemid = cdl_i.product_cd
      AND cdl_i.dataareaid = cij.dataareaid
      AND cdl_i.dataareaid = cit.dataareaid
LEFT JOIN dim_location_cte cdl_l
       ON cdl_l.branch_num = st.inventlocationid
      AND cdl_l.dataarea_id = st.dataareaid
LEFT JOIN dim_date_cte cdl_d
       ON cdl_d.greg_date = cij.invoicedate
LEFT JOIN dim_vendor_cte cdl_v
       ON cdl_v.supplier_cd = sl.sourcingvendaccount
      AND cdl_v.assigned_wh = st.inventlocationid
      AND cdl_v.dataarea_id = sl.dataareaid
      AND cdl_v.dataarea_id = st.dataareaid
WHERE st.salesstatus = 3
  AND st.metsalesordertype IS NOT NULL
  AND st.metsalesordertype NOT IN ('CHARGE THROUGH', '')
  )
SELECT *
  FROM final
 WHERE sink_modified_on > COALESCE((SELECT MAX(sink_modified_on) FROM lh_cdm_margin.fct_fees_line_d365), '1900-01-01')'''

for s in sql.split(';\n'):
    spark.sql(s)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


sql = '''
    insert into table lh_cdm_margin.fct_fees_line_d365 (date_sk, location_sk, customer_sk, vendor_sk, item_sk, data_area_id, sales_id, sales_line_number, invoice_id, invoice_line_number, credit_ord_flg, fee_or_allowance_flag, code_type_flag, rate_code, rate_code_description, fee_amount, fee_code, fee_code_description, item_type, customer_group_code, module_category, order_type, markup_code, fee_line_num, markup_text, tax_amount, tax_group, item_tax_group, original_charge, original_value, charges_value, is_advanced_line_prorated, auto_charge, broker_contract_fee, is_overridden_line, override_flag, charges_method, document_status, markup_category, component_code, code_type_flag_master, distribution_fee_type, fee_rate, include_in_sales_flag, include_in_price_flag, gross_net_weight_flag, gst_code, price_match_fee_flag, exclude_from_min_del_fee_calc, variable_rate_flag, fee_ratable_flag, fee_taxable_flag, code_type_flag_description, created_dt, created_by, sink_modified_on)
    select date_sk, location_sk, customer_sk, vendor_sk, item_sk, data_area_id, sales_id, sales_line_number, invoice_id, invoice_line_number, credit_ord_flg, fee_or_allowance_flag, code_type_flag, rate_code, rate_code_description, fee_amount, fee_code, fee_code_description, item_type, customer_group_code, module_category, order_type, markup_code, fee_line_num, markup_text, tax_amount, tax_group, item_tax_group, original_charge, original_value, charges_value, is_advanced_line_prorated, auto_charge, broker_contract_fee, is_overridden_line, override_flag, charges_method, document_status, markup_category, component_code, code_type_flag_master, distribution_fee_type, fee_rate, include_in_sales_flag, include_in_price_flag, gross_net_weight_flag, gst_code, price_match_fee_flag, exclude_from_min_del_fee_calc, variable_rate_flag, fee_ratable_flag, fee_taxable_flag, code_type_flag_description, created_dt, created_by, sink_modified_on from fct_fees_line_d365__dbt_tmp'''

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
# MAGIC CREATE TABLE IF NOT EXISTS lh_cdm_margin.fct_fees_line_d365 (
# MAGIC           date_sk BIGINT,
# MAGIC           location_sk BIGINT,
# MAGIC           customer_sk BIGINT,
# MAGIC           vendor_sk BIGINT,
# MAGIC           item_sk BIGINT,
# MAGIC           data_area_id STRING,
# MAGIC           sales_id STRING,
# MAGIC           sales_line_number BIGINT,
# MAGIC           invoice_id STRING,
# MAGIC           invoice_line_number DECIMAL(38,0),
# MAGIC           credit_ord_flg STRING,
# MAGIC           fee_or_allowance_flag STRING,
# MAGIC           code_type_flag STRING,
# MAGIC           rate_code STRING,
# MAGIC           rate_code_description STRING,
# MAGIC           fee_amount FLOAT,
# MAGIC           fee_code STRING,
# MAGIC           fee_code_description STRING,
# MAGIC           item_type STRING,
# MAGIC           customer_group_code STRING,
# MAGIC           module_category STRING,
# MAGIC           order_type STRING,
# MAGIC           markup_code STRING,
# MAGIC           fee_line_num STRING,
# MAGIC           markup_text STRING,
# MAGIC           tax_amount STRING,
# MAGIC           tax_group STRING,
# MAGIC           item_tax_group STRING,
# MAGIC           original_charge STRING,
# MAGIC           original_value STRING,
# MAGIC           charges_value STRING,
# MAGIC           is_advanced_line_prorated STRING,
# MAGIC           auto_charge STRING,
# MAGIC           broker_contract_fee STRING,
# MAGIC           is_overridden_line STRING,
# MAGIC           override_flag STRING,
# MAGIC           charges_method STRING,
# MAGIC           document_status STRING,
# MAGIC           markup_category STRING,
# MAGIC           component_code STRING,
# MAGIC           code_type_flag_master STRING,
# MAGIC           distribution_fee_type STRING,
# MAGIC           fee_rate STRING,
# MAGIC           include_in_sales_flag STRING,
# MAGIC           include_in_price_flag STRING,
# MAGIC           gross_net_weight_flag STRING,
# MAGIC           gst_code STRING,
# MAGIC           price_match_fee_flag STRING,
# MAGIC           exclude_from_min_del_fee_calc STRING,
# MAGIC           variable_rate_flag STRING,
# MAGIC           fee_ratable_flag STRING,
# MAGIC           fee_taxable_flag STRING,
# MAGIC           code_type_flag_description STRING,
# MAGIC           created_dt TIMESTAMP,
# MAGIC           created_by STRING,
# MAGIC           sink_modified_on TIMESTAMP
# MAGIC       )

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC     create or replace temporary view fct_fees_line_d365__dbt_tmp as
# MAGIC WITH salestable_cte AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_d365.salestable
# MAGIC ),
# MAGIC salesline_cte AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_d365.salesline
# MAGIC ),
# MAGIC custinvoicejour_cte AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_d365.custinvoicejour
# MAGIC ),
# MAGIC custinvoicetrans_cte AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_d365.custinvoicetrans
# MAGIC ),
# MAGIC markuptrans_cte AS (
# MAGIC     SELECT *
# MAGIC      FROM lh_sc_d365.markuptrans 
# MAGIC ),
# MAGIC metsaleslinepricecomponent_cte AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_d365.metsaleslinepricecomponent
# MAGIC ),
# MAGIC pe_fee_ref_cte AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_perep.PE_FEE_REF
# MAGIC ),
# MAGIC globaloptionsetmetadata_cte AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_d365.GlobalOptionsetMetadata
# MAGIC ),
# MAGIC dim_customer_cte AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_cdm_cmn.dim_customer
# MAGIC     WHERE active_flag = 'Y'
# MAGIC ),
# MAGIC dim_item_cte AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_cdm_cmn.dim_item
# MAGIC     WHERE active_flag = 'Y'
# MAGIC ),
# MAGIC dim_location_cte AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_cdm_cmn.dim_location
# MAGIC     WHERE active_flag = 'Y'
# MAGIC ),
# MAGIC dim_date_cte AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_cdm_cmn.dim_date
# MAGIC ),
# MAGIC dim_vendor_cte AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_cdm_cmn.dim_vendor
# MAGIC     WHERE active_flag = 'Y'
# MAGIC ),
# MAGIC final AS(
# MAGIC SELECT
# MAGIC     NULL                                        AS pk_hash_sk,
# MAGIC     cdl_d.date_sk                               AS date_sk,
# MAGIC     cdl_l.location_sk                           AS location_sk,
# MAGIC     cdl_c.customer_sk                           AS customer_sk,
# MAGIC     cdl_v.vendor_sk                             AS vendor_sk,
# MAGIC     sl.itemid                                   AS item_sk,
# MAGIC     st.dataareaid                               AS data_area_id,
# MAGIC     st.salesid                                  AS sales_id,
# MAGIC     sl.linenum                                  AS sales_line_number,
# MAGIC     cij.invoiceid                               AS invoice_id,
# MAGIC     cit.linenum                                 AS invoice_line_number,
# MAGIC     CASE WHEN st.metcreditchecksalesorder = 1 THEN 'Yes'
# MAGIC          WHEN st.metcreditchecksalesorder = 0 THEN 'No'
# MAGIC     END                                         AS credit_ord_flg,
# MAGIC     'FEE'                                       AS fee_or_allowance_flag,
# MAGIC     pfr.CodeTypeFlag                            AS code_type_flag,
# MAGIC     pfr.RateCode                                AS rate_code,
# MAGIC     pfr.RateCodeDescription                     AS rate_code_description,      
# MAGIC     mt.value                                    AS fee_amount,
# MAGIC     pfr.FeeCode                                 AS fee_code,
# MAGIC     pfr.FeeCodeDescription                      AS fee_code_description,
# MAGIC     cdl_i.item_type_cd                          AS item_type,
# MAGIC     st.custgroup                                AS customer_group_code,
# MAGIC     CASE WHEN mt.modulecategory = 0 THEN 'Heading'
# MAGIC          WHEN mt.modulecategory = 1 THEN 'Line'
# MAGIC     END                                         AS module_category,
# MAGIC     st.salestype                                AS order_type,
# MAGIC     mt.markupcode                               AS markup_code,
# MAGIC     mt.linenum                                  AS fee_line_num,
# MAGIC     mt.txt                                      AS markup_text,
# MAGIC     mt.taxamount                                AS tax_amount,
# MAGIC     mt.taxgroup                                 AS tax_group,
# MAGIC     mt.taxitemgroup                             AS item_tax_group,
# MAGIC     mt.mcroriginalmiscchargevalue               AS original_charge,
# MAGIC     mt.previousoverriddenfieldvalue             AS original_value,
# MAGIC     mt.previousvalue                            AS charges_value,
# MAGIC     mt.isadvancedlineprorated                   AS is_advanced_line_prorated,
# MAGIC     CASE WHEN mt.isautocharge = 1 THEN 'Yes'
# MAGIC          WHEN mt.isautocharge = 0 THEN 'No'
# MAGIC     END                                         AS auto_charge,
# MAGIC     CASE WHEN mt.mcrbrokercontractfee = 1 THEN 'Yes'
# MAGIC          WHEN mt.mcrbrokercontractfee = 0 THEN 'No'
# MAGIC     END                                         AS broker_contract_fee,
# MAGIC     CASE WHEN mt.isoverriddenline = 1 THEN 'Yes'
# MAGIC          WHEN mt.isoverriddenline = 0 THEN 'No'
# MAGIC     END                                         AS is_overridden_line,
# MAGIC     CASE WHEN mt.mcrmiscchargeoverride = 1 THEN 'Yes'
# MAGIC          WHEN mt.mcrmiscchargeoverride = 0 THEN 'No'
# MAGIC     END                                         AS override_flag,
# MAGIC     gom_cm.localizedlabel                       AS charges_method,
# MAGIC     gom_ds.localizedlabel                       AS document_status,
# MAGIC     gom_mc.localizedlabel                       AS markup_category,
# MAGIC     NULL                                        AS component_code, -- check this . Missing in new file upload
# MAGIC     pfr.CodeTypeFlag_Master                     AS code_type_flag_master,
# MAGIC     pfr.DistributionFeeType                     AS distribution_fee_type,
# MAGIC     pfr.FeeRate                                 AS fee_rate,
# MAGIC     pfr.IncludeinSalesFlag                      AS include_in_sales_flag,
# MAGIC     pfr.IncludeinPriceFlag                      AS include_in_price_flag,
# MAGIC     pfr.GrossNetWeightFlag                      AS gross_net_weight_flag,
# MAGIC     pfr.GSTCode                                 AS gst_code,
# MAGIC     pfr.PriceMatchFeeFlag                       AS price_match_fee_flag,
# MAGIC     pfr.ExcludeFromMinDelFeeCalc                AS exclude_from_min_del_fee_calc,
# MAGIC     pfr.VariableRateFlag                        AS variable_rate_flag,
# MAGIC     pfr.FeeRatableFlag                          AS fee_ratable_flag,
# MAGIC     pfr.FeeTaxableFlag                          AS fee_taxable_flag,
# MAGIC     pfr.CodeTypeFlagDescription                 AS code_type_flag_description,
# MAGIC     mt.createddatetime                          AS created_dt,
# MAGIC     mt.createdby                                AS created_by,
# MAGIC     GREATEST(
# MAGIC          COALESCE(st.sinkmodifiedon, TIMESTAMP('1900-01-01')),
# MAGIC          COALESCE(sl.sinkmodifiedon, TIMESTAMP('1900-01-01'))
# MAGIC         )                                       AS sink_modified_on
# MAGIC FROM salestable_cte st
# MAGIC LEFT JOIN salesline_cte sl
# MAGIC        ON st.salesid = sl.salesid
# MAGIC       AND st.dataareaid = sl.dataareaid
# MAGIC LEFT JOIN custinvoicejour_cte cij
# MAGIC        ON cij.salesid = st.salesid
# MAGIC       AND cij.dataareaid = st.dataareaid
# MAGIC LEFT JOIN custinvoicetrans_cte cit
# MAGIC        ON cit.inventtransid = sl.inventtransid
# MAGIC       AND cit.dataareaid = sl.dataareaid
# MAGIC LEFT JOIN markuptrans_cte mt
# MAGIC        ON mt.transtableid = sl.tableid
# MAGIC       AND mt.transrecid = sl.recid
# MAGIC       AND mt.linenum IS NOT NULL
# MAGIC LEFT JOIN metsaleslinepricecomponent_cte mslpc
# MAGIC        ON sl.inventtransid = mslpc.inventtransid
# MAGIC       AND sl.dataareaid = mslpc.dataareaid
# MAGIC LEFT JOIN pe_fee_ref_cte pfr
# MAGIC        ON st.inventlocationid = pfr.LocationId
# MAGIC       AND mslpc.pricecoderef = pfr.RateCode
# MAGIC       AND mslpc.feecode = pfr.FeeCode
# MAGIC LEFT JOIN globaloptionsetmetadata_cte gom_cm
# MAGIC        ON gom_cm.entityname = 'markuptrans'
# MAGIC       AND gom_cm.optionsetname = 'metchargesmethod'
# MAGIC       AND gom_cm.option = mt.metchargesmethod
# MAGIC LEFT JOIN globaloptionsetmetadata_cte gom_ds
# MAGIC        ON gom_ds.entityname = 'markuptrans'
# MAGIC       AND gom_ds.optionsetname = 'documentstatus'
# MAGIC       AND gom_ds.option = mt.documentstatus
# MAGIC LEFT JOIN globaloptionsetmetadata_cte gom_mc
# MAGIC        ON gom_mc.entityname = 'markuptrans'
# MAGIC       AND gom_mc.optionsetname = 'markupcategory'
# MAGIC       AND gom_mc.option = mt.markupcategory
# MAGIC LEFT JOIN dim_customer_cte cdl_c
# MAGIC        ON st.custaccount = cdl_c.customer_cd
# MAGIC       AND st.inventlocationid = cdl_c.warehouse
# MAGIC       AND cdl_c.dataareaid = st.dataareaid
# MAGIC LEFT JOIN dim_item_cte cdl_i
# MAGIC        ON cij.inventlocationid = cdl_i.brch_num
# MAGIC       AND cit.itemid = cdl_i.product_cd
# MAGIC       AND cdl_i.dataareaid = cij.dataareaid
# MAGIC       AND cdl_i.dataareaid = cit.dataareaid
# MAGIC LEFT JOIN dim_location_cte cdl_l
# MAGIC        ON cdl_l.branch_num = st.inventlocationid
# MAGIC       AND cdl_l.dataarea_id = st.dataareaid
# MAGIC LEFT JOIN dim_date_cte cdl_d
# MAGIC        ON cdl_d.greg_date = cij.invoicedate
# MAGIC LEFT JOIN dim_vendor_cte cdl_v
# MAGIC        ON cdl_v.supplier_cd = sl.sourcingvendaccount
# MAGIC       AND cdl_v.assigned_wh = st.inventlocationid
# MAGIC       AND cdl_v.dataarea_id = sl.dataareaid
# MAGIC       AND cdl_v.dataarea_id = st.dataareaid
# MAGIC WHERE st.salesstatus = 3
# MAGIC   AND st.metsalesordertype IS NOT NULL
# MAGIC   AND st.metsalesordertype NOT IN ('CHARGE THROUGH', '')
# MAGIC   )
# MAGIC SELECT *
# MAGIC   FROM final
# MAGIC  WHERE sink_modified_on > COALESCE((SELECT MAX(sink_modified_on) FROM lh_cdm_margin.fct_fees_line_d365), '1900-01-01')

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC     insert into table lh_cdm_margin.fct_fees_line_d365 (date_sk, location_sk, customer_sk, vendor_sk, item_sk, data_area_id, sales_id, sales_line_number, invoice_id, invoice_line_number, credit_ord_flg, fee_or_allowance_flag, code_type_flag, rate_code, rate_code_description, fee_amount, fee_code, fee_code_description, item_type, customer_group_code, module_category, order_type, markup_code, fee_line_num, markup_text, tax_amount, tax_group, item_tax_group, original_charge, original_value, charges_value, is_advanced_line_prorated, auto_charge, broker_contract_fee, is_overridden_line, override_flag, charges_method, document_status, markup_category, component_code, code_type_flag_master, distribution_fee_type, fee_rate, include_in_sales_flag, include_in_price_flag, gross_net_weight_flag, gst_code, price_match_fee_flag, exclude_from_min_del_fee_calc, variable_rate_flag, fee_ratable_flag, fee_taxable_flag, code_type_flag_description, created_dt, created_by, sink_modified_on)
# MAGIC     select date_sk, location_sk, customer_sk, vendor_sk, item_sk, data_area_id, sales_id, sales_line_number, invoice_id, invoice_line_number, credit_ord_flg, fee_or_allowance_flag, code_type_flag, rate_code, rate_code_description, fee_amount, fee_code, fee_code_description, item_type, customer_group_code, module_category, order_type, markup_code, fee_line_num, markup_text, tax_amount, tax_group, item_tax_group, original_charge, original_value, charges_value, is_advanced_line_prorated, auto_charge, broker_contract_fee, is_overridden_line, override_flag, charges_method, document_status, markup_category, component_code, code_type_flag_master, distribution_fee_type, fee_rate, include_in_sales_flag, include_in_price_flag, gross_net_weight_flag, gst_code, price_match_fee_flag, exclude_from_min_del_fee_calc, variable_rate_flag, fee_ratable_flag, fee_taxable_flag, code_type_flag_description, created_dt, created_by, sink_modified_on from fct_fees_line_d365__dbt_tmp

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }
