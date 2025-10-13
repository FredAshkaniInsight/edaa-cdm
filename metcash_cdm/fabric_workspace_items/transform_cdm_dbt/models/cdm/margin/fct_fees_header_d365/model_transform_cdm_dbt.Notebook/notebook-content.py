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
CREATE TABLE IF NOT EXISTS lh_cdm_margin.fct_fees_header_d365 (
          date_sk BIGINT,
          location_sk BIGINT,
          customer_sk BIGINT,
          data_area_id STRING,
          sales_id STRING,
          invoice_id STRING,
          credit_ord_flg STRING,
          fee_or_allowance_flag STRING,
          fee_amount FLOAT,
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
    create or replace temporary view fct_fees_header_d365__dbt_tmp as
WITH salestable_cte AS (
    SELECT *
    FROM lh_sc_d365.salestable
),
custinvoicejour_cte AS (
    SELECT *
    FROM lh_sc_d365.custinvoicejour
),
markuptrans_cte AS (
    SELECT *
     FROM lh_sc_d365.markuptrans 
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
dim_location_cte AS (
    SELECT *
    FROM lh_cdm_cmn.dim_location
    WHERE active_flag = 'Y'
),
dim_date_cte AS (
    SELECT *
    FROM lh_cdm_cmn.dim_date
),
final AS(
SELECT
    NULL                                        AS pk_hash_sk,
    cdl_d.date_sk                               AS date_sk,
    cdl_l.location_sk                           AS location_sk,
    cdl_c.customer_sk                           AS customer_sk,
    st.dataareaid                               AS data_area_id,
    st.salesid                                  AS sales_id,
    cij.invoiceid                               AS invoice_id,
    CASE WHEN st.metcreditchecksalesorder = 1 THEN 'Yes'
         WHEN st.metcreditchecksalesorder = 0 THEN 'No'
    END                                         AS credit_ord_flg,
    'FEE'                                       AS fee_or_allowance_flag,   
    mt.value                                    AS fee_amount,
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
    mt.createddatetime                          AS created_dt,
    mt.createdby                                AS created_by,
    COALESCE(st.sinkmodifiedon, TIMESTAMP('1900-01-01'))   AS sink_modified_on
FROM salestable_cte st
LEFT JOIN custinvoicejour_cte cij
       ON cij.salesid = st.salesid
      AND cij.dataareaid = st.dataareaid
LEFT JOIN markuptrans_cte mt
       ON mt.transtableid = st.tableid
      AND mt.transrecid = st.recid
      AND mt.linenum IS NOT NULL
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
LEFT JOIN dim_location_cte cdl_l
       ON cdl_l.branch_num = st.inventlocationid
      AND cdl_l.dataarea_id = st.dataareaid
LEFT JOIN dim_date_cte cdl_d
       ON cdl_d.greg_date = cij.invoicedate
WHERE st.salesstatus = 3
  AND st.metsalesordertype IS NOT NULL
  AND st.metsalesordertype NOT IN ('CHARGE THROUGH', '')
  )
SELECT *
  FROM final
 WHERE sink_modified_on > COALESCE((SELECT MAX(sink_modified_on) FROM lh_cdm_margin.fct_fees_header_d365), '1900-01-01')'''

for s in sql.split(';\n'):
    spark.sql(s)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


sql = '''
    insert into table lh_cdm_margin.fct_fees_header_d365 (date_sk, location_sk, customer_sk, data_area_id, sales_id, invoice_id, credit_ord_flg, fee_or_allowance_flag, fee_amount, customer_group_code, module_category, order_type, markup_code, fee_line_num, markup_text, tax_amount, tax_group, item_tax_group, original_charge, original_value, charges_value, is_advanced_line_prorated, auto_charge, broker_contract_fee, is_overridden_line, override_flag, charges_method, document_status, markup_category, created_dt, created_by, sink_modified_on)
    select date_sk, location_sk, customer_sk, data_area_id, sales_id, invoice_id, credit_ord_flg, fee_or_allowance_flag, fee_amount, customer_group_code, module_category, order_type, markup_code, fee_line_num, markup_text, tax_amount, tax_group, item_tax_group, original_charge, original_value, charges_value, is_advanced_line_prorated, auto_charge, broker_contract_fee, is_overridden_line, override_flag, charges_method, document_status, markup_category, created_dt, created_by, sink_modified_on from fct_fees_header_d365__dbt_tmp'''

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
# MAGIC CREATE TABLE IF NOT EXISTS lh_cdm_margin.fct_fees_header_d365 (
# MAGIC           date_sk BIGINT,
# MAGIC           location_sk BIGINT,
# MAGIC           customer_sk BIGINT,
# MAGIC           data_area_id STRING,
# MAGIC           sales_id STRING,
# MAGIC           invoice_id STRING,
# MAGIC           credit_ord_flg STRING,
# MAGIC           fee_or_allowance_flag STRING,
# MAGIC           fee_amount FLOAT,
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
# MAGIC     create or replace temporary view fct_fees_header_d365__dbt_tmp as
# MAGIC WITH salestable_cte AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_d365.salestable
# MAGIC ),
# MAGIC custinvoicejour_cte AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_d365.custinvoicejour
# MAGIC ),
# MAGIC markuptrans_cte AS (
# MAGIC     SELECT *
# MAGIC      FROM lh_sc_d365.markuptrans 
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
# MAGIC dim_location_cte AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_cdm_cmn.dim_location
# MAGIC     WHERE active_flag = 'Y'
# MAGIC ),
# MAGIC dim_date_cte AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_cdm_cmn.dim_date
# MAGIC ),
# MAGIC final AS(
# MAGIC SELECT
# MAGIC     NULL                                        AS pk_hash_sk,
# MAGIC     cdl_d.date_sk                               AS date_sk,
# MAGIC     cdl_l.location_sk                           AS location_sk,
# MAGIC     cdl_c.customer_sk                           AS customer_sk,
# MAGIC     st.dataareaid                               AS data_area_id,
# MAGIC     st.salesid                                  AS sales_id,
# MAGIC     cij.invoiceid                               AS invoice_id,
# MAGIC     CASE WHEN st.metcreditchecksalesorder = 1 THEN 'Yes'
# MAGIC          WHEN st.metcreditchecksalesorder = 0 THEN 'No'
# MAGIC     END                                         AS credit_ord_flg,
# MAGIC     'FEE'                                       AS fee_or_allowance_flag,   
# MAGIC     mt.value                                    AS fee_amount,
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
# MAGIC     mt.createddatetime                          AS created_dt,
# MAGIC     mt.createdby                                AS created_by,
# MAGIC     COALESCE(st.sinkmodifiedon, TIMESTAMP('1900-01-01'))   AS sink_modified_on
# MAGIC FROM salestable_cte st
# MAGIC LEFT JOIN custinvoicejour_cte cij
# MAGIC        ON cij.salesid = st.salesid
# MAGIC       AND cij.dataareaid = st.dataareaid
# MAGIC LEFT JOIN markuptrans_cte mt
# MAGIC        ON mt.transtableid = st.tableid
# MAGIC       AND mt.transrecid = st.recid
# MAGIC       AND mt.linenum IS NOT NULL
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
# MAGIC LEFT JOIN dim_location_cte cdl_l
# MAGIC        ON cdl_l.branch_num = st.inventlocationid
# MAGIC       AND cdl_l.dataarea_id = st.dataareaid
# MAGIC LEFT JOIN dim_date_cte cdl_d
# MAGIC        ON cdl_d.greg_date = cij.invoicedate
# MAGIC WHERE st.salesstatus = 3
# MAGIC   AND st.metsalesordertype IS NOT NULL
# MAGIC   AND st.metsalesordertype NOT IN ('CHARGE THROUGH', '')
# MAGIC   )
# MAGIC SELECT *
# MAGIC   FROM final
# MAGIC  WHERE sink_modified_on > COALESCE((SELECT MAX(sink_modified_on) FROM lh_cdm_margin.fct_fees_header_d365), '1900-01-01')

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC     insert into table lh_cdm_margin.fct_fees_header_d365 (date_sk, location_sk, customer_sk, data_area_id, sales_id, invoice_id, credit_ord_flg, fee_or_allowance_flag, fee_amount, customer_group_code, module_category, order_type, markup_code, fee_line_num, markup_text, tax_amount, tax_group, item_tax_group, original_charge, original_value, charges_value, is_advanced_line_prorated, auto_charge, broker_contract_fee, is_overridden_line, override_flag, charges_method, document_status, markup_category, created_dt, created_by, sink_modified_on)
# MAGIC     select date_sk, location_sk, customer_sk, data_area_id, sales_id, invoice_id, credit_ord_flg, fee_or_allowance_flag, fee_amount, customer_group_code, module_category, order_type, markup_code, fee_line_num, markup_text, tax_amount, tax_group, item_tax_group, original_charge, original_value, charges_value, is_advanced_line_prorated, auto_charge, broker_contract_fee, is_overridden_line, override_flag, charges_method, document_status, markup_category, created_dt, created_by, sink_modified_on from fct_fees_header_d365__dbt_tmp

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }
