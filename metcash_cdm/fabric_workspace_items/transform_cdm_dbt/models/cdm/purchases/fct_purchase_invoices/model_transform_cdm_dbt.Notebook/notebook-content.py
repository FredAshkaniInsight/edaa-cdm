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
CREATE TABLE IF NOT EXISTS lh_cdm_purch.fct_purchase_invoices (
          pk_hash_sk STRING,
          location_sk BIGINT,
          vendor_sk BIGINT,
          item_sk BIGINT,
          date_invoiced_sk BIGINT,
          date_created_sk BIGINT,
          date_modified_sk BIGINT,
          dataarea_id STRING,
          purch_id STRING,
          internal_invoice_id STRING,
          line_num DECIMAL(38,16),
          invoice_id STRING,
          orig_purch_id STRING,
          invent_trans_id STRING,
          purchase_line_line_number BIGINT,
          item_id STRING,
          order_account STRING,
          invent_location_id STRING,
          qty_purch_units_inv DECIMAL(38,6),
          qty_invent_units DECIMAL(38,6),
          pds_cw_qty_inv DECIMAL(38,6),
          purch_units STRING,
          purch_price DECIMAL(38,6),
          proforma_unit_price DECIMAL(38,6),
          invoiced_line_amount DECIMAL(38,6),
          invoiced_amount_actual DECIMAL(38,6),
          tax_amount DECIMAL(38,6),
          invoice_amount DECIMAL(38,6),
          sum_tax DECIMAL(38,6),
          imported_amount DECIMAL(38,6),
          imported_sales_tax DECIMAL(38,6),
          currency_code STRING,
          exchange_rate DECIMAL(38,16),
          inter_company_company_id STRING,
          part_delivery BIGINT,
          inv_header_date TIMESTAMP,
          invoice_date TIMESTAMP,
          inv_created_date TIMESTAMP,
          modified_date_time TIMESTAMP,
          inv_created_by STRING,
          sink_modified_on TIMESTAMP,
          created_dt TIMESTAMP,
          updated_dt TIMESTAMP,
          created_by STRING,
          updated_by STRING,
          source_system_cd INT,
          is_deleted BOOLEAN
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
    create or replace temporary view fct_purchase_invoices__dbt_tmp as
WITH vendinvoicetrans AS (
    SELECT *
    FROM lh_sc_d365.vendinvoicetrans
    WHERE dataareaid IN (1000, 2000)
),
vendinvoicejour AS (
    SELECT *
    FROM lh_sc_d365.vendinvoicejour
    WHERE dataareaid IN (1000, 2000)
),
inventdim AS (
    SELECT *
    FROM lh_sc_d365.inventdim
    WHERE dataareaid IN (1000, 2000)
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
dim_item AS (
    SELECT *
    FROM lh_cdm_cmn.dim_item
    WHERE active_flag = 'Y'
),
final AS (
    SELECT
        SHA2(CONCAT(COALESCE(CAST(vij.dataareaid AS STRING), '_null'), '||', COALESCE(CAST(vit.purchid AS STRING), '_null'), '||', COALESCE(CAST(vij.internalinvoiceid AS STRING), '_null'), '||', COALESCE(CAST(vit.linenum AS STRING), '_null')), 256) AS pk_hash_sk,
        COALESCE(dl.location_sk, -1) AS location_sk,
        COALESCE(dv.vendor_sk, -1) AS vendor_sk,
        COALESCE(di.item_sk, -1) AS item_sk,
        CASE 
        WHEN vit.inventdate IS NULL THEN 19000101
        ELSE CAST(DATE_FORMAT(vit.inventdate, 'yyyyMMdd') AS INT)
    END AS date_invoiced_sk,
        CASE 
        WHEN vij.createddatetime IS NULL THEN 19000101
        ELSE CAST(DATE_FORMAT(vij.createddatetime, 'yyyyMMdd') AS INT)
    END AS date_created_sk,
        CASE 
        WHEN vij.modifieddatetime IS NULL THEN 19000101
        ELSE CAST(DATE_FORMAT(vij.modifieddatetime, 'yyyyMMdd') AS INT)
    END AS date_modified_sk,
        vij.dataareaid AS dataarea_id,
        vit.purchid AS purch_id,
        vij.internalinvoiceid AS internal_invoice_id,
        vit.linenum AS line_num,
        vij.invoiceid AS invoice_id,
        vit.origpurchid AS orig_purch_id,
        vit.inventtransid AS invent_trans_id,
        vit.purchaselinelinenumber AS purchase_line_line_number,
        vit.itemid AS item_id,
        vij.orderaccount AS order_account,
        id.inventlocationid AS invent_location_id,
        vit.qty AS qty_purch_units_inv,
        vit.inventqty AS qty_invent_units,
        vit.pdscwqty AS pds_cw_qty_inv,
        --NULL AS qty_sales_units,  -- Iteration 2: vendinvoicetrans.inventqty / cdl_Item.SalesItemPack
        vit.purchunit AS purch_units,
        vit.purchprice AS purch_price,
        vit.purchprice AS proforma_unit_price,
        vit.lineamount AS invoiced_line_amount,
        vit.lineamountmst AS invoiced_amount_actual,
        --NULL AS retained_amount,  -- Iteration 2: LineAmountMST/InventQty/InventoryCost
        vit.taxamount AS tax_amount,
        vij.invoiceamount AS invoice_amount,
        vij.sumtax AS sum_tax,
        vij.importedamount AS imported_amount,
        vij.importedsalestax AS imported_sales_tax,
        vij.currencycode AS currency_code,
        vij.exchrate AS exchange_rate,
        vij.intercompanycompanyid AS inter_company_company_id,
        vit.partdelivery AS part_delivery,
        vij.invoicedate AS inv_header_date,
        vit.inventdate AS invoice_date,
        vij.createddatetime AS inv_created_date,
        vij.modifieddatetime AS modified_date_time,
        vij.createdby AS inv_created_by,
        GREATEST(
            COALESCE(vij.sinkmodifiedon, TIMESTAMP('1900-01-01')),
            COALESCE(vit.sinkmodifiedon, TIMESTAMP('1900-01-01')),
            COALESCE(id.sinkmodifiedon, TIMESTAMP('1900-01-01'))
        ) AS sink_modified_on,
        CURRENT_TIMESTAMP() AS created_dt,
        CURRENT_TIMESTAMP() AS updated_dt,
        'MANUAL' AS created_by,
        'MANUAL' AS updated_by,
        20 AS source_system_cd,
        (COALESCE(vij.isdelete, false) OR COALESCE(vit.isdelete, false)) AS is_deleted
    FROM vendinvoicejour AS vij
    JOIN vendinvoicetrans AS vit
        ON vij.dataareaid = vit.dataareaid
        AND vij.purchid = vit.purchid
        AND vij.internalinvoiceid = vit.internalinvoiceid
    LEFT JOIN inventdim AS id
        ON id.dataareaid = vij.dataareaid
        AND id.inventdimid = vit.inventdimid
    LEFT JOIN dim_location dl
        ON dl.dataarea_id = vij.dataareaid
        AND dl.branch_num = id.inventlocationid
    LEFT JOIN dim_vendor dv
        ON dv.dataarea_id = vij.dataareaid
        AND dv.supplier_cd = vij.orderaccount
        AND dv.bus_pillar_cd = dl.bus_pillar_cd
        AND dv.pillar_state_cd = dl.pillar_state_cd
    LEFT JOIN dim_item di
        ON di.product_cd = vit.itemid
        AND di.brch_num = id.inventlocationid
        --AND di.dataareaid = vij.dataareaid
        AND di.source_system_cd IN (1, 20)
)
SELECT *
FROM final
WHERE sink_modified_on >= COALESCE((SELECT DATE_SUB(MAX(sink_modified_on), 1) FROM lh_cdm_purch.fct_purchase_invoices), '1900-01-01')'''

for s in sql.split(';\n'):
    spark.sql(s)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


sql = '''
  merge into lh_cdm_purch.fct_purchase_invoices as DBT_INTERNAL_DEST
      using fct_purchase_invoices__dbt_tmp as DBT_INTERNAL_SOURCE
      on 
              DBT_INTERNAL_SOURCE.pk_hash_sk = DBT_INTERNAL_DEST.pk_hash_sk
      when matched then update set
            pk_hash_sk = DBT_INTERNAL_SOURCE.pk_hash_sk,
            location_sk = DBT_INTERNAL_SOURCE.location_sk,
            vendor_sk = DBT_INTERNAL_SOURCE.vendor_sk,
            item_sk = DBT_INTERNAL_SOURCE.item_sk,
            date_invoiced_sk = DBT_INTERNAL_SOURCE.date_invoiced_sk,
            date_created_sk = DBT_INTERNAL_SOURCE.date_created_sk,
            date_modified_sk = DBT_INTERNAL_SOURCE.date_modified_sk,
            dataarea_id = DBT_INTERNAL_SOURCE.dataarea_id,
            purch_id = DBT_INTERNAL_SOURCE.purch_id,
            internal_invoice_id = DBT_INTERNAL_SOURCE.internal_invoice_id,
            line_num = DBT_INTERNAL_SOURCE.line_num,
            invoice_id = DBT_INTERNAL_SOURCE.invoice_id,
            orig_purch_id = DBT_INTERNAL_SOURCE.orig_purch_id,
            invent_trans_id = DBT_INTERNAL_SOURCE.invent_trans_id,
            purchase_line_line_number = DBT_INTERNAL_SOURCE.purchase_line_line_number,
            item_id = DBT_INTERNAL_SOURCE.item_id,
            order_account = DBT_INTERNAL_SOURCE.order_account,
            invent_location_id = DBT_INTERNAL_SOURCE.invent_location_id,
            qty_purch_units_inv = DBT_INTERNAL_SOURCE.qty_purch_units_inv,
            qty_invent_units = DBT_INTERNAL_SOURCE.qty_invent_units,
            pds_cw_qty_inv = DBT_INTERNAL_SOURCE.pds_cw_qty_inv,
            purch_units = DBT_INTERNAL_SOURCE.purch_units,
            purch_price = DBT_INTERNAL_SOURCE.purch_price,
            proforma_unit_price = DBT_INTERNAL_SOURCE.proforma_unit_price,
            invoiced_line_amount = DBT_INTERNAL_SOURCE.invoiced_line_amount,
            invoiced_amount_actual = DBT_INTERNAL_SOURCE.invoiced_amount_actual,
            tax_amount = DBT_INTERNAL_SOURCE.tax_amount,
            invoice_amount = DBT_INTERNAL_SOURCE.invoice_amount,
            sum_tax = DBT_INTERNAL_SOURCE.sum_tax,
            imported_amount = DBT_INTERNAL_SOURCE.imported_amount,
            imported_sales_tax = DBT_INTERNAL_SOURCE.imported_sales_tax,
            currency_code = DBT_INTERNAL_SOURCE.currency_code,
            exchange_rate = DBT_INTERNAL_SOURCE.exchange_rate,
            inter_company_company_id = DBT_INTERNAL_SOURCE.inter_company_company_id,
            part_delivery = DBT_INTERNAL_SOURCE.part_delivery,
            inv_header_date = DBT_INTERNAL_SOURCE.inv_header_date,
            invoice_date = DBT_INTERNAL_SOURCE.invoice_date,
            inv_created_date = DBT_INTERNAL_SOURCE.inv_created_date,
            modified_date_time = DBT_INTERNAL_SOURCE.modified_date_time,
            inv_created_by = DBT_INTERNAL_SOURCE.inv_created_by,
            sink_modified_on = DBT_INTERNAL_SOURCE.sink_modified_on,
            updated_dt = DBT_INTERNAL_SOURCE.updated_dt,
            updated_by = DBT_INTERNAL_SOURCE.updated_by,
            source_system_cd = DBT_INTERNAL_SOURCE.source_system_cd,
            is_deleted = DBT_INTERNAL_SOURCE.is_deleted
      when not matched then insert (pk_hash_sk, location_sk, vendor_sk, item_sk, date_invoiced_sk, date_created_sk, date_modified_sk, dataarea_id, purch_id, internal_invoice_id, line_num, invoice_id, orig_purch_id, invent_trans_id, purchase_line_line_number, item_id, order_account, invent_location_id, qty_purch_units_inv, qty_invent_units, pds_cw_qty_inv, purch_units, purch_price, proforma_unit_price, invoiced_line_amount, invoiced_amount_actual, tax_amount, invoice_amount, sum_tax, imported_amount, imported_sales_tax, currency_code, exchange_rate, inter_company_company_id, part_delivery, inv_header_date, invoice_date, inv_created_date, modified_date_time, inv_created_by, sink_modified_on, created_dt, updated_dt, created_by, updated_by, source_system_cd, is_deleted)
      values (DBT_INTERNAL_SOURCE.pk_hash_sk, DBT_INTERNAL_SOURCE.location_sk, DBT_INTERNAL_SOURCE.vendor_sk, DBT_INTERNAL_SOURCE.item_sk, DBT_INTERNAL_SOURCE.date_invoiced_sk, DBT_INTERNAL_SOURCE.date_created_sk, DBT_INTERNAL_SOURCE.date_modified_sk, DBT_INTERNAL_SOURCE.dataarea_id, DBT_INTERNAL_SOURCE.purch_id, DBT_INTERNAL_SOURCE.internal_invoice_id, DBT_INTERNAL_SOURCE.line_num, DBT_INTERNAL_SOURCE.invoice_id, DBT_INTERNAL_SOURCE.orig_purch_id, DBT_INTERNAL_SOURCE.invent_trans_id, DBT_INTERNAL_SOURCE.purchase_line_line_number, DBT_INTERNAL_SOURCE.item_id, DBT_INTERNAL_SOURCE.order_account, DBT_INTERNAL_SOURCE.invent_location_id, DBT_INTERNAL_SOURCE.qty_purch_units_inv, DBT_INTERNAL_SOURCE.qty_invent_units, DBT_INTERNAL_SOURCE.pds_cw_qty_inv, DBT_INTERNAL_SOURCE.purch_units, DBT_INTERNAL_SOURCE.purch_price, DBT_INTERNAL_SOURCE.proforma_unit_price, DBT_INTERNAL_SOURCE.invoiced_line_amount, DBT_INTERNAL_SOURCE.invoiced_amount_actual, DBT_INTERNAL_SOURCE.tax_amount, DBT_INTERNAL_SOURCE.invoice_amount, DBT_INTERNAL_SOURCE.sum_tax, DBT_INTERNAL_SOURCE.imported_amount, DBT_INTERNAL_SOURCE.imported_sales_tax, DBT_INTERNAL_SOURCE.currency_code, DBT_INTERNAL_SOURCE.exchange_rate, DBT_INTERNAL_SOURCE.inter_company_company_id, DBT_INTERNAL_SOURCE.part_delivery, DBT_INTERNAL_SOURCE.inv_header_date, DBT_INTERNAL_SOURCE.invoice_date, DBT_INTERNAL_SOURCE.inv_created_date, DBT_INTERNAL_SOURCE.modified_date_time, DBT_INTERNAL_SOURCE.inv_created_by, DBT_INTERNAL_SOURCE.sink_modified_on, DBT_INTERNAL_SOURCE.created_dt, DBT_INTERNAL_SOURCE.updated_dt, DBT_INTERNAL_SOURCE.created_by, DBT_INTERNAL_SOURCE.updated_by, DBT_INTERNAL_SOURCE.source_system_cd, DBT_INTERNAL_SOURCE.is_deleted)'''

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
# MAGIC CREATE TABLE IF NOT EXISTS lh_cdm_purch.fct_purchase_invoices (
# MAGIC           pk_hash_sk STRING,
# MAGIC           location_sk BIGINT,
# MAGIC           vendor_sk BIGINT,
# MAGIC           item_sk BIGINT,
# MAGIC           date_invoiced_sk BIGINT,
# MAGIC           date_created_sk BIGINT,
# MAGIC           date_modified_sk BIGINT,
# MAGIC           dataarea_id STRING,
# MAGIC           purch_id STRING,
# MAGIC           internal_invoice_id STRING,
# MAGIC           line_num DECIMAL(38,16),
# MAGIC           invoice_id STRING,
# MAGIC           orig_purch_id STRING,
# MAGIC           invent_trans_id STRING,
# MAGIC           purchase_line_line_number BIGINT,
# MAGIC           item_id STRING,
# MAGIC           order_account STRING,
# MAGIC           invent_location_id STRING,
# MAGIC           qty_purch_units_inv DECIMAL(38,6),
# MAGIC           qty_invent_units DECIMAL(38,6),
# MAGIC           pds_cw_qty_inv DECIMAL(38,6),
# MAGIC           purch_units STRING,
# MAGIC           purch_price DECIMAL(38,6),
# MAGIC           proforma_unit_price DECIMAL(38,6),
# MAGIC           invoiced_line_amount DECIMAL(38,6),
# MAGIC           invoiced_amount_actual DECIMAL(38,6),
# MAGIC           tax_amount DECIMAL(38,6),
# MAGIC           invoice_amount DECIMAL(38,6),
# MAGIC           sum_tax DECIMAL(38,6),
# MAGIC           imported_amount DECIMAL(38,6),
# MAGIC           imported_sales_tax DECIMAL(38,6),
# MAGIC           currency_code STRING,
# MAGIC           exchange_rate DECIMAL(38,16),
# MAGIC           inter_company_company_id STRING,
# MAGIC           part_delivery BIGINT,
# MAGIC           inv_header_date TIMESTAMP,
# MAGIC           invoice_date TIMESTAMP,
# MAGIC           inv_created_date TIMESTAMP,
# MAGIC           modified_date_time TIMESTAMP,
# MAGIC           inv_created_by STRING,
# MAGIC           sink_modified_on TIMESTAMP,
# MAGIC           created_dt TIMESTAMP,
# MAGIC           updated_dt TIMESTAMP,
# MAGIC           created_by STRING,
# MAGIC           updated_by STRING,
# MAGIC           source_system_cd INT,
# MAGIC           is_deleted BOOLEAN
# MAGIC       )

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC     create or replace temporary view fct_purchase_invoices__dbt_tmp as
# MAGIC WITH vendinvoicetrans AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_d365.vendinvoicetrans
# MAGIC     WHERE dataareaid IN (1000, 2000)
# MAGIC ),
# MAGIC vendinvoicejour AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_d365.vendinvoicejour
# MAGIC     WHERE dataareaid IN (1000, 2000)
# MAGIC ),
# MAGIC inventdim AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_d365.inventdim
# MAGIC     WHERE dataareaid IN (1000, 2000)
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
# MAGIC dim_item AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_cdm_cmn.dim_item
# MAGIC     WHERE active_flag = 'Y'
# MAGIC ),
# MAGIC final AS (
# MAGIC     SELECT
# MAGIC         SHA2(CONCAT(COALESCE(CAST(vij.dataareaid AS STRING), '_null'), '||', COALESCE(CAST(vit.purchid AS STRING), '_null'), '||', COALESCE(CAST(vij.internalinvoiceid AS STRING), '_null'), '||', COALESCE(CAST(vit.linenum AS STRING), '_null')), 256) AS pk_hash_sk,
# MAGIC         COALESCE(dl.location_sk, -1) AS location_sk,
# MAGIC         COALESCE(dv.vendor_sk, -1) AS vendor_sk,
# MAGIC         COALESCE(di.item_sk, -1) AS item_sk,
# MAGIC         CASE 
# MAGIC         WHEN vit.inventdate IS NULL THEN 19000101
# MAGIC         ELSE CAST(DATE_FORMAT(vit.inventdate, 'yyyyMMdd') AS INT)
# MAGIC     END AS date_invoiced_sk,
# MAGIC         CASE 
# MAGIC         WHEN vij.createddatetime IS NULL THEN 19000101
# MAGIC         ELSE CAST(DATE_FORMAT(vij.createddatetime, 'yyyyMMdd') AS INT)
# MAGIC     END AS date_created_sk,
# MAGIC         CASE 
# MAGIC         WHEN vij.modifieddatetime IS NULL THEN 19000101
# MAGIC         ELSE CAST(DATE_FORMAT(vij.modifieddatetime, 'yyyyMMdd') AS INT)
# MAGIC     END AS date_modified_sk,
# MAGIC         vij.dataareaid AS dataarea_id,
# MAGIC         vit.purchid AS purch_id,
# MAGIC         vij.internalinvoiceid AS internal_invoice_id,
# MAGIC         vit.linenum AS line_num,
# MAGIC         vij.invoiceid AS invoice_id,
# MAGIC         vit.origpurchid AS orig_purch_id,
# MAGIC         vit.inventtransid AS invent_trans_id,
# MAGIC         vit.purchaselinelinenumber AS purchase_line_line_number,
# MAGIC         vit.itemid AS item_id,
# MAGIC         vij.orderaccount AS order_account,
# MAGIC         id.inventlocationid AS invent_location_id,
# MAGIC         vit.qty AS qty_purch_units_inv,
# MAGIC         vit.inventqty AS qty_invent_units,
# MAGIC         vit.pdscwqty AS pds_cw_qty_inv,
# MAGIC         --NULL AS qty_sales_units,  -- Iteration 2: vendinvoicetrans.inventqty / cdl_Item.SalesItemPack
# MAGIC         vit.purchunit AS purch_units,
# MAGIC         vit.purchprice AS purch_price,
# MAGIC         vit.purchprice AS proforma_unit_price,
# MAGIC         vit.lineamount AS invoiced_line_amount,
# MAGIC         vit.lineamountmst AS invoiced_amount_actual,
# MAGIC         --NULL AS retained_amount,  -- Iteration 2: LineAmountMST/InventQty/InventoryCost
# MAGIC         vit.taxamount AS tax_amount,
# MAGIC         vij.invoiceamount AS invoice_amount,
# MAGIC         vij.sumtax AS sum_tax,
# MAGIC         vij.importedamount AS imported_amount,
# MAGIC         vij.importedsalestax AS imported_sales_tax,
# MAGIC         vij.currencycode AS currency_code,
# MAGIC         vij.exchrate AS exchange_rate,
# MAGIC         vij.intercompanycompanyid AS inter_company_company_id,
# MAGIC         vit.partdelivery AS part_delivery,
# MAGIC         vij.invoicedate AS inv_header_date,
# MAGIC         vit.inventdate AS invoice_date,
# MAGIC         vij.createddatetime AS inv_created_date,
# MAGIC         vij.modifieddatetime AS modified_date_time,
# MAGIC         vij.createdby AS inv_created_by,
# MAGIC         GREATEST(
# MAGIC             COALESCE(vij.sinkmodifiedon, TIMESTAMP('1900-01-01')),
# MAGIC             COALESCE(vit.sinkmodifiedon, TIMESTAMP('1900-01-01')),
# MAGIC             COALESCE(id.sinkmodifiedon, TIMESTAMP('1900-01-01'))
# MAGIC         ) AS sink_modified_on,
# MAGIC         CURRENT_TIMESTAMP() AS created_dt,
# MAGIC         CURRENT_TIMESTAMP() AS updated_dt,
# MAGIC         'MANUAL' AS created_by,
# MAGIC         'MANUAL' AS updated_by,
# MAGIC         20 AS source_system_cd,
# MAGIC         (COALESCE(vij.isdelete, false) OR COALESCE(vit.isdelete, false)) AS is_deleted
# MAGIC     FROM vendinvoicejour AS vij
# MAGIC     JOIN vendinvoicetrans AS vit
# MAGIC         ON vij.dataareaid = vit.dataareaid
# MAGIC         AND vij.purchid = vit.purchid
# MAGIC         AND vij.internalinvoiceid = vit.internalinvoiceid
# MAGIC     LEFT JOIN inventdim AS id
# MAGIC         ON id.dataareaid = vij.dataareaid
# MAGIC         AND id.inventdimid = vit.inventdimid
# MAGIC     LEFT JOIN dim_location dl
# MAGIC         ON dl.dataarea_id = vij.dataareaid
# MAGIC         AND dl.branch_num = id.inventlocationid
# MAGIC     LEFT JOIN dim_vendor dv
# MAGIC         ON dv.dataarea_id = vij.dataareaid
# MAGIC         AND dv.supplier_cd = vij.orderaccount
# MAGIC         AND dv.bus_pillar_cd = dl.bus_pillar_cd
# MAGIC         AND dv.pillar_state_cd = dl.pillar_state_cd
# MAGIC     LEFT JOIN dim_item di
# MAGIC         ON di.product_cd = vit.itemid
# MAGIC         AND di.brch_num = id.inventlocationid
# MAGIC         --AND di.dataareaid = vij.dataareaid
# MAGIC         AND di.source_system_cd IN (1, 20)
# MAGIC )
# MAGIC SELECT *
# MAGIC FROM final
# MAGIC WHERE sink_modified_on >= COALESCE((SELECT DATE_SUB(MAX(sink_modified_on), 1) FROM lh_cdm_purch.fct_purchase_invoices), '1900-01-01')

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC   merge into lh_cdm_purch.fct_purchase_invoices as DBT_INTERNAL_DEST
# MAGIC       using fct_purchase_invoices__dbt_tmp as DBT_INTERNAL_SOURCE
# MAGIC       on 
# MAGIC               DBT_INTERNAL_SOURCE.pk_hash_sk = DBT_INTERNAL_DEST.pk_hash_sk
# MAGIC       when matched then update set
# MAGIC             pk_hash_sk = DBT_INTERNAL_SOURCE.pk_hash_sk,
# MAGIC             location_sk = DBT_INTERNAL_SOURCE.location_sk,
# MAGIC             vendor_sk = DBT_INTERNAL_SOURCE.vendor_sk,
# MAGIC             item_sk = DBT_INTERNAL_SOURCE.item_sk,
# MAGIC             date_invoiced_sk = DBT_INTERNAL_SOURCE.date_invoiced_sk,
# MAGIC             date_created_sk = DBT_INTERNAL_SOURCE.date_created_sk,
# MAGIC             date_modified_sk = DBT_INTERNAL_SOURCE.date_modified_sk,
# MAGIC             dataarea_id = DBT_INTERNAL_SOURCE.dataarea_id,
# MAGIC             purch_id = DBT_INTERNAL_SOURCE.purch_id,
# MAGIC             internal_invoice_id = DBT_INTERNAL_SOURCE.internal_invoice_id,
# MAGIC             line_num = DBT_INTERNAL_SOURCE.line_num,
# MAGIC             invoice_id = DBT_INTERNAL_SOURCE.invoice_id,
# MAGIC             orig_purch_id = DBT_INTERNAL_SOURCE.orig_purch_id,
# MAGIC             invent_trans_id = DBT_INTERNAL_SOURCE.invent_trans_id,
# MAGIC             purchase_line_line_number = DBT_INTERNAL_SOURCE.purchase_line_line_number,
# MAGIC             item_id = DBT_INTERNAL_SOURCE.item_id,
# MAGIC             order_account = DBT_INTERNAL_SOURCE.order_account,
# MAGIC             invent_location_id = DBT_INTERNAL_SOURCE.invent_location_id,
# MAGIC             qty_purch_units_inv = DBT_INTERNAL_SOURCE.qty_purch_units_inv,
# MAGIC             qty_invent_units = DBT_INTERNAL_SOURCE.qty_invent_units,
# MAGIC             pds_cw_qty_inv = DBT_INTERNAL_SOURCE.pds_cw_qty_inv,
# MAGIC             purch_units = DBT_INTERNAL_SOURCE.purch_units,
# MAGIC             purch_price = DBT_INTERNAL_SOURCE.purch_price,
# MAGIC             proforma_unit_price = DBT_INTERNAL_SOURCE.proforma_unit_price,
# MAGIC             invoiced_line_amount = DBT_INTERNAL_SOURCE.invoiced_line_amount,
# MAGIC             invoiced_amount_actual = DBT_INTERNAL_SOURCE.invoiced_amount_actual,
# MAGIC             tax_amount = DBT_INTERNAL_SOURCE.tax_amount,
# MAGIC             invoice_amount = DBT_INTERNAL_SOURCE.invoice_amount,
# MAGIC             sum_tax = DBT_INTERNAL_SOURCE.sum_tax,
# MAGIC             imported_amount = DBT_INTERNAL_SOURCE.imported_amount,
# MAGIC             imported_sales_tax = DBT_INTERNAL_SOURCE.imported_sales_tax,
# MAGIC             currency_code = DBT_INTERNAL_SOURCE.currency_code,
# MAGIC             exchange_rate = DBT_INTERNAL_SOURCE.exchange_rate,
# MAGIC             inter_company_company_id = DBT_INTERNAL_SOURCE.inter_company_company_id,
# MAGIC             part_delivery = DBT_INTERNAL_SOURCE.part_delivery,
# MAGIC             inv_header_date = DBT_INTERNAL_SOURCE.inv_header_date,
# MAGIC             invoice_date = DBT_INTERNAL_SOURCE.invoice_date,
# MAGIC             inv_created_date = DBT_INTERNAL_SOURCE.inv_created_date,
# MAGIC             modified_date_time = DBT_INTERNAL_SOURCE.modified_date_time,
# MAGIC             inv_created_by = DBT_INTERNAL_SOURCE.inv_created_by,
# MAGIC             sink_modified_on = DBT_INTERNAL_SOURCE.sink_modified_on,
# MAGIC             updated_dt = DBT_INTERNAL_SOURCE.updated_dt,
# MAGIC             updated_by = DBT_INTERNAL_SOURCE.updated_by,
# MAGIC             source_system_cd = DBT_INTERNAL_SOURCE.source_system_cd,
# MAGIC             is_deleted = DBT_INTERNAL_SOURCE.is_deleted
# MAGIC       when not matched then insert (pk_hash_sk, location_sk, vendor_sk, item_sk, date_invoiced_sk, date_created_sk, date_modified_sk, dataarea_id, purch_id, internal_invoice_id, line_num, invoice_id, orig_purch_id, invent_trans_id, purchase_line_line_number, item_id, order_account, invent_location_id, qty_purch_units_inv, qty_invent_units, pds_cw_qty_inv, purch_units, purch_price, proforma_unit_price, invoiced_line_amount, invoiced_amount_actual, tax_amount, invoice_amount, sum_tax, imported_amount, imported_sales_tax, currency_code, exchange_rate, inter_company_company_id, part_delivery, inv_header_date, invoice_date, inv_created_date, modified_date_time, inv_created_by, sink_modified_on, created_dt, updated_dt, created_by, updated_by, source_system_cd, is_deleted)
# MAGIC       values (DBT_INTERNAL_SOURCE.pk_hash_sk, DBT_INTERNAL_SOURCE.location_sk, DBT_INTERNAL_SOURCE.vendor_sk, DBT_INTERNAL_SOURCE.item_sk, DBT_INTERNAL_SOURCE.date_invoiced_sk, DBT_INTERNAL_SOURCE.date_created_sk, DBT_INTERNAL_SOURCE.date_modified_sk, DBT_INTERNAL_SOURCE.dataarea_id, DBT_INTERNAL_SOURCE.purch_id, DBT_INTERNAL_SOURCE.internal_invoice_id, DBT_INTERNAL_SOURCE.line_num, DBT_INTERNAL_SOURCE.invoice_id, DBT_INTERNAL_SOURCE.orig_purch_id, DBT_INTERNAL_SOURCE.invent_trans_id, DBT_INTERNAL_SOURCE.purchase_line_line_number, DBT_INTERNAL_SOURCE.item_id, DBT_INTERNAL_SOURCE.order_account, DBT_INTERNAL_SOURCE.invent_location_id, DBT_INTERNAL_SOURCE.qty_purch_units_inv, DBT_INTERNAL_SOURCE.qty_invent_units, DBT_INTERNAL_SOURCE.pds_cw_qty_inv, DBT_INTERNAL_SOURCE.purch_units, DBT_INTERNAL_SOURCE.purch_price, DBT_INTERNAL_SOURCE.proforma_unit_price, DBT_INTERNAL_SOURCE.invoiced_line_amount, DBT_INTERNAL_SOURCE.invoiced_amount_actual, DBT_INTERNAL_SOURCE.tax_amount, DBT_INTERNAL_SOURCE.invoice_amount, DBT_INTERNAL_SOURCE.sum_tax, DBT_INTERNAL_SOURCE.imported_amount, DBT_INTERNAL_SOURCE.imported_sales_tax, DBT_INTERNAL_SOURCE.currency_code, DBT_INTERNAL_SOURCE.exchange_rate, DBT_INTERNAL_SOURCE.inter_company_company_id, DBT_INTERNAL_SOURCE.part_delivery, DBT_INTERNAL_SOURCE.inv_header_date, DBT_INTERNAL_SOURCE.invoice_date, DBT_INTERNAL_SOURCE.inv_created_date, DBT_INTERNAL_SOURCE.modified_date_time, DBT_INTERNAL_SOURCE.inv_created_by, DBT_INTERNAL_SOURCE.sink_modified_on, DBT_INTERNAL_SOURCE.created_dt, DBT_INTERNAL_SOURCE.updated_dt, DBT_INTERNAL_SOURCE.created_by, DBT_INTERNAL_SOURCE.updated_by, DBT_INTERNAL_SOURCE.source_system_cd, DBT_INTERNAL_SOURCE.is_deleted)

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }
