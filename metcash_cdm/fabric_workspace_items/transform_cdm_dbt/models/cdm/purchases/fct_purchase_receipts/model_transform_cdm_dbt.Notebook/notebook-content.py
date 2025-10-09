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
CREATE TABLE IF NOT EXISTS lh_cdm_purch.fct_purchase_receipts (
          pk_hash_sk STRING,
          location_sk BIGINT,
          vendor_sk BIGINT,
          item_sk BIGINT,
          date_delivery_sk BIGINT,
          dataarea_id STRING,
          source_document_header BIGINT,
          source_document_line BIGINT,
          delivery_date TIMESTAMP,
          orig_purch_id STRING,
          packing_slip_id STRING,
          pds_cw_qty_rec DECIMAL(38,6),
          pds_cw_remain DECIMAL(38,6),
          purchase_line_line_number BIGINT,
          received_date_time TIMESTAMP,
          receiving_number STRING,
          remain DECIMAL(38,6),
          value_mst DECIMAL(38,6),
          qty_invent_units DECIMAL(38,6),
          qty_purch_units DECIMAL(38,6),
          delivery_status STRING,
          invent_location_id STRING,
          invent_trans_id STRING,
          order_account STRING,
          item_id STRING,
          line_number DECIMAL(38,16),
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
    create or replace temporary view fct_purchase_receipts__dbt_tmp as
WITH vendpackingslipjour AS (
    SELECT *
    FROM lh_sc_d365.vendpackingslipjour
    WHERE dataareaid IN (1000, 2000)
),
vendpackingsliptrans AS (
    SELECT *
    FROM lh_sc_d365.vendpackingsliptrans
    WHERE dataareaid IN (1000, 2000)
),
inventdim AS (
    SELECT *
    FROM lh_sc_d365.inventdim
    WHERE dataareaid IN (1000, 2000)
),
purchline AS (
    SELECT *
    FROM lh_sc_d365.purchline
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
        SHA2(CONCAT(COALESCE(CAST(vpsj.dataareaid AS STRING), '_null'), '||', COALESCE(CAST(vpsj.sourcedocumentheader AS STRING), '_null'), '||', COALESCE(CAST(vpst.sourcedocumentline AS STRING), '_null')), 256) AS pk_hash_sk,
        COALESCE(dl.location_sk, -1) AS location_sk,
        COALESCE(dv.vendor_sk, -1) AS vendor_sk,
        COALESCE(di.item_sk, -1) AS item_sk,
        CASE 
        WHEN vpst.deliverydate IS NULL THEN 19000101
        ELSE CAST(DATE_FORMAT(vpst.deliverydate, 'yyyyMMdd') AS INT)
    END AS date_delivery_sk,
        vpsj.dataareaid as dataarea_id,
        vpsj.sourcedocumentheader AS source_document_header,
        vpst.sourcedocumentline AS source_document_line,
        vpst.deliverydate AS delivery_date,
        vpst.origpurchid AS orig_purch_id,
        vpst.packingslipid AS packing_slip_id,
        vpst.pdscwqty AS pds_cw_qty_rec,
        vpst.pdscwremain AS pds_cw_remain,
        vpst.purchaselinelinenumber AS purchase_line_line_number,
        vpsj.deliverydate AS received_date_time,
        vpst.packingslipid AS receiving_number,
        vpst.remain AS remain,
        vpst.valuemst AS value_mst,
        vpst.inventqty AS qty_invent_units,
        vpst.qty AS qty_purch_units,
        --NULL AS qty_sales_units,  -- Iteration 2: VendPackingSlipTrans.InventQty / cdl_Item.SalesItemPack
        --NULL AS sticks_sale_unit_rec,  -- Iteration 2: ReceivedQtyInSalesUnit*CigSleeveContents
        --NULL AS sticks_invent_unit_rec,  -- Iteration 2: ReceivedQtyInUnit*CigSleeveContents
        CASE 
            WHEN vpst.qty = 0 THEN 'Open'
            WHEN vpst.qty = pl.qtyordered THEN 'Fully Received'
            WHEN vpst.qty < pl.qtyordered THEN 'Partial'
            ELSE NULL
        END AS delivery_status,
        idim.inventlocationid AS invent_location_id,
        vpst.inventtransid AS invent_trans_id,
        vpsj.orderaccount AS order_account,
        vpst.itemid AS item_id,
        vpst.linenum AS line_number,
        GREATEST(
            COALESCE(vpsj.sinkmodifiedon, TIMESTAMP('1900-01-01')),
            COALESCE(vpst.sinkmodifiedon, TIMESTAMP('1900-01-01')),
            COALESCE(idim.sinkmodifiedon, TIMESTAMP('1900-01-01')),
            COALESCE(pl.sinkmodifiedon, TIMESTAMP('1900-01-01'))
        ) AS sink_modified_on,
        CURRENT_TIMESTAMP() AS created_dt,
        CURRENT_TIMESTAMP() AS updated_dt,
        'MANUAL' AS created_by,
        'MANUAL' AS updated_by,
        20 AS source_system_cd,
        (COALESCE(vpsj.isdelete, false) OR COALESCE(vpst.isdelete, false)) AS is_deleted
    FROM vendpackingslipjour AS vpsj
    JOIN vendpackingsliptrans AS vpst 
        ON vpsj.packingslipid = vpst.packingslipid
        AND vpsj.purchid = vpst.origpurchid
        AND vpsj.dataareaid = vpst.dataareaid
        AND vpsj.recid = vpst.vendpackingslipjour
    LEFT JOIN inventdim AS idim 
        ON idim.inventdimid = vpst.inventdimid
        AND idim.dataareaid = vpst.dataareaid
    LEFT JOIN purchline pl
        ON pl.inventtransid = vpst.inventtransid
        AND pl.dataareaid = vpst.dataareaid
    LEFT JOIN dim_location dl
        ON dl.branch_num = idim.inventlocationid
    LEFT JOIN dim_vendor dv
        ON dv.supplier_cd = vpsj.orderaccount
        AND dv.assigned_wh = idim.inventlocationid
    LEFT JOIN dim_item di
        ON di.product_cd = vpst.itemid
        AND di.brch_num = idim.inventlocationid
        --AND di.dataareaid = vpst.dataareaid
        AND di.source_system_cd IN (1, 20)
    WHERE IFNULL(vpst.origpurchid,'') <> ''
)
SELECT *
FROM final
WHERE sink_modified_on >= COALESCE((SELECT DATE_SUB(MAX(sink_modified_on), 1) FROM lh_cdm_purch.fct_purchase_receipts), '1900-01-01')'''

for s in sql.split(';\n'):
    spark.sql(s)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


sql = '''
  merge into lh_cdm_purch.fct_purchase_receipts as DBT_INTERNAL_DEST
      using fct_purchase_receipts__dbt_tmp as DBT_INTERNAL_SOURCE
      on 
              DBT_INTERNAL_SOURCE.pk_hash_sk = DBT_INTERNAL_DEST.pk_hash_sk
      when matched then update set
            pk_hash_sk = DBT_INTERNAL_SOURCE.pk_hash_sk,
            location_sk = DBT_INTERNAL_SOURCE.location_sk,
            vendor_sk = DBT_INTERNAL_SOURCE.vendor_sk,
            item_sk = DBT_INTERNAL_SOURCE.item_sk,
            date_delivery_sk = DBT_INTERNAL_SOURCE.date_delivery_sk,
            dataarea_id = DBT_INTERNAL_SOURCE.dataarea_id,
            source_document_header = DBT_INTERNAL_SOURCE.source_document_header,
            source_document_line = DBT_INTERNAL_SOURCE.source_document_line,
            delivery_date = DBT_INTERNAL_SOURCE.delivery_date,
            orig_purch_id = DBT_INTERNAL_SOURCE.orig_purch_id,
            packing_slip_id = DBT_INTERNAL_SOURCE.packing_slip_id,
            pds_cw_qty_rec = DBT_INTERNAL_SOURCE.pds_cw_qty_rec,
            pds_cw_remain = DBT_INTERNAL_SOURCE.pds_cw_remain,
            purchase_line_line_number = DBT_INTERNAL_SOURCE.purchase_line_line_number,
            received_date_time = DBT_INTERNAL_SOURCE.received_date_time,
            receiving_number = DBT_INTERNAL_SOURCE.receiving_number,
            remain = DBT_INTERNAL_SOURCE.remain,
            value_mst = DBT_INTERNAL_SOURCE.value_mst,
            qty_invent_units = DBT_INTERNAL_SOURCE.qty_invent_units,
            qty_purch_units = DBT_INTERNAL_SOURCE.qty_purch_units,
            delivery_status = DBT_INTERNAL_SOURCE.delivery_status,
            invent_location_id = DBT_INTERNAL_SOURCE.invent_location_id,
            invent_trans_id = DBT_INTERNAL_SOURCE.invent_trans_id,
            order_account = DBT_INTERNAL_SOURCE.order_account,
            item_id = DBT_INTERNAL_SOURCE.item_id,
            line_number = DBT_INTERNAL_SOURCE.line_number,
            sink_modified_on = DBT_INTERNAL_SOURCE.sink_modified_on,
            updated_dt = DBT_INTERNAL_SOURCE.updated_dt,
            updated_by = DBT_INTERNAL_SOURCE.updated_by,
            source_system_cd = DBT_INTERNAL_SOURCE.source_system_cd,
            is_deleted = DBT_INTERNAL_SOURCE.is_deleted
      when not matched then insert (pk_hash_sk, location_sk, vendor_sk, item_sk, date_delivery_sk, dataarea_id, source_document_header, source_document_line, delivery_date, orig_purch_id, packing_slip_id, pds_cw_qty_rec, pds_cw_remain, purchase_line_line_number, received_date_time, receiving_number, remain, value_mst, qty_invent_units, qty_purch_units, delivery_status, invent_location_id, invent_trans_id, order_account, item_id, line_number, sink_modified_on, created_dt, updated_dt, created_by, updated_by, source_system_cd, is_deleted)
      values (DBT_INTERNAL_SOURCE.pk_hash_sk, DBT_INTERNAL_SOURCE.location_sk, DBT_INTERNAL_SOURCE.vendor_sk, DBT_INTERNAL_SOURCE.item_sk, DBT_INTERNAL_SOURCE.date_delivery_sk, DBT_INTERNAL_SOURCE.dataarea_id, DBT_INTERNAL_SOURCE.source_document_header, DBT_INTERNAL_SOURCE.source_document_line, DBT_INTERNAL_SOURCE.delivery_date, DBT_INTERNAL_SOURCE.orig_purch_id, DBT_INTERNAL_SOURCE.packing_slip_id, DBT_INTERNAL_SOURCE.pds_cw_qty_rec, DBT_INTERNAL_SOURCE.pds_cw_remain, DBT_INTERNAL_SOURCE.purchase_line_line_number, DBT_INTERNAL_SOURCE.received_date_time, DBT_INTERNAL_SOURCE.receiving_number, DBT_INTERNAL_SOURCE.remain, DBT_INTERNAL_SOURCE.value_mst, DBT_INTERNAL_SOURCE.qty_invent_units, DBT_INTERNAL_SOURCE.qty_purch_units, DBT_INTERNAL_SOURCE.delivery_status, DBT_INTERNAL_SOURCE.invent_location_id, DBT_INTERNAL_SOURCE.invent_trans_id, DBT_INTERNAL_SOURCE.order_account, DBT_INTERNAL_SOURCE.item_id, DBT_INTERNAL_SOURCE.line_number, DBT_INTERNAL_SOURCE.sink_modified_on, DBT_INTERNAL_SOURCE.created_dt, DBT_INTERNAL_SOURCE.updated_dt, DBT_INTERNAL_SOURCE.created_by, DBT_INTERNAL_SOURCE.updated_by, DBT_INTERNAL_SOURCE.source_system_cd, DBT_INTERNAL_SOURCE.is_deleted)'''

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
# MAGIC CREATE TABLE IF NOT EXISTS lh_cdm_purch.fct_purchase_receipts (
# MAGIC           pk_hash_sk STRING,
# MAGIC           location_sk BIGINT,
# MAGIC           vendor_sk BIGINT,
# MAGIC           item_sk BIGINT,
# MAGIC           date_delivery_sk BIGINT,
# MAGIC           dataarea_id STRING,
# MAGIC           source_document_header BIGINT,
# MAGIC           source_document_line BIGINT,
# MAGIC           delivery_date TIMESTAMP,
# MAGIC           orig_purch_id STRING,
# MAGIC           packing_slip_id STRING,
# MAGIC           pds_cw_qty_rec DECIMAL(38,6),
# MAGIC           pds_cw_remain DECIMAL(38,6),
# MAGIC           purchase_line_line_number BIGINT,
# MAGIC           received_date_time TIMESTAMP,
# MAGIC           receiving_number STRING,
# MAGIC           remain DECIMAL(38,6),
# MAGIC           value_mst DECIMAL(38,6),
# MAGIC           qty_invent_units DECIMAL(38,6),
# MAGIC           qty_purch_units DECIMAL(38,6),
# MAGIC           delivery_status STRING,
# MAGIC           invent_location_id STRING,
# MAGIC           invent_trans_id STRING,
# MAGIC           order_account STRING,
# MAGIC           item_id STRING,
# MAGIC           line_number DECIMAL(38,16),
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
# MAGIC     create or replace temporary view fct_purchase_receipts__dbt_tmp as
# MAGIC WITH vendpackingslipjour AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_d365.vendpackingslipjour
# MAGIC     WHERE dataareaid IN (1000, 2000)
# MAGIC ),
# MAGIC vendpackingsliptrans AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_d365.vendpackingsliptrans
# MAGIC     WHERE dataareaid IN (1000, 2000)
# MAGIC ),
# MAGIC inventdim AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_d365.inventdim
# MAGIC     WHERE dataareaid IN (1000, 2000)
# MAGIC ),
# MAGIC purchline AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_d365.purchline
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
# MAGIC         SHA2(CONCAT(COALESCE(CAST(vpsj.dataareaid AS STRING), '_null'), '||', COALESCE(CAST(vpsj.sourcedocumentheader AS STRING), '_null'), '||', COALESCE(CAST(vpst.sourcedocumentline AS STRING), '_null')), 256) AS pk_hash_sk,
# MAGIC         COALESCE(dl.location_sk, -1) AS location_sk,
# MAGIC         COALESCE(dv.vendor_sk, -1) AS vendor_sk,
# MAGIC         COALESCE(di.item_sk, -1) AS item_sk,
# MAGIC         CASE 
# MAGIC         WHEN vpst.deliverydate IS NULL THEN 19000101
# MAGIC         ELSE CAST(DATE_FORMAT(vpst.deliverydate, 'yyyyMMdd') AS INT)
# MAGIC     END AS date_delivery_sk,
# MAGIC         vpsj.dataareaid as dataarea_id,
# MAGIC         vpsj.sourcedocumentheader AS source_document_header,
# MAGIC         vpst.sourcedocumentline AS source_document_line,
# MAGIC         vpst.deliverydate AS delivery_date,
# MAGIC         vpst.origpurchid AS orig_purch_id,
# MAGIC         vpst.packingslipid AS packing_slip_id,
# MAGIC         vpst.pdscwqty AS pds_cw_qty_rec,
# MAGIC         vpst.pdscwremain AS pds_cw_remain,
# MAGIC         vpst.purchaselinelinenumber AS purchase_line_line_number,
# MAGIC         vpsj.deliverydate AS received_date_time,
# MAGIC         vpst.packingslipid AS receiving_number,
# MAGIC         vpst.remain AS remain,
# MAGIC         vpst.valuemst AS value_mst,
# MAGIC         vpst.inventqty AS qty_invent_units,
# MAGIC         vpst.qty AS qty_purch_units,
# MAGIC         --NULL AS qty_sales_units,  -- Iteration 2: VendPackingSlipTrans.InventQty / cdl_Item.SalesItemPack
# MAGIC         --NULL AS sticks_sale_unit_rec,  -- Iteration 2: ReceivedQtyInSalesUnit*CigSleeveContents
# MAGIC         --NULL AS sticks_invent_unit_rec,  -- Iteration 2: ReceivedQtyInUnit*CigSleeveContents
# MAGIC         CASE 
# MAGIC             WHEN vpst.qty = 0 THEN 'Open'
# MAGIC             WHEN vpst.qty = pl.qtyordered THEN 'Fully Received'
# MAGIC             WHEN vpst.qty < pl.qtyordered THEN 'Partial'
# MAGIC             ELSE NULL
# MAGIC         END AS delivery_status,
# MAGIC         idim.inventlocationid AS invent_location_id,
# MAGIC         vpst.inventtransid AS invent_trans_id,
# MAGIC         vpsj.orderaccount AS order_account,
# MAGIC         vpst.itemid AS item_id,
# MAGIC         vpst.linenum AS line_number,
# MAGIC         GREATEST(
# MAGIC             COALESCE(vpsj.sinkmodifiedon, TIMESTAMP('1900-01-01')),
# MAGIC             COALESCE(vpst.sinkmodifiedon, TIMESTAMP('1900-01-01')),
# MAGIC             COALESCE(idim.sinkmodifiedon, TIMESTAMP('1900-01-01')),
# MAGIC             COALESCE(pl.sinkmodifiedon, TIMESTAMP('1900-01-01'))
# MAGIC         ) AS sink_modified_on,
# MAGIC         CURRENT_TIMESTAMP() AS created_dt,
# MAGIC         CURRENT_TIMESTAMP() AS updated_dt,
# MAGIC         'MANUAL' AS created_by,
# MAGIC         'MANUAL' AS updated_by,
# MAGIC         20 AS source_system_cd,
# MAGIC         (COALESCE(vpsj.isdelete, false) OR COALESCE(vpst.isdelete, false)) AS is_deleted
# MAGIC     FROM vendpackingslipjour AS vpsj
# MAGIC     JOIN vendpackingsliptrans AS vpst 
# MAGIC         ON vpsj.packingslipid = vpst.packingslipid
# MAGIC         AND vpsj.purchid = vpst.origpurchid
# MAGIC         AND vpsj.dataareaid = vpst.dataareaid
# MAGIC         AND vpsj.recid = vpst.vendpackingslipjour
# MAGIC     LEFT JOIN inventdim AS idim 
# MAGIC         ON idim.inventdimid = vpst.inventdimid
# MAGIC         AND idim.dataareaid = vpst.dataareaid
# MAGIC     LEFT JOIN purchline pl
# MAGIC         ON pl.inventtransid = vpst.inventtransid
# MAGIC         AND pl.dataareaid = vpst.dataareaid
# MAGIC     LEFT JOIN dim_location dl
# MAGIC         ON dl.branch_num = idim.inventlocationid
# MAGIC     LEFT JOIN dim_vendor dv
# MAGIC         ON dv.supplier_cd = vpsj.orderaccount
# MAGIC         AND dv.assigned_wh = idim.inventlocationid
# MAGIC     LEFT JOIN dim_item di
# MAGIC         ON di.product_cd = vpst.itemid
# MAGIC         AND di.brch_num = idim.inventlocationid
# MAGIC         --AND di.dataareaid = vpst.dataareaid
# MAGIC         AND di.source_system_cd IN (1, 20)
# MAGIC     WHERE IFNULL(vpst.origpurchid,'') <> ''
# MAGIC )
# MAGIC SELECT *
# MAGIC FROM final
# MAGIC WHERE sink_modified_on >= COALESCE((SELECT DATE_SUB(MAX(sink_modified_on), 1) FROM lh_cdm_purch.fct_purchase_receipts), '1900-01-01')

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC   merge into lh_cdm_purch.fct_purchase_receipts as DBT_INTERNAL_DEST
# MAGIC       using fct_purchase_receipts__dbt_tmp as DBT_INTERNAL_SOURCE
# MAGIC       on 
# MAGIC               DBT_INTERNAL_SOURCE.pk_hash_sk = DBT_INTERNAL_DEST.pk_hash_sk
# MAGIC       when matched then update set
# MAGIC             pk_hash_sk = DBT_INTERNAL_SOURCE.pk_hash_sk,
# MAGIC             location_sk = DBT_INTERNAL_SOURCE.location_sk,
# MAGIC             vendor_sk = DBT_INTERNAL_SOURCE.vendor_sk,
# MAGIC             item_sk = DBT_INTERNAL_SOURCE.item_sk,
# MAGIC             date_delivery_sk = DBT_INTERNAL_SOURCE.date_delivery_sk,
# MAGIC             dataarea_id = DBT_INTERNAL_SOURCE.dataarea_id,
# MAGIC             source_document_header = DBT_INTERNAL_SOURCE.source_document_header,
# MAGIC             source_document_line = DBT_INTERNAL_SOURCE.source_document_line,
# MAGIC             delivery_date = DBT_INTERNAL_SOURCE.delivery_date,
# MAGIC             orig_purch_id = DBT_INTERNAL_SOURCE.orig_purch_id,
# MAGIC             packing_slip_id = DBT_INTERNAL_SOURCE.packing_slip_id,
# MAGIC             pds_cw_qty_rec = DBT_INTERNAL_SOURCE.pds_cw_qty_rec,
# MAGIC             pds_cw_remain = DBT_INTERNAL_SOURCE.pds_cw_remain,
# MAGIC             purchase_line_line_number = DBT_INTERNAL_SOURCE.purchase_line_line_number,
# MAGIC             received_date_time = DBT_INTERNAL_SOURCE.received_date_time,
# MAGIC             receiving_number = DBT_INTERNAL_SOURCE.receiving_number,
# MAGIC             remain = DBT_INTERNAL_SOURCE.remain,
# MAGIC             value_mst = DBT_INTERNAL_SOURCE.value_mst,
# MAGIC             qty_invent_units = DBT_INTERNAL_SOURCE.qty_invent_units,
# MAGIC             qty_purch_units = DBT_INTERNAL_SOURCE.qty_purch_units,
# MAGIC             delivery_status = DBT_INTERNAL_SOURCE.delivery_status,
# MAGIC             invent_location_id = DBT_INTERNAL_SOURCE.invent_location_id,
# MAGIC             invent_trans_id = DBT_INTERNAL_SOURCE.invent_trans_id,
# MAGIC             order_account = DBT_INTERNAL_SOURCE.order_account,
# MAGIC             item_id = DBT_INTERNAL_SOURCE.item_id,
# MAGIC             line_number = DBT_INTERNAL_SOURCE.line_number,
# MAGIC             sink_modified_on = DBT_INTERNAL_SOURCE.sink_modified_on,
# MAGIC             updated_dt = DBT_INTERNAL_SOURCE.updated_dt,
# MAGIC             updated_by = DBT_INTERNAL_SOURCE.updated_by,
# MAGIC             source_system_cd = DBT_INTERNAL_SOURCE.source_system_cd,
# MAGIC             is_deleted = DBT_INTERNAL_SOURCE.is_deleted
# MAGIC       when not matched then insert (pk_hash_sk, location_sk, vendor_sk, item_sk, date_delivery_sk, dataarea_id, source_document_header, source_document_line, delivery_date, orig_purch_id, packing_slip_id, pds_cw_qty_rec, pds_cw_remain, purchase_line_line_number, received_date_time, receiving_number, remain, value_mst, qty_invent_units, qty_purch_units, delivery_status, invent_location_id, invent_trans_id, order_account, item_id, line_number, sink_modified_on, created_dt, updated_dt, created_by, updated_by, source_system_cd, is_deleted)
# MAGIC       values (DBT_INTERNAL_SOURCE.pk_hash_sk, DBT_INTERNAL_SOURCE.location_sk, DBT_INTERNAL_SOURCE.vendor_sk, DBT_INTERNAL_SOURCE.item_sk, DBT_INTERNAL_SOURCE.date_delivery_sk, DBT_INTERNAL_SOURCE.dataarea_id, DBT_INTERNAL_SOURCE.source_document_header, DBT_INTERNAL_SOURCE.source_document_line, DBT_INTERNAL_SOURCE.delivery_date, DBT_INTERNAL_SOURCE.orig_purch_id, DBT_INTERNAL_SOURCE.packing_slip_id, DBT_INTERNAL_SOURCE.pds_cw_qty_rec, DBT_INTERNAL_SOURCE.pds_cw_remain, DBT_INTERNAL_SOURCE.purchase_line_line_number, DBT_INTERNAL_SOURCE.received_date_time, DBT_INTERNAL_SOURCE.receiving_number, DBT_INTERNAL_SOURCE.remain, DBT_INTERNAL_SOURCE.value_mst, DBT_INTERNAL_SOURCE.qty_invent_units, DBT_INTERNAL_SOURCE.qty_purch_units, DBT_INTERNAL_SOURCE.delivery_status, DBT_INTERNAL_SOURCE.invent_location_id, DBT_INTERNAL_SOURCE.invent_trans_id, DBT_INTERNAL_SOURCE.order_account, DBT_INTERNAL_SOURCE.item_id, DBT_INTERNAL_SOURCE.line_number, DBT_INTERNAL_SOURCE.sink_modified_on, DBT_INTERNAL_SOURCE.created_dt, DBT_INTERNAL_SOURCE.updated_dt, DBT_INTERNAL_SOURCE.created_by, DBT_INTERNAL_SOURCE.updated_by, DBT_INTERNAL_SOURCE.source_system_cd, DBT_INTERNAL_SOURCE.is_deleted)

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }
