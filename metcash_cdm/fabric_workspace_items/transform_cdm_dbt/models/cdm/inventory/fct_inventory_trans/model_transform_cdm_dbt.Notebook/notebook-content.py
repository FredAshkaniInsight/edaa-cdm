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
CREATE TABLE IF NOT EXISTS lh_cdm_invtry.fct_inventory_trans (
          pk_hash_sk STRING,
          date_sk BIGINT,
          location_sk BIGINT,
          item_sk BIGINT,
          vendor_sk BIGINT,
          datearea_id STRING,
          item_id STRING,
          invent_dim_id STRING,
          invent_trans_origin BIGINT,
          rec_id BIGINT,
          invent_location_id STRING,
          inventory_value STRING,
          invoice_id STRING,
          user_id STRING,
          transaction_date STRING,
          physical_date STRING,
          reference_category STRING,
          packing_slip_id STRING,
          buy_from_vend_id STRING,
          qty_in_sales_unit STRING,
          trans_reference STRING,
          pds_cw_qty STRING,
          voucher STRING,
          last_po_received_qty_in_units STRING,
          next_po_order_qty_in_units DECIMAL(38,6),
          next_po_date TIMESTAMP,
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
    create or replace temporary view fct_inventory_trans__dbt_tmp as
WITH inventtrans_cte AS (
    SELECT *
    FROM lh_sc_d365.inventtrans
    WHERE dataareaid IN (1000, 2000)
),
inventtransorigin_cte AS (
    SELECT *
    FROM lh_sc_d365.inventtransorigin
    WHERE dataareaid IN (1000, 2000)
),
inventdim_cte AS (
    SELECT *
    FROM lh_sc_d365.inventdim
    WHERE dataareaid IN (1000, 2000)
),
gupitembaseprice_cte AS (
    SELECT * ,  ROW_NUMBER() OVER (PARTITION BY itemid, accountrelation, dataareaid, pricetype ORDER BY createddatetime DESC) AS RankWithinItem
      FROM lh_sc_d365.gupitembaseprice
     WHERE pricetype = '2'
       AND dataareaid IN (1000, 2000)
       AND fromdate <= current_timestamp()
       AND (
            COALESCE(todate, DATE('1900-01-01')) = DATE('1900-01-01')
            OR COALESCE(todate, DATE('1900-01-01')) >= current_timestamp()
           )
),
vendpackingsliptrans_cte AS (
    SELECT vendpackingsliptrans.*,vendpackingslipjour.sinkmodifiedon AS vspj_sinkmodifiedon, ROW_NUMBER() OVER (PARTITION BY vendpackingsliptrans.inventtransid ORDER BY vendpackingslipjour.createddatetime DESC)AS RankPackingSlipJour
      FROM lh_sc_d365.vendpackingsliptrans JOIN lh_sc_d365.vendpackingslipjour
        ON vendpackingslipjour.packingslipid = vendpackingsliptrans.packingslipid
       AND vendpackingslipjour.dataareaid    = vendpackingsliptrans.dataareaid
    WHERE vendpackingsliptrans.dataareaid IN (1000, 2000)
),
purchtable_cte AS (
    SELECT *
    FROM lh_sc_d365.purchtable
    WHERE dataareaid IN (1000, 2000)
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
dim_vendor_cte AS (
    SELECT *
    FROM lh_cdm_cmn.dim_vendor
    WHERE active_flag = 'Y'
),
final AS(
SELECT
    SHA2(CONCAT(COALESCE(CAST(inv.inventdimid AS STRING), '_null'), '||', COALESCE(CAST(inv.inventtransorigin AS STRING), '_null'), '||', COALESCE(CAST(inv.recid AS STRING), '_null'), '||', COALESCE(CAST(inv.dataareaid AS STRING), '_null')), 256)                                                       AS pk_hash_sk,
    CASE 
        WHEN current_timestamp() IS NULL THEN 19000101
        ELSE CAST(DATE_FORMAT(current_timestamp(), 'yyyyMMdd') AS INT)
    END    AS date_sk,
    location_sk,
    item_sk,
    vendor_sk,
    inv.dataareaid                                              AS datearea_id,
    inv.invoiceid                                               AS invoice_id,
    inv.createdby                                               AS user_id,
    inv.createddatetime                                         AS transaction_date,
    inv.datephysical                                            AS physical_date,
    CASE invt.referencecategory
        WHEN 1   THEN 'Sales order'
        WHEN 2   THEN 'Production'
        WHEN 3   THEN 'Purchase order'
        WHEN 4   THEN 'Transaction'
        WHEN 5   THEN 'Inventory Adjustment'
        WHEN 6   THEN 'Transfer'
        WHEN 7   THEN 'Weighted average inventory closing'
        WHEN 8   THEN 'Production line'
        WHEN 9   THEN 'BOM line'
        WHEN 10  THEN 'BOM'
        WHEN 11  THEN 'Output Order'
        WHEN 12  THEN 'Project'
        WHEN 13  THEN 'Counting'
        WHEN 14  THEN 'Pallet Transport'
        WHEN 15  THEN 'Quarantine Order'
        WHEN 20  THEN 'Fixed Asset'
        WHEN 21  THEN 'Transfer Order Shipment'
        WHEN 22  THEN 'Transfer Order Receive'
        WHEN 23  THEN 'Transfer Order Scrap'
        WHEN 24  THEN 'Quotation'
        WHEN 25  THEN 'Quality Order'
        WHEN 26  THEN 'Inventory Blocking'
        WHEN 27  THEN 'Kanban Job Process'
        WHEN 28  THEN 'Kanban Transfer Job Receipt'
        WHEN 29  THEN 'Kanban Job Transfer Issue'
        WHEN 30  THEN 'Kanban Job Consumption'
        WHEN 31  THEN 'Kanban Job Work In Progress'
        WHEN 32  THEN 'Kanban Emptied'
        WHEN 33  THEN 'Consignment Replenishment Order'
        WHEN 34  THEN 'Ownership Change'
        WHEN 100 THEN 'Co-product production'
        WHEN 150 THEN 'Statement'
        WHEN 201 THEN 'Work'
        WHEN 202 THEN 'Inventory status change'
        WHEN 203 THEN 'Container'
        WHEN 204 THEN 'Order-Committed Reservation'
        WHEN 205 THEN 'Archived inventory transactions'
        WHEN 206 THEN 'Archived warehouse transaction type only affects location and below'
        ELSE invt.referencecategory
    END                                                                 AS reference_category,
    vpst.packingslipid                                                  AS packing_slip_id,
    p.orderaccount                                                      AS buy_from_vend_id,
    inv.qty / i.item_pack                                               AS qty_in_sales_unit,
    inv.qty                                                             AS last_po_received_qty_in_units,
    CASE WHEN invt.referencecategory = 3
         THEN invt.referenceid
    END                                                                 AS trans_reference,
    inv.itemid                                                          AS item_id,
    inv.inventdimid                                                     AS invent_dim_id,
    inv.inventtransorigin                                               AS invent_trans_origin,
    inv.recid                                                           AS rec_id,
    invd.inventlocationid                                               AS invent_location_id,
    inv.pdscwqty                                                        AS pds_cw_qty,
    inv.voucher                                                         AS voucher,
    inv.qty * g.price                                                   AS inventory_value,
    CASE 
        WHEN invt.referencecategory = 3 AND inv.statusreceipt = 5 AND inv.dateexpected >= current_timestamp() 
        THEN inv.qty 
        ELSE 0
    END                                                                 AS next_po_order_qty_in_units,
    CASE 
        WHEN invt.referencecategory = 3 AND inv.statusreceipt = 5 AND inv.dateexpected >= current_timestamp() 
        THEN inv.dateexpected 
        ELSE NULL
    END                                                                 AS next_po_date,    
    -- Platform fields
    GREATEST(
        COALESCE(inv.sinkmodifiedon, TIMESTAMP('1900-01-01')),
        COALESCE(invt.sinkmodifiedon, TIMESTAMP('1900-01-01')),
        COALESCE(invd.sinkmodifiedon, TIMESTAMP('1900-01-01')),
        COALESCE(g.sinkmodifiedon, TIMESTAMP('1900-01-01')),
        COALESCE(vpst.sinkmodifiedon, TIMESTAMP('1900-01-01')),
        COALESCE(vpst.vspj_sinkmodifiedon, TIMESTAMP('1900-01-01')),
        COALESCE(p.sinkmodifiedon, TIMESTAMP('1900-01-01'))
    )                                                                   AS sink_modified_on,
    CURRENT_TIMESTAMP()                                                 AS created_dt,
    CURRENT_TIMESTAMP()                                                 AS updated_dt,
    'MANUAL'                            AS created_by,
    'MANUAL'                            AS updated_by,
    20                                  AS source_system_cd,
    (COALESCE(inv.isdelete, false) OR COALESCE(invt.isdelete, false))   AS is_deleted
FROM inventtrans_cte inv
LEFT JOIN inventtransorigin_cte invt
       ON invt.recid       = inv.inventtransorigin
      AND invt.dataareaid  = inv.dataareaid
LEFT JOIN inventdim_cte invd
       ON invd.inventdimid = inv.inventdimid
      AND invd.dataareaid  = inv.dataareaid
LEFT JOIN dim_item_cte i
       ON i.brch_num   = invd.inventlocationid
      AND i.product_cd = inv.itemid
      AND i.dataareaid = invd.dataareaid
      AND i.dataareaid = inv.dataareaid
LEFT JOIN gupitembaseprice_cte g
       ON g.itemid           = inv.itemid
      AND g.accountrelation  = i.buyfrom_vendor
      AND g.dataareaid       = inv.dataareaid
      AND g.dataareaid       = i.dataareaid
      AND RankWithinItem =1 -- Multiple records found with same createddate timestamp or same price with different createddate timestamps
     JOIN inventdim_cte AS GUPBasePriceInventDim 
       ON g.InventDimId = GUPBasePriceInventDim.InventDimId
      AND GUPBasePriceInventDim.InventSiteId = invd.InventSiteId  
      AND GUPBasePriceInventDim.dataareaid = invd.dataareaid
LEFT JOIN vendpackingsliptrans_cte vpst
       ON vpst.inventtransid = invt.inventtransid
      AND vpst.dataareaid    = invt.dataareaid
      AND RankPackingSlipJour =1  -- Multiple packingslipid found with different created date time
LEFT JOIN purchtable_cte p
       ON p.purchid              = invt.referenceid
      AND p.dataareaid           = invt.dataareaid
      AND invt.referencecategory = 3
LEFT JOIN dim_location_cte l
       ON l.branch_num = invd.inventlocationid
     JOIN dim_vendor_cte v
       ON i.buyfrom_vendor        = v.supplier_cd
      AND invd.inventlocationid   = v.assigned_wh
      AND i.dataareaid            = v.dataarea_id
)
SELECT *
FROM final
WHERE sink_modified_on >= COALESCE((SELECT DATE_SUB(MAX(sink_modified_on), 1) FROM lh_cdm_invtry.fct_inventory_trans), '1900-01-01')'''

for s in sql.split(';\n'):
    spark.sql(s)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


sql = '''
  merge into lh_cdm_invtry.fct_inventory_trans as DBT_INTERNAL_DEST
      using fct_inventory_trans__dbt_tmp as DBT_INTERNAL_SOURCE
      on 
                  DBT_INTERNAL_SOURCE.pk_hash_sk = DBT_INTERNAL_DEST.pk_hash_sk
      when matched then update set
            pk_hash_sk = DBT_INTERNAL_SOURCE.pk_hash_sk,
            date_sk = DBT_INTERNAL_SOURCE.date_sk,
            location_sk = DBT_INTERNAL_SOURCE.location_sk,
            item_sk = DBT_INTERNAL_SOURCE.item_sk,
            vendor_sk = DBT_INTERNAL_SOURCE.vendor_sk,
            datearea_id = DBT_INTERNAL_SOURCE.datearea_id,
            item_id = DBT_INTERNAL_SOURCE.item_id,
            invent_dim_id = DBT_INTERNAL_SOURCE.invent_dim_id,
            invent_trans_origin = DBT_INTERNAL_SOURCE.invent_trans_origin,
            rec_id = DBT_INTERNAL_SOURCE.rec_id,
            invent_location_id = DBT_INTERNAL_SOURCE.invent_location_id,
            inventory_value = DBT_INTERNAL_SOURCE.inventory_value,
            invoice_id = DBT_INTERNAL_SOURCE.invoice_id,
            user_id = DBT_INTERNAL_SOURCE.user_id,
            transaction_date = DBT_INTERNAL_SOURCE.transaction_date,
            physical_date = DBT_INTERNAL_SOURCE.physical_date,
            reference_category = DBT_INTERNAL_SOURCE.reference_category,
            packing_slip_id = DBT_INTERNAL_SOURCE.packing_slip_id,
            buy_from_vend_id = DBT_INTERNAL_SOURCE.buy_from_vend_id,
            qty_in_sales_unit = DBT_INTERNAL_SOURCE.qty_in_sales_unit,
            trans_reference = DBT_INTERNAL_SOURCE.trans_reference,
            pds_cw_qty = DBT_INTERNAL_SOURCE.pds_cw_qty,
            voucher = DBT_INTERNAL_SOURCE.voucher,
            last_po_received_qty_in_units = DBT_INTERNAL_SOURCE.last_po_received_qty_in_units,
            next_po_order_qty_in_units = DBT_INTERNAL_SOURCE.next_po_order_qty_in_units,
            next_po_date = DBT_INTERNAL_SOURCE.next_po_date,
            sink_modified_on = DBT_INTERNAL_SOURCE.sink_modified_on,
            updated_dt = DBT_INTERNAL_SOURCE.updated_dt,
            updated_by = DBT_INTERNAL_SOURCE.updated_by,
            source_system_cd = DBT_INTERNAL_SOURCE.source_system_cd,
            is_deleted = DBT_INTERNAL_SOURCE.is_deleted
      when not matched then insert (pk_hash_sk, date_sk, location_sk, item_sk, vendor_sk, datearea_id, item_id, invent_dim_id, invent_trans_origin, rec_id, invent_location_id, inventory_value, invoice_id, user_id, transaction_date, physical_date, reference_category, packing_slip_id, buy_from_vend_id, qty_in_sales_unit, trans_reference, pds_cw_qty, voucher, last_po_received_qty_in_units, next_po_order_qty_in_units, next_po_date, sink_modified_on, created_dt, updated_dt, created_by, updated_by, source_system_cd, is_deleted)
      values (DBT_INTERNAL_SOURCE.pk_hash_sk, DBT_INTERNAL_SOURCE.date_sk, DBT_INTERNAL_SOURCE.location_sk, DBT_INTERNAL_SOURCE.item_sk, DBT_INTERNAL_SOURCE.vendor_sk, DBT_INTERNAL_SOURCE.datearea_id, DBT_INTERNAL_SOURCE.item_id, DBT_INTERNAL_SOURCE.invent_dim_id, DBT_INTERNAL_SOURCE.invent_trans_origin, DBT_INTERNAL_SOURCE.rec_id, DBT_INTERNAL_SOURCE.invent_location_id, DBT_INTERNAL_SOURCE.inventory_value, DBT_INTERNAL_SOURCE.invoice_id, DBT_INTERNAL_SOURCE.user_id, DBT_INTERNAL_SOURCE.transaction_date, DBT_INTERNAL_SOURCE.physical_date, DBT_INTERNAL_SOURCE.reference_category, DBT_INTERNAL_SOURCE.packing_slip_id, DBT_INTERNAL_SOURCE.buy_from_vend_id, DBT_INTERNAL_SOURCE.qty_in_sales_unit, DBT_INTERNAL_SOURCE.trans_reference, DBT_INTERNAL_SOURCE.pds_cw_qty, DBT_INTERNAL_SOURCE.voucher, DBT_INTERNAL_SOURCE.last_po_received_qty_in_units, DBT_INTERNAL_SOURCE.next_po_order_qty_in_units, DBT_INTERNAL_SOURCE.next_po_date, DBT_INTERNAL_SOURCE.sink_modified_on, DBT_INTERNAL_SOURCE.created_dt, DBT_INTERNAL_SOURCE.updated_dt, DBT_INTERNAL_SOURCE.created_by, DBT_INTERNAL_SOURCE.updated_by, DBT_INTERNAL_SOURCE.source_system_cd, DBT_INTERNAL_SOURCE.is_deleted)'''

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
# MAGIC CREATE TABLE IF NOT EXISTS lh_cdm_invtry.fct_inventory_trans (
# MAGIC           pk_hash_sk STRING,
# MAGIC           date_sk BIGINT,
# MAGIC           location_sk BIGINT,
# MAGIC           item_sk BIGINT,
# MAGIC           vendor_sk BIGINT,
# MAGIC           datearea_id STRING,
# MAGIC           item_id STRING,
# MAGIC           invent_dim_id STRING,
# MAGIC           invent_trans_origin BIGINT,
# MAGIC           rec_id BIGINT,
# MAGIC           invent_location_id STRING,
# MAGIC           inventory_value STRING,
# MAGIC           invoice_id STRING,
# MAGIC           user_id STRING,
# MAGIC           transaction_date STRING,
# MAGIC           physical_date STRING,
# MAGIC           reference_category STRING,
# MAGIC           packing_slip_id STRING,
# MAGIC           buy_from_vend_id STRING,
# MAGIC           qty_in_sales_unit STRING,
# MAGIC           trans_reference STRING,
# MAGIC           pds_cw_qty STRING,
# MAGIC           voucher STRING,
# MAGIC           last_po_received_qty_in_units STRING,
# MAGIC           next_po_order_qty_in_units DECIMAL(38,6),
# MAGIC           next_po_date TIMESTAMP,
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
# MAGIC     create or replace temporary view fct_inventory_trans__dbt_tmp as
# MAGIC WITH inventtrans_cte AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_d365.inventtrans
# MAGIC     WHERE dataareaid IN (1000, 2000)
# MAGIC ),
# MAGIC inventtransorigin_cte AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_d365.inventtransorigin
# MAGIC     WHERE dataareaid IN (1000, 2000)
# MAGIC ),
# MAGIC inventdim_cte AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_d365.inventdim
# MAGIC     WHERE dataareaid IN (1000, 2000)
# MAGIC ),
# MAGIC gupitembaseprice_cte AS (
# MAGIC     SELECT * ,  ROW_NUMBER() OVER (PARTITION BY itemid, accountrelation, dataareaid, pricetype ORDER BY createddatetime DESC) AS RankWithinItem
# MAGIC       FROM lh_sc_d365.gupitembaseprice
# MAGIC      WHERE pricetype = '2'
# MAGIC        AND dataareaid IN (1000, 2000)
# MAGIC        AND fromdate <= current_timestamp()
# MAGIC        AND (
# MAGIC             COALESCE(todate, DATE('1900-01-01')) = DATE('1900-01-01')
# MAGIC             OR COALESCE(todate, DATE('1900-01-01')) >= current_timestamp()
# MAGIC            )
# MAGIC ),
# MAGIC vendpackingsliptrans_cte AS (
# MAGIC     SELECT vendpackingsliptrans.*,vendpackingslipjour.sinkmodifiedon AS vspj_sinkmodifiedon, ROW_NUMBER() OVER (PARTITION BY vendpackingsliptrans.inventtransid ORDER BY vendpackingslipjour.createddatetime DESC)AS RankPackingSlipJour
# MAGIC       FROM lh_sc_d365.vendpackingsliptrans JOIN lh_sc_d365.vendpackingslipjour
# MAGIC         ON vendpackingslipjour.packingslipid = vendpackingsliptrans.packingslipid
# MAGIC        AND vendpackingslipjour.dataareaid    = vendpackingsliptrans.dataareaid
# MAGIC     WHERE vendpackingsliptrans.dataareaid IN (1000, 2000)
# MAGIC ),
# MAGIC purchtable_cte AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_d365.purchtable
# MAGIC     WHERE dataareaid IN (1000, 2000)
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
# MAGIC dim_vendor_cte AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_cdm_cmn.dim_vendor
# MAGIC     WHERE active_flag = 'Y'
# MAGIC ),
# MAGIC final AS(
# MAGIC SELECT
# MAGIC     SHA2(CONCAT(COALESCE(CAST(inv.inventdimid AS STRING), '_null'), '||', COALESCE(CAST(inv.inventtransorigin AS STRING), '_null'), '||', COALESCE(CAST(inv.recid AS STRING), '_null'), '||', COALESCE(CAST(inv.dataareaid AS STRING), '_null')), 256)                                                       AS pk_hash_sk,
# MAGIC     CASE 
# MAGIC         WHEN current_timestamp() IS NULL THEN 19000101
# MAGIC         ELSE CAST(DATE_FORMAT(current_timestamp(), 'yyyyMMdd') AS INT)
# MAGIC     END    AS date_sk,
# MAGIC     location_sk,
# MAGIC     item_sk,
# MAGIC     vendor_sk,
# MAGIC     inv.dataareaid                                              AS datearea_id,
# MAGIC     inv.invoiceid                                               AS invoice_id,
# MAGIC     inv.createdby                                               AS user_id,
# MAGIC     inv.createddatetime                                         AS transaction_date,
# MAGIC     inv.datephysical                                            AS physical_date,
# MAGIC     CASE invt.referencecategory
# MAGIC         WHEN 1   THEN 'Sales order'
# MAGIC         WHEN 2   THEN 'Production'
# MAGIC         WHEN 3   THEN 'Purchase order'
# MAGIC         WHEN 4   THEN 'Transaction'
# MAGIC         WHEN 5   THEN 'Inventory Adjustment'
# MAGIC         WHEN 6   THEN 'Transfer'
# MAGIC         WHEN 7   THEN 'Weighted average inventory closing'
# MAGIC         WHEN 8   THEN 'Production line'
# MAGIC         WHEN 9   THEN 'BOM line'
# MAGIC         WHEN 10  THEN 'BOM'
# MAGIC         WHEN 11  THEN 'Output Order'
# MAGIC         WHEN 12  THEN 'Project'
# MAGIC         WHEN 13  THEN 'Counting'
# MAGIC         WHEN 14  THEN 'Pallet Transport'
# MAGIC         WHEN 15  THEN 'Quarantine Order'
# MAGIC         WHEN 20  THEN 'Fixed Asset'
# MAGIC         WHEN 21  THEN 'Transfer Order Shipment'
# MAGIC         WHEN 22  THEN 'Transfer Order Receive'
# MAGIC         WHEN 23  THEN 'Transfer Order Scrap'
# MAGIC         WHEN 24  THEN 'Quotation'
# MAGIC         WHEN 25  THEN 'Quality Order'
# MAGIC         WHEN 26  THEN 'Inventory Blocking'
# MAGIC         WHEN 27  THEN 'Kanban Job Process'
# MAGIC         WHEN 28  THEN 'Kanban Transfer Job Receipt'
# MAGIC         WHEN 29  THEN 'Kanban Job Transfer Issue'
# MAGIC         WHEN 30  THEN 'Kanban Job Consumption'
# MAGIC         WHEN 31  THEN 'Kanban Job Work In Progress'
# MAGIC         WHEN 32  THEN 'Kanban Emptied'
# MAGIC         WHEN 33  THEN 'Consignment Replenishment Order'
# MAGIC         WHEN 34  THEN 'Ownership Change'
# MAGIC         WHEN 100 THEN 'Co-product production'
# MAGIC         WHEN 150 THEN 'Statement'
# MAGIC         WHEN 201 THEN 'Work'
# MAGIC         WHEN 202 THEN 'Inventory status change'
# MAGIC         WHEN 203 THEN 'Container'
# MAGIC         WHEN 204 THEN 'Order-Committed Reservation'
# MAGIC         WHEN 205 THEN 'Archived inventory transactions'
# MAGIC         WHEN 206 THEN 'Archived warehouse transaction type only affects location and below'
# MAGIC         ELSE invt.referencecategory
# MAGIC     END                                                                 AS reference_category,
# MAGIC     vpst.packingslipid                                                  AS packing_slip_id,
# MAGIC     p.orderaccount                                                      AS buy_from_vend_id,
# MAGIC     inv.qty / i.item_pack                                               AS qty_in_sales_unit,
# MAGIC     inv.qty                                                             AS last_po_received_qty_in_units,
# MAGIC     CASE WHEN invt.referencecategory = 3
# MAGIC          THEN invt.referenceid
# MAGIC     END                                                                 AS trans_reference,
# MAGIC     inv.itemid                                                          AS item_id,
# MAGIC     inv.inventdimid                                                     AS invent_dim_id,
# MAGIC     inv.inventtransorigin                                               AS invent_trans_origin,
# MAGIC     inv.recid                                                           AS rec_id,
# MAGIC     invd.inventlocationid                                               AS invent_location_id,
# MAGIC     inv.pdscwqty                                                        AS pds_cw_qty,
# MAGIC     inv.voucher                                                         AS voucher,
# MAGIC     inv.qty * g.price                                                   AS inventory_value,
# MAGIC     CASE 
# MAGIC         WHEN invt.referencecategory = 3 AND inv.statusreceipt = 5 AND inv.dateexpected >= current_timestamp() 
# MAGIC         THEN inv.qty 
# MAGIC         ELSE 0
# MAGIC     END                                                                 AS next_po_order_qty_in_units,
# MAGIC     CASE 
# MAGIC         WHEN invt.referencecategory = 3 AND inv.statusreceipt = 5 AND inv.dateexpected >= current_timestamp() 
# MAGIC         THEN inv.dateexpected 
# MAGIC         ELSE NULL
# MAGIC     END                                                                 AS next_po_date,    
# MAGIC     -- Platform fields
# MAGIC     GREATEST(
# MAGIC         COALESCE(inv.sinkmodifiedon, TIMESTAMP('1900-01-01')),
# MAGIC         COALESCE(invt.sinkmodifiedon, TIMESTAMP('1900-01-01')),
# MAGIC         COALESCE(invd.sinkmodifiedon, TIMESTAMP('1900-01-01')),
# MAGIC         COALESCE(g.sinkmodifiedon, TIMESTAMP('1900-01-01')),
# MAGIC         COALESCE(vpst.sinkmodifiedon, TIMESTAMP('1900-01-01')),
# MAGIC         COALESCE(vpst.vspj_sinkmodifiedon, TIMESTAMP('1900-01-01')),
# MAGIC         COALESCE(p.sinkmodifiedon, TIMESTAMP('1900-01-01'))
# MAGIC     )                                                                   AS sink_modified_on,
# MAGIC     CURRENT_TIMESTAMP()                                                 AS created_dt,
# MAGIC     CURRENT_TIMESTAMP()                                                 AS updated_dt,
# MAGIC     'MANUAL'                            AS created_by,
# MAGIC     'MANUAL'                            AS updated_by,
# MAGIC     20                                  AS source_system_cd,
# MAGIC     (COALESCE(inv.isdelete, false) OR COALESCE(invt.isdelete, false))   AS is_deleted
# MAGIC FROM inventtrans_cte inv
# MAGIC LEFT JOIN inventtransorigin_cte invt
# MAGIC        ON invt.recid       = inv.inventtransorigin
# MAGIC       AND invt.dataareaid  = inv.dataareaid
# MAGIC LEFT JOIN inventdim_cte invd
# MAGIC        ON invd.inventdimid = inv.inventdimid
# MAGIC       AND invd.dataareaid  = inv.dataareaid
# MAGIC LEFT JOIN dim_item_cte i
# MAGIC        ON i.brch_num   = invd.inventlocationid
# MAGIC       AND i.product_cd = inv.itemid
# MAGIC       AND i.dataareaid = invd.dataareaid
# MAGIC       AND i.dataareaid = inv.dataareaid
# MAGIC LEFT JOIN gupitembaseprice_cte g
# MAGIC        ON g.itemid           = inv.itemid
# MAGIC       AND g.accountrelation  = i.buyfrom_vendor
# MAGIC       AND g.dataareaid       = inv.dataareaid
# MAGIC       AND g.dataareaid       = i.dataareaid
# MAGIC       AND RankWithinItem =1 -- Multiple records found with same createddate timestamp or same price with different createddate timestamps
# MAGIC      JOIN inventdim_cte AS GUPBasePriceInventDim 
# MAGIC        ON g.InventDimId = GUPBasePriceInventDim.InventDimId
# MAGIC       AND GUPBasePriceInventDim.InventSiteId = invd.InventSiteId  
# MAGIC       AND GUPBasePriceInventDim.dataareaid = invd.dataareaid
# MAGIC LEFT JOIN vendpackingsliptrans_cte vpst
# MAGIC        ON vpst.inventtransid = invt.inventtransid
# MAGIC       AND vpst.dataareaid    = invt.dataareaid
# MAGIC       AND RankPackingSlipJour =1  -- Multiple packingslipid found with different created date time
# MAGIC LEFT JOIN purchtable_cte p
# MAGIC        ON p.purchid              = invt.referenceid
# MAGIC       AND p.dataareaid           = invt.dataareaid
# MAGIC       AND invt.referencecategory = 3
# MAGIC LEFT JOIN dim_location_cte l
# MAGIC        ON l.branch_num = invd.inventlocationid
# MAGIC      JOIN dim_vendor_cte v
# MAGIC        ON i.buyfrom_vendor        = v.supplier_cd
# MAGIC       AND invd.inventlocationid   = v.assigned_wh
# MAGIC       AND i.dataareaid            = v.dataarea_id
# MAGIC )
# MAGIC SELECT *
# MAGIC FROM final
# MAGIC WHERE sink_modified_on >= COALESCE((SELECT DATE_SUB(MAX(sink_modified_on), 1) FROM lh_cdm_invtry.fct_inventory_trans), '1900-01-01')

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC   merge into lh_cdm_invtry.fct_inventory_trans as DBT_INTERNAL_DEST
# MAGIC       using fct_inventory_trans__dbt_tmp as DBT_INTERNAL_SOURCE
# MAGIC       on 
# MAGIC                   DBT_INTERNAL_SOURCE.pk_hash_sk = DBT_INTERNAL_DEST.pk_hash_sk
# MAGIC       when matched then update set
# MAGIC             pk_hash_sk = DBT_INTERNAL_SOURCE.pk_hash_sk,
# MAGIC             date_sk = DBT_INTERNAL_SOURCE.date_sk,
# MAGIC             location_sk = DBT_INTERNAL_SOURCE.location_sk,
# MAGIC             item_sk = DBT_INTERNAL_SOURCE.item_sk,
# MAGIC             vendor_sk = DBT_INTERNAL_SOURCE.vendor_sk,
# MAGIC             datearea_id = DBT_INTERNAL_SOURCE.datearea_id,
# MAGIC             item_id = DBT_INTERNAL_SOURCE.item_id,
# MAGIC             invent_dim_id = DBT_INTERNAL_SOURCE.invent_dim_id,
# MAGIC             invent_trans_origin = DBT_INTERNAL_SOURCE.invent_trans_origin,
# MAGIC             rec_id = DBT_INTERNAL_SOURCE.rec_id,
# MAGIC             invent_location_id = DBT_INTERNAL_SOURCE.invent_location_id,
# MAGIC             inventory_value = DBT_INTERNAL_SOURCE.inventory_value,
# MAGIC             invoice_id = DBT_INTERNAL_SOURCE.invoice_id,
# MAGIC             user_id = DBT_INTERNAL_SOURCE.user_id,
# MAGIC             transaction_date = DBT_INTERNAL_SOURCE.transaction_date,
# MAGIC             physical_date = DBT_INTERNAL_SOURCE.physical_date,
# MAGIC             reference_category = DBT_INTERNAL_SOURCE.reference_category,
# MAGIC             packing_slip_id = DBT_INTERNAL_SOURCE.packing_slip_id,
# MAGIC             buy_from_vend_id = DBT_INTERNAL_SOURCE.buy_from_vend_id,
# MAGIC             qty_in_sales_unit = DBT_INTERNAL_SOURCE.qty_in_sales_unit,
# MAGIC             trans_reference = DBT_INTERNAL_SOURCE.trans_reference,
# MAGIC             pds_cw_qty = DBT_INTERNAL_SOURCE.pds_cw_qty,
# MAGIC             voucher = DBT_INTERNAL_SOURCE.voucher,
# MAGIC             last_po_received_qty_in_units = DBT_INTERNAL_SOURCE.last_po_received_qty_in_units,
# MAGIC             next_po_order_qty_in_units = DBT_INTERNAL_SOURCE.next_po_order_qty_in_units,
# MAGIC             next_po_date = DBT_INTERNAL_SOURCE.next_po_date,
# MAGIC             sink_modified_on = DBT_INTERNAL_SOURCE.sink_modified_on,
# MAGIC             updated_dt = DBT_INTERNAL_SOURCE.updated_dt,
# MAGIC             updated_by = DBT_INTERNAL_SOURCE.updated_by,
# MAGIC             source_system_cd = DBT_INTERNAL_SOURCE.source_system_cd,
# MAGIC             is_deleted = DBT_INTERNAL_SOURCE.is_deleted
# MAGIC       when not matched then insert (pk_hash_sk, date_sk, location_sk, item_sk, vendor_sk, datearea_id, item_id, invent_dim_id, invent_trans_origin, rec_id, invent_location_id, inventory_value, invoice_id, user_id, transaction_date, physical_date, reference_category, packing_slip_id, buy_from_vend_id, qty_in_sales_unit, trans_reference, pds_cw_qty, voucher, last_po_received_qty_in_units, next_po_order_qty_in_units, next_po_date, sink_modified_on, created_dt, updated_dt, created_by, updated_by, source_system_cd, is_deleted)
# MAGIC       values (DBT_INTERNAL_SOURCE.pk_hash_sk, DBT_INTERNAL_SOURCE.date_sk, DBT_INTERNAL_SOURCE.location_sk, DBT_INTERNAL_SOURCE.item_sk, DBT_INTERNAL_SOURCE.vendor_sk, DBT_INTERNAL_SOURCE.datearea_id, DBT_INTERNAL_SOURCE.item_id, DBT_INTERNAL_SOURCE.invent_dim_id, DBT_INTERNAL_SOURCE.invent_trans_origin, DBT_INTERNAL_SOURCE.rec_id, DBT_INTERNAL_SOURCE.invent_location_id, DBT_INTERNAL_SOURCE.inventory_value, DBT_INTERNAL_SOURCE.invoice_id, DBT_INTERNAL_SOURCE.user_id, DBT_INTERNAL_SOURCE.transaction_date, DBT_INTERNAL_SOURCE.physical_date, DBT_INTERNAL_SOURCE.reference_category, DBT_INTERNAL_SOURCE.packing_slip_id, DBT_INTERNAL_SOURCE.buy_from_vend_id, DBT_INTERNAL_SOURCE.qty_in_sales_unit, DBT_INTERNAL_SOURCE.trans_reference, DBT_INTERNAL_SOURCE.pds_cw_qty, DBT_INTERNAL_SOURCE.voucher, DBT_INTERNAL_SOURCE.last_po_received_qty_in_units, DBT_INTERNAL_SOURCE.next_po_order_qty_in_units, DBT_INTERNAL_SOURCE.next_po_date, DBT_INTERNAL_SOURCE.sink_modified_on, DBT_INTERNAL_SOURCE.created_dt, DBT_INTERNAL_SOURCE.updated_dt, DBT_INTERNAL_SOURCE.created_by, DBT_INTERNAL_SOURCE.updated_by, DBT_INTERNAL_SOURCE.source_system_cd, DBT_INTERNAL_SOURCE.is_deleted)

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }
