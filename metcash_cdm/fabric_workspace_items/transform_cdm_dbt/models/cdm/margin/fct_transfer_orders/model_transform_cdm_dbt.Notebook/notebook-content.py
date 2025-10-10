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
CREATE TABLE IF NOT EXISTS lh_cdm_margin.fct_transfer_orders (
          pk_hash_sk STRING,
          location_from_sk BIGINT,
          location_to_sk BIGINT,
          item_sk BIGINT,
          receipt_date_sk BIGINT,
          ship_date_sk BIGINT,
          customer_sk BIGINT,
          record_id BIGINT,
          ship_date TIMESTAMP,
          receive_date TIMESTAMP,
          invent_location_id_from VARCHAR(8000),
          invent_location_id_to VARCHAR(8000),
          item_id VARCHAR(8000),
          transfer_number VARCHAR(8000),
          transfer_status BIGINT,
          transit_warehouse VARCHAR(8000),
          transfer_type BIGINT,
          appointment_id VARCHAR(8000),
          appointment_start_date_time TIMESTAMP,
          appointment_end_date_time TIMESTAMP,
          transfer_qty DECIMAL(38,6),
          packing_qty DECIMAL(38,6),
          item_type VARCHAR(8000),
          warehouse_category VARCHAR(8000),
          case_qty BIGINT,
          broken_case BIGINT,
          line_number DECIMAL(38,16),
          sales_order_number VARCHAR(8000),
          cw_transfer_qty DECIMAL(38,6),
          cw_unit VARCHAR(8000),
          inventory_unit VARCHAR(8000),
          shipped_qty DECIMAL(38,6),
          remaining_qty DECIMAL(38,6),
          received_qty DECIMAL(38,6),
          cost_amount DECIMAL(38,6),
          upsert_flag DECIMAL(10,0),
          sink_modified_on TIMESTAMP,
          created_dt TIMESTAMP,
          updated_dt TIMESTAMP,
          created_by VARCHAR(40),
          updated_by VARCHAR(40),
          source_system_cd INT,
          is_delete BOOLEAN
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
    create or replace temporary view fct_transfer_orders__dbt_tmp as
WITH inventtransfertable AS (
    SELECT *
    FROM lh_sc_d365.inventtransfertable
),
met_inventtransfertableext AS (
    SELECT *
    FROM lh_sc_d365.metinventtransfertableext
),
inventtransferline AS (
    SELECT *
    FROM lh_sc_d365.inventtransferline
),
whs_inventtransferline AS (
    SELECT *
    FROM lh_sc_d365.whsinventtransferline
),
met_inventtransferline AS (
    SELECT *
    FROM lh_sc_d365.metinventtransferline
),
pds_catchweightitem AS (
    SELECT *
    FROM lh_sc_d365.pdscatchweightitem
),
inventtransorigin AS (
    SELECT *
    FROM lh_sc_d365.inventtransorigin
),
inventtrans AS (
    SELECT *
    FROM lh_sc_d365.inventtrans
),
dim_location AS (
    SELECT *
    FROM lh_cdm_cmn.dim_location
    WHERE active_flag = 'Y'
),
dim_item AS (
    SELECT *
    FROM lh_cdm_cmn.dim_item
    WHERE active_flag = 'Y'
),
dim_date AS (
    SELECT *
    FROM lh_cdm_cmn.dim_date
),
dim_customer AS (
    SELECT *
    FROM lh_cdm_cmn.dim_customer
    WHERE active_flag = 'Y'
),
final AS (
    SELECT 
        SHA2(CONCAT(COALESCE(CAST(itt.TransferId AS STRING), '_null'), '||', COALESCE(CAST(itt.dataareaid AS STRING), '_null')), 256) AS pk_hash_sk,
        COALESCE(dl_frm.location_sk, -1) AS location_from_sk,
        COALESCE(dl_to.location_sk, -1) AS location_to_sk,
        COALESCE(di.item_sk, -1) AS item_sk,
        COALESCE(dd_rec.date_sk, -1) AS receipt_date_sk,
        COALESCE(dd_shp.date_sk, -1) AS ship_date_sk,
        -- TODO: Uncomment when dim_customer duplicate issue is resolved
        --COALESCE(dc.customer_sk, -1) AS customer_sk,
        NULL as customer_sk,
        itt.recid AS record_id,
        itt.ShipDate AS ship_date,
        itt.ReceiveDate AS receive_date,
        itt.InventLocationIdFrom AS invent_location_id_from,
        itt.InventLocationIdTo AS invent_location_id_to,
        itl.ItemId AS item_id,
        itt.TransferId AS transfer_number,
        itt.TransferStatus AS transfer_status,
        itt.InventLocationIdTransit AS transit_warehouse,
        mitte.TransferType AS transfer_type,
        mitte.AppointmentId AS appointment_id,
        mitte.AppointmentStartDateTime AS appointment_start_date_time,
        mitte.AppointmentEndDateTime AS appointment_end_date_time,
        itl.QtyTransfer AS transfer_qty,
        witl.PackingQty AS packing_qty,
        mitl.ItemType AS item_type,
        mitl.WarehouseCategory AS warehouse_category,
        mitl.Cases AS case_qty,
        mitl.BrokenCase AS broken_case,
        itl.LineNum AS line_number,
        mitl.SalesId AS sales_order_number,
        itl.PdsCWQtyTransfer AS cw_transfer_qty,
        pcwi.PdsCWUnitId AS cw_unit,
        itl.UnitId AS inventory_unit,
        itl.QtyShipped AS shipped_qty,
        itl.QtyRemainShip AS remaining_qty,
        itl.QtyReceived AS received_qty,
        it.CostAmountPosted AS cost_amount,
        NULL AS upsert_flag,
        LEAST(
            COALESCE(itt.sinkmodifiedon, TIMESTAMP('1900-01-01')),
            COALESCE(mitl.sinkmodifiedon, TIMESTAMP('1900-01-01'))
        ) AS sink_modified_on,
        CURRENT_TIMESTAMP() AS created_dt,
        CURRENT_TIMESTAMP() AS updated_dt,
        'MANUAL' AS created_by,
        'MANUAL' AS updated_by,
        20 AS source_system_cd,
        itt.IsDelete as is_delete
    FROM inventtransfertable AS itt
    LEFT JOIN inventtransferline as itl ON itl.TransferId = itt.TransferId
        AND itl.dataareaid = itt.dataareaid
        AND itt.recid = itl.recid 
    -- lookup tables
    LEFT JOIN inventtransorigin as ito
        ON ito.InventTransId = itl.InventTransId
        AND ito.dataareaid = itl.dataareaid
    LEFT JOIN met_inventtransferline as mitl
        ON mitl.InventTransferLine = itl.RecId
        AND mitl.dataareaid = itl.dataareaid
    LEFT JOIN met_inventtransfertableext as mitte
        ON mitte.InventTransferTable = itt.RecId
        AND mitte.dataareaid = itt.dataareaid
    LEFT JOIN inventtrans as it
        ON it.InventTransOrigin = ito.RecId
        AND it.dataareaid = ito.dataareaid
    LEFT JOIN pds_catchweightitem as pcwi
        ON pcwi.ItemId = itl.ItemID
        AND pcwi.dataareaid = itl.dataareaid
    LEFT JOIN whs_inventtransferline as witl
        ON witl.InventTransferLine = itl.RecId
        AND witl.dataareaid = itl.dataareaid 
    -- dim tables
    LEFT JOIN dim_location AS dl_frm
        ON dl_frm.branch_num = itt.InventLocationIdFrom
        AND dl_frm.dataarea_id = itt.dataareaid
    LEFT JOIN dim_location AS dl_to
        ON dl_to.branch_num = itt.InventLocationIdTo
        AND dl_to.dataarea_id = itt.dataareaid
    LEFT JOIN dim_item AS di
        ON di.product_cd = itl.ItemId
        AND di.dataareaid = itt.dataareaid
        AND di.brch_num = itt.InventLocationIdTo
    LEFT JOIN dim_date AS dd_rec
        ON dd_rec.GREG_DATE = itl.receivedate
    LEFT JOIN dim_date AS dd_shp
        ON dd_shp.GREG_DATE = itl.shipdate
--    TODO: Uncomment when dim_customer duplicate issue is resolved
--    LEFT JOIN dim_customer AS dc
--        ON dc.customer_cd = mitte.InternalCustomer
--        AND dc.dataareaid = itt.dataareaid
--        AND dc.brch_num = itt.InventLocationIdTo
    WHERE itt.TransferStatus = 2 -- created = 0, shipped = 1, received = 2
)
SELECT *
FROM final
WHERE sink_modified_on >= COALESCE((SELECT DATE_SUB(MAX(sink_modified_on), 1) FROM lh_cdm_margin.fct_transfer_orders), '1900-01-01')'''

for s in sql.split(';\n'):
    spark.sql(s)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


sql = '''
  merge into lh_cdm_margin.fct_transfer_orders as DBT_INTERNAL_DEST
      using fct_transfer_orders__dbt_tmp as DBT_INTERNAL_SOURCE
      on 
                  DBT_INTERNAL_SOURCE.pk_hash_sk = DBT_INTERNAL_DEST.pk_hash_sk
      when matched then update set
            pk_hash_sk = DBT_INTERNAL_SOURCE.pk_hash_sk,
            location_from_sk = DBT_INTERNAL_SOURCE.location_from_sk,
            location_to_sk = DBT_INTERNAL_SOURCE.location_to_sk,
            item_sk = DBT_INTERNAL_SOURCE.item_sk,
            receipt_date_sk = DBT_INTERNAL_SOURCE.receipt_date_sk,
            ship_date_sk = DBT_INTERNAL_SOURCE.ship_date_sk,
            customer_sk = DBT_INTERNAL_SOURCE.customer_sk,
            record_id = DBT_INTERNAL_SOURCE.record_id,
            ship_date = DBT_INTERNAL_SOURCE.ship_date,
            receive_date = DBT_INTERNAL_SOURCE.receive_date,
            invent_location_id_from = DBT_INTERNAL_SOURCE.invent_location_id_from,
            invent_location_id_to = DBT_INTERNAL_SOURCE.invent_location_id_to,
            item_id = DBT_INTERNAL_SOURCE.item_id,
            transfer_number = DBT_INTERNAL_SOURCE.transfer_number,
            transfer_status = DBT_INTERNAL_SOURCE.transfer_status,
            transit_warehouse = DBT_INTERNAL_SOURCE.transit_warehouse,
            transfer_type = DBT_INTERNAL_SOURCE.transfer_type,
            appointment_id = DBT_INTERNAL_SOURCE.appointment_id,
            appointment_start_date_time = DBT_INTERNAL_SOURCE.appointment_start_date_time,
            appointment_end_date_time = DBT_INTERNAL_SOURCE.appointment_end_date_time,
            transfer_qty = DBT_INTERNAL_SOURCE.transfer_qty,
            packing_qty = DBT_INTERNAL_SOURCE.packing_qty,
            item_type = DBT_INTERNAL_SOURCE.item_type,
            warehouse_category = DBT_INTERNAL_SOURCE.warehouse_category,
            case_qty = DBT_INTERNAL_SOURCE.case_qty,
            broken_case = DBT_INTERNAL_SOURCE.broken_case,
            line_number = DBT_INTERNAL_SOURCE.line_number,
            sales_order_number = DBT_INTERNAL_SOURCE.sales_order_number,
            cw_transfer_qty = DBT_INTERNAL_SOURCE.cw_transfer_qty,
            cw_unit = DBT_INTERNAL_SOURCE.cw_unit,
            inventory_unit = DBT_INTERNAL_SOURCE.inventory_unit,
            shipped_qty = DBT_INTERNAL_SOURCE.shipped_qty,
            remaining_qty = DBT_INTERNAL_SOURCE.remaining_qty,
            received_qty = DBT_INTERNAL_SOURCE.received_qty,
            cost_amount = DBT_INTERNAL_SOURCE.cost_amount,
            upsert_flag = DBT_INTERNAL_SOURCE.upsert_flag,
            sink_modified_on = DBT_INTERNAL_SOURCE.sink_modified_on,
            updated_dt = DBT_INTERNAL_SOURCE.updated_dt,
            updated_by = DBT_INTERNAL_SOURCE.updated_by,
            source_system_cd = DBT_INTERNAL_SOURCE.source_system_cd,
            is_delete = DBT_INTERNAL_SOURCE.is_delete
      when not matched then insert (pk_hash_sk, location_from_sk, location_to_sk, item_sk, receipt_date_sk, ship_date_sk, customer_sk, record_id, ship_date, receive_date, invent_location_id_from, invent_location_id_to, item_id, transfer_number, transfer_status, transit_warehouse, transfer_type, appointment_id, appointment_start_date_time, appointment_end_date_time, transfer_qty, packing_qty, item_type, warehouse_category, case_qty, broken_case, line_number, sales_order_number, cw_transfer_qty, cw_unit, inventory_unit, shipped_qty, remaining_qty, received_qty, cost_amount, upsert_flag, sink_modified_on, created_dt, updated_dt, created_by, updated_by, source_system_cd, is_delete)
      values (DBT_INTERNAL_SOURCE.pk_hash_sk, DBT_INTERNAL_SOURCE.location_from_sk, DBT_INTERNAL_SOURCE.location_to_sk, DBT_INTERNAL_SOURCE.item_sk, DBT_INTERNAL_SOURCE.receipt_date_sk, DBT_INTERNAL_SOURCE.ship_date_sk, DBT_INTERNAL_SOURCE.customer_sk, DBT_INTERNAL_SOURCE.record_id, DBT_INTERNAL_SOURCE.ship_date, DBT_INTERNAL_SOURCE.receive_date, DBT_INTERNAL_SOURCE.invent_location_id_from, DBT_INTERNAL_SOURCE.invent_location_id_to, DBT_INTERNAL_SOURCE.item_id, DBT_INTERNAL_SOURCE.transfer_number, DBT_INTERNAL_SOURCE.transfer_status, DBT_INTERNAL_SOURCE.transit_warehouse, DBT_INTERNAL_SOURCE.transfer_type, DBT_INTERNAL_SOURCE.appointment_id, DBT_INTERNAL_SOURCE.appointment_start_date_time, DBT_INTERNAL_SOURCE.appointment_end_date_time, DBT_INTERNAL_SOURCE.transfer_qty, DBT_INTERNAL_SOURCE.packing_qty, DBT_INTERNAL_SOURCE.item_type, DBT_INTERNAL_SOURCE.warehouse_category, DBT_INTERNAL_SOURCE.case_qty, DBT_INTERNAL_SOURCE.broken_case, DBT_INTERNAL_SOURCE.line_number, DBT_INTERNAL_SOURCE.sales_order_number, DBT_INTERNAL_SOURCE.cw_transfer_qty, DBT_INTERNAL_SOURCE.cw_unit, DBT_INTERNAL_SOURCE.inventory_unit, DBT_INTERNAL_SOURCE.shipped_qty, DBT_INTERNAL_SOURCE.remaining_qty, DBT_INTERNAL_SOURCE.received_qty, DBT_INTERNAL_SOURCE.cost_amount, DBT_INTERNAL_SOURCE.upsert_flag, DBT_INTERNAL_SOURCE.sink_modified_on, DBT_INTERNAL_SOURCE.created_dt, DBT_INTERNAL_SOURCE.updated_dt, DBT_INTERNAL_SOURCE.created_by, DBT_INTERNAL_SOURCE.updated_by, DBT_INTERNAL_SOURCE.source_system_cd, DBT_INTERNAL_SOURCE.is_delete)'''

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
# MAGIC CREATE TABLE IF NOT EXISTS lh_cdm_margin.fct_transfer_orders (
# MAGIC           pk_hash_sk STRING,
# MAGIC           location_from_sk BIGINT,
# MAGIC           location_to_sk BIGINT,
# MAGIC           item_sk BIGINT,
# MAGIC           receipt_date_sk BIGINT,
# MAGIC           ship_date_sk BIGINT,
# MAGIC           customer_sk BIGINT,
# MAGIC           record_id BIGINT,
# MAGIC           ship_date TIMESTAMP,
# MAGIC           receive_date TIMESTAMP,
# MAGIC           invent_location_id_from VARCHAR(8000),
# MAGIC           invent_location_id_to VARCHAR(8000),
# MAGIC           item_id VARCHAR(8000),
# MAGIC           transfer_number VARCHAR(8000),
# MAGIC           transfer_status BIGINT,
# MAGIC           transit_warehouse VARCHAR(8000),
# MAGIC           transfer_type BIGINT,
# MAGIC           appointment_id VARCHAR(8000),
# MAGIC           appointment_start_date_time TIMESTAMP,
# MAGIC           appointment_end_date_time TIMESTAMP,
# MAGIC           transfer_qty DECIMAL(38,6),
# MAGIC           packing_qty DECIMAL(38,6),
# MAGIC           item_type VARCHAR(8000),
# MAGIC           warehouse_category VARCHAR(8000),
# MAGIC           case_qty BIGINT,
# MAGIC           broken_case BIGINT,
# MAGIC           line_number DECIMAL(38,16),
# MAGIC           sales_order_number VARCHAR(8000),
# MAGIC           cw_transfer_qty DECIMAL(38,6),
# MAGIC           cw_unit VARCHAR(8000),
# MAGIC           inventory_unit VARCHAR(8000),
# MAGIC           shipped_qty DECIMAL(38,6),
# MAGIC           remaining_qty DECIMAL(38,6),
# MAGIC           received_qty DECIMAL(38,6),
# MAGIC           cost_amount DECIMAL(38,6),
# MAGIC           upsert_flag DECIMAL(10,0),
# MAGIC           sink_modified_on TIMESTAMP,
# MAGIC           created_dt TIMESTAMP,
# MAGIC           updated_dt TIMESTAMP,
# MAGIC           created_by VARCHAR(40),
# MAGIC           updated_by VARCHAR(40),
# MAGIC           source_system_cd INT,
# MAGIC           is_delete BOOLEAN
# MAGIC       )

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC     create or replace temporary view fct_transfer_orders__dbt_tmp as
# MAGIC WITH inventtransfertable AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_d365.inventtransfertable
# MAGIC ),
# MAGIC met_inventtransfertableext AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_d365.metinventtransfertableext
# MAGIC ),
# MAGIC inventtransferline AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_d365.inventtransferline
# MAGIC ),
# MAGIC whs_inventtransferline AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_d365.whsinventtransferline
# MAGIC ),
# MAGIC met_inventtransferline AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_d365.metinventtransferline
# MAGIC ),
# MAGIC pds_catchweightitem AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_d365.pdscatchweightitem
# MAGIC ),
# MAGIC inventtransorigin AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_d365.inventtransorigin
# MAGIC ),
# MAGIC inventtrans AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_d365.inventtrans
# MAGIC ),
# MAGIC dim_location AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_cdm_cmn.dim_location
# MAGIC     WHERE active_flag = 'Y'
# MAGIC ),
# MAGIC dim_item AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_cdm_cmn.dim_item
# MAGIC     WHERE active_flag = 'Y'
# MAGIC ),
# MAGIC dim_date AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_cdm_cmn.dim_date
# MAGIC ),
# MAGIC dim_customer AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_cdm_cmn.dim_customer
# MAGIC     WHERE active_flag = 'Y'
# MAGIC ),
# MAGIC final AS (
# MAGIC     SELECT 
# MAGIC         SHA2(CONCAT(COALESCE(CAST(itt.TransferId AS STRING), '_null'), '||', COALESCE(CAST(itt.dataareaid AS STRING), '_null')), 256) AS pk_hash_sk,
# MAGIC         COALESCE(dl_frm.location_sk, -1) AS location_from_sk,
# MAGIC         COALESCE(dl_to.location_sk, -1) AS location_to_sk,
# MAGIC         COALESCE(di.item_sk, -1) AS item_sk,
# MAGIC         COALESCE(dd_rec.date_sk, -1) AS receipt_date_sk,
# MAGIC         COALESCE(dd_shp.date_sk, -1) AS ship_date_sk,
# MAGIC         -- TODO: Uncomment when dim_customer duplicate issue is resolved
# MAGIC         --COALESCE(dc.customer_sk, -1) AS customer_sk,
# MAGIC         NULL as customer_sk,
# MAGIC         itt.recid AS record_id,
# MAGIC         itt.ShipDate AS ship_date,
# MAGIC         itt.ReceiveDate AS receive_date,
# MAGIC         itt.InventLocationIdFrom AS invent_location_id_from,
# MAGIC         itt.InventLocationIdTo AS invent_location_id_to,
# MAGIC         itl.ItemId AS item_id,
# MAGIC         itt.TransferId AS transfer_number,
# MAGIC         itt.TransferStatus AS transfer_status,
# MAGIC         itt.InventLocationIdTransit AS transit_warehouse,
# MAGIC         mitte.TransferType AS transfer_type,
# MAGIC         mitte.AppointmentId AS appointment_id,
# MAGIC         mitte.AppointmentStartDateTime AS appointment_start_date_time,
# MAGIC         mitte.AppointmentEndDateTime AS appointment_end_date_time,
# MAGIC         itl.QtyTransfer AS transfer_qty,
# MAGIC         witl.PackingQty AS packing_qty,
# MAGIC         mitl.ItemType AS item_type,
# MAGIC         mitl.WarehouseCategory AS warehouse_category,
# MAGIC         mitl.Cases AS case_qty,
# MAGIC         mitl.BrokenCase AS broken_case,
# MAGIC         itl.LineNum AS line_number,
# MAGIC         mitl.SalesId AS sales_order_number,
# MAGIC         itl.PdsCWQtyTransfer AS cw_transfer_qty,
# MAGIC         pcwi.PdsCWUnitId AS cw_unit,
# MAGIC         itl.UnitId AS inventory_unit,
# MAGIC         itl.QtyShipped AS shipped_qty,
# MAGIC         itl.QtyRemainShip AS remaining_qty,
# MAGIC         itl.QtyReceived AS received_qty,
# MAGIC         it.CostAmountPosted AS cost_amount,
# MAGIC         NULL AS upsert_flag,
# MAGIC         LEAST(
# MAGIC             COALESCE(itt.sinkmodifiedon, TIMESTAMP('1900-01-01')),
# MAGIC             COALESCE(mitl.sinkmodifiedon, TIMESTAMP('1900-01-01'))
# MAGIC         ) AS sink_modified_on,
# MAGIC         CURRENT_TIMESTAMP() AS created_dt,
# MAGIC         CURRENT_TIMESTAMP() AS updated_dt,
# MAGIC         'MANUAL' AS created_by,
# MAGIC         'MANUAL' AS updated_by,
# MAGIC         20 AS source_system_cd,
# MAGIC         itt.IsDelete as is_delete
# MAGIC     FROM inventtransfertable AS itt
# MAGIC     LEFT JOIN inventtransferline as itl ON itl.TransferId = itt.TransferId
# MAGIC         AND itl.dataareaid = itt.dataareaid
# MAGIC         AND itt.recid = itl.recid 
# MAGIC     -- lookup tables
# MAGIC     LEFT JOIN inventtransorigin as ito
# MAGIC         ON ito.InventTransId = itl.InventTransId
# MAGIC         AND ito.dataareaid = itl.dataareaid
# MAGIC     LEFT JOIN met_inventtransferline as mitl
# MAGIC         ON mitl.InventTransferLine = itl.RecId
# MAGIC         AND mitl.dataareaid = itl.dataareaid
# MAGIC     LEFT JOIN met_inventtransfertableext as mitte
# MAGIC         ON mitte.InventTransferTable = itt.RecId
# MAGIC         AND mitte.dataareaid = itt.dataareaid
# MAGIC     LEFT JOIN inventtrans as it
# MAGIC         ON it.InventTransOrigin = ito.RecId
# MAGIC         AND it.dataareaid = ito.dataareaid
# MAGIC     LEFT JOIN pds_catchweightitem as pcwi
# MAGIC         ON pcwi.ItemId = itl.ItemID
# MAGIC         AND pcwi.dataareaid = itl.dataareaid
# MAGIC     LEFT JOIN whs_inventtransferline as witl
# MAGIC         ON witl.InventTransferLine = itl.RecId
# MAGIC         AND witl.dataareaid = itl.dataareaid 
# MAGIC     -- dim tables
# MAGIC     LEFT JOIN dim_location AS dl_frm
# MAGIC         ON dl_frm.branch_num = itt.InventLocationIdFrom
# MAGIC         AND dl_frm.dataarea_id = itt.dataareaid
# MAGIC     LEFT JOIN dim_location AS dl_to
# MAGIC         ON dl_to.branch_num = itt.InventLocationIdTo
# MAGIC         AND dl_to.dataarea_id = itt.dataareaid
# MAGIC     LEFT JOIN dim_item AS di
# MAGIC         ON di.product_cd = itl.ItemId
# MAGIC         AND di.dataareaid = itt.dataareaid
# MAGIC         AND di.brch_num = itt.InventLocationIdTo
# MAGIC     LEFT JOIN dim_date AS dd_rec
# MAGIC         ON dd_rec.GREG_DATE = itl.receivedate
# MAGIC     LEFT JOIN dim_date AS dd_shp
# MAGIC         ON dd_shp.GREG_DATE = itl.shipdate
# MAGIC --    TODO: Uncomment when dim_customer duplicate issue is resolved
# MAGIC --    LEFT JOIN dim_customer AS dc
# MAGIC --        ON dc.customer_cd = mitte.InternalCustomer
# MAGIC --        AND dc.dataareaid = itt.dataareaid
# MAGIC --        AND dc.brch_num = itt.InventLocationIdTo
# MAGIC     WHERE itt.TransferStatus = 2 -- created = 0, shipped = 1, received = 2
# MAGIC )
# MAGIC SELECT *
# MAGIC FROM final
# MAGIC WHERE sink_modified_on >= COALESCE((SELECT DATE_SUB(MAX(sink_modified_on), 1) FROM lh_cdm_margin.fct_transfer_orders), '1900-01-01')

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC   merge into lh_cdm_margin.fct_transfer_orders as DBT_INTERNAL_DEST
# MAGIC       using fct_transfer_orders__dbt_tmp as DBT_INTERNAL_SOURCE
# MAGIC       on 
# MAGIC                   DBT_INTERNAL_SOURCE.pk_hash_sk = DBT_INTERNAL_DEST.pk_hash_sk
# MAGIC       when matched then update set
# MAGIC             pk_hash_sk = DBT_INTERNAL_SOURCE.pk_hash_sk,
# MAGIC             location_from_sk = DBT_INTERNAL_SOURCE.location_from_sk,
# MAGIC             location_to_sk = DBT_INTERNAL_SOURCE.location_to_sk,
# MAGIC             item_sk = DBT_INTERNAL_SOURCE.item_sk,
# MAGIC             receipt_date_sk = DBT_INTERNAL_SOURCE.receipt_date_sk,
# MAGIC             ship_date_sk = DBT_INTERNAL_SOURCE.ship_date_sk,
# MAGIC             customer_sk = DBT_INTERNAL_SOURCE.customer_sk,
# MAGIC             record_id = DBT_INTERNAL_SOURCE.record_id,
# MAGIC             ship_date = DBT_INTERNAL_SOURCE.ship_date,
# MAGIC             receive_date = DBT_INTERNAL_SOURCE.receive_date,
# MAGIC             invent_location_id_from = DBT_INTERNAL_SOURCE.invent_location_id_from,
# MAGIC             invent_location_id_to = DBT_INTERNAL_SOURCE.invent_location_id_to,
# MAGIC             item_id = DBT_INTERNAL_SOURCE.item_id,
# MAGIC             transfer_number = DBT_INTERNAL_SOURCE.transfer_number,
# MAGIC             transfer_status = DBT_INTERNAL_SOURCE.transfer_status,
# MAGIC             transit_warehouse = DBT_INTERNAL_SOURCE.transit_warehouse,
# MAGIC             transfer_type = DBT_INTERNAL_SOURCE.transfer_type,
# MAGIC             appointment_id = DBT_INTERNAL_SOURCE.appointment_id,
# MAGIC             appointment_start_date_time = DBT_INTERNAL_SOURCE.appointment_start_date_time,
# MAGIC             appointment_end_date_time = DBT_INTERNAL_SOURCE.appointment_end_date_time,
# MAGIC             transfer_qty = DBT_INTERNAL_SOURCE.transfer_qty,
# MAGIC             packing_qty = DBT_INTERNAL_SOURCE.packing_qty,
# MAGIC             item_type = DBT_INTERNAL_SOURCE.item_type,
# MAGIC             warehouse_category = DBT_INTERNAL_SOURCE.warehouse_category,
# MAGIC             case_qty = DBT_INTERNAL_SOURCE.case_qty,
# MAGIC             broken_case = DBT_INTERNAL_SOURCE.broken_case,
# MAGIC             line_number = DBT_INTERNAL_SOURCE.line_number,
# MAGIC             sales_order_number = DBT_INTERNAL_SOURCE.sales_order_number,
# MAGIC             cw_transfer_qty = DBT_INTERNAL_SOURCE.cw_transfer_qty,
# MAGIC             cw_unit = DBT_INTERNAL_SOURCE.cw_unit,
# MAGIC             inventory_unit = DBT_INTERNAL_SOURCE.inventory_unit,
# MAGIC             shipped_qty = DBT_INTERNAL_SOURCE.shipped_qty,
# MAGIC             remaining_qty = DBT_INTERNAL_SOURCE.remaining_qty,
# MAGIC             received_qty = DBT_INTERNAL_SOURCE.received_qty,
# MAGIC             cost_amount = DBT_INTERNAL_SOURCE.cost_amount,
# MAGIC             upsert_flag = DBT_INTERNAL_SOURCE.upsert_flag,
# MAGIC             sink_modified_on = DBT_INTERNAL_SOURCE.sink_modified_on,
# MAGIC             updated_dt = DBT_INTERNAL_SOURCE.updated_dt,
# MAGIC             updated_by = DBT_INTERNAL_SOURCE.updated_by,
# MAGIC             source_system_cd = DBT_INTERNAL_SOURCE.source_system_cd,
# MAGIC             is_delete = DBT_INTERNAL_SOURCE.is_delete
# MAGIC       when not matched then insert (pk_hash_sk, location_from_sk, location_to_sk, item_sk, receipt_date_sk, ship_date_sk, customer_sk, record_id, ship_date, receive_date, invent_location_id_from, invent_location_id_to, item_id, transfer_number, transfer_status, transit_warehouse, transfer_type, appointment_id, appointment_start_date_time, appointment_end_date_time, transfer_qty, packing_qty, item_type, warehouse_category, case_qty, broken_case, line_number, sales_order_number, cw_transfer_qty, cw_unit, inventory_unit, shipped_qty, remaining_qty, received_qty, cost_amount, upsert_flag, sink_modified_on, created_dt, updated_dt, created_by, updated_by, source_system_cd, is_delete)
# MAGIC       values (DBT_INTERNAL_SOURCE.pk_hash_sk, DBT_INTERNAL_SOURCE.location_from_sk, DBT_INTERNAL_SOURCE.location_to_sk, DBT_INTERNAL_SOURCE.item_sk, DBT_INTERNAL_SOURCE.receipt_date_sk, DBT_INTERNAL_SOURCE.ship_date_sk, DBT_INTERNAL_SOURCE.customer_sk, DBT_INTERNAL_SOURCE.record_id, DBT_INTERNAL_SOURCE.ship_date, DBT_INTERNAL_SOURCE.receive_date, DBT_INTERNAL_SOURCE.invent_location_id_from, DBT_INTERNAL_SOURCE.invent_location_id_to, DBT_INTERNAL_SOURCE.item_id, DBT_INTERNAL_SOURCE.transfer_number, DBT_INTERNAL_SOURCE.transfer_status, DBT_INTERNAL_SOURCE.transit_warehouse, DBT_INTERNAL_SOURCE.transfer_type, DBT_INTERNAL_SOURCE.appointment_id, DBT_INTERNAL_SOURCE.appointment_start_date_time, DBT_INTERNAL_SOURCE.appointment_end_date_time, DBT_INTERNAL_SOURCE.transfer_qty, DBT_INTERNAL_SOURCE.packing_qty, DBT_INTERNAL_SOURCE.item_type, DBT_INTERNAL_SOURCE.warehouse_category, DBT_INTERNAL_SOURCE.case_qty, DBT_INTERNAL_SOURCE.broken_case, DBT_INTERNAL_SOURCE.line_number, DBT_INTERNAL_SOURCE.sales_order_number, DBT_INTERNAL_SOURCE.cw_transfer_qty, DBT_INTERNAL_SOURCE.cw_unit, DBT_INTERNAL_SOURCE.inventory_unit, DBT_INTERNAL_SOURCE.shipped_qty, DBT_INTERNAL_SOURCE.remaining_qty, DBT_INTERNAL_SOURCE.received_qty, DBT_INTERNAL_SOURCE.cost_amount, DBT_INTERNAL_SOURCE.upsert_flag, DBT_INTERNAL_SOURCE.sink_modified_on, DBT_INTERNAL_SOURCE.created_dt, DBT_INTERNAL_SOURCE.updated_dt, DBT_INTERNAL_SOURCE.created_by, DBT_INTERNAL_SOURCE.updated_by, DBT_INTERNAL_SOURCE.source_system_cd, DBT_INTERNAL_SOURCE.is_delete)

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }
