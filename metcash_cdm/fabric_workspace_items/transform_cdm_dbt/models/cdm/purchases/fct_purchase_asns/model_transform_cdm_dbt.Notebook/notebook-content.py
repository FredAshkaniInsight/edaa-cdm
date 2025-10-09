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
CREATE TABLE IF NOT EXISTS lh_cdm_purch.fct_purchase_asns (
          pk_hash_sk STRING,
          location_sk BIGINT,
          vendor_sk BIGINT,
          date_asn_trans_sk BIGINT,
          date_asn_dispatch_sk BIGINT,
          date_requested_delivery_sk BIGINT,
          date_estimated_delivery_sk BIGINT,
          date_expiry_sk BIGINT,
          item_sk BIGINT,
          asn_id STRING,
          asn_line_id STRING,
          asn_validation_log_id STRING,
          asn_number STRING,
          purch_id STRING,
          asn_line BIGINT,
          line_number BIGINT,
          item_id STRING,
          order_account STRING,
          invent_location_id STRING,
          purch_gtin STRING,
          sscc STRING,
          asn_qty DECIMAL(38,2),
          weight_asnl DECIMAL(38,2),
          asn_status BIGINT,
          asn_confirmed BOOLEAN,
          mixed_item_pallets BOOLEAN,
          shipment_cmplts_order BOOLEAN,
          split_shipment BOOLEAN,
          std_pack_shipment BOOLEAN,
          error STRING,
          reused STRING,
          failure_code STRING,
          error_description STRING,
          reason_auto_send_failed STRING,
          asn_trans_date TIMESTAMP,
          asn_dispatch_date TIMESTAMP,
          requested_delivery_date TIMESTAMP,
          estimated_delivery_date TIMESTAMP,
          expiry_date TIMESTAMP,
          invalid_po STRING,
          dif_shp STRING,
          dlv_dt_ex STRING,
          lin_rej STRING,
          duplicate_flag STRING,
          error_count BIGINT,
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
    create or replace temporary view fct_purchase_asns__dbt_tmp as
WITH met_advancedshippingnotification AS (
    SELECT *
    FROM lh_sc_d365.met_advancedshippingnotification
),
met_advancedshippingnotificationline AS (
    SELECT *
    FROM lh_sc_d365.met_advancedshippingnotificationline
),
met_asnvalidationlog AS (
    SELECT *
    FROM lh_sc_d365.met_asnvalidationlog
),
met_asnerrorcode AS (
    SELECT *
    FROM lh_sc_d365.met_asnerrorcode
),
purchtable AS (
    SELECT *
    FROM lh_sc_d365.purchtable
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
        SHA2(CONCAT(COALESCE(CAST(asn.met_advancedshippingnotificationid AS STRING), '_null'), '||', COALESCE(CAST(asnl.met_advancedshippingnotificationlineid AS STRING), '_null'), '||', COALESCE(CAST(vl.met_asnvalidationlogid AS STRING), '_null')), 256) AS pk_hash_sk,
        COALESCE(dl.location_sk, -1) AS location_sk,
        COALESCE(dv.vendor_sk, -1) AS vendor_sk,
        CASE 
        WHEN asn.met_asntransdate IS NULL THEN 19000101
        ELSE CAST(DATE_FORMAT(asn.met_asntransdate, 'yyyyMMdd') AS INT)
    END AS date_asn_trans_sk,
        CASE 
        WHEN asn.met_asndispatchdate IS NULL THEN 19000101
        ELSE CAST(DATE_FORMAT(asn.met_asndispatchdate, 'yyyyMMdd') AS INT)
    END AS date_asn_dispatch_sk,
        CASE 
        WHEN asn.met_porequesteddeliverydate IS NULL THEN 19000101
        ELSE CAST(DATE_FORMAT(asn.met_porequesteddeliverydate, 'yyyyMMdd') AS INT)
    END AS date_requested_delivery_sk,
        CASE 
        WHEN asn.met_estimateddeliverdatetime IS NULL THEN 19000101
        ELSE CAST(DATE_FORMAT(asn.met_estimateddeliverdatetime, 'yyyyMMdd') AS INT)
    END AS date_estimated_delivery_sk,
        CASE 
        WHEN asnl.met_expirydatebestbeforedate IS NULL THEN 19000101
        ELSE CAST(DATE_FORMAT(asnl.met_expirydatebestbeforedate, 'yyyyMMdd') AS INT)
    END AS date_expiry_sk,
        COALESCE(di.item_sk, -1) AS item_sk,
        asn.met_advancedshippingnotificationid AS asn_id,
        asnl.met_advancedshippingnotificationlineid AS asn_line_id,
        vl.met_asnvalidationlogid AS asn_validation_log_id,
        asn.met_name AS asn_number,
        asn.met_ponumber AS purch_id,
        asnl.met_asnlinenumber AS asn_line,
        asnl.met_polinenumber AS line_number,
        asnl.met_itemnumber AS item_id,
        asn.met_vendornumber AS order_account,
        asn.met_warehouseidentifier AS invent_location_id,
        asnl.met_gtin AS purch_gtin,
        asnl.met_sscc AS sscc,
        asnl.met_deliveryquantity AS asn_qty,
        asnl.met_weight AS weight_asnl,
        asn.statuscode AS asn_status,
        asn.met_asnconfirmed AS asn_confirmed,
        asn.met_mixeditempallets AS mixed_item_pallets,
        asn.met_shipmentcompletesorder AS shipment_cmplts_order,
        asn.met_splitshipment AS split_shipment,
        asn.met_standardpackshipment AS std_pack_shipment,
        ec.met_asnerrorcodeid AS error,
        CASE 
            WHEN ec.met_name = 'ASN Reused' THEN 'Yes'
            ELSE 'No' 
        END AS reused,
        ec.met_name AS failure_code,
        vl.met_additionalinfo AS error_description,
        vl.met_errorwarningcodeid AS reason_auto_send_failed,
        asn.met_asntransdate AS asn_trans_date,
        asn.met_asndispatchdate AS asn_dispatch_date,
        asn.met_porequesteddeliverydate AS requested_delivery_date,
        asn.met_estimateddeliverdatetime AS estimated_delivery_date,
        asnl.met_expirydatebestbeforedate AS expiry_date,
        CASE 
            WHEN ec.met_name LIKE '%Purchase order not found%'
                OR ec.met_name LIKE '%Invalid Order%'
            THEN 'Y'
            ELSE 'N'
        END AS invalid_po,
        CASE 
            WHEN ec.met_name LIKE '%Vendor Mismatched%'
                OR ec.met_name LIKE '%Vendor Not Found%'
            THEN 'Y'
            ELSE 'N'
        END AS dif_shp,
        CASE 
            WHEN ec.met_name LIKE '%Invalid Delivery Date%'
            THEN 'Y'
            ELSE 'N'
        END AS dlv_dt_ex,
        CASE 
            WHEN asn.statuscode = 4
            THEN 'Y'
            ELSE 'N'
        END AS lin_rej,
        CASE 
            WHEN ec.met_name = 'Duplicate ASN'
            THEN 'Yes'
            ELSE 'No'
        END AS duplicate_flag,
        COUNT(ec.met_asnerrorcodeid) OVER (PARTITION BY asn.met_ponumber) AS error_count,
        GREATEST(
            COALESCE(asn.sinkmodifiedon, TIMESTAMP('1900-01-01')),
            COALESCE(asnl.sinkmodifiedon, TIMESTAMP('1900-01-01')),
            COALESCE(vl.sinkmodifiedon, TIMESTAMP('1900-01-01')),
            COALESCE(ec.sinkmodifiedon, TIMESTAMP('1900-01-01')),
            COALESCE(pt.sinkmodifiedon, TIMESTAMP('1900-01-01'))
        ) AS sink_modified_on,
        CURRENT_TIMESTAMP() AS created_dt,
        CURRENT_TIMESTAMP() AS updated_dt,
        'MANUAL' AS created_by,
        'MANUAL' AS updated_by,
        20 AS source_system_cd,
        (COALESCE(asn.isdelete, false) OR COALESCE(asnl.isdelete, false)) AS is_deleted
    FROM met_advancedshippingnotification AS asn 
    JOIN purchtable AS pt
        ON asn.met_ponumber = pt.purchid
    JOIN met_advancedshippingnotificationline AS asnl
        ON asn.Id = asnl.met_asnheaderid
    LEFT JOIN met_asnvalidationlog AS vl
        ON asn.Id = vl.met_asnheaderid
    LEFT JOIN met_asnerrorcode AS ec
        ON ec.met_asnerrorcodeid = vl.met_errorwarningcodeid
    LEFT JOIN dim_location dl
        ON dl.branch_num = asn.met_warehouseidentifier
    LEFT JOIN dim_vendor dv
        ON dv.supplier_cd = asn.met_vendornumber
        AND dv.bus_pillar_cd = dl.bus_pillar_cd
        AND dv.dataarea_id = pt.dataareaid 
    LEFT JOIN dim_item di
        ON di.product_cd = asnl.met_itemnumber
        AND di.brch_num = asn.met_warehouseidentifier
        --AND di.dataareaid = pt.dataareaid
        AND di.source_system_cd IN (1, 20)
    WHERE IFNULL(asn.met_ponumber,'') <> ''
)
SELECT *
FROM final
WHERE sink_modified_on >= COALESCE((SELECT DATE_SUB(MAX(sink_modified_on), 1) FROM lh_cdm_purch.fct_purchase_asns), '1900-01-01')'''

for s in sql.split(';\n'):
    spark.sql(s)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


sql = '''
  merge into lh_cdm_purch.fct_purchase_asns as DBT_INTERNAL_DEST
      using fct_purchase_asns__dbt_tmp as DBT_INTERNAL_SOURCE
      on 
              DBT_INTERNAL_SOURCE.pk_hash_sk = DBT_INTERNAL_DEST.pk_hash_sk
      when matched then update set
            pk_hash_sk = DBT_INTERNAL_SOURCE.pk_hash_sk,
            location_sk = DBT_INTERNAL_SOURCE.location_sk,
            vendor_sk = DBT_INTERNAL_SOURCE.vendor_sk,
            date_asn_trans_sk = DBT_INTERNAL_SOURCE.date_asn_trans_sk,
            date_asn_dispatch_sk = DBT_INTERNAL_SOURCE.date_asn_dispatch_sk,
            date_requested_delivery_sk = DBT_INTERNAL_SOURCE.date_requested_delivery_sk,
            date_estimated_delivery_sk = DBT_INTERNAL_SOURCE.date_estimated_delivery_sk,
            date_expiry_sk = DBT_INTERNAL_SOURCE.date_expiry_sk,
            item_sk = DBT_INTERNAL_SOURCE.item_sk,
            asn_id = DBT_INTERNAL_SOURCE.asn_id,
            asn_line_id = DBT_INTERNAL_SOURCE.asn_line_id,
            asn_validation_log_id = DBT_INTERNAL_SOURCE.asn_validation_log_id,
            asn_number = DBT_INTERNAL_SOURCE.asn_number,
            purch_id = DBT_INTERNAL_SOURCE.purch_id,
            asn_line = DBT_INTERNAL_SOURCE.asn_line,
            line_number = DBT_INTERNAL_SOURCE.line_number,
            item_id = DBT_INTERNAL_SOURCE.item_id,
            order_account = DBT_INTERNAL_SOURCE.order_account,
            invent_location_id = DBT_INTERNAL_SOURCE.invent_location_id,
            purch_gtin = DBT_INTERNAL_SOURCE.purch_gtin,
            sscc = DBT_INTERNAL_SOURCE.sscc,
            asn_qty = DBT_INTERNAL_SOURCE.asn_qty,
            weight_asnl = DBT_INTERNAL_SOURCE.weight_asnl,
            asn_status = DBT_INTERNAL_SOURCE.asn_status,
            asn_confirmed = DBT_INTERNAL_SOURCE.asn_confirmed,
            mixed_item_pallets = DBT_INTERNAL_SOURCE.mixed_item_pallets,
            shipment_cmplts_order = DBT_INTERNAL_SOURCE.shipment_cmplts_order,
            split_shipment = DBT_INTERNAL_SOURCE.split_shipment,
            std_pack_shipment = DBT_INTERNAL_SOURCE.std_pack_shipment,
            error = DBT_INTERNAL_SOURCE.error,
            reused = DBT_INTERNAL_SOURCE.reused,
            failure_code = DBT_INTERNAL_SOURCE.failure_code,
            error_description = DBT_INTERNAL_SOURCE.error_description,
            reason_auto_send_failed = DBT_INTERNAL_SOURCE.reason_auto_send_failed,
            asn_trans_date = DBT_INTERNAL_SOURCE.asn_trans_date,
            asn_dispatch_date = DBT_INTERNAL_SOURCE.asn_dispatch_date,
            requested_delivery_date = DBT_INTERNAL_SOURCE.requested_delivery_date,
            estimated_delivery_date = DBT_INTERNAL_SOURCE.estimated_delivery_date,
            expiry_date = DBT_INTERNAL_SOURCE.expiry_date,
            invalid_po = DBT_INTERNAL_SOURCE.invalid_po,
            dif_shp = DBT_INTERNAL_SOURCE.dif_shp,
            dlv_dt_ex = DBT_INTERNAL_SOURCE.dlv_dt_ex,
            lin_rej = DBT_INTERNAL_SOURCE.lin_rej,
            duplicate_flag = DBT_INTERNAL_SOURCE.duplicate_flag,
            error_count = DBT_INTERNAL_SOURCE.error_count,
            sink_modified_on = DBT_INTERNAL_SOURCE.sink_modified_on,
            updated_dt = DBT_INTERNAL_SOURCE.updated_dt,
            updated_by = DBT_INTERNAL_SOURCE.updated_by,
            source_system_cd = DBT_INTERNAL_SOURCE.source_system_cd,
            is_deleted = DBT_INTERNAL_SOURCE.is_deleted
      when not matched then insert (pk_hash_sk, location_sk, vendor_sk, date_asn_trans_sk, date_asn_dispatch_sk, date_requested_delivery_sk, date_estimated_delivery_sk, date_expiry_sk, item_sk, asn_id, asn_line_id, asn_validation_log_id, asn_number, purch_id, asn_line, line_number, item_id, order_account, invent_location_id, purch_gtin, sscc, asn_qty, weight_asnl, asn_status, asn_confirmed, mixed_item_pallets, shipment_cmplts_order, split_shipment, std_pack_shipment, error, reused, failure_code, error_description, reason_auto_send_failed, asn_trans_date, asn_dispatch_date, requested_delivery_date, estimated_delivery_date, expiry_date, invalid_po, dif_shp, dlv_dt_ex, lin_rej, duplicate_flag, error_count, sink_modified_on, created_dt, updated_dt, created_by, updated_by, source_system_cd, is_deleted)
      values (DBT_INTERNAL_SOURCE.pk_hash_sk, DBT_INTERNAL_SOURCE.location_sk, DBT_INTERNAL_SOURCE.vendor_sk, DBT_INTERNAL_SOURCE.date_asn_trans_sk, DBT_INTERNAL_SOURCE.date_asn_dispatch_sk, DBT_INTERNAL_SOURCE.date_requested_delivery_sk, DBT_INTERNAL_SOURCE.date_estimated_delivery_sk, DBT_INTERNAL_SOURCE.date_expiry_sk, DBT_INTERNAL_SOURCE.item_sk, DBT_INTERNAL_SOURCE.asn_id, DBT_INTERNAL_SOURCE.asn_line_id, DBT_INTERNAL_SOURCE.asn_validation_log_id, DBT_INTERNAL_SOURCE.asn_number, DBT_INTERNAL_SOURCE.purch_id, DBT_INTERNAL_SOURCE.asn_line, DBT_INTERNAL_SOURCE.line_number, DBT_INTERNAL_SOURCE.item_id, DBT_INTERNAL_SOURCE.order_account, DBT_INTERNAL_SOURCE.invent_location_id, DBT_INTERNAL_SOURCE.purch_gtin, DBT_INTERNAL_SOURCE.sscc, DBT_INTERNAL_SOURCE.asn_qty, DBT_INTERNAL_SOURCE.weight_asnl, DBT_INTERNAL_SOURCE.asn_status, DBT_INTERNAL_SOURCE.asn_confirmed, DBT_INTERNAL_SOURCE.mixed_item_pallets, DBT_INTERNAL_SOURCE.shipment_cmplts_order, DBT_INTERNAL_SOURCE.split_shipment, DBT_INTERNAL_SOURCE.std_pack_shipment, DBT_INTERNAL_SOURCE.error, DBT_INTERNAL_SOURCE.reused, DBT_INTERNAL_SOURCE.failure_code, DBT_INTERNAL_SOURCE.error_description, DBT_INTERNAL_SOURCE.reason_auto_send_failed, DBT_INTERNAL_SOURCE.asn_trans_date, DBT_INTERNAL_SOURCE.asn_dispatch_date, DBT_INTERNAL_SOURCE.requested_delivery_date, DBT_INTERNAL_SOURCE.estimated_delivery_date, DBT_INTERNAL_SOURCE.expiry_date, DBT_INTERNAL_SOURCE.invalid_po, DBT_INTERNAL_SOURCE.dif_shp, DBT_INTERNAL_SOURCE.dlv_dt_ex, DBT_INTERNAL_SOURCE.lin_rej, DBT_INTERNAL_SOURCE.duplicate_flag, DBT_INTERNAL_SOURCE.error_count, DBT_INTERNAL_SOURCE.sink_modified_on, DBT_INTERNAL_SOURCE.created_dt, DBT_INTERNAL_SOURCE.updated_dt, DBT_INTERNAL_SOURCE.created_by, DBT_INTERNAL_SOURCE.updated_by, DBT_INTERNAL_SOURCE.source_system_cd, DBT_INTERNAL_SOURCE.is_deleted)'''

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
# MAGIC CREATE TABLE IF NOT EXISTS lh_cdm_purch.fct_purchase_asns (
# MAGIC           pk_hash_sk STRING,
# MAGIC           location_sk BIGINT,
# MAGIC           vendor_sk BIGINT,
# MAGIC           date_asn_trans_sk BIGINT,
# MAGIC           date_asn_dispatch_sk BIGINT,
# MAGIC           date_requested_delivery_sk BIGINT,
# MAGIC           date_estimated_delivery_sk BIGINT,
# MAGIC           date_expiry_sk BIGINT,
# MAGIC           item_sk BIGINT,
# MAGIC           asn_id STRING,
# MAGIC           asn_line_id STRING,
# MAGIC           asn_validation_log_id STRING,
# MAGIC           asn_number STRING,
# MAGIC           purch_id STRING,
# MAGIC           asn_line BIGINT,
# MAGIC           line_number BIGINT,
# MAGIC           item_id STRING,
# MAGIC           order_account STRING,
# MAGIC           invent_location_id STRING,
# MAGIC           purch_gtin STRING,
# MAGIC           sscc STRING,
# MAGIC           asn_qty DECIMAL(38,2),
# MAGIC           weight_asnl DECIMAL(38,2),
# MAGIC           asn_status BIGINT,
# MAGIC           asn_confirmed BOOLEAN,
# MAGIC           mixed_item_pallets BOOLEAN,
# MAGIC           shipment_cmplts_order BOOLEAN,
# MAGIC           split_shipment BOOLEAN,
# MAGIC           std_pack_shipment BOOLEAN,
# MAGIC           error STRING,
# MAGIC           reused STRING,
# MAGIC           failure_code STRING,
# MAGIC           error_description STRING,
# MAGIC           reason_auto_send_failed STRING,
# MAGIC           asn_trans_date TIMESTAMP,
# MAGIC           asn_dispatch_date TIMESTAMP,
# MAGIC           requested_delivery_date TIMESTAMP,
# MAGIC           estimated_delivery_date TIMESTAMP,
# MAGIC           expiry_date TIMESTAMP,
# MAGIC           invalid_po STRING,
# MAGIC           dif_shp STRING,
# MAGIC           dlv_dt_ex STRING,
# MAGIC           lin_rej STRING,
# MAGIC           duplicate_flag STRING,
# MAGIC           error_count BIGINT,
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
# MAGIC     create or replace temporary view fct_purchase_asns__dbt_tmp as
# MAGIC WITH met_advancedshippingnotification AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_d365.met_advancedshippingnotification
# MAGIC ),
# MAGIC met_advancedshippingnotificationline AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_d365.met_advancedshippingnotificationline
# MAGIC ),
# MAGIC met_asnvalidationlog AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_d365.met_asnvalidationlog
# MAGIC ),
# MAGIC met_asnerrorcode AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_d365.met_asnerrorcode
# MAGIC ),
# MAGIC purchtable AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_d365.purchtable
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
# MAGIC         SHA2(CONCAT(COALESCE(CAST(asn.met_advancedshippingnotificationid AS STRING), '_null'), '||', COALESCE(CAST(asnl.met_advancedshippingnotificationlineid AS STRING), '_null'), '||', COALESCE(CAST(vl.met_asnvalidationlogid AS STRING), '_null')), 256) AS pk_hash_sk,
# MAGIC         COALESCE(dl.location_sk, -1) AS location_sk,
# MAGIC         COALESCE(dv.vendor_sk, -1) AS vendor_sk,
# MAGIC         CASE 
# MAGIC         WHEN asn.met_asntransdate IS NULL THEN 19000101
# MAGIC         ELSE CAST(DATE_FORMAT(asn.met_asntransdate, 'yyyyMMdd') AS INT)
# MAGIC     END AS date_asn_trans_sk,
# MAGIC         CASE 
# MAGIC         WHEN asn.met_asndispatchdate IS NULL THEN 19000101
# MAGIC         ELSE CAST(DATE_FORMAT(asn.met_asndispatchdate, 'yyyyMMdd') AS INT)
# MAGIC     END AS date_asn_dispatch_sk,
# MAGIC         CASE 
# MAGIC         WHEN asn.met_porequesteddeliverydate IS NULL THEN 19000101
# MAGIC         ELSE CAST(DATE_FORMAT(asn.met_porequesteddeliverydate, 'yyyyMMdd') AS INT)
# MAGIC     END AS date_requested_delivery_sk,
# MAGIC         CASE 
# MAGIC         WHEN asn.met_estimateddeliverdatetime IS NULL THEN 19000101
# MAGIC         ELSE CAST(DATE_FORMAT(asn.met_estimateddeliverdatetime, 'yyyyMMdd') AS INT)
# MAGIC     END AS date_estimated_delivery_sk,
# MAGIC         CASE 
# MAGIC         WHEN asnl.met_expirydatebestbeforedate IS NULL THEN 19000101
# MAGIC         ELSE CAST(DATE_FORMAT(asnl.met_expirydatebestbeforedate, 'yyyyMMdd') AS INT)
# MAGIC     END AS date_expiry_sk,
# MAGIC         COALESCE(di.item_sk, -1) AS item_sk,
# MAGIC         asn.met_advancedshippingnotificationid AS asn_id,
# MAGIC         asnl.met_advancedshippingnotificationlineid AS asn_line_id,
# MAGIC         vl.met_asnvalidationlogid AS asn_validation_log_id,
# MAGIC         asn.met_name AS asn_number,
# MAGIC         asn.met_ponumber AS purch_id,
# MAGIC         asnl.met_asnlinenumber AS asn_line,
# MAGIC         asnl.met_polinenumber AS line_number,
# MAGIC         asnl.met_itemnumber AS item_id,
# MAGIC         asn.met_vendornumber AS order_account,
# MAGIC         asn.met_warehouseidentifier AS invent_location_id,
# MAGIC         asnl.met_gtin AS purch_gtin,
# MAGIC         asnl.met_sscc AS sscc,
# MAGIC         asnl.met_deliveryquantity AS asn_qty,
# MAGIC         asnl.met_weight AS weight_asnl,
# MAGIC         asn.statuscode AS asn_status,
# MAGIC         asn.met_asnconfirmed AS asn_confirmed,
# MAGIC         asn.met_mixeditempallets AS mixed_item_pallets,
# MAGIC         asn.met_shipmentcompletesorder AS shipment_cmplts_order,
# MAGIC         asn.met_splitshipment AS split_shipment,
# MAGIC         asn.met_standardpackshipment AS std_pack_shipment,
# MAGIC         ec.met_asnerrorcodeid AS error,
# MAGIC         CASE 
# MAGIC             WHEN ec.met_name = 'ASN Reused' THEN 'Yes'
# MAGIC             ELSE 'No' 
# MAGIC         END AS reused,
# MAGIC         ec.met_name AS failure_code,
# MAGIC         vl.met_additionalinfo AS error_description,
# MAGIC         vl.met_errorwarningcodeid AS reason_auto_send_failed,
# MAGIC         asn.met_asntransdate AS asn_trans_date,
# MAGIC         asn.met_asndispatchdate AS asn_dispatch_date,
# MAGIC         asn.met_porequesteddeliverydate AS requested_delivery_date,
# MAGIC         asn.met_estimateddeliverdatetime AS estimated_delivery_date,
# MAGIC         asnl.met_expirydatebestbeforedate AS expiry_date,
# MAGIC         CASE 
# MAGIC             WHEN ec.met_name LIKE '%Purchase order not found%'
# MAGIC                 OR ec.met_name LIKE '%Invalid Order%'
# MAGIC             THEN 'Y'
# MAGIC             ELSE 'N'
# MAGIC         END AS invalid_po,
# MAGIC         CASE 
# MAGIC             WHEN ec.met_name LIKE '%Vendor Mismatched%'
# MAGIC                 OR ec.met_name LIKE '%Vendor Not Found%'
# MAGIC             THEN 'Y'
# MAGIC             ELSE 'N'
# MAGIC         END AS dif_shp,
# MAGIC         CASE 
# MAGIC             WHEN ec.met_name LIKE '%Invalid Delivery Date%'
# MAGIC             THEN 'Y'
# MAGIC             ELSE 'N'
# MAGIC         END AS dlv_dt_ex,
# MAGIC         CASE 
# MAGIC             WHEN asn.statuscode = 4
# MAGIC             THEN 'Y'
# MAGIC             ELSE 'N'
# MAGIC         END AS lin_rej,
# MAGIC         CASE 
# MAGIC             WHEN ec.met_name = 'Duplicate ASN'
# MAGIC             THEN 'Yes'
# MAGIC             ELSE 'No'
# MAGIC         END AS duplicate_flag,
# MAGIC         COUNT(ec.met_asnerrorcodeid) OVER (PARTITION BY asn.met_ponumber) AS error_count,
# MAGIC         GREATEST(
# MAGIC             COALESCE(asn.sinkmodifiedon, TIMESTAMP('1900-01-01')),
# MAGIC             COALESCE(asnl.sinkmodifiedon, TIMESTAMP('1900-01-01')),
# MAGIC             COALESCE(vl.sinkmodifiedon, TIMESTAMP('1900-01-01')),
# MAGIC             COALESCE(ec.sinkmodifiedon, TIMESTAMP('1900-01-01')),
# MAGIC             COALESCE(pt.sinkmodifiedon, TIMESTAMP('1900-01-01'))
# MAGIC         ) AS sink_modified_on,
# MAGIC         CURRENT_TIMESTAMP() AS created_dt,
# MAGIC         CURRENT_TIMESTAMP() AS updated_dt,
# MAGIC         'MANUAL' AS created_by,
# MAGIC         'MANUAL' AS updated_by,
# MAGIC         20 AS source_system_cd,
# MAGIC         (COALESCE(asn.isdelete, false) OR COALESCE(asnl.isdelete, false)) AS is_deleted
# MAGIC     FROM met_advancedshippingnotification AS asn 
# MAGIC     JOIN purchtable AS pt
# MAGIC         ON asn.met_ponumber = pt.purchid
# MAGIC     JOIN met_advancedshippingnotificationline AS asnl
# MAGIC         ON asn.Id = asnl.met_asnheaderid
# MAGIC     LEFT JOIN met_asnvalidationlog AS vl
# MAGIC         ON asn.Id = vl.met_asnheaderid
# MAGIC     LEFT JOIN met_asnerrorcode AS ec
# MAGIC         ON ec.met_asnerrorcodeid = vl.met_errorwarningcodeid
# MAGIC     LEFT JOIN dim_location dl
# MAGIC         ON dl.branch_num = asn.met_warehouseidentifier
# MAGIC     LEFT JOIN dim_vendor dv
# MAGIC         ON dv.supplier_cd = asn.met_vendornumber
# MAGIC         AND dv.bus_pillar_cd = dl.bus_pillar_cd
# MAGIC         AND dv.dataarea_id = pt.dataareaid 
# MAGIC     LEFT JOIN dim_item di
# MAGIC         ON di.product_cd = asnl.met_itemnumber
# MAGIC         AND di.brch_num = asn.met_warehouseidentifier
# MAGIC         --AND di.dataareaid = pt.dataareaid
# MAGIC         AND di.source_system_cd IN (1, 20)
# MAGIC     WHERE IFNULL(asn.met_ponumber,'') <> ''
# MAGIC )
# MAGIC SELECT *
# MAGIC FROM final
# MAGIC WHERE sink_modified_on >= COALESCE((SELECT DATE_SUB(MAX(sink_modified_on), 1) FROM lh_cdm_purch.fct_purchase_asns), '1900-01-01')

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC   merge into lh_cdm_purch.fct_purchase_asns as DBT_INTERNAL_DEST
# MAGIC       using fct_purchase_asns__dbt_tmp as DBT_INTERNAL_SOURCE
# MAGIC       on 
# MAGIC               DBT_INTERNAL_SOURCE.pk_hash_sk = DBT_INTERNAL_DEST.pk_hash_sk
# MAGIC       when matched then update set
# MAGIC             pk_hash_sk = DBT_INTERNAL_SOURCE.pk_hash_sk,
# MAGIC             location_sk = DBT_INTERNAL_SOURCE.location_sk,
# MAGIC             vendor_sk = DBT_INTERNAL_SOURCE.vendor_sk,
# MAGIC             date_asn_trans_sk = DBT_INTERNAL_SOURCE.date_asn_trans_sk,
# MAGIC             date_asn_dispatch_sk = DBT_INTERNAL_SOURCE.date_asn_dispatch_sk,
# MAGIC             date_requested_delivery_sk = DBT_INTERNAL_SOURCE.date_requested_delivery_sk,
# MAGIC             date_estimated_delivery_sk = DBT_INTERNAL_SOURCE.date_estimated_delivery_sk,
# MAGIC             date_expiry_sk = DBT_INTERNAL_SOURCE.date_expiry_sk,
# MAGIC             item_sk = DBT_INTERNAL_SOURCE.item_sk,
# MAGIC             asn_id = DBT_INTERNAL_SOURCE.asn_id,
# MAGIC             asn_line_id = DBT_INTERNAL_SOURCE.asn_line_id,
# MAGIC             asn_validation_log_id = DBT_INTERNAL_SOURCE.asn_validation_log_id,
# MAGIC             asn_number = DBT_INTERNAL_SOURCE.asn_number,
# MAGIC             purch_id = DBT_INTERNAL_SOURCE.purch_id,
# MAGIC             asn_line = DBT_INTERNAL_SOURCE.asn_line,
# MAGIC             line_number = DBT_INTERNAL_SOURCE.line_number,
# MAGIC             item_id = DBT_INTERNAL_SOURCE.item_id,
# MAGIC             order_account = DBT_INTERNAL_SOURCE.order_account,
# MAGIC             invent_location_id = DBT_INTERNAL_SOURCE.invent_location_id,
# MAGIC             purch_gtin = DBT_INTERNAL_SOURCE.purch_gtin,
# MAGIC             sscc = DBT_INTERNAL_SOURCE.sscc,
# MAGIC             asn_qty = DBT_INTERNAL_SOURCE.asn_qty,
# MAGIC             weight_asnl = DBT_INTERNAL_SOURCE.weight_asnl,
# MAGIC             asn_status = DBT_INTERNAL_SOURCE.asn_status,
# MAGIC             asn_confirmed = DBT_INTERNAL_SOURCE.asn_confirmed,
# MAGIC             mixed_item_pallets = DBT_INTERNAL_SOURCE.mixed_item_pallets,
# MAGIC             shipment_cmplts_order = DBT_INTERNAL_SOURCE.shipment_cmplts_order,
# MAGIC             split_shipment = DBT_INTERNAL_SOURCE.split_shipment,
# MAGIC             std_pack_shipment = DBT_INTERNAL_SOURCE.std_pack_shipment,
# MAGIC             error = DBT_INTERNAL_SOURCE.error,
# MAGIC             reused = DBT_INTERNAL_SOURCE.reused,
# MAGIC             failure_code = DBT_INTERNAL_SOURCE.failure_code,
# MAGIC             error_description = DBT_INTERNAL_SOURCE.error_description,
# MAGIC             reason_auto_send_failed = DBT_INTERNAL_SOURCE.reason_auto_send_failed,
# MAGIC             asn_trans_date = DBT_INTERNAL_SOURCE.asn_trans_date,
# MAGIC             asn_dispatch_date = DBT_INTERNAL_SOURCE.asn_dispatch_date,
# MAGIC             requested_delivery_date = DBT_INTERNAL_SOURCE.requested_delivery_date,
# MAGIC             estimated_delivery_date = DBT_INTERNAL_SOURCE.estimated_delivery_date,
# MAGIC             expiry_date = DBT_INTERNAL_SOURCE.expiry_date,
# MAGIC             invalid_po = DBT_INTERNAL_SOURCE.invalid_po,
# MAGIC             dif_shp = DBT_INTERNAL_SOURCE.dif_shp,
# MAGIC             dlv_dt_ex = DBT_INTERNAL_SOURCE.dlv_dt_ex,
# MAGIC             lin_rej = DBT_INTERNAL_SOURCE.lin_rej,
# MAGIC             duplicate_flag = DBT_INTERNAL_SOURCE.duplicate_flag,
# MAGIC             error_count = DBT_INTERNAL_SOURCE.error_count,
# MAGIC             sink_modified_on = DBT_INTERNAL_SOURCE.sink_modified_on,
# MAGIC             updated_dt = DBT_INTERNAL_SOURCE.updated_dt,
# MAGIC             updated_by = DBT_INTERNAL_SOURCE.updated_by,
# MAGIC             source_system_cd = DBT_INTERNAL_SOURCE.source_system_cd,
# MAGIC             is_deleted = DBT_INTERNAL_SOURCE.is_deleted
# MAGIC       when not matched then insert (pk_hash_sk, location_sk, vendor_sk, date_asn_trans_sk, date_asn_dispatch_sk, date_requested_delivery_sk, date_estimated_delivery_sk, date_expiry_sk, item_sk, asn_id, asn_line_id, asn_validation_log_id, asn_number, purch_id, asn_line, line_number, item_id, order_account, invent_location_id, purch_gtin, sscc, asn_qty, weight_asnl, asn_status, asn_confirmed, mixed_item_pallets, shipment_cmplts_order, split_shipment, std_pack_shipment, error, reused, failure_code, error_description, reason_auto_send_failed, asn_trans_date, asn_dispatch_date, requested_delivery_date, estimated_delivery_date, expiry_date, invalid_po, dif_shp, dlv_dt_ex, lin_rej, duplicate_flag, error_count, sink_modified_on, created_dt, updated_dt, created_by, updated_by, source_system_cd, is_deleted)
# MAGIC       values (DBT_INTERNAL_SOURCE.pk_hash_sk, DBT_INTERNAL_SOURCE.location_sk, DBT_INTERNAL_SOURCE.vendor_sk, DBT_INTERNAL_SOURCE.date_asn_trans_sk, DBT_INTERNAL_SOURCE.date_asn_dispatch_sk, DBT_INTERNAL_SOURCE.date_requested_delivery_sk, DBT_INTERNAL_SOURCE.date_estimated_delivery_sk, DBT_INTERNAL_SOURCE.date_expiry_sk, DBT_INTERNAL_SOURCE.item_sk, DBT_INTERNAL_SOURCE.asn_id, DBT_INTERNAL_SOURCE.asn_line_id, DBT_INTERNAL_SOURCE.asn_validation_log_id, DBT_INTERNAL_SOURCE.asn_number, DBT_INTERNAL_SOURCE.purch_id, DBT_INTERNAL_SOURCE.asn_line, DBT_INTERNAL_SOURCE.line_number, DBT_INTERNAL_SOURCE.item_id, DBT_INTERNAL_SOURCE.order_account, DBT_INTERNAL_SOURCE.invent_location_id, DBT_INTERNAL_SOURCE.purch_gtin, DBT_INTERNAL_SOURCE.sscc, DBT_INTERNAL_SOURCE.asn_qty, DBT_INTERNAL_SOURCE.weight_asnl, DBT_INTERNAL_SOURCE.asn_status, DBT_INTERNAL_SOURCE.asn_confirmed, DBT_INTERNAL_SOURCE.mixed_item_pallets, DBT_INTERNAL_SOURCE.shipment_cmplts_order, DBT_INTERNAL_SOURCE.split_shipment, DBT_INTERNAL_SOURCE.std_pack_shipment, DBT_INTERNAL_SOURCE.error, DBT_INTERNAL_SOURCE.reused, DBT_INTERNAL_SOURCE.failure_code, DBT_INTERNAL_SOURCE.error_description, DBT_INTERNAL_SOURCE.reason_auto_send_failed, DBT_INTERNAL_SOURCE.asn_trans_date, DBT_INTERNAL_SOURCE.asn_dispatch_date, DBT_INTERNAL_SOURCE.requested_delivery_date, DBT_INTERNAL_SOURCE.estimated_delivery_date, DBT_INTERNAL_SOURCE.expiry_date, DBT_INTERNAL_SOURCE.invalid_po, DBT_INTERNAL_SOURCE.dif_shp, DBT_INTERNAL_SOURCE.dlv_dt_ex, DBT_INTERNAL_SOURCE.lin_rej, DBT_INTERNAL_SOURCE.duplicate_flag, DBT_INTERNAL_SOURCE.error_count, DBT_INTERNAL_SOURCE.sink_modified_on, DBT_INTERNAL_SOURCE.created_dt, DBT_INTERNAL_SOURCE.updated_dt, DBT_INTERNAL_SOURCE.created_by, DBT_INTERNAL_SOURCE.updated_by, DBT_INTERNAL_SOURCE.source_system_cd, DBT_INTERNAL_SOURCE.is_deleted)

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }
