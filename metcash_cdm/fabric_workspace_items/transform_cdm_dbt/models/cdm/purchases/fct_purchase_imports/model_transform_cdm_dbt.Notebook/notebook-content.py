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
CREATE TABLE IF NOT EXISTS lh_cdm_purch.fct_purchase_imports (
          pk_hash_sk STRING,
          date_po_ordered_sk BIGINT,
          date_po_expected_sk BIGINT,
          employee_sk BIGINT,
          location_sk BIGINT,
          vendor_sk BIGINT,
          item_sk BIGINT,
          dataarea_id STRING,
          voyage_id STRING,
          voyage_status STRING,
          purch_id STRING,
          invent_location_id STRING,
          order_account STRING,
          item_id STRING,
          currency_code STRING,
          agent_freight_forwarder STRING,
          from_port STRING,
          destination_port STRING,
          journey_template STRING,
          mode_of_delivery STRING,
          ship_date TIMESTAMP,
          vessel STRING,
          voyage STRING,
          actual_days BIGINT,
          actual_end_date TIMESTAMP,
          estimated_days BIGINT,
          ship_activity STRING,
          ship_estimated_end_date TIMESTAMP,
          ship_leg STRING,
          ship_note STRING,
          ship_startdate TIMESTAMP,
          ship_container_type STRING,
          estimated_currency STRING,
          voyage_estimated_cost_amt_local DECIMAL(38,6),
          journey_description STRING,
          container STRING,
          container_volume DECIMAL(38,6),
          container_weight DECIMAL(38,12),
          voyage_estimated_cost_amt DECIMAL(38,6),
          itm_arrival_group_id STRING,
          itm_customs_desc_id STRING,
          itm_date TIMESTAMP,
          itm_ex_factory_date TIMESTAMP,
          itm_freight_responsibility BIGINT,
          itm_from_port STRING,
          itm_id STRING,
          itm_into_store_date TIMESTAMP,
          itm_over_under BIGINT,
          itm_over_under_trans_id STRING,
          itm_status_id STRING,
          goods_ready_no_later_than TIMESTAMP,
          last_shipment_date TIMESTAMP,
          invent_trans_id STRING,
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
    create or replace temporary view fct_purchase_imports__dbt_tmp as
WITH itmtable AS (
    SELECT *
    FROM lh_sc_d365.itmtable
    WHERE dataareaid IN (1000, 2000)
),
itmline AS (
    SELECT *
    FROM lh_sc_d365.itmline
    WHERE dataareaid IN (1000, 2000)
),
purchtable AS (
    SELECT *
    FROM lh_sc_d365.purchtable
    WHERE dataareaid IN (1000, 2000)
),
purchline AS (
    SELECT *
    FROM lh_sc_d365.purchline
    WHERE dataareaid IN (1000, 2000)
),
itmcontaineractivitytable AS (
    SELECT *
    FROM lh_sc_d365.itmcontaineractivitytable
    WHERE dataareaid IN (1000, 2000)
),
itmcontainertable AS (
    SELECT *
    FROM lh_sc_d365.itmcontainertable
    WHERE dataareaid IN (1000, 2000)
),
itmcosttrans AS (
    SELECT *
    FROM lh_sc_d365.itmcosttrans
    WHERE dataareaid IN (1000, 2000)
),
itmjourneytable AS (
    SELECT *
    FROM lh_sc_d365.itmjourneytable
    WHERE dataareaid IN (1000, 2000)
),
metpurchtable AS (
    SELECT *
    FROM lh_sc_d365.metpurchtable
    WHERE dataareaid IN (1000, 2000)
),
dim_location AS (
    SELECT *
    FROM lh_cdm_cmn.dim_location
    WHERE active_flag = 'Y'
),
dim_employee AS (
    SELECT *
    FROM lh_cdm_cmn.dim_employee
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
        SHA2(CONCAT(COALESCE(CAST(it.dataareaid AS STRING), '_null'), '||', COALESCE(CAST(it.shipid AS STRING), '_null'), '||', COALESCE(CAST(pt.purchid AS STRING), '_null'), '||', COALESCE(CAST(pt.inventlocationid AS STRING), '_null'), '||', COALESCE(CAST(pl.itemid AS STRING), '_null')), 256) AS pk_hash_sk,
        CASE 
        WHEN pt.createddatetime IS NULL THEN 19000101
        ELSE CAST(DATE_FORMAT(pt.createddatetime, 'yyyyMMdd') AS INT)
    END AS date_po_ordered_sk,
        CASE 
        WHEN pt.deliverydate IS NULL THEN 19000101
        ELSE CAST(DATE_FORMAT(pt.deliverydate, 'yyyyMMdd') AS INT)
    END AS date_po_expected_sk,
        COALESCE(de.employee_sk, -1) AS employee_sk,
        COALESCE(dl.location_sk, -1) AS location_sk,
        COALESCE(dv.vendor_sk, -1) AS vendor_sk,
        COALESCE(di.item_sk, -1) AS item_sk,
        it.dataareaid AS dataarea_id,
        it.shipid AS voyage_id,
        it.shipstatusid AS voyage_status,
        pt.purchid AS purch_id,
        pt.inventlocationid AS invent_location_id,
        pt.orderaccount AS order_account,
        pl.itemid AS item_id,
        pt.currencycode AS currency_code,
        it.shiplocalforwarder AS agent_freight_forwarder,
        it.shipfromport AS from_port,
        it.shiptoport AS destination_port,
        it.shipjourneyid AS journey_template,
        it.dlvmodeid AS mode_of_delivery,
        it.shipdate AS ship_date,
        it.shipvesselid AS vessel,
        it.shipvoyage AS voyage,
        icat.shipactualdays AS actual_days,
        icat.actualenddate AS actual_end_date,
        DATEDIFF(DAY, icat.esimateddate, icat.startdate) AS estimated_days,
        icat.shipactivityid AS ship_activity,
        icat.esimateddate AS ship_estimated_end_date,
        icat.shiplegid AS ship_leg,
        icat.notes AS ship_note,
        icat.startdate AS ship_startdate,
        icont.shipcontainertypeid AS ship_container_type,
        icost.estimatedcurrency AS estimated_currency,
        icost.shipestimatedcost AS voyage_estimated_cost_amt_local,
        ijt.description AS journey_description,
        itl.shipcontainerid AS container,
        itl.volume AS container_volume,
        itl.weight AS container_weight,
        itl.lineamountmst AS voyage_estimated_cost_amt,
        pl.itmarrivalgroupid AS itm_arrival_group_id,
        pl.itmcustomsdescid AS itm_customs_desc_id,
        pl.itmdate AS itm_date,
        pl.itmexfactorydate AS itm_ex_factory_date,
        pl.itmfreightresponsibility AS itm_freight_responsibility,
        pl.itmfromport AS itm_from_port,
        pl.itmid AS itm_id,
        pl.itmintostoredate AS itm_into_store_date,
        pl.itmoverunder AS itm_over_under,
        pl.itmoverundertransid AS itm_over_under_trans_id,
        pl.itmstatusid AS itm_status_id,
        mpt.poimpgoodsreadynoltrthandate AS goods_ready_no_later_than,
        mpt.poimplastshipdate AS last_shipment_date,
        itl.inventtransid AS invent_trans_id,
        GREATEST(
            COALESCE(it.sinkmodifiedon, TIMESTAMP('1900-01-01')),
            COALESCE(itl.sinkmodifiedon, TIMESTAMP('1900-01-01')),
            COALESCE(pt.sinkmodifiedon, TIMESTAMP('1900-01-01')),
            COALESCE(pl.sinkmodifiedon, TIMESTAMP('1900-01-01')),
            COALESCE(icat.sinkmodifiedon, TIMESTAMP('1900-01-01')),
            COALESCE(icont.sinkmodifiedon, TIMESTAMP('1900-01-01')),
            COALESCE(icost.sinkmodifiedon, TIMESTAMP('1900-01-01')),
            COALESCE(ijt.sinkmodifiedon, TIMESTAMP('1900-01-01')),
            COALESCE(mpt.sinkmodifiedon, TIMESTAMP('1900-01-01'))
        ) AS sink_modified_on,
        CURRENT_TIMESTAMP() AS created_dt,
        CURRENT_TIMESTAMP() AS updated_dt,
        'MANUAL' AS created_by,
        'MANUAL' AS updated_by,
        20 AS source_system_cd,
        (COALESCE(it.isdelete, false) OR COALESCE(itl.isdelete, false)) AS is_deleted
    FROM itmtable it
    JOIN itmline itl 
        ON it.shipid = itl.shipid
    LEFT JOIN purchtable pt 
        ON pt.purchid = itl.transrefid
    LEFT JOIN purchline pl 
        ON itl.inventtransid = pl.inventtransid
        AND itl.transrefid = pl.purchid
        AND itl.dataareaid = pt.dataareaid
    LEFT JOIN itmcontaineractivitytable icat 
        ON itl.shipid = icat.shipid
        AND itl.transtype = 2
        AND icat.actualenddate IS NULL
        AND icat.dataareaid = pt.dataareaid
    LEFT JOIN itmcontainertable icont 
        ON icat.shipcontainerid = icont.shipcontainerid
        AND icont.dataareaid = pt.dataareaid
    LEFT JOIN itmcosttrans icost 
        ON icost.dataareaid = pt.dataareaid
        AND icost.transrecid = pt.recid
        AND icost.tableid = pt.tableid
    LEFT JOIN itmjourneytable ijt 
        ON ijt.journeyid = it.shipjourneyid
        AND ijt.dataareaid = pt.dataareaid
    LEFT JOIN metpurchtable mpt 
        ON mpt.purchtable = pt.recid
    LEFT JOIN dim_location dl 
        ON dl.branch_num = pt.inventlocationid
    LEFT JOIN dim_employee de 
        ON de.employee_cd = CONCAT(
            dl.bus_pillar_cd,
            dl.branch_num,
            pt.itembuyergroupid
        )
    LEFT JOIN dim_vendor dv 
        ON dv.supplier_cd = pt.orderaccount
        AND dv.assigned_wh = pt.inventlocationid
    LEFT JOIN dim_item di 
        ON di.product_cd = pl.itemid
        AND di.brch_num = pt.inventlocationid
        --AND di.dataareaid = pt.dataareaid
        AND di.source_system_cd IN (1, 20)
    WHERE IFNULL(it.shipid, '') <> ''
        AND IFNULL(itl.transrefid, '') <> ''
)
SELECT *
FROM final
WHERE sink_modified_on >= COALESCE((SELECT DATE_SUB(MAX(sink_modified_on), 1) FROM lh_cdm_purch.fct_purchase_imports), '1900-01-01')'''

for s in sql.split(';\n'):
    spark.sql(s)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


sql = '''
  merge into lh_cdm_purch.fct_purchase_imports as DBT_INTERNAL_DEST
      using fct_purchase_imports__dbt_tmp as DBT_INTERNAL_SOURCE
      on 
              DBT_INTERNAL_SOURCE.pk_hash_sk = DBT_INTERNAL_DEST.pk_hash_sk
      when matched then update set
            pk_hash_sk = DBT_INTERNAL_SOURCE.pk_hash_sk,
            date_po_ordered_sk = DBT_INTERNAL_SOURCE.date_po_ordered_sk,
            date_po_expected_sk = DBT_INTERNAL_SOURCE.date_po_expected_sk,
            employee_sk = DBT_INTERNAL_SOURCE.employee_sk,
            location_sk = DBT_INTERNAL_SOURCE.location_sk,
            vendor_sk = DBT_INTERNAL_SOURCE.vendor_sk,
            item_sk = DBT_INTERNAL_SOURCE.item_sk,
            dataarea_id = DBT_INTERNAL_SOURCE.dataarea_id,
            voyage_id = DBT_INTERNAL_SOURCE.voyage_id,
            voyage_status = DBT_INTERNAL_SOURCE.voyage_status,
            purch_id = DBT_INTERNAL_SOURCE.purch_id,
            invent_location_id = DBT_INTERNAL_SOURCE.invent_location_id,
            order_account = DBT_INTERNAL_SOURCE.order_account,
            item_id = DBT_INTERNAL_SOURCE.item_id,
            currency_code = DBT_INTERNAL_SOURCE.currency_code,
            agent_freight_forwarder = DBT_INTERNAL_SOURCE.agent_freight_forwarder,
            from_port = DBT_INTERNAL_SOURCE.from_port,
            destination_port = DBT_INTERNAL_SOURCE.destination_port,
            journey_template = DBT_INTERNAL_SOURCE.journey_template,
            mode_of_delivery = DBT_INTERNAL_SOURCE.mode_of_delivery,
            ship_date = DBT_INTERNAL_SOURCE.ship_date,
            vessel = DBT_INTERNAL_SOURCE.vessel,
            voyage = DBT_INTERNAL_SOURCE.voyage,
            actual_days = DBT_INTERNAL_SOURCE.actual_days,
            actual_end_date = DBT_INTERNAL_SOURCE.actual_end_date,
            estimated_days = DBT_INTERNAL_SOURCE.estimated_days,
            ship_activity = DBT_INTERNAL_SOURCE.ship_activity,
            ship_estimated_end_date = DBT_INTERNAL_SOURCE.ship_estimated_end_date,
            ship_leg = DBT_INTERNAL_SOURCE.ship_leg,
            ship_note = DBT_INTERNAL_SOURCE.ship_note,
            ship_startdate = DBT_INTERNAL_SOURCE.ship_startdate,
            ship_container_type = DBT_INTERNAL_SOURCE.ship_container_type,
            estimated_currency = DBT_INTERNAL_SOURCE.estimated_currency,
            voyage_estimated_cost_amt_local = DBT_INTERNAL_SOURCE.voyage_estimated_cost_amt_local,
            journey_description = DBT_INTERNAL_SOURCE.journey_description,
            container = DBT_INTERNAL_SOURCE.container,
            container_volume = DBT_INTERNAL_SOURCE.container_volume,
            container_weight = DBT_INTERNAL_SOURCE.container_weight,
            voyage_estimated_cost_amt = DBT_INTERNAL_SOURCE.voyage_estimated_cost_amt,
            itm_arrival_group_id = DBT_INTERNAL_SOURCE.itm_arrival_group_id,
            itm_customs_desc_id = DBT_INTERNAL_SOURCE.itm_customs_desc_id,
            itm_date = DBT_INTERNAL_SOURCE.itm_date,
            itm_ex_factory_date = DBT_INTERNAL_SOURCE.itm_ex_factory_date,
            itm_freight_responsibility = DBT_INTERNAL_SOURCE.itm_freight_responsibility,
            itm_from_port = DBT_INTERNAL_SOURCE.itm_from_port,
            itm_id = DBT_INTERNAL_SOURCE.itm_id,
            itm_into_store_date = DBT_INTERNAL_SOURCE.itm_into_store_date,
            itm_over_under = DBT_INTERNAL_SOURCE.itm_over_under,
            itm_over_under_trans_id = DBT_INTERNAL_SOURCE.itm_over_under_trans_id,
            itm_status_id = DBT_INTERNAL_SOURCE.itm_status_id,
            goods_ready_no_later_than = DBT_INTERNAL_SOURCE.goods_ready_no_later_than,
            last_shipment_date = DBT_INTERNAL_SOURCE.last_shipment_date,
            invent_trans_id = DBT_INTERNAL_SOURCE.invent_trans_id,
            sink_modified_on = DBT_INTERNAL_SOURCE.sink_modified_on,
            updated_dt = DBT_INTERNAL_SOURCE.updated_dt,
            updated_by = DBT_INTERNAL_SOURCE.updated_by,
            source_system_cd = DBT_INTERNAL_SOURCE.source_system_cd,
            is_deleted = DBT_INTERNAL_SOURCE.is_deleted
      when not matched then insert (pk_hash_sk, date_po_ordered_sk, date_po_expected_sk, employee_sk, location_sk, vendor_sk, item_sk, dataarea_id, voyage_id, voyage_status, purch_id, invent_location_id, order_account, item_id, currency_code, agent_freight_forwarder, from_port, destination_port, journey_template, mode_of_delivery, ship_date, vessel, voyage, actual_days, actual_end_date, estimated_days, ship_activity, ship_estimated_end_date, ship_leg, ship_note, ship_startdate, ship_container_type, estimated_currency, voyage_estimated_cost_amt_local, journey_description, container, container_volume, container_weight, voyage_estimated_cost_amt, itm_arrival_group_id, itm_customs_desc_id, itm_date, itm_ex_factory_date, itm_freight_responsibility, itm_from_port, itm_id, itm_into_store_date, itm_over_under, itm_over_under_trans_id, itm_status_id, goods_ready_no_later_than, last_shipment_date, invent_trans_id, sink_modified_on, created_dt, updated_dt, created_by, updated_by, source_system_cd, is_deleted)
      values (DBT_INTERNAL_SOURCE.pk_hash_sk, DBT_INTERNAL_SOURCE.date_po_ordered_sk, DBT_INTERNAL_SOURCE.date_po_expected_sk, DBT_INTERNAL_SOURCE.employee_sk, DBT_INTERNAL_SOURCE.location_sk, DBT_INTERNAL_SOURCE.vendor_sk, DBT_INTERNAL_SOURCE.item_sk, DBT_INTERNAL_SOURCE.dataarea_id, DBT_INTERNAL_SOURCE.voyage_id, DBT_INTERNAL_SOURCE.voyage_status, DBT_INTERNAL_SOURCE.purch_id, DBT_INTERNAL_SOURCE.invent_location_id, DBT_INTERNAL_SOURCE.order_account, DBT_INTERNAL_SOURCE.item_id, DBT_INTERNAL_SOURCE.currency_code, DBT_INTERNAL_SOURCE.agent_freight_forwarder, DBT_INTERNAL_SOURCE.from_port, DBT_INTERNAL_SOURCE.destination_port, DBT_INTERNAL_SOURCE.journey_template, DBT_INTERNAL_SOURCE.mode_of_delivery, DBT_INTERNAL_SOURCE.ship_date, DBT_INTERNAL_SOURCE.vessel, DBT_INTERNAL_SOURCE.voyage, DBT_INTERNAL_SOURCE.actual_days, DBT_INTERNAL_SOURCE.actual_end_date, DBT_INTERNAL_SOURCE.estimated_days, DBT_INTERNAL_SOURCE.ship_activity, DBT_INTERNAL_SOURCE.ship_estimated_end_date, DBT_INTERNAL_SOURCE.ship_leg, DBT_INTERNAL_SOURCE.ship_note, DBT_INTERNAL_SOURCE.ship_startdate, DBT_INTERNAL_SOURCE.ship_container_type, DBT_INTERNAL_SOURCE.estimated_currency, DBT_INTERNAL_SOURCE.voyage_estimated_cost_amt_local, DBT_INTERNAL_SOURCE.journey_description, DBT_INTERNAL_SOURCE.container, DBT_INTERNAL_SOURCE.container_volume, DBT_INTERNAL_SOURCE.container_weight, DBT_INTERNAL_SOURCE.voyage_estimated_cost_amt, DBT_INTERNAL_SOURCE.itm_arrival_group_id, DBT_INTERNAL_SOURCE.itm_customs_desc_id, DBT_INTERNAL_SOURCE.itm_date, DBT_INTERNAL_SOURCE.itm_ex_factory_date, DBT_INTERNAL_SOURCE.itm_freight_responsibility, DBT_INTERNAL_SOURCE.itm_from_port, DBT_INTERNAL_SOURCE.itm_id, DBT_INTERNAL_SOURCE.itm_into_store_date, DBT_INTERNAL_SOURCE.itm_over_under, DBT_INTERNAL_SOURCE.itm_over_under_trans_id, DBT_INTERNAL_SOURCE.itm_status_id, DBT_INTERNAL_SOURCE.goods_ready_no_later_than, DBT_INTERNAL_SOURCE.last_shipment_date, DBT_INTERNAL_SOURCE.invent_trans_id, DBT_INTERNAL_SOURCE.sink_modified_on, DBT_INTERNAL_SOURCE.created_dt, DBT_INTERNAL_SOURCE.updated_dt, DBT_INTERNAL_SOURCE.created_by, DBT_INTERNAL_SOURCE.updated_by, DBT_INTERNAL_SOURCE.source_system_cd, DBT_INTERNAL_SOURCE.is_deleted)'''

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
# MAGIC CREATE TABLE IF NOT EXISTS lh_cdm_purch.fct_purchase_imports (
# MAGIC           pk_hash_sk STRING,
# MAGIC           date_po_ordered_sk BIGINT,
# MAGIC           date_po_expected_sk BIGINT,
# MAGIC           employee_sk BIGINT,
# MAGIC           location_sk BIGINT,
# MAGIC           vendor_sk BIGINT,
# MAGIC           item_sk BIGINT,
# MAGIC           dataarea_id STRING,
# MAGIC           voyage_id STRING,
# MAGIC           voyage_status STRING,
# MAGIC           purch_id STRING,
# MAGIC           invent_location_id STRING,
# MAGIC           order_account STRING,
# MAGIC           item_id STRING,
# MAGIC           currency_code STRING,
# MAGIC           agent_freight_forwarder STRING,
# MAGIC           from_port STRING,
# MAGIC           destination_port STRING,
# MAGIC           journey_template STRING,
# MAGIC           mode_of_delivery STRING,
# MAGIC           ship_date TIMESTAMP,
# MAGIC           vessel STRING,
# MAGIC           voyage STRING,
# MAGIC           actual_days BIGINT,
# MAGIC           actual_end_date TIMESTAMP,
# MAGIC           estimated_days BIGINT,
# MAGIC           ship_activity STRING,
# MAGIC           ship_estimated_end_date TIMESTAMP,
# MAGIC           ship_leg STRING,
# MAGIC           ship_note STRING,
# MAGIC           ship_startdate TIMESTAMP,
# MAGIC           ship_container_type STRING,
# MAGIC           estimated_currency STRING,
# MAGIC           voyage_estimated_cost_amt_local DECIMAL(38,6),
# MAGIC           journey_description STRING,
# MAGIC           container STRING,
# MAGIC           container_volume DECIMAL(38,6),
# MAGIC           container_weight DECIMAL(38,12),
# MAGIC           voyage_estimated_cost_amt DECIMAL(38,6),
# MAGIC           itm_arrival_group_id STRING,
# MAGIC           itm_customs_desc_id STRING,
# MAGIC           itm_date TIMESTAMP,
# MAGIC           itm_ex_factory_date TIMESTAMP,
# MAGIC           itm_freight_responsibility BIGINT,
# MAGIC           itm_from_port STRING,
# MAGIC           itm_id STRING,
# MAGIC           itm_into_store_date TIMESTAMP,
# MAGIC           itm_over_under BIGINT,
# MAGIC           itm_over_under_trans_id STRING,
# MAGIC           itm_status_id STRING,
# MAGIC           goods_ready_no_later_than TIMESTAMP,
# MAGIC           last_shipment_date TIMESTAMP,
# MAGIC           invent_trans_id STRING,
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
# MAGIC     create or replace temporary view fct_purchase_imports__dbt_tmp as
# MAGIC WITH itmtable AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_d365.itmtable
# MAGIC     WHERE dataareaid IN (1000, 2000)
# MAGIC ),
# MAGIC itmline AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_d365.itmline
# MAGIC     WHERE dataareaid IN (1000, 2000)
# MAGIC ),
# MAGIC purchtable AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_d365.purchtable
# MAGIC     WHERE dataareaid IN (1000, 2000)
# MAGIC ),
# MAGIC purchline AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_d365.purchline
# MAGIC     WHERE dataareaid IN (1000, 2000)
# MAGIC ),
# MAGIC itmcontaineractivitytable AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_d365.itmcontaineractivitytable
# MAGIC     WHERE dataareaid IN (1000, 2000)
# MAGIC ),
# MAGIC itmcontainertable AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_d365.itmcontainertable
# MAGIC     WHERE dataareaid IN (1000, 2000)
# MAGIC ),
# MAGIC itmcosttrans AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_d365.itmcosttrans
# MAGIC     WHERE dataareaid IN (1000, 2000)
# MAGIC ),
# MAGIC itmjourneytable AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_d365.itmjourneytable
# MAGIC     WHERE dataareaid IN (1000, 2000)
# MAGIC ),
# MAGIC metpurchtable AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_d365.metpurchtable
# MAGIC     WHERE dataareaid IN (1000, 2000)
# MAGIC ),
# MAGIC dim_location AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_cdm_cmn.dim_location
# MAGIC     WHERE active_flag = 'Y'
# MAGIC ),
# MAGIC dim_employee AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_cdm_cmn.dim_employee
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
# MAGIC         SHA2(CONCAT(COALESCE(CAST(it.dataareaid AS STRING), '_null'), '||', COALESCE(CAST(it.shipid AS STRING), '_null'), '||', COALESCE(CAST(pt.purchid AS STRING), '_null'), '||', COALESCE(CAST(pt.inventlocationid AS STRING), '_null'), '||', COALESCE(CAST(pl.itemid AS STRING), '_null')), 256) AS pk_hash_sk,
# MAGIC         CASE 
# MAGIC         WHEN pt.createddatetime IS NULL THEN 19000101
# MAGIC         ELSE CAST(DATE_FORMAT(pt.createddatetime, 'yyyyMMdd') AS INT)
# MAGIC     END AS date_po_ordered_sk,
# MAGIC         CASE 
# MAGIC         WHEN pt.deliverydate IS NULL THEN 19000101
# MAGIC         ELSE CAST(DATE_FORMAT(pt.deliverydate, 'yyyyMMdd') AS INT)
# MAGIC     END AS date_po_expected_sk,
# MAGIC         COALESCE(de.employee_sk, -1) AS employee_sk,
# MAGIC         COALESCE(dl.location_sk, -1) AS location_sk,
# MAGIC         COALESCE(dv.vendor_sk, -1) AS vendor_sk,
# MAGIC         COALESCE(di.item_sk, -1) AS item_sk,
# MAGIC         it.dataareaid AS dataarea_id,
# MAGIC         it.shipid AS voyage_id,
# MAGIC         it.shipstatusid AS voyage_status,
# MAGIC         pt.purchid AS purch_id,
# MAGIC         pt.inventlocationid AS invent_location_id,
# MAGIC         pt.orderaccount AS order_account,
# MAGIC         pl.itemid AS item_id,
# MAGIC         pt.currencycode AS currency_code,
# MAGIC         it.shiplocalforwarder AS agent_freight_forwarder,
# MAGIC         it.shipfromport AS from_port,
# MAGIC         it.shiptoport AS destination_port,
# MAGIC         it.shipjourneyid AS journey_template,
# MAGIC         it.dlvmodeid AS mode_of_delivery,
# MAGIC         it.shipdate AS ship_date,
# MAGIC         it.shipvesselid AS vessel,
# MAGIC         it.shipvoyage AS voyage,
# MAGIC         icat.shipactualdays AS actual_days,
# MAGIC         icat.actualenddate AS actual_end_date,
# MAGIC         DATEDIFF(DAY, icat.esimateddate, icat.startdate) AS estimated_days,
# MAGIC         icat.shipactivityid AS ship_activity,
# MAGIC         icat.esimateddate AS ship_estimated_end_date,
# MAGIC         icat.shiplegid AS ship_leg,
# MAGIC         icat.notes AS ship_note,
# MAGIC         icat.startdate AS ship_startdate,
# MAGIC         icont.shipcontainertypeid AS ship_container_type,
# MAGIC         icost.estimatedcurrency AS estimated_currency,
# MAGIC         icost.shipestimatedcost AS voyage_estimated_cost_amt_local,
# MAGIC         ijt.description AS journey_description,
# MAGIC         itl.shipcontainerid AS container,
# MAGIC         itl.volume AS container_volume,
# MAGIC         itl.weight AS container_weight,
# MAGIC         itl.lineamountmst AS voyage_estimated_cost_amt,
# MAGIC         pl.itmarrivalgroupid AS itm_arrival_group_id,
# MAGIC         pl.itmcustomsdescid AS itm_customs_desc_id,
# MAGIC         pl.itmdate AS itm_date,
# MAGIC         pl.itmexfactorydate AS itm_ex_factory_date,
# MAGIC         pl.itmfreightresponsibility AS itm_freight_responsibility,
# MAGIC         pl.itmfromport AS itm_from_port,
# MAGIC         pl.itmid AS itm_id,
# MAGIC         pl.itmintostoredate AS itm_into_store_date,
# MAGIC         pl.itmoverunder AS itm_over_under,
# MAGIC         pl.itmoverundertransid AS itm_over_under_trans_id,
# MAGIC         pl.itmstatusid AS itm_status_id,
# MAGIC         mpt.poimpgoodsreadynoltrthandate AS goods_ready_no_later_than,
# MAGIC         mpt.poimplastshipdate AS last_shipment_date,
# MAGIC         itl.inventtransid AS invent_trans_id,
# MAGIC         GREATEST(
# MAGIC             COALESCE(it.sinkmodifiedon, TIMESTAMP('1900-01-01')),
# MAGIC             COALESCE(itl.sinkmodifiedon, TIMESTAMP('1900-01-01')),
# MAGIC             COALESCE(pt.sinkmodifiedon, TIMESTAMP('1900-01-01')),
# MAGIC             COALESCE(pl.sinkmodifiedon, TIMESTAMP('1900-01-01')),
# MAGIC             COALESCE(icat.sinkmodifiedon, TIMESTAMP('1900-01-01')),
# MAGIC             COALESCE(icont.sinkmodifiedon, TIMESTAMP('1900-01-01')),
# MAGIC             COALESCE(icost.sinkmodifiedon, TIMESTAMP('1900-01-01')),
# MAGIC             COALESCE(ijt.sinkmodifiedon, TIMESTAMP('1900-01-01')),
# MAGIC             COALESCE(mpt.sinkmodifiedon, TIMESTAMP('1900-01-01'))
# MAGIC         ) AS sink_modified_on,
# MAGIC         CURRENT_TIMESTAMP() AS created_dt,
# MAGIC         CURRENT_TIMESTAMP() AS updated_dt,
# MAGIC         'MANUAL' AS created_by,
# MAGIC         'MANUAL' AS updated_by,
# MAGIC         20 AS source_system_cd,
# MAGIC         (COALESCE(it.isdelete, false) OR COALESCE(itl.isdelete, false)) AS is_deleted
# MAGIC     FROM itmtable it
# MAGIC     JOIN itmline itl 
# MAGIC         ON it.shipid = itl.shipid
# MAGIC     LEFT JOIN purchtable pt 
# MAGIC         ON pt.purchid = itl.transrefid
# MAGIC     LEFT JOIN purchline pl 
# MAGIC         ON itl.inventtransid = pl.inventtransid
# MAGIC         AND itl.transrefid = pl.purchid
# MAGIC         AND itl.dataareaid = pt.dataareaid
# MAGIC     LEFT JOIN itmcontaineractivitytable icat 
# MAGIC         ON itl.shipid = icat.shipid
# MAGIC         AND itl.transtype = 2
# MAGIC         AND icat.actualenddate IS NULL
# MAGIC         AND icat.dataareaid = pt.dataareaid
# MAGIC     LEFT JOIN itmcontainertable icont 
# MAGIC         ON icat.shipcontainerid = icont.shipcontainerid
# MAGIC         AND icont.dataareaid = pt.dataareaid
# MAGIC     LEFT JOIN itmcosttrans icost 
# MAGIC         ON icost.dataareaid = pt.dataareaid
# MAGIC         AND icost.transrecid = pt.recid
# MAGIC         AND icost.tableid = pt.tableid
# MAGIC     LEFT JOIN itmjourneytable ijt 
# MAGIC         ON ijt.journeyid = it.shipjourneyid
# MAGIC         AND ijt.dataareaid = pt.dataareaid
# MAGIC     LEFT JOIN metpurchtable mpt 
# MAGIC         ON mpt.purchtable = pt.recid
# MAGIC     LEFT JOIN dim_location dl 
# MAGIC         ON dl.branch_num = pt.inventlocationid
# MAGIC     LEFT JOIN dim_employee de 
# MAGIC         ON de.employee_cd = CONCAT(
# MAGIC             dl.bus_pillar_cd,
# MAGIC             dl.branch_num,
# MAGIC             pt.itembuyergroupid
# MAGIC         )
# MAGIC     LEFT JOIN dim_vendor dv 
# MAGIC         ON dv.supplier_cd = pt.orderaccount
# MAGIC         AND dv.assigned_wh = pt.inventlocationid
# MAGIC     LEFT JOIN dim_item di 
# MAGIC         ON di.product_cd = pl.itemid
# MAGIC         AND di.brch_num = pt.inventlocationid
# MAGIC         --AND di.dataareaid = pt.dataareaid
# MAGIC         AND di.source_system_cd IN (1, 20)
# MAGIC     WHERE IFNULL(it.shipid, '') <> ''
# MAGIC         AND IFNULL(itl.transrefid, '') <> ''
# MAGIC )
# MAGIC SELECT *
# MAGIC FROM final
# MAGIC WHERE sink_modified_on >= COALESCE((SELECT DATE_SUB(MAX(sink_modified_on), 1) FROM lh_cdm_purch.fct_purchase_imports), '1900-01-01')

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC   merge into lh_cdm_purch.fct_purchase_imports as DBT_INTERNAL_DEST
# MAGIC       using fct_purchase_imports__dbt_tmp as DBT_INTERNAL_SOURCE
# MAGIC       on 
# MAGIC               DBT_INTERNAL_SOURCE.pk_hash_sk = DBT_INTERNAL_DEST.pk_hash_sk
# MAGIC       when matched then update set
# MAGIC             pk_hash_sk = DBT_INTERNAL_SOURCE.pk_hash_sk,
# MAGIC             date_po_ordered_sk = DBT_INTERNAL_SOURCE.date_po_ordered_sk,
# MAGIC             date_po_expected_sk = DBT_INTERNAL_SOURCE.date_po_expected_sk,
# MAGIC             employee_sk = DBT_INTERNAL_SOURCE.employee_sk,
# MAGIC             location_sk = DBT_INTERNAL_SOURCE.location_sk,
# MAGIC             vendor_sk = DBT_INTERNAL_SOURCE.vendor_sk,
# MAGIC             item_sk = DBT_INTERNAL_SOURCE.item_sk,
# MAGIC             dataarea_id = DBT_INTERNAL_SOURCE.dataarea_id,
# MAGIC             voyage_id = DBT_INTERNAL_SOURCE.voyage_id,
# MAGIC             voyage_status = DBT_INTERNAL_SOURCE.voyage_status,
# MAGIC             purch_id = DBT_INTERNAL_SOURCE.purch_id,
# MAGIC             invent_location_id = DBT_INTERNAL_SOURCE.invent_location_id,
# MAGIC             order_account = DBT_INTERNAL_SOURCE.order_account,
# MAGIC             item_id = DBT_INTERNAL_SOURCE.item_id,
# MAGIC             currency_code = DBT_INTERNAL_SOURCE.currency_code,
# MAGIC             agent_freight_forwarder = DBT_INTERNAL_SOURCE.agent_freight_forwarder,
# MAGIC             from_port = DBT_INTERNAL_SOURCE.from_port,
# MAGIC             destination_port = DBT_INTERNAL_SOURCE.destination_port,
# MAGIC             journey_template = DBT_INTERNAL_SOURCE.journey_template,
# MAGIC             mode_of_delivery = DBT_INTERNAL_SOURCE.mode_of_delivery,
# MAGIC             ship_date = DBT_INTERNAL_SOURCE.ship_date,
# MAGIC             vessel = DBT_INTERNAL_SOURCE.vessel,
# MAGIC             voyage = DBT_INTERNAL_SOURCE.voyage,
# MAGIC             actual_days = DBT_INTERNAL_SOURCE.actual_days,
# MAGIC             actual_end_date = DBT_INTERNAL_SOURCE.actual_end_date,
# MAGIC             estimated_days = DBT_INTERNAL_SOURCE.estimated_days,
# MAGIC             ship_activity = DBT_INTERNAL_SOURCE.ship_activity,
# MAGIC             ship_estimated_end_date = DBT_INTERNAL_SOURCE.ship_estimated_end_date,
# MAGIC             ship_leg = DBT_INTERNAL_SOURCE.ship_leg,
# MAGIC             ship_note = DBT_INTERNAL_SOURCE.ship_note,
# MAGIC             ship_startdate = DBT_INTERNAL_SOURCE.ship_startdate,
# MAGIC             ship_container_type = DBT_INTERNAL_SOURCE.ship_container_type,
# MAGIC             estimated_currency = DBT_INTERNAL_SOURCE.estimated_currency,
# MAGIC             voyage_estimated_cost_amt_local = DBT_INTERNAL_SOURCE.voyage_estimated_cost_amt_local,
# MAGIC             journey_description = DBT_INTERNAL_SOURCE.journey_description,
# MAGIC             container = DBT_INTERNAL_SOURCE.container,
# MAGIC             container_volume = DBT_INTERNAL_SOURCE.container_volume,
# MAGIC             container_weight = DBT_INTERNAL_SOURCE.container_weight,
# MAGIC             voyage_estimated_cost_amt = DBT_INTERNAL_SOURCE.voyage_estimated_cost_amt,
# MAGIC             itm_arrival_group_id = DBT_INTERNAL_SOURCE.itm_arrival_group_id,
# MAGIC             itm_customs_desc_id = DBT_INTERNAL_SOURCE.itm_customs_desc_id,
# MAGIC             itm_date = DBT_INTERNAL_SOURCE.itm_date,
# MAGIC             itm_ex_factory_date = DBT_INTERNAL_SOURCE.itm_ex_factory_date,
# MAGIC             itm_freight_responsibility = DBT_INTERNAL_SOURCE.itm_freight_responsibility,
# MAGIC             itm_from_port = DBT_INTERNAL_SOURCE.itm_from_port,
# MAGIC             itm_id = DBT_INTERNAL_SOURCE.itm_id,
# MAGIC             itm_into_store_date = DBT_INTERNAL_SOURCE.itm_into_store_date,
# MAGIC             itm_over_under = DBT_INTERNAL_SOURCE.itm_over_under,
# MAGIC             itm_over_under_trans_id = DBT_INTERNAL_SOURCE.itm_over_under_trans_id,
# MAGIC             itm_status_id = DBT_INTERNAL_SOURCE.itm_status_id,
# MAGIC             goods_ready_no_later_than = DBT_INTERNAL_SOURCE.goods_ready_no_later_than,
# MAGIC             last_shipment_date = DBT_INTERNAL_SOURCE.last_shipment_date,
# MAGIC             invent_trans_id = DBT_INTERNAL_SOURCE.invent_trans_id,
# MAGIC             sink_modified_on = DBT_INTERNAL_SOURCE.sink_modified_on,
# MAGIC             updated_dt = DBT_INTERNAL_SOURCE.updated_dt,
# MAGIC             updated_by = DBT_INTERNAL_SOURCE.updated_by,
# MAGIC             source_system_cd = DBT_INTERNAL_SOURCE.source_system_cd,
# MAGIC             is_deleted = DBT_INTERNAL_SOURCE.is_deleted
# MAGIC       when not matched then insert (pk_hash_sk, date_po_ordered_sk, date_po_expected_sk, employee_sk, location_sk, vendor_sk, item_sk, dataarea_id, voyage_id, voyage_status, purch_id, invent_location_id, order_account, item_id, currency_code, agent_freight_forwarder, from_port, destination_port, journey_template, mode_of_delivery, ship_date, vessel, voyage, actual_days, actual_end_date, estimated_days, ship_activity, ship_estimated_end_date, ship_leg, ship_note, ship_startdate, ship_container_type, estimated_currency, voyage_estimated_cost_amt_local, journey_description, container, container_volume, container_weight, voyage_estimated_cost_amt, itm_arrival_group_id, itm_customs_desc_id, itm_date, itm_ex_factory_date, itm_freight_responsibility, itm_from_port, itm_id, itm_into_store_date, itm_over_under, itm_over_under_trans_id, itm_status_id, goods_ready_no_later_than, last_shipment_date, invent_trans_id, sink_modified_on, created_dt, updated_dt, created_by, updated_by, source_system_cd, is_deleted)
# MAGIC       values (DBT_INTERNAL_SOURCE.pk_hash_sk, DBT_INTERNAL_SOURCE.date_po_ordered_sk, DBT_INTERNAL_SOURCE.date_po_expected_sk, DBT_INTERNAL_SOURCE.employee_sk, DBT_INTERNAL_SOURCE.location_sk, DBT_INTERNAL_SOURCE.vendor_sk, DBT_INTERNAL_SOURCE.item_sk, DBT_INTERNAL_SOURCE.dataarea_id, DBT_INTERNAL_SOURCE.voyage_id, DBT_INTERNAL_SOURCE.voyage_status, DBT_INTERNAL_SOURCE.purch_id, DBT_INTERNAL_SOURCE.invent_location_id, DBT_INTERNAL_SOURCE.order_account, DBT_INTERNAL_SOURCE.item_id, DBT_INTERNAL_SOURCE.currency_code, DBT_INTERNAL_SOURCE.agent_freight_forwarder, DBT_INTERNAL_SOURCE.from_port, DBT_INTERNAL_SOURCE.destination_port, DBT_INTERNAL_SOURCE.journey_template, DBT_INTERNAL_SOURCE.mode_of_delivery, DBT_INTERNAL_SOURCE.ship_date, DBT_INTERNAL_SOURCE.vessel, DBT_INTERNAL_SOURCE.voyage, DBT_INTERNAL_SOURCE.actual_days, DBT_INTERNAL_SOURCE.actual_end_date, DBT_INTERNAL_SOURCE.estimated_days, DBT_INTERNAL_SOURCE.ship_activity, DBT_INTERNAL_SOURCE.ship_estimated_end_date, DBT_INTERNAL_SOURCE.ship_leg, DBT_INTERNAL_SOURCE.ship_note, DBT_INTERNAL_SOURCE.ship_startdate, DBT_INTERNAL_SOURCE.ship_container_type, DBT_INTERNAL_SOURCE.estimated_currency, DBT_INTERNAL_SOURCE.voyage_estimated_cost_amt_local, DBT_INTERNAL_SOURCE.journey_description, DBT_INTERNAL_SOURCE.container, DBT_INTERNAL_SOURCE.container_volume, DBT_INTERNAL_SOURCE.container_weight, DBT_INTERNAL_SOURCE.voyage_estimated_cost_amt, DBT_INTERNAL_SOURCE.itm_arrival_group_id, DBT_INTERNAL_SOURCE.itm_customs_desc_id, DBT_INTERNAL_SOURCE.itm_date, DBT_INTERNAL_SOURCE.itm_ex_factory_date, DBT_INTERNAL_SOURCE.itm_freight_responsibility, DBT_INTERNAL_SOURCE.itm_from_port, DBT_INTERNAL_SOURCE.itm_id, DBT_INTERNAL_SOURCE.itm_into_store_date, DBT_INTERNAL_SOURCE.itm_over_under, DBT_INTERNAL_SOURCE.itm_over_under_trans_id, DBT_INTERNAL_SOURCE.itm_status_id, DBT_INTERNAL_SOURCE.goods_ready_no_later_than, DBT_INTERNAL_SOURCE.last_shipment_date, DBT_INTERNAL_SOURCE.invent_trans_id, DBT_INTERNAL_SOURCE.sink_modified_on, DBT_INTERNAL_SOURCE.created_dt, DBT_INTERNAL_SOURCE.updated_dt, DBT_INTERNAL_SOURCE.created_by, DBT_INTERNAL_SOURCE.updated_by, DBT_INTERNAL_SOURCE.source_system_cd, DBT_INTERNAL_SOURCE.is_deleted)

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }
