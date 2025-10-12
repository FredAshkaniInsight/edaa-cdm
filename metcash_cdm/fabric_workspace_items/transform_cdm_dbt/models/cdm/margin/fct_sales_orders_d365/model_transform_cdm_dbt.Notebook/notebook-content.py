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
CREATE TABLE IF NOT EXISTS lh_cdm_margin.fct_sales_orders_d365 (
          pk_hash_sk string,
          date_sk int,
          location_sk bigint,
          customer_sk bigint,
          item_sk bigint,
          vendor_sk bigint,
          data_area_id string,
          sales_id string,
          order_number_line decimal(38,16),
          invent_trans_id string,
          sales_origin_id string,
          inter_company_order bigint,
          currency_code string,
          order_processing_status string,
          sales_status string,
          cust_account string,
          customer_ref string,
          invoice_account string,
          category_code bigint,
          sales_unit string,
          item_substitute_flag string,
          substitution_code bigint,
          is_bonus_item string,
          broken_case_flag string,
          qty_ordered decimal(38,6),
          sold_units_sales_order decimal(38,6),
          ordered_qty_in_sales_unit decimal(38,6),
          unit_price decimal(38,6),
          order_line_amount decimal(38,6),
          line_charge decimal(38,6),
          header_line_charges decimal(38,6),
          case_inventory_price_including_duty decimal(38,6),
          sales_unit_weight decimal(38,12),
          met_route string,
          met_route_stop bigint,
          transfer_order_number string,
          met_credit_check_sales_order bigint,
          met_sales_order_type string,
          event_id string,
          sales_responsible_id string,
          sales_rep_name string,
          sales_name string,
          sales_created_date_time timestamp,
          sales_modified_date_time timestamp,
          receipt_date_requested timestamp,
          receipt_date_confirmed timestamp,
          shipping_date_requested timestamp,
          shipping_date_confirmed timestamp,
          sales_created_by string,
          sales_modified_by string,
          sink_modified_on timestamp,
          created_dt timestamp,
          updated_dt timestamp,
          created_by string,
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
    create or replace temporary view fct_sales_orders_d365__dbt_tmp as
WITH salestable AS (
    SELECT *
    FROM lh_sc_d365.salestable
),
salesline AS (
    SELECT *
    FROM lh_sc_d365.salesline
),
metsalesline AS (
    SELECT *
    FROM lh_sc_d365.metsalesline
),
metsalestable AS (
    SELECT *
    FROM lh_sc_d365.metsalestable
),
logisticspostaladdress AS (
    SELECT *
    FROM lh_sc_d365.logisticspostaladdress
),
mcrreturnsalestable AS (
    SELECT *
    FROM lh_sc_d365.mcrreturnsalestable
),
inventdim AS (
    SELECT *
    FROM lh_sc_d365.inventdim
),
hcmworker AS (
    SELECT *
    FROM lh_sc_d365.hcmworker
),
dirpartytable AS (
    SELECT *
    FROM lh_sc_d365.dirpartytable
),
retailsalesline AS (
    SELECT *
    FROM lh_sc_d365.retailsalesline
),
globaloptionsetmetadata AS (
    SELECT *
    FROM lh_sc_d365.globaloptionsetmetadata
),
markuptrans AS (
    SELECT *
    FROM lh_sc_d365.markuptrans
),
dim_location AS (
    SELECT *
    FROM lh_cdm_cmn.dim_location
    WHERE active_flag = 'Y'
),
dim_customer AS (
    SELECT *
    FROM lh_cdm_cmn.dim_customer
    WHERE active_flag = 'Y'
),
dim_item AS (
    SELECT *
    FROM lh_cdm_cmn.dim_item
    WHERE active_flag = 'Y'
),
dim_vendor AS (
    SELECT *
    FROM lh_cdm_cmn.dim_vendor
    WHERE active_flag = 'Y'
),
final AS (
    SELECT
        SHA2(CONCAT(COALESCE(CAST(st.dataareaid AS STRING), '_null'), '||', COALESCE(CAST(sl.inventtransid AS STRING), '_null')), 256) AS pk_hash_sk,
        -- Surrogate Keys
        CASE 
        WHEN st.createddatetime IS NULL THEN 19000101
        ELSE CAST(DATE_FORMAT(st.createddatetime, 'yyyyMMdd') AS INT)
    END AS date_sk,
        COALESCE(dl.location_sk, -1) AS location_sk,
        COALESCE(dc.customer_sk, -1) AS customer_sk,
        COALESCE(di.item_sk, -1) AS item_sk,
        COALESCE(dv.vendor_sk, -1) AS vendor_sk,
        -- Keys
        st.dataareaid AS data_area_id,
        st.salesid AS sales_id,
        sl.linenum AS order_number_line,
        sl.inventtransid AS invent_trans_id,
        -- Order Fields
        st.salesoriginid AS sales_origin_id,
        st.intercompanyorder AS inter_company_order,
        st.currencycode AS currency_code,
        COALESCE(gom_orderprocessingstatus.LocalizedLabel, 'Unknown') AS order_processing_status,
        COALESCE(gom_salesstatus.LocalizedLabel, 'Unknown') AS sales_status,
        st.custaccount AS cust_account,
        st.customerref AS customer_ref,
        st.invoiceaccount AS invoice_account,
        sl.salescategory AS category_code,
        sl.salesunit AS sales_unit,
        CASE WHEN msl.substitutioncode = 0 THEN 'N'
             ELSE 'Y'
        END AS item_substitute_flag,
        msl.substitutioncode AS substitution_code,
        CASE WHEN sl.isfreeitemline = 0 THEN 'N'
             WHEN sl.isfreeitemline = 1 THEN 'Y'
        END AS is_bonus_item,
        CASE WHEN sl.metbrokencaseforclaims = 0 THEN 'N'
             ELSE 'Y'
        END AS broken_case_flag,
        sl.qtyordered AS qty_ordered,
        sl.salesqty AS sold_units_sales_order,
        CASE WHEN sl.pdscwqty = 0 THEN sl.salesqty
             ELSE sl.pdscwqty
        END AS ordered_qty_in_sales_unit,
        sl.salesprice AS unit_price,
        sl.lineamount AS order_line_amount,
        COALESCE((SELECT SUM(value)
         FROM markuptrans mt
         WHERE mt.transtableid = sl.tableid
           AND mt.transrecid = sl.recid
           AND mt.dataareaid = sl.dataareaid), 0) AS line_charge,
        COALESCE((SELECT SUM(value)
         FROM markuptrans mt
         WHERE mt.transtableid = st.tableid
           AND mt.transrecid = st.recid
           AND mt.dataareaid = st.dataareaid), 0) AS header_line_charges,
        msl.valueofduty AS case_inventory_price_including_duty,
        msl.salesunitweight AS sales_unit_weight,
        st.metroute AS met_route,
        st.metroutestopnum AS met_route_stop,
        msl.transferordernumber AS transfer_order_number,
        st.metcreditchecksalesorder AS met_credit_check_sales_order,
        st.metsalesordertype AS met_sales_order_type,
        mst.eventid AS event_id,
        hw.personnelnumber AS sales_responsible_id,
        dpt.name AS sales_rep_name,
        st.salesname AS sales_name,
        -- Dates
        st.createddatetime AS sales_created_date_time,
        st.modifieddatetime AS sales_modified_date_time,
        st.receiptdaterequested AS receipt_date_requested,
        st.receiptdateconfirmed AS receipt_date_confirmed,
        st.shippingdaterequested AS shipping_date_requested,
        st.shippingdateconfirmed AS shipping_date_confirmed,
        -- User Tracking
        st.createdby AS sales_created_by,
        st.modifiedby AS sales_modified_by,
        -- Metadata
        GREATEST(
            COALESCE(st.sinkmodifiedon, TIMESTAMP('1900-01-01')),
            COALESCE(sl.sinkmodifiedon, TIMESTAMP('1900-01-01')),
            COALESCE(msl.sinkmodifiedon, TIMESTAMP('1900-01-01')),
            COALESCE(mst.sinkmodifiedon, TIMESTAMP('1900-01-01')),
            COALESCE(lpa.sinkmodifiedon, TIMESTAMP('1900-01-01')),
            COALESCE(mrst.sinkmodifiedon, TIMESTAMP('1900-01-01')),
            COALESCE(idm.sinkmodifiedon, TIMESTAMP('1900-01-01')),
            COALESCE(hw.sinkmodifiedon, TIMESTAMP('1900-01-01')),
            COALESCE(dpt.sinkmodifiedon, TIMESTAMP('1900-01-01')),
            COALESCE(rsl.sinkmodifiedon, TIMESTAMP('1900-01-01'))
        ) AS sink_modified_on,
        CURRENT_TIMESTAMP() AS created_dt,
        CURRENT_TIMESTAMP() AS updated_dt,
        'MANUAL' AS created_by,
        'MANUAL' AS updated_by,
        20 AS source_system_cd
    FROM salestable st
    JOIN salesline sl
        ON sl.salesid = st.salesid
        AND sl.dataareaid = st.dataareaid
    JOIN metsalesline msl
        ON msl.salesline = sl.recid
        AND msl.dataareaid = sl.dataareaid
    JOIN metsalestable mst
        ON mst.salestable = st.recid
        AND mst.dataareaid = st.dataareaid
    LEFT JOIN logisticspostaladdress lpa
        ON st.deliverypostaladdress = lpa.recid
    LEFT JOIN mcrreturnsalestable mrst
        ON mrst.salestable = st.recid
    LEFT JOIN inventdim idm
        ON sl.inventdimid = idm.inventdimid
    LEFT JOIN hcmworker hw
        ON hw.recid = st.workersalesresponsible
    LEFT JOIN dirpartytable dpt
        ON dpt.recid = hw.person
    LEFT JOIN retailsalesline rsl
        ON rsl.salesline = sl.recid
    LEFT JOIN globaloptionsetmetadata gom_salesstatus
        ON gom_salesstatus.entityname = 'salestable'
        AND gom_salesstatus.optionsetname = 'salesstatus'
        AND gom_salesstatus.option = st.salesstatus
    LEFT JOIN globaloptionsetmetadata gom_salestype
        ON gom_salestype.entityname = 'salestable'
        AND gom_salestype.optionsetname = 'salestype'
        AND gom_salestype.option = st.salestype
    LEFT JOIN globaloptionsetmetadata gom_orderprocessingstatus
        ON gom_orderprocessingstatus.entityname = 'metsalestable'
        AND gom_orderprocessingstatus.optionsetname = 'orderprocessingstatus'
        AND gom_orderprocessingstatus.option = mst.orderprocessingstatus
    LEFT JOIN dim_location dl
        ON dl.branch_num = st.inventlocationid
        AND dl.dataarea_id = st.dataareaid
    LEFT JOIN dim_customer dc
        ON dc.customer_cd = st.custaccount
        AND dc.warehouse = st.inventlocationid
        AND dc.dataareaid = st.dataareaid
    LEFT JOIN dim_item di
        ON di.product_cd = sl.itemid
        AND di.brch_num = st.inventlocationid
        AND di.source_system_cd IN (1, 20)
    LEFT JOIN dim_vendor dv
        ON dv.supplier_cd = sl.sourcingvendaccount
        AND dv.assigned_wh = st.inventlocationid
    WHERE st.dataareaid IN ('1000', '2000')
        AND st.salestype = 3  -- Sales orders only
        AND st.metsalesordertype IS NOT NULL -- No missing order types
        AND st.metsalesordertype NOT IN ('CHARGE THROUGH', '') -- No charge through orders
)
SELECT *
FROM final
WHERE sink_modified_on >= COALESCE((SELECT DATE_SUB(MAX(sink_modified_on), 1) FROM lh_cdm_margin.fct_sales_orders_d365), '1900-01-01')'''

for s in sql.split(';\n'):
    spark.sql(s)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


sql = '''
  merge into lh_cdm_margin.fct_sales_orders_d365 as DBT_INTERNAL_DEST
      using fct_sales_orders_d365__dbt_tmp as DBT_INTERNAL_SOURCE
      on 
              DBT_INTERNAL_SOURCE.pk_hash_sk = DBT_INTERNAL_DEST.pk_hash_sk
      when matched then update set
            pk_hash_sk = DBT_INTERNAL_SOURCE.pk_hash_sk,
            date_sk = DBT_INTERNAL_SOURCE.date_sk,
            location_sk = DBT_INTERNAL_SOURCE.location_sk,
            customer_sk = DBT_INTERNAL_SOURCE.customer_sk,
            item_sk = DBT_INTERNAL_SOURCE.item_sk,
            vendor_sk = DBT_INTERNAL_SOURCE.vendor_sk,
            data_area_id = DBT_INTERNAL_SOURCE.data_area_id,
            sales_id = DBT_INTERNAL_SOURCE.sales_id,
            order_number_line = DBT_INTERNAL_SOURCE.order_number_line,
            invent_trans_id = DBT_INTERNAL_SOURCE.invent_trans_id,
            sales_origin_id = DBT_INTERNAL_SOURCE.sales_origin_id,
            inter_company_order = DBT_INTERNAL_SOURCE.inter_company_order,
            currency_code = DBT_INTERNAL_SOURCE.currency_code,
            order_processing_status = DBT_INTERNAL_SOURCE.order_processing_status,
            sales_status = DBT_INTERNAL_SOURCE.sales_status,
            cust_account = DBT_INTERNAL_SOURCE.cust_account,
            customer_ref = DBT_INTERNAL_SOURCE.customer_ref,
            invoice_account = DBT_INTERNAL_SOURCE.invoice_account,
            category_code = DBT_INTERNAL_SOURCE.category_code,
            sales_unit = DBT_INTERNAL_SOURCE.sales_unit,
            item_substitute_flag = DBT_INTERNAL_SOURCE.item_substitute_flag,
            substitution_code = DBT_INTERNAL_SOURCE.substitution_code,
            is_bonus_item = DBT_INTERNAL_SOURCE.is_bonus_item,
            broken_case_flag = DBT_INTERNAL_SOURCE.broken_case_flag,
            qty_ordered = DBT_INTERNAL_SOURCE.qty_ordered,
            sold_units_sales_order = DBT_INTERNAL_SOURCE.sold_units_sales_order,
            ordered_qty_in_sales_unit = DBT_INTERNAL_SOURCE.ordered_qty_in_sales_unit,
            unit_price = DBT_INTERNAL_SOURCE.unit_price,
            order_line_amount = DBT_INTERNAL_SOURCE.order_line_amount,
            line_charge = DBT_INTERNAL_SOURCE.line_charge,
            header_line_charges = DBT_INTERNAL_SOURCE.header_line_charges,
            case_inventory_price_including_duty = DBT_INTERNAL_SOURCE.case_inventory_price_including_duty,
            sales_unit_weight = DBT_INTERNAL_SOURCE.sales_unit_weight,
            met_route = DBT_INTERNAL_SOURCE.met_route,
            met_route_stop = DBT_INTERNAL_SOURCE.met_route_stop,
            transfer_order_number = DBT_INTERNAL_SOURCE.transfer_order_number,
            met_credit_check_sales_order = DBT_INTERNAL_SOURCE.met_credit_check_sales_order,
            met_sales_order_type = DBT_INTERNAL_SOURCE.met_sales_order_type,
            event_id = DBT_INTERNAL_SOURCE.event_id,
            sales_responsible_id = DBT_INTERNAL_SOURCE.sales_responsible_id,
            sales_rep_name = DBT_INTERNAL_SOURCE.sales_rep_name,
            sales_name = DBT_INTERNAL_SOURCE.sales_name,
            sales_created_date_time = DBT_INTERNAL_SOURCE.sales_created_date_time,
            sales_modified_date_time = DBT_INTERNAL_SOURCE.sales_modified_date_time,
            receipt_date_requested = DBT_INTERNAL_SOURCE.receipt_date_requested,
            receipt_date_confirmed = DBT_INTERNAL_SOURCE.receipt_date_confirmed,
            shipping_date_requested = DBT_INTERNAL_SOURCE.shipping_date_requested,
            shipping_date_confirmed = DBT_INTERNAL_SOURCE.shipping_date_confirmed,
            sales_created_by = DBT_INTERNAL_SOURCE.sales_created_by,
            sales_modified_by = DBT_INTERNAL_SOURCE.sales_modified_by,
            sink_modified_on = DBT_INTERNAL_SOURCE.sink_modified_on,
            updated_dt = DBT_INTERNAL_SOURCE.updated_dt,
            updated_by = DBT_INTERNAL_SOURCE.updated_by,
            source_system_cd = DBT_INTERNAL_SOURCE.source_system_cd
      when not matched then insert (pk_hash_sk, date_sk, location_sk, customer_sk, item_sk, vendor_sk, data_area_id, sales_id, order_number_line, invent_trans_id, sales_origin_id, inter_company_order, currency_code, order_processing_status, sales_status, cust_account, customer_ref, invoice_account, category_code, sales_unit, item_substitute_flag, substitution_code, is_bonus_item, broken_case_flag, qty_ordered, sold_units_sales_order, ordered_qty_in_sales_unit, unit_price, order_line_amount, line_charge, header_line_charges, case_inventory_price_including_duty, sales_unit_weight, met_route, met_route_stop, transfer_order_number, met_credit_check_sales_order, met_sales_order_type, event_id, sales_responsible_id, sales_rep_name, sales_name, sales_created_date_time, sales_modified_date_time, receipt_date_requested, receipt_date_confirmed, shipping_date_requested, shipping_date_confirmed, sales_created_by, sales_modified_by, sink_modified_on, created_dt, updated_dt, created_by, updated_by, source_system_cd)
      values (DBT_INTERNAL_SOURCE.pk_hash_sk, DBT_INTERNAL_SOURCE.date_sk, DBT_INTERNAL_SOURCE.location_sk, DBT_INTERNAL_SOURCE.customer_sk, DBT_INTERNAL_SOURCE.item_sk, DBT_INTERNAL_SOURCE.vendor_sk, DBT_INTERNAL_SOURCE.data_area_id, DBT_INTERNAL_SOURCE.sales_id, DBT_INTERNAL_SOURCE.order_number_line, DBT_INTERNAL_SOURCE.invent_trans_id, DBT_INTERNAL_SOURCE.sales_origin_id, DBT_INTERNAL_SOURCE.inter_company_order, DBT_INTERNAL_SOURCE.currency_code, DBT_INTERNAL_SOURCE.order_processing_status, DBT_INTERNAL_SOURCE.sales_status, DBT_INTERNAL_SOURCE.cust_account, DBT_INTERNAL_SOURCE.customer_ref, DBT_INTERNAL_SOURCE.invoice_account, DBT_INTERNAL_SOURCE.category_code, DBT_INTERNAL_SOURCE.sales_unit, DBT_INTERNAL_SOURCE.item_substitute_flag, DBT_INTERNAL_SOURCE.substitution_code, DBT_INTERNAL_SOURCE.is_bonus_item, DBT_INTERNAL_SOURCE.broken_case_flag, DBT_INTERNAL_SOURCE.qty_ordered, DBT_INTERNAL_SOURCE.sold_units_sales_order, DBT_INTERNAL_SOURCE.ordered_qty_in_sales_unit, DBT_INTERNAL_SOURCE.unit_price, DBT_INTERNAL_SOURCE.order_line_amount, DBT_INTERNAL_SOURCE.line_charge, DBT_INTERNAL_SOURCE.header_line_charges, DBT_INTERNAL_SOURCE.case_inventory_price_including_duty, DBT_INTERNAL_SOURCE.sales_unit_weight, DBT_INTERNAL_SOURCE.met_route, DBT_INTERNAL_SOURCE.met_route_stop, DBT_INTERNAL_SOURCE.transfer_order_number, DBT_INTERNAL_SOURCE.met_credit_check_sales_order, DBT_INTERNAL_SOURCE.met_sales_order_type, DBT_INTERNAL_SOURCE.event_id, DBT_INTERNAL_SOURCE.sales_responsible_id, DBT_INTERNAL_SOURCE.sales_rep_name, DBT_INTERNAL_SOURCE.sales_name, DBT_INTERNAL_SOURCE.sales_created_date_time, DBT_INTERNAL_SOURCE.sales_modified_date_time, DBT_INTERNAL_SOURCE.receipt_date_requested, DBT_INTERNAL_SOURCE.receipt_date_confirmed, DBT_INTERNAL_SOURCE.shipping_date_requested, DBT_INTERNAL_SOURCE.shipping_date_confirmed, DBT_INTERNAL_SOURCE.sales_created_by, DBT_INTERNAL_SOURCE.sales_modified_by, DBT_INTERNAL_SOURCE.sink_modified_on, DBT_INTERNAL_SOURCE.created_dt, DBT_INTERNAL_SOURCE.updated_dt, DBT_INTERNAL_SOURCE.created_by, DBT_INTERNAL_SOURCE.updated_by, DBT_INTERNAL_SOURCE.source_system_cd)'''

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
# MAGIC CREATE TABLE IF NOT EXISTS lh_cdm_margin.fct_sales_orders_d365 (
# MAGIC           pk_hash_sk string,
# MAGIC           date_sk int,
# MAGIC           location_sk bigint,
# MAGIC           customer_sk bigint,
# MAGIC           item_sk bigint,
# MAGIC           vendor_sk bigint,
# MAGIC           data_area_id string,
# MAGIC           sales_id string,
# MAGIC           order_number_line decimal(38,16),
# MAGIC           invent_trans_id string,
# MAGIC           sales_origin_id string,
# MAGIC           inter_company_order bigint,
# MAGIC           currency_code string,
# MAGIC           order_processing_status string,
# MAGIC           sales_status string,
# MAGIC           cust_account string,
# MAGIC           customer_ref string,
# MAGIC           invoice_account string,
# MAGIC           category_code bigint,
# MAGIC           sales_unit string,
# MAGIC           item_substitute_flag string,
# MAGIC           substitution_code bigint,
# MAGIC           is_bonus_item string,
# MAGIC           broken_case_flag string,
# MAGIC           qty_ordered decimal(38,6),
# MAGIC           sold_units_sales_order decimal(38,6),
# MAGIC           ordered_qty_in_sales_unit decimal(38,6),
# MAGIC           unit_price decimal(38,6),
# MAGIC           order_line_amount decimal(38,6),
# MAGIC           line_charge decimal(38,6),
# MAGIC           header_line_charges decimal(38,6),
# MAGIC           case_inventory_price_including_duty decimal(38,6),
# MAGIC           sales_unit_weight decimal(38,12),
# MAGIC           met_route string,
# MAGIC           met_route_stop bigint,
# MAGIC           transfer_order_number string,
# MAGIC           met_credit_check_sales_order bigint,
# MAGIC           met_sales_order_type string,
# MAGIC           event_id string,
# MAGIC           sales_responsible_id string,
# MAGIC           sales_rep_name string,
# MAGIC           sales_name string,
# MAGIC           sales_created_date_time timestamp,
# MAGIC           sales_modified_date_time timestamp,
# MAGIC           receipt_date_requested timestamp,
# MAGIC           receipt_date_confirmed timestamp,
# MAGIC           shipping_date_requested timestamp,
# MAGIC           shipping_date_confirmed timestamp,
# MAGIC           sales_created_by string,
# MAGIC           sales_modified_by string,
# MAGIC           sink_modified_on timestamp,
# MAGIC           created_dt timestamp,
# MAGIC           updated_dt timestamp,
# MAGIC           created_by string,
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
# MAGIC     create or replace temporary view fct_sales_orders_d365__dbt_tmp as
# MAGIC WITH salestable AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_d365.salestable
# MAGIC ),
# MAGIC salesline AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_d365.salesline
# MAGIC ),
# MAGIC metsalesline AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_d365.metsalesline
# MAGIC ),
# MAGIC metsalestable AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_d365.metsalestable
# MAGIC ),
# MAGIC logisticspostaladdress AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_d365.logisticspostaladdress
# MAGIC ),
# MAGIC mcrreturnsalestable AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_d365.mcrreturnsalestable
# MAGIC ),
# MAGIC inventdim AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_d365.inventdim
# MAGIC ),
# MAGIC hcmworker AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_d365.hcmworker
# MAGIC ),
# MAGIC dirpartytable AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_d365.dirpartytable
# MAGIC ),
# MAGIC retailsalesline AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_d365.retailsalesline
# MAGIC ),
# MAGIC globaloptionsetmetadata AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_d365.globaloptionsetmetadata
# MAGIC ),
# MAGIC markuptrans AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_d365.markuptrans
# MAGIC ),
# MAGIC dim_location AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_cdm_cmn.dim_location
# MAGIC     WHERE active_flag = 'Y'
# MAGIC ),
# MAGIC dim_customer AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_cdm_cmn.dim_customer
# MAGIC     WHERE active_flag = 'Y'
# MAGIC ),
# MAGIC dim_item AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_cdm_cmn.dim_item
# MAGIC     WHERE active_flag = 'Y'
# MAGIC ),
# MAGIC dim_vendor AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_cdm_cmn.dim_vendor
# MAGIC     WHERE active_flag = 'Y'
# MAGIC ),
# MAGIC final AS (
# MAGIC     SELECT
# MAGIC         SHA2(CONCAT(COALESCE(CAST(st.dataareaid AS STRING), '_null'), '||', COALESCE(CAST(sl.inventtransid AS STRING), '_null')), 256) AS pk_hash_sk,
# MAGIC         -- Surrogate Keys
# MAGIC         CASE 
# MAGIC         WHEN st.createddatetime IS NULL THEN 19000101
# MAGIC         ELSE CAST(DATE_FORMAT(st.createddatetime, 'yyyyMMdd') AS INT)
# MAGIC     END AS date_sk,
# MAGIC         COALESCE(dl.location_sk, -1) AS location_sk,
# MAGIC         COALESCE(dc.customer_sk, -1) AS customer_sk,
# MAGIC         COALESCE(di.item_sk, -1) AS item_sk,
# MAGIC         COALESCE(dv.vendor_sk, -1) AS vendor_sk,
# MAGIC         -- Keys
# MAGIC         st.dataareaid AS data_area_id,
# MAGIC         st.salesid AS sales_id,
# MAGIC         sl.linenum AS order_number_line,
# MAGIC         sl.inventtransid AS invent_trans_id,
# MAGIC         -- Order Fields
# MAGIC         st.salesoriginid AS sales_origin_id,
# MAGIC         st.intercompanyorder AS inter_company_order,
# MAGIC         st.currencycode AS currency_code,
# MAGIC         COALESCE(gom_orderprocessingstatus.LocalizedLabel, 'Unknown') AS order_processing_status,
# MAGIC         COALESCE(gom_salesstatus.LocalizedLabel, 'Unknown') AS sales_status,
# MAGIC         st.custaccount AS cust_account,
# MAGIC         st.customerref AS customer_ref,
# MAGIC         st.invoiceaccount AS invoice_account,
# MAGIC         sl.salescategory AS category_code,
# MAGIC         sl.salesunit AS sales_unit,
# MAGIC         CASE WHEN msl.substitutioncode = 0 THEN 'N'
# MAGIC              ELSE 'Y'
# MAGIC         END AS item_substitute_flag,
# MAGIC         msl.substitutioncode AS substitution_code,
# MAGIC         CASE WHEN sl.isfreeitemline = 0 THEN 'N'
# MAGIC              WHEN sl.isfreeitemline = 1 THEN 'Y'
# MAGIC         END AS is_bonus_item,
# MAGIC         CASE WHEN sl.metbrokencaseforclaims = 0 THEN 'N'
# MAGIC              ELSE 'Y'
# MAGIC         END AS broken_case_flag,
# MAGIC         sl.qtyordered AS qty_ordered,
# MAGIC         sl.salesqty AS sold_units_sales_order,
# MAGIC         CASE WHEN sl.pdscwqty = 0 THEN sl.salesqty
# MAGIC              ELSE sl.pdscwqty
# MAGIC         END AS ordered_qty_in_sales_unit,
# MAGIC         sl.salesprice AS unit_price,
# MAGIC         sl.lineamount AS order_line_amount,
# MAGIC         COALESCE((SELECT SUM(value)
# MAGIC          FROM markuptrans mt
# MAGIC          WHERE mt.transtableid = sl.tableid
# MAGIC            AND mt.transrecid = sl.recid
# MAGIC            AND mt.dataareaid = sl.dataareaid), 0) AS line_charge,
# MAGIC         COALESCE((SELECT SUM(value)
# MAGIC          FROM markuptrans mt
# MAGIC          WHERE mt.transtableid = st.tableid
# MAGIC            AND mt.transrecid = st.recid
# MAGIC            AND mt.dataareaid = st.dataareaid), 0) AS header_line_charges,
# MAGIC         msl.valueofduty AS case_inventory_price_including_duty,
# MAGIC         msl.salesunitweight AS sales_unit_weight,
# MAGIC         st.metroute AS met_route,
# MAGIC         st.metroutestopnum AS met_route_stop,
# MAGIC         msl.transferordernumber AS transfer_order_number,
# MAGIC         st.metcreditchecksalesorder AS met_credit_check_sales_order,
# MAGIC         st.metsalesordertype AS met_sales_order_type,
# MAGIC         mst.eventid AS event_id,
# MAGIC         hw.personnelnumber AS sales_responsible_id,
# MAGIC         dpt.name AS sales_rep_name,
# MAGIC         st.salesname AS sales_name,
# MAGIC         -- Dates
# MAGIC         st.createddatetime AS sales_created_date_time,
# MAGIC         st.modifieddatetime AS sales_modified_date_time,
# MAGIC         st.receiptdaterequested AS receipt_date_requested,
# MAGIC         st.receiptdateconfirmed AS receipt_date_confirmed,
# MAGIC         st.shippingdaterequested AS shipping_date_requested,
# MAGIC         st.shippingdateconfirmed AS shipping_date_confirmed,
# MAGIC         -- User Tracking
# MAGIC         st.createdby AS sales_created_by,
# MAGIC         st.modifiedby AS sales_modified_by,
# MAGIC         -- Metadata
# MAGIC         GREATEST(
# MAGIC             COALESCE(st.sinkmodifiedon, TIMESTAMP('1900-01-01')),
# MAGIC             COALESCE(sl.sinkmodifiedon, TIMESTAMP('1900-01-01')),
# MAGIC             COALESCE(msl.sinkmodifiedon, TIMESTAMP('1900-01-01')),
# MAGIC             COALESCE(mst.sinkmodifiedon, TIMESTAMP('1900-01-01')),
# MAGIC             COALESCE(lpa.sinkmodifiedon, TIMESTAMP('1900-01-01')),
# MAGIC             COALESCE(mrst.sinkmodifiedon, TIMESTAMP('1900-01-01')),
# MAGIC             COALESCE(idm.sinkmodifiedon, TIMESTAMP('1900-01-01')),
# MAGIC             COALESCE(hw.sinkmodifiedon, TIMESTAMP('1900-01-01')),
# MAGIC             COALESCE(dpt.sinkmodifiedon, TIMESTAMP('1900-01-01')),
# MAGIC             COALESCE(rsl.sinkmodifiedon, TIMESTAMP('1900-01-01'))
# MAGIC         ) AS sink_modified_on,
# MAGIC         CURRENT_TIMESTAMP() AS created_dt,
# MAGIC         CURRENT_TIMESTAMP() AS updated_dt,
# MAGIC         'MANUAL' AS created_by,
# MAGIC         'MANUAL' AS updated_by,
# MAGIC         20 AS source_system_cd
# MAGIC     FROM salestable st
# MAGIC     JOIN salesline sl
# MAGIC         ON sl.salesid = st.salesid
# MAGIC         AND sl.dataareaid = st.dataareaid
# MAGIC     JOIN metsalesline msl
# MAGIC         ON msl.salesline = sl.recid
# MAGIC         AND msl.dataareaid = sl.dataareaid
# MAGIC     JOIN metsalestable mst
# MAGIC         ON mst.salestable = st.recid
# MAGIC         AND mst.dataareaid = st.dataareaid
# MAGIC     LEFT JOIN logisticspostaladdress lpa
# MAGIC         ON st.deliverypostaladdress = lpa.recid
# MAGIC     LEFT JOIN mcrreturnsalestable mrst
# MAGIC         ON mrst.salestable = st.recid
# MAGIC     LEFT JOIN inventdim idm
# MAGIC         ON sl.inventdimid = idm.inventdimid
# MAGIC     LEFT JOIN hcmworker hw
# MAGIC         ON hw.recid = st.workersalesresponsible
# MAGIC     LEFT JOIN dirpartytable dpt
# MAGIC         ON dpt.recid = hw.person
# MAGIC     LEFT JOIN retailsalesline rsl
# MAGIC         ON rsl.salesline = sl.recid
# MAGIC     LEFT JOIN globaloptionsetmetadata gom_salesstatus
# MAGIC         ON gom_salesstatus.entityname = 'salestable'
# MAGIC         AND gom_salesstatus.optionsetname = 'salesstatus'
# MAGIC         AND gom_salesstatus.option = st.salesstatus
# MAGIC     LEFT JOIN globaloptionsetmetadata gom_salestype
# MAGIC         ON gom_salestype.entityname = 'salestable'
# MAGIC         AND gom_salestype.optionsetname = 'salestype'
# MAGIC         AND gom_salestype.option = st.salestype
# MAGIC     LEFT JOIN globaloptionsetmetadata gom_orderprocessingstatus
# MAGIC         ON gom_orderprocessingstatus.entityname = 'metsalestable'
# MAGIC         AND gom_orderprocessingstatus.optionsetname = 'orderprocessingstatus'
# MAGIC         AND gom_orderprocessingstatus.option = mst.orderprocessingstatus
# MAGIC     LEFT JOIN dim_location dl
# MAGIC         ON dl.branch_num = st.inventlocationid
# MAGIC         AND dl.dataarea_id = st.dataareaid
# MAGIC     LEFT JOIN dim_customer dc
# MAGIC         ON dc.customer_cd = st.custaccount
# MAGIC         AND dc.warehouse = st.inventlocationid
# MAGIC         AND dc.dataareaid = st.dataareaid
# MAGIC     LEFT JOIN dim_item di
# MAGIC         ON di.product_cd = sl.itemid
# MAGIC         AND di.brch_num = st.inventlocationid
# MAGIC         AND di.source_system_cd IN (1, 20)
# MAGIC     LEFT JOIN dim_vendor dv
# MAGIC         ON dv.supplier_cd = sl.sourcingvendaccount
# MAGIC         AND dv.assigned_wh = st.inventlocationid
# MAGIC     WHERE st.dataareaid IN ('1000', '2000')
# MAGIC         AND st.salestype = 3  -- Sales orders only
# MAGIC         AND st.metsalesordertype IS NOT NULL -- No missing order types
# MAGIC         AND st.metsalesordertype NOT IN ('CHARGE THROUGH', '') -- No charge through orders
# MAGIC )
# MAGIC SELECT *
# MAGIC FROM final
# MAGIC WHERE sink_modified_on >= COALESCE((SELECT DATE_SUB(MAX(sink_modified_on), 1) FROM lh_cdm_margin.fct_sales_orders_d365), '1900-01-01')

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC   merge into lh_cdm_margin.fct_sales_orders_d365 as DBT_INTERNAL_DEST
# MAGIC       using fct_sales_orders_d365__dbt_tmp as DBT_INTERNAL_SOURCE
# MAGIC       on 
# MAGIC               DBT_INTERNAL_SOURCE.pk_hash_sk = DBT_INTERNAL_DEST.pk_hash_sk
# MAGIC       when matched then update set
# MAGIC             pk_hash_sk = DBT_INTERNAL_SOURCE.pk_hash_sk,
# MAGIC             date_sk = DBT_INTERNAL_SOURCE.date_sk,
# MAGIC             location_sk = DBT_INTERNAL_SOURCE.location_sk,
# MAGIC             customer_sk = DBT_INTERNAL_SOURCE.customer_sk,
# MAGIC             item_sk = DBT_INTERNAL_SOURCE.item_sk,
# MAGIC             vendor_sk = DBT_INTERNAL_SOURCE.vendor_sk,
# MAGIC             data_area_id = DBT_INTERNAL_SOURCE.data_area_id,
# MAGIC             sales_id = DBT_INTERNAL_SOURCE.sales_id,
# MAGIC             order_number_line = DBT_INTERNAL_SOURCE.order_number_line,
# MAGIC             invent_trans_id = DBT_INTERNAL_SOURCE.invent_trans_id,
# MAGIC             sales_origin_id = DBT_INTERNAL_SOURCE.sales_origin_id,
# MAGIC             inter_company_order = DBT_INTERNAL_SOURCE.inter_company_order,
# MAGIC             currency_code = DBT_INTERNAL_SOURCE.currency_code,
# MAGIC             order_processing_status = DBT_INTERNAL_SOURCE.order_processing_status,
# MAGIC             sales_status = DBT_INTERNAL_SOURCE.sales_status,
# MAGIC             cust_account = DBT_INTERNAL_SOURCE.cust_account,
# MAGIC             customer_ref = DBT_INTERNAL_SOURCE.customer_ref,
# MAGIC             invoice_account = DBT_INTERNAL_SOURCE.invoice_account,
# MAGIC             category_code = DBT_INTERNAL_SOURCE.category_code,
# MAGIC             sales_unit = DBT_INTERNAL_SOURCE.sales_unit,
# MAGIC             item_substitute_flag = DBT_INTERNAL_SOURCE.item_substitute_flag,
# MAGIC             substitution_code = DBT_INTERNAL_SOURCE.substitution_code,
# MAGIC             is_bonus_item = DBT_INTERNAL_SOURCE.is_bonus_item,
# MAGIC             broken_case_flag = DBT_INTERNAL_SOURCE.broken_case_flag,
# MAGIC             qty_ordered = DBT_INTERNAL_SOURCE.qty_ordered,
# MAGIC             sold_units_sales_order = DBT_INTERNAL_SOURCE.sold_units_sales_order,
# MAGIC             ordered_qty_in_sales_unit = DBT_INTERNAL_SOURCE.ordered_qty_in_sales_unit,
# MAGIC             unit_price = DBT_INTERNAL_SOURCE.unit_price,
# MAGIC             order_line_amount = DBT_INTERNAL_SOURCE.order_line_amount,
# MAGIC             line_charge = DBT_INTERNAL_SOURCE.line_charge,
# MAGIC             header_line_charges = DBT_INTERNAL_SOURCE.header_line_charges,
# MAGIC             case_inventory_price_including_duty = DBT_INTERNAL_SOURCE.case_inventory_price_including_duty,
# MAGIC             sales_unit_weight = DBT_INTERNAL_SOURCE.sales_unit_weight,
# MAGIC             met_route = DBT_INTERNAL_SOURCE.met_route,
# MAGIC             met_route_stop = DBT_INTERNAL_SOURCE.met_route_stop,
# MAGIC             transfer_order_number = DBT_INTERNAL_SOURCE.transfer_order_number,
# MAGIC             met_credit_check_sales_order = DBT_INTERNAL_SOURCE.met_credit_check_sales_order,
# MAGIC             met_sales_order_type = DBT_INTERNAL_SOURCE.met_sales_order_type,
# MAGIC             event_id = DBT_INTERNAL_SOURCE.event_id,
# MAGIC             sales_responsible_id = DBT_INTERNAL_SOURCE.sales_responsible_id,
# MAGIC             sales_rep_name = DBT_INTERNAL_SOURCE.sales_rep_name,
# MAGIC             sales_name = DBT_INTERNAL_SOURCE.sales_name,
# MAGIC             sales_created_date_time = DBT_INTERNAL_SOURCE.sales_created_date_time,
# MAGIC             sales_modified_date_time = DBT_INTERNAL_SOURCE.sales_modified_date_time,
# MAGIC             receipt_date_requested = DBT_INTERNAL_SOURCE.receipt_date_requested,
# MAGIC             receipt_date_confirmed = DBT_INTERNAL_SOURCE.receipt_date_confirmed,
# MAGIC             shipping_date_requested = DBT_INTERNAL_SOURCE.shipping_date_requested,
# MAGIC             shipping_date_confirmed = DBT_INTERNAL_SOURCE.shipping_date_confirmed,
# MAGIC             sales_created_by = DBT_INTERNAL_SOURCE.sales_created_by,
# MAGIC             sales_modified_by = DBT_INTERNAL_SOURCE.sales_modified_by,
# MAGIC             sink_modified_on = DBT_INTERNAL_SOURCE.sink_modified_on,
# MAGIC             updated_dt = DBT_INTERNAL_SOURCE.updated_dt,
# MAGIC             updated_by = DBT_INTERNAL_SOURCE.updated_by,
# MAGIC             source_system_cd = DBT_INTERNAL_SOURCE.source_system_cd
# MAGIC       when not matched then insert (pk_hash_sk, date_sk, location_sk, customer_sk, item_sk, vendor_sk, data_area_id, sales_id, order_number_line, invent_trans_id, sales_origin_id, inter_company_order, currency_code, order_processing_status, sales_status, cust_account, customer_ref, invoice_account, category_code, sales_unit, item_substitute_flag, substitution_code, is_bonus_item, broken_case_flag, qty_ordered, sold_units_sales_order, ordered_qty_in_sales_unit, unit_price, order_line_amount, line_charge, header_line_charges, case_inventory_price_including_duty, sales_unit_weight, met_route, met_route_stop, transfer_order_number, met_credit_check_sales_order, met_sales_order_type, event_id, sales_responsible_id, sales_rep_name, sales_name, sales_created_date_time, sales_modified_date_time, receipt_date_requested, receipt_date_confirmed, shipping_date_requested, shipping_date_confirmed, sales_created_by, sales_modified_by, sink_modified_on, created_dt, updated_dt, created_by, updated_by, source_system_cd)
# MAGIC       values (DBT_INTERNAL_SOURCE.pk_hash_sk, DBT_INTERNAL_SOURCE.date_sk, DBT_INTERNAL_SOURCE.location_sk, DBT_INTERNAL_SOURCE.customer_sk, DBT_INTERNAL_SOURCE.item_sk, DBT_INTERNAL_SOURCE.vendor_sk, DBT_INTERNAL_SOURCE.data_area_id, DBT_INTERNAL_SOURCE.sales_id, DBT_INTERNAL_SOURCE.order_number_line, DBT_INTERNAL_SOURCE.invent_trans_id, DBT_INTERNAL_SOURCE.sales_origin_id, DBT_INTERNAL_SOURCE.inter_company_order, DBT_INTERNAL_SOURCE.currency_code, DBT_INTERNAL_SOURCE.order_processing_status, DBT_INTERNAL_SOURCE.sales_status, DBT_INTERNAL_SOURCE.cust_account, DBT_INTERNAL_SOURCE.customer_ref, DBT_INTERNAL_SOURCE.invoice_account, DBT_INTERNAL_SOURCE.category_code, DBT_INTERNAL_SOURCE.sales_unit, DBT_INTERNAL_SOURCE.item_substitute_flag, DBT_INTERNAL_SOURCE.substitution_code, DBT_INTERNAL_SOURCE.is_bonus_item, DBT_INTERNAL_SOURCE.broken_case_flag, DBT_INTERNAL_SOURCE.qty_ordered, DBT_INTERNAL_SOURCE.sold_units_sales_order, DBT_INTERNAL_SOURCE.ordered_qty_in_sales_unit, DBT_INTERNAL_SOURCE.unit_price, DBT_INTERNAL_SOURCE.order_line_amount, DBT_INTERNAL_SOURCE.line_charge, DBT_INTERNAL_SOURCE.header_line_charges, DBT_INTERNAL_SOURCE.case_inventory_price_including_duty, DBT_INTERNAL_SOURCE.sales_unit_weight, DBT_INTERNAL_SOURCE.met_route, DBT_INTERNAL_SOURCE.met_route_stop, DBT_INTERNAL_SOURCE.transfer_order_number, DBT_INTERNAL_SOURCE.met_credit_check_sales_order, DBT_INTERNAL_SOURCE.met_sales_order_type, DBT_INTERNAL_SOURCE.event_id, DBT_INTERNAL_SOURCE.sales_responsible_id, DBT_INTERNAL_SOURCE.sales_rep_name, DBT_INTERNAL_SOURCE.sales_name, DBT_INTERNAL_SOURCE.sales_created_date_time, DBT_INTERNAL_SOURCE.sales_modified_date_time, DBT_INTERNAL_SOURCE.receipt_date_requested, DBT_INTERNAL_SOURCE.receipt_date_confirmed, DBT_INTERNAL_SOURCE.shipping_date_requested, DBT_INTERNAL_SOURCE.shipping_date_confirmed, DBT_INTERNAL_SOURCE.sales_created_by, DBT_INTERNAL_SOURCE.sales_modified_by, DBT_INTERNAL_SOURCE.sink_modified_on, DBT_INTERNAL_SOURCE.created_dt, DBT_INTERNAL_SOURCE.updated_dt, DBT_INTERNAL_SOURCE.created_by, DBT_INTERNAL_SOURCE.updated_by, DBT_INTERNAL_SOURCE.source_system_cd)

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }
