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
CREATE TABLE IF NOT EXISTS lh_cdm_purch.fct_purchase_orders (
          pk_hash_sk STRING,
          date_expected_new_sk BIGINT,
          date_expected_sk BIGINT,
          date_ordered_sk BIGINT,
          po_appointment_end_sk BIGINT,
          employee_sk BIGINT,
          location_sk BIGINT,
          vendor_sk BIGINT,
          item_sk BIGINT,
          dataarea_id STRING,
          purch_id STRING,
          po_header_created_date DATE,
          line_number BIGINT,
          po_line_created_date DATE,
          item_id STRING,
          order_account STRING,
          invent_location_id STRING,
          expected_delivery_date TIMESTAMP,
          currency_code STRING,
          change_reason_desc STRING,
          poa_change_indicator BIGINT,
          volume_per_qty DECIMAL(38,6),
          po_line_unit_weight DECIMAL(38,12),
          po_asn_setting BIGINT,
          po_back_order_setting BIGINT,
          po_chng_sub_mode STRING,
          po_imp_destination_port STRING,
          po_imp_goods_ready_no_ltr_than_date TIMESTAMP,
          po_sent_flag BIGINT,
          po_yard_d_appointment_id STRING,
          po_yard_d_appointment_start_date_time TIMESTAMP,
          po_subsource STRING,
          under_bond BIGINT,
          event_id STRING,
          po_asn_resp BIGINT,
          edi_po_a_msg BIGINT,
          edi_fa_msg BIGINT,
          bar_code STRING,
          po_modified_by STRING,
          attention_info STRING,
          confirmed_delivery_date TIMESTAMP,
          invent_site_id STRING,
          change_request_required BIGINT,
          orig_expected_delivery_date TIMESTAMP,
          item_buyer_group_id STRING,
          inter_company_order BIGINT,
          purch_name STRING,
          pool_id STRING,
          requester BIGINT,
          confirmed_receipt_date TIMESTAMP,
          delivery_terms STRING,
          document_status BIGINT,
          purch_status_code BIGINT,
          qty_orig_purch_units DECIMAL(38,6),
          reason_code STRING,
          reason_comment STRING,
          item_name STRING,
          tax_item_group STRING,
          line_status_code BIGINT,
          purchase_type BIGINT,
          purch_unit STRING,
          blocked BIGINT,
          tax_group STRING,
          requested_receipt_date TIMESTAMP,
          received DECIMAL(38,6),
          purch_line_net_amount DECIMAL(38,6),
          pds_cw_qty_ord DECIMAL(38,6),
          purch_price DECIMAL(38,6),
          po_edi_poa_flag BIGINT,
          poa_confirm_flag BIGINT,
          qty_purch_units_ord DECIMAL(38,6),
          qty_invent_units_ord DECIMAL(38,6),
          invent_trans_id STRING,
          change_reason_code_type BIGINT,
          vend_group STRING,
          planner_name STRING,
          purch_status_description STRING,
          document_state STRING,
          change_reason_code_type_desc STRING,
          line_status_description STRING,
          remaining_qty DECIMAL(19,2),
          invent_weight DECIMAL(37,4),
          extended_literage DECIMAL(37,4),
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
    create or replace temporary view fct_purchase_orders__dbt_tmp as
WITH purchtable AS (
    SELECT *
    FROM lh_sc_d365.purchtable
    WHERE 
        dataareaid IN (1000, 2000)
        AND IFNULL(purchid,'') <> ''
),
purchtableversion AS (
    SELECT *
    FROM lh_sc_d365.purchtableversion
    WHERE dataareaid IN (1000, 2000)
),
purchlinehistory AS (
    SELECT *
    FROM lh_sc_d365.purchlinehistory
    WHERE dataareaid IN (1000, 2000)
),
purchline AS (
    SELECT *
    FROM lh_sc_d365.purchline
    WHERE dataareaid IN (1000, 2000)
),
metpurchline AS (
    SELECT *
    FROM lh_sc_d365.metpurchline
    WHERE dataareaid IN (1000, 2000)
),
metpochangereasoncodesetup AS (
    SELECT *
    FROM lh_sc_d365.metpochangereasoncodesetup
    WHERE dataareaid IN (1000, 2000)
),
metpurchtable AS (
    SELECT *
    FROM lh_sc_d365.metpurchtable
    WHERE dataareaid IN (1000, 2000)
),
reasontableref AS (
    SELECT *
    FROM lh_sc_d365.reasontableref
    WHERE dataareaid IN (1000, 2000)
),
inventbuyergroup AS (
    SELECT *
    FROM lh_sc_d365.inventbuyergroup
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
dim_employee AS (
    SELECT *
    FROM lh_cdm_cmn.dim_employee
),
ptv_latest AS (
    SELECT 
        ptv.purchid,
        ptv.purchiddataareaid,
        plh.deliverydate,
        ptv.versiondatetime,
        ROW_NUMBER() OVER (
            PARTITION BY ptv.purchid,
            ptv.purchiddataareaid ORDER BY ptv.versiondatetime DESC
        ) AS rn
    FROM purchtableversion AS ptv
    JOIN purchlinehistory AS plh ON plh.purchid = ptv.purchid
),
ptv_earliest AS (
    SELECT 
        ptv.purchid,
        ptv.purchiddataareaid,
        plh.purchqty,
        plh.deliverydate,
        ptv.versiondatetime,
        ROW_NUMBER() OVER (
            PARTITION BY ptv.purchid,
            ptv.purchiddataareaid ORDER BY ptv.versiondatetime ASC
        ) AS rn
    FROM purchtableversion AS ptv
    JOIN purchlinehistory AS plh ON plh.purchid = ptv.purchid
),
final AS (
    SELECT
        SHA2(CONCAT(COALESCE(CAST(pt.dataareaid AS STRING), '_null'), '||', COALESCE(CAST(pt.purchid AS STRING), '_null'), '||', COALESCE(CAST(pl.linenumber AS STRING), '_null')), 256) AS pk_hash_sk,
        CASE 
        WHEN pt.deliverydate IS NULL THEN 19000101
        ELSE CAST(DATE_FORMAT(pt.deliverydate, 'yyyyMMdd') AS INT)
    END AS date_expected_new_sk,
        CASE 
        WHEN ptvE.deliverydate IS NULL THEN 19000101
        ELSE CAST(DATE_FORMAT(ptvE.deliverydate, 'yyyyMMdd') AS INT)
    END AS date_expected_sk,
        CASE 
        WHEN pt.createddatetime IS NULL THEN 19000101
        ELSE CAST(DATE_FORMAT(pt.createddatetime, 'yyyyMMdd') AS INT)
    END AS date_ordered_sk,
        CASE 
        WHEN mpt.poyarddappointmentenddatetime IS NULL THEN 19000101
        ELSE CAST(DATE_FORMAT(mpt.poyarddappointmentenddatetime, 'yyyyMMdd') AS INT)
    END AS po_appointment_end_sk,
        COALESCE(de.employee_sk, -1) AS employee_sk,
        COALESCE(dl.location_sk, -1) AS location_sk,
        COALESCE(dv.vendor_sk, -1) AS vendor_sk,
        COALESCE(di.item_sk, -1) AS item_sk,
        pt.dataareaid AS dataarea_id,
        pt.purchid AS purch_id,
        DATE(pt.createddatetime) AS po_header_created_date,
        pl.linenumber AS line_number,
        DATE(pl.createddatetime) AS po_line_created_date,
        pl.itemid AS item_id,
        pt.orderaccount AS order_account,
        pt.inventlocationid AS invent_location_id,
        ptvL.deliverydate AS expected_delivery_date, -- latest version per PO (ptv_latest)
        pt.currencycode AS currency_code,
        mpcr.changereasondesc AS change_reason_desc,
        mpl.poachangeindicator AS poa_change_indicator,
        mpl.volumeperqty AS volume_per_qty,
        mpl.weightperqty AS po_line_unit_weight,
        mpt.poasnsetting AS po_asn_setting,
        mpt.pobackordersetting AS po_back_order_setting,
        mpt.pochngsubmode AS po_chng_sub_mode,
        mpt.poimpdestinationport AS po_imp_destination_port,
        mpt.poimpgoodsreadynoltrthandate AS po_imp_goods_ready_no_ltr_than_date,
        mpt.posentflag AS po_sent_flag,
        mpt.poyarddappointmentid AS po_yard_d_appointment_id,
        mpt.poyarddappointmentstartdatetime AS po_yard_d_appointment_start_date_time,
        mpt.posubsource AS po_subsource,
        mpt.underbond AS under_bond,
        mpt.eventid AS event_id,
        mpt.poasnresp AS po_asn_resp,
        mpt.poedipoamsg AS edi_po_a_msg, -- Check transformation in CDL mapping
        mpt.poedifamsg AS edi_fa_msg,
        pl.barcode AS bar_code,
        pl.modifiedby AS po_modified_by,
        pt.reqattention AS attention_info,
        pt.confirmeddlv AS confirmed_delivery_date,
        pt.inventsiteid AS invent_site_id,
        pt.changerequestrequired AS change_request_required, -- Question raised in IssueTracker #1
        ptvE.deliverydate AS orig_expected_delivery_date,
        pt.itembuyergroupid AS item_buyer_group_id,
        pt.intercompanyorder AS inter_company_order,
        pt.purchname AS purch_name,
        pt.purchpoolid AS pool_id,
        pt.requester AS requester,
        pt.receiptdateconfirmed AS confirmed_receipt_date,
        pt.dlvterm AS delivery_terms,
        pt.documentstatus AS document_status,
        pt.purchstatus AS purch_status_code,
        ptvE.purchqty AS qty_orig_purch_units, -- earliest version per PO (ptv_earliest)
        rtr.reason AS reason_code,
        rtr.reasoncomment AS reason_comment,
        pl.name AS item_name,
        pl.taxitemgroup AS tax_item_group,
        pl.purchstatus AS line_status_code,
        pl.purchasetype AS purchase_type,
        pl.purchunit AS purch_unit,
        pl.blocked AS blocked,
        pl.taxgroup AS tax_group,
        pl.deliverydate AS requested_receipt_date, -- Question raised in IssueTracker #5
        pl.purchreceivednow AS received,
        pl.lineamount AS purch_line_net_amount,
        pl.pdscwqty AS pds_cw_qty_ord,
        pl.purchprice AS purch_price,
        mpt.poedipoamsg AS po_edi_poa_flag, -- Question raised in IssueTracker #3,4
        mpt.poedipoamsg AS poa_confirm_flag,
        pl.purchqty AS qty_purch_units_ord,
        pl.qtyordered AS qty_invent_units_ord,
        pl.inventtransid AS invent_trans_id,
        mpcr.changereasoncodetype AS change_reason_code_type,
        -- New fields added
        CASE 
            WHEN pt.vendgroup = 'Intercmp'
                THEN 'Internal'
            ELSE 'Not Internal'
            END AS vend_group,
        dpt.name AS planner_name,
        CASE 
            WHEN pt.purchstatus = 0
                THEN 'None'
            WHEN pt.purchstatus = 1
                THEN 'Open order'
            WHEN pt.purchstatus = 2
                THEN 'Received'
            WHEN pt.purchstatus = 3
                THEN 'Invoiced'
            WHEN pt.purchstatus = 4
                THEN 'Canceled'
            ELSE 'UNKNOWN'
            END AS purch_status_description,
        CASE 
            WHEN pt.documentstate = 0
                THEN 'Draft'
            WHEN pt.documentstate = 10
                THEN 'In review'
            WHEN pt.documentstate = 20
                THEN 'Rejected'
            WHEN pt.documentstate = 30
                THEN 'Approved'
            WHEN pt.documentstate = 35
                THEN 'In external review'
            WHEN pt.documentstate = 40 -- Changed status mapping after consultation with Rondell
                THEN 'Confirmed'
            WHEN pt.documentstate = 50
                THEN 'Finalized'
            ELSE 'UNKNOWN'
            END AS document_state,
        CASE 
            WHEN mpcr.changereasoncodetype = '0'
                THEN 'Metcash'
            WHEN mpcr.changereasoncodetype = '1'
                THEN 'Vendor'
            WHEN mpcr.changereasoncodetype = '2'
                THEN 'External'
            ELSE 'UNKNOWN'
            END AS change_reason_code_type_desc,
        -- (CAST(IFNULL(pl.qtyordered, 0) AS DECIMAL) / di.itemsalespack) * ip.price AS line_amount_at_base_price_inventory,
        --NULL AS line_amount_at_base_price_inventory,          -- Iteration 2 as the item field does not exist in the source table
        -- CAST(IFNULL(pl.qtyordered, 0) AS DECIMAL) /di.salesitempack AS QTY_SALES_UNITS_ORD
        --NULL AS qty_sales_units_ord,                        -- Iteration 2 as the item field does not exist in the source table
        --NULL AS proforma_amt_retained_cost,
        CASE 
            WHEN pt.purchstatus = 1
                THEN 'Open Order'
            WHEN pt.purchstatus = 2
                THEN 'Received'
            WHEN pt.purchstatus = 3
                THEN 'Invoiced'
            WHEN pt.purchstatus = 4
                THEN 'Canceled'
            ELSE '-'
            END AS line_status_description,
        CAST(IFNULL(pl.qtyordered, 0) AS DECIMAL(18, 2)) - CAST(IFNULL(pl.purchreceivednow, 0) AS DECIMAL(18, 2)) AS remaining_qty,
        CAST(IFNULL(pl.qtyordered, 0) AS DECIMAL(18, 2)) * CAST(IFNULL(di.item_weight, 0) AS DECIMAL(18, 2)) AS invent_weight,
        CAST(IFNULL(pl.qtyordered, 0) AS DECIMAL(18, 2)) * CAST(IFNULL(di.bottle_size, 0) AS DECIMAL(18, 2)) AS extended_literage,
        --NULL AS sticks_in_sales_unit,
        --NULL AS sticks_in_invent_unit,
        GREATEST(
            COALESCE(pt.sinkmodifiedon, TIMESTAMP('1900-01-01')),
            COALESCE(pl.sinkmodifiedon, TIMESTAMP('1900-01-01')),
            COALESCE(mpl.sinkmodifiedon, TIMESTAMP('1900-01-01')),
            COALESCE(mpt.sinkmodifiedon, TIMESTAMP('1900-01-01')),
            COALESCE(mpcr.sinkmodifiedon, TIMESTAMP('1900-01-01')),
            COALESCE(rtr.sinkmodifiedon, TIMESTAMP('1900-01-01'))
        ) AS sink_modified_on,
        CURRENT_TIMESTAMP() AS created_dt,
        CURRENT_TIMESTAMP() AS updated_dt,
        'MANUAL' AS created_by,
        'MANUAL' AS updated_by,
        20 AS source_system_cd,
        (COALESCE(pt.isdelete, false) OR COALESCE(pl.isdelete, false)) AS is_deleted
    FROM purchtable pt
    JOIN purchline pl ON pt.purchid = pl.purchid
        AND pt.dataareaid = pl.dataareaid
    LEFT JOIN metpurchline mpl ON pl.recid = mpl.purchline
        AND pt.dataareaid = mpl.dataareaid
    LEFT JOIN metpochangereasoncodesetup mpcr ON mpl.changereasoncode = mpcr.changereasoncode
    LEFT JOIN metpurchtable mpt ON pt.recid = mpt.purchtable
        AND mpt.dataareaid = pt.dataareaid
    LEFT JOIN reasontableref rtr ON pt.reasontableref = rtr.recid
        AND rtr.dataareaid = pt.dataareaid
    LEFT JOIN inventbuyergroup ibg ON ibg.group = pt.itembuyergroupid
        AND ibg.dataareaid = pt.dataareaid
    LEFT JOIN hcmworker hcm ON hcm.recid = ibg.metorderer
    LEFT JOIN dirpartytable dpt ON hcm.person = dpt.recid
    LEFT JOIN ptv_latest AS ptvL ON ptvL.purchid = pt.purchid
        AND ptvL.purchiddataareaid = pt.dataareaid
        AND ptvL.rn = 1
    LEFT JOIN ptv_earliest AS ptvE ON ptvE.purchid = pt.purchid
        AND ptvE.purchiddataareaid = pt.dataareaid
        AND ptvE.rn = 1
    LEFT JOIN dim_location dl ON dl.branch_num = pt.inventlocationid
    LEFT JOIN dim_employee de ON de.employee_cd = CONCAT(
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
    -- WHERE pt.documentstate = 40 -- Confirmed POs     -- Removed the filter to include all POs as per the discussion with BAs and modelling team (27/08/2025)
    WHERE IFNULL(pl.purchid,'') <> ''
)
SELECT *
FROM final
WHERE sink_modified_on >= COALESCE((SELECT DATE_SUB(MAX(sink_modified_on), 1) FROM lh_cdm_purch.fct_purchase_orders), '1900-01-01')'''

for s in sql.split(';\n'):
    spark.sql(s)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


sql = '''
  merge into lh_cdm_purch.fct_purchase_orders as DBT_INTERNAL_DEST
      using fct_purchase_orders__dbt_tmp as DBT_INTERNAL_SOURCE
      on 
              DBT_INTERNAL_SOURCE.pk_hash_sk = DBT_INTERNAL_DEST.pk_hash_sk
      when matched then update set
            pk_hash_sk = DBT_INTERNAL_SOURCE.pk_hash_sk,
            date_expected_new_sk = DBT_INTERNAL_SOURCE.date_expected_new_sk,
            date_expected_sk = DBT_INTERNAL_SOURCE.date_expected_sk,
            date_ordered_sk = DBT_INTERNAL_SOURCE.date_ordered_sk,
            po_appointment_end_sk = DBT_INTERNAL_SOURCE.po_appointment_end_sk,
            employee_sk = DBT_INTERNAL_SOURCE.employee_sk,
            location_sk = DBT_INTERNAL_SOURCE.location_sk,
            vendor_sk = DBT_INTERNAL_SOURCE.vendor_sk,
            item_sk = DBT_INTERNAL_SOURCE.item_sk,
            dataarea_id = DBT_INTERNAL_SOURCE.dataarea_id,
            purch_id = DBT_INTERNAL_SOURCE.purch_id,
            po_header_created_date = DBT_INTERNAL_SOURCE.po_header_created_date,
            line_number = DBT_INTERNAL_SOURCE.line_number,
            po_line_created_date = DBT_INTERNAL_SOURCE.po_line_created_date,
            item_id = DBT_INTERNAL_SOURCE.item_id,
            order_account = DBT_INTERNAL_SOURCE.order_account,
            invent_location_id = DBT_INTERNAL_SOURCE.invent_location_id,
            expected_delivery_date = DBT_INTERNAL_SOURCE.expected_delivery_date,
            currency_code = DBT_INTERNAL_SOURCE.currency_code,
            change_reason_desc = DBT_INTERNAL_SOURCE.change_reason_desc,
            poa_change_indicator = DBT_INTERNAL_SOURCE.poa_change_indicator,
            volume_per_qty = DBT_INTERNAL_SOURCE.volume_per_qty,
            po_line_unit_weight = DBT_INTERNAL_SOURCE.po_line_unit_weight,
            po_asn_setting = DBT_INTERNAL_SOURCE.po_asn_setting,
            po_back_order_setting = DBT_INTERNAL_SOURCE.po_back_order_setting,
            po_chng_sub_mode = DBT_INTERNAL_SOURCE.po_chng_sub_mode,
            po_imp_destination_port = DBT_INTERNAL_SOURCE.po_imp_destination_port,
            po_imp_goods_ready_no_ltr_than_date = DBT_INTERNAL_SOURCE.po_imp_goods_ready_no_ltr_than_date,
            po_sent_flag = DBT_INTERNAL_SOURCE.po_sent_flag,
            po_yard_d_appointment_id = DBT_INTERNAL_SOURCE.po_yard_d_appointment_id,
            po_yard_d_appointment_start_date_time = DBT_INTERNAL_SOURCE.po_yard_d_appointment_start_date_time,
            po_subsource = DBT_INTERNAL_SOURCE.po_subsource,
            under_bond = DBT_INTERNAL_SOURCE.under_bond,
            event_id = DBT_INTERNAL_SOURCE.event_id,
            po_asn_resp = DBT_INTERNAL_SOURCE.po_asn_resp,
            edi_po_a_msg = DBT_INTERNAL_SOURCE.edi_po_a_msg,
            edi_fa_msg = DBT_INTERNAL_SOURCE.edi_fa_msg,
            bar_code = DBT_INTERNAL_SOURCE.bar_code,
            po_modified_by = DBT_INTERNAL_SOURCE.po_modified_by,
            attention_info = DBT_INTERNAL_SOURCE.attention_info,
            confirmed_delivery_date = DBT_INTERNAL_SOURCE.confirmed_delivery_date,
            invent_site_id = DBT_INTERNAL_SOURCE.invent_site_id,
            change_request_required = DBT_INTERNAL_SOURCE.change_request_required,
            orig_expected_delivery_date = DBT_INTERNAL_SOURCE.orig_expected_delivery_date,
            item_buyer_group_id = DBT_INTERNAL_SOURCE.item_buyer_group_id,
            inter_company_order = DBT_INTERNAL_SOURCE.inter_company_order,
            purch_name = DBT_INTERNAL_SOURCE.purch_name,
            pool_id = DBT_INTERNAL_SOURCE.pool_id,
            requester = DBT_INTERNAL_SOURCE.requester,
            confirmed_receipt_date = DBT_INTERNAL_SOURCE.confirmed_receipt_date,
            delivery_terms = DBT_INTERNAL_SOURCE.delivery_terms,
            document_status = DBT_INTERNAL_SOURCE.document_status,
            purch_status_code = DBT_INTERNAL_SOURCE.purch_status_code,
            qty_orig_purch_units = DBT_INTERNAL_SOURCE.qty_orig_purch_units,
            reason_code = DBT_INTERNAL_SOURCE.reason_code,
            reason_comment = DBT_INTERNAL_SOURCE.reason_comment,
            item_name = DBT_INTERNAL_SOURCE.item_name,
            tax_item_group = DBT_INTERNAL_SOURCE.tax_item_group,
            line_status_code = DBT_INTERNAL_SOURCE.line_status_code,
            purchase_type = DBT_INTERNAL_SOURCE.purchase_type,
            purch_unit = DBT_INTERNAL_SOURCE.purch_unit,
            blocked = DBT_INTERNAL_SOURCE.blocked,
            tax_group = DBT_INTERNAL_SOURCE.tax_group,
            requested_receipt_date = DBT_INTERNAL_SOURCE.requested_receipt_date,
            received = DBT_INTERNAL_SOURCE.received,
            purch_line_net_amount = DBT_INTERNAL_SOURCE.purch_line_net_amount,
            pds_cw_qty_ord = DBT_INTERNAL_SOURCE.pds_cw_qty_ord,
            purch_price = DBT_INTERNAL_SOURCE.purch_price,
            po_edi_poa_flag = DBT_INTERNAL_SOURCE.po_edi_poa_flag,
            poa_confirm_flag = DBT_INTERNAL_SOURCE.poa_confirm_flag,
            qty_purch_units_ord = DBT_INTERNAL_SOURCE.qty_purch_units_ord,
            qty_invent_units_ord = DBT_INTERNAL_SOURCE.qty_invent_units_ord,
            invent_trans_id = DBT_INTERNAL_SOURCE.invent_trans_id,
            change_reason_code_type = DBT_INTERNAL_SOURCE.change_reason_code_type,
            vend_group = DBT_INTERNAL_SOURCE.vend_group,
            planner_name = DBT_INTERNAL_SOURCE.planner_name,
            purch_status_description = DBT_INTERNAL_SOURCE.purch_status_description,
            document_state = DBT_INTERNAL_SOURCE.document_state,
            change_reason_code_type_desc = DBT_INTERNAL_SOURCE.change_reason_code_type_desc,
            line_status_description = DBT_INTERNAL_SOURCE.line_status_description,
            remaining_qty = DBT_INTERNAL_SOURCE.remaining_qty,
            invent_weight = DBT_INTERNAL_SOURCE.invent_weight,
            extended_literage = DBT_INTERNAL_SOURCE.extended_literage,
            sink_modified_on = DBT_INTERNAL_SOURCE.sink_modified_on,
            updated_dt = DBT_INTERNAL_SOURCE.updated_dt,
            updated_by = DBT_INTERNAL_SOURCE.updated_by,
            source_system_cd = DBT_INTERNAL_SOURCE.source_system_cd,
            is_deleted = DBT_INTERNAL_SOURCE.is_deleted
      when not matched then insert (pk_hash_sk, date_expected_new_sk, date_expected_sk, date_ordered_sk, po_appointment_end_sk, employee_sk, location_sk, vendor_sk, item_sk, dataarea_id, purch_id, po_header_created_date, line_number, po_line_created_date, item_id, order_account, invent_location_id, expected_delivery_date, currency_code, change_reason_desc, poa_change_indicator, volume_per_qty, po_line_unit_weight, po_asn_setting, po_back_order_setting, po_chng_sub_mode, po_imp_destination_port, po_imp_goods_ready_no_ltr_than_date, po_sent_flag, po_yard_d_appointment_id, po_yard_d_appointment_start_date_time, po_subsource, under_bond, event_id, po_asn_resp, edi_po_a_msg, edi_fa_msg, bar_code, po_modified_by, attention_info, confirmed_delivery_date, invent_site_id, change_request_required, orig_expected_delivery_date, item_buyer_group_id, inter_company_order, purch_name, pool_id, requester, confirmed_receipt_date, delivery_terms, document_status, purch_status_code, qty_orig_purch_units, reason_code, reason_comment, item_name, tax_item_group, line_status_code, purchase_type, purch_unit, blocked, tax_group, requested_receipt_date, received, purch_line_net_amount, pds_cw_qty_ord, purch_price, po_edi_poa_flag, poa_confirm_flag, qty_purch_units_ord, qty_invent_units_ord, invent_trans_id, change_reason_code_type, vend_group, planner_name, purch_status_description, document_state, change_reason_code_type_desc, line_status_description, remaining_qty, invent_weight, extended_literage, sink_modified_on, created_dt, updated_dt, created_by, updated_by, source_system_cd, is_deleted)
      values (DBT_INTERNAL_SOURCE.pk_hash_sk, DBT_INTERNAL_SOURCE.date_expected_new_sk, DBT_INTERNAL_SOURCE.date_expected_sk, DBT_INTERNAL_SOURCE.date_ordered_sk, DBT_INTERNAL_SOURCE.po_appointment_end_sk, DBT_INTERNAL_SOURCE.employee_sk, DBT_INTERNAL_SOURCE.location_sk, DBT_INTERNAL_SOURCE.vendor_sk, DBT_INTERNAL_SOURCE.item_sk, DBT_INTERNAL_SOURCE.dataarea_id, DBT_INTERNAL_SOURCE.purch_id, DBT_INTERNAL_SOURCE.po_header_created_date, DBT_INTERNAL_SOURCE.line_number, DBT_INTERNAL_SOURCE.po_line_created_date, DBT_INTERNAL_SOURCE.item_id, DBT_INTERNAL_SOURCE.order_account, DBT_INTERNAL_SOURCE.invent_location_id, DBT_INTERNAL_SOURCE.expected_delivery_date, DBT_INTERNAL_SOURCE.currency_code, DBT_INTERNAL_SOURCE.change_reason_desc, DBT_INTERNAL_SOURCE.poa_change_indicator, DBT_INTERNAL_SOURCE.volume_per_qty, DBT_INTERNAL_SOURCE.po_line_unit_weight, DBT_INTERNAL_SOURCE.po_asn_setting, DBT_INTERNAL_SOURCE.po_back_order_setting, DBT_INTERNAL_SOURCE.po_chng_sub_mode, DBT_INTERNAL_SOURCE.po_imp_destination_port, DBT_INTERNAL_SOURCE.po_imp_goods_ready_no_ltr_than_date, DBT_INTERNAL_SOURCE.po_sent_flag, DBT_INTERNAL_SOURCE.po_yard_d_appointment_id, DBT_INTERNAL_SOURCE.po_yard_d_appointment_start_date_time, DBT_INTERNAL_SOURCE.po_subsource, DBT_INTERNAL_SOURCE.under_bond, DBT_INTERNAL_SOURCE.event_id, DBT_INTERNAL_SOURCE.po_asn_resp, DBT_INTERNAL_SOURCE.edi_po_a_msg, DBT_INTERNAL_SOURCE.edi_fa_msg, DBT_INTERNAL_SOURCE.bar_code, DBT_INTERNAL_SOURCE.po_modified_by, DBT_INTERNAL_SOURCE.attention_info, DBT_INTERNAL_SOURCE.confirmed_delivery_date, DBT_INTERNAL_SOURCE.invent_site_id, DBT_INTERNAL_SOURCE.change_request_required, DBT_INTERNAL_SOURCE.orig_expected_delivery_date, DBT_INTERNAL_SOURCE.item_buyer_group_id, DBT_INTERNAL_SOURCE.inter_company_order, DBT_INTERNAL_SOURCE.purch_name, DBT_INTERNAL_SOURCE.pool_id, DBT_INTERNAL_SOURCE.requester, DBT_INTERNAL_SOURCE.confirmed_receipt_date, DBT_INTERNAL_SOURCE.delivery_terms, DBT_INTERNAL_SOURCE.document_status, DBT_INTERNAL_SOURCE.purch_status_code, DBT_INTERNAL_SOURCE.qty_orig_purch_units, DBT_INTERNAL_SOURCE.reason_code, DBT_INTERNAL_SOURCE.reason_comment, DBT_INTERNAL_SOURCE.item_name, DBT_INTERNAL_SOURCE.tax_item_group, DBT_INTERNAL_SOURCE.line_status_code, DBT_INTERNAL_SOURCE.purchase_type, DBT_INTERNAL_SOURCE.purch_unit, DBT_INTERNAL_SOURCE.blocked, DBT_INTERNAL_SOURCE.tax_group, DBT_INTERNAL_SOURCE.requested_receipt_date, DBT_INTERNAL_SOURCE.received, DBT_INTERNAL_SOURCE.purch_line_net_amount, DBT_INTERNAL_SOURCE.pds_cw_qty_ord, DBT_INTERNAL_SOURCE.purch_price, DBT_INTERNAL_SOURCE.po_edi_poa_flag, DBT_INTERNAL_SOURCE.poa_confirm_flag, DBT_INTERNAL_SOURCE.qty_purch_units_ord, DBT_INTERNAL_SOURCE.qty_invent_units_ord, DBT_INTERNAL_SOURCE.invent_trans_id, DBT_INTERNAL_SOURCE.change_reason_code_type, DBT_INTERNAL_SOURCE.vend_group, DBT_INTERNAL_SOURCE.planner_name, DBT_INTERNAL_SOURCE.purch_status_description, DBT_INTERNAL_SOURCE.document_state, DBT_INTERNAL_SOURCE.change_reason_code_type_desc, DBT_INTERNAL_SOURCE.line_status_description, DBT_INTERNAL_SOURCE.remaining_qty, DBT_INTERNAL_SOURCE.invent_weight, DBT_INTERNAL_SOURCE.extended_literage, DBT_INTERNAL_SOURCE.sink_modified_on, DBT_INTERNAL_SOURCE.created_dt, DBT_INTERNAL_SOURCE.updated_dt, DBT_INTERNAL_SOURCE.created_by, DBT_INTERNAL_SOURCE.updated_by, DBT_INTERNAL_SOURCE.source_system_cd, DBT_INTERNAL_SOURCE.is_deleted)'''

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
# MAGIC CREATE TABLE IF NOT EXISTS lh_cdm_purch.fct_purchase_orders (
# MAGIC           pk_hash_sk STRING,
# MAGIC           date_expected_new_sk BIGINT,
# MAGIC           date_expected_sk BIGINT,
# MAGIC           date_ordered_sk BIGINT,
# MAGIC           po_appointment_end_sk BIGINT,
# MAGIC           employee_sk BIGINT,
# MAGIC           location_sk BIGINT,
# MAGIC           vendor_sk BIGINT,
# MAGIC           item_sk BIGINT,
# MAGIC           dataarea_id STRING,
# MAGIC           purch_id STRING,
# MAGIC           po_header_created_date DATE,
# MAGIC           line_number BIGINT,
# MAGIC           po_line_created_date DATE,
# MAGIC           item_id STRING,
# MAGIC           order_account STRING,
# MAGIC           invent_location_id STRING,
# MAGIC           expected_delivery_date TIMESTAMP,
# MAGIC           currency_code STRING,
# MAGIC           change_reason_desc STRING,
# MAGIC           poa_change_indicator BIGINT,
# MAGIC           volume_per_qty DECIMAL(38,6),
# MAGIC           po_line_unit_weight DECIMAL(38,12),
# MAGIC           po_asn_setting BIGINT,
# MAGIC           po_back_order_setting BIGINT,
# MAGIC           po_chng_sub_mode STRING,
# MAGIC           po_imp_destination_port STRING,
# MAGIC           po_imp_goods_ready_no_ltr_than_date TIMESTAMP,
# MAGIC           po_sent_flag BIGINT,
# MAGIC           po_yard_d_appointment_id STRING,
# MAGIC           po_yard_d_appointment_start_date_time TIMESTAMP,
# MAGIC           po_subsource STRING,
# MAGIC           under_bond BIGINT,
# MAGIC           event_id STRING,
# MAGIC           po_asn_resp BIGINT,
# MAGIC           edi_po_a_msg BIGINT,
# MAGIC           edi_fa_msg BIGINT,
# MAGIC           bar_code STRING,
# MAGIC           po_modified_by STRING,
# MAGIC           attention_info STRING,
# MAGIC           confirmed_delivery_date TIMESTAMP,
# MAGIC           invent_site_id STRING,
# MAGIC           change_request_required BIGINT,
# MAGIC           orig_expected_delivery_date TIMESTAMP,
# MAGIC           item_buyer_group_id STRING,
# MAGIC           inter_company_order BIGINT,
# MAGIC           purch_name STRING,
# MAGIC           pool_id STRING,
# MAGIC           requester BIGINT,
# MAGIC           confirmed_receipt_date TIMESTAMP,
# MAGIC           delivery_terms STRING,
# MAGIC           document_status BIGINT,
# MAGIC           purch_status_code BIGINT,
# MAGIC           qty_orig_purch_units DECIMAL(38,6),
# MAGIC           reason_code STRING,
# MAGIC           reason_comment STRING,
# MAGIC           item_name STRING,
# MAGIC           tax_item_group STRING,
# MAGIC           line_status_code BIGINT,
# MAGIC           purchase_type BIGINT,
# MAGIC           purch_unit STRING,
# MAGIC           blocked BIGINT,
# MAGIC           tax_group STRING,
# MAGIC           requested_receipt_date TIMESTAMP,
# MAGIC           received DECIMAL(38,6),
# MAGIC           purch_line_net_amount DECIMAL(38,6),
# MAGIC           pds_cw_qty_ord DECIMAL(38,6),
# MAGIC           purch_price DECIMAL(38,6),
# MAGIC           po_edi_poa_flag BIGINT,
# MAGIC           poa_confirm_flag BIGINT,
# MAGIC           qty_purch_units_ord DECIMAL(38,6),
# MAGIC           qty_invent_units_ord DECIMAL(38,6),
# MAGIC           invent_trans_id STRING,
# MAGIC           change_reason_code_type BIGINT,
# MAGIC           vend_group STRING,
# MAGIC           planner_name STRING,
# MAGIC           purch_status_description STRING,
# MAGIC           document_state STRING,
# MAGIC           change_reason_code_type_desc STRING,
# MAGIC           line_status_description STRING,
# MAGIC           remaining_qty DECIMAL(19,2),
# MAGIC           invent_weight DECIMAL(37,4),
# MAGIC           extended_literage DECIMAL(37,4),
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
# MAGIC     create or replace temporary view fct_purchase_orders__dbt_tmp as
# MAGIC WITH purchtable AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_d365.purchtable
# MAGIC     WHERE 
# MAGIC         dataareaid IN (1000, 2000)
# MAGIC         AND IFNULL(purchid,'') <> ''
# MAGIC ),
# MAGIC purchtableversion AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_d365.purchtableversion
# MAGIC     WHERE dataareaid IN (1000, 2000)
# MAGIC ),
# MAGIC purchlinehistory AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_d365.purchlinehistory
# MAGIC     WHERE dataareaid IN (1000, 2000)
# MAGIC ),
# MAGIC purchline AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_d365.purchline
# MAGIC     WHERE dataareaid IN (1000, 2000)
# MAGIC ),
# MAGIC metpurchline AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_d365.metpurchline
# MAGIC     WHERE dataareaid IN (1000, 2000)
# MAGIC ),
# MAGIC metpochangereasoncodesetup AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_d365.metpochangereasoncodesetup
# MAGIC     WHERE dataareaid IN (1000, 2000)
# MAGIC ),
# MAGIC metpurchtable AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_d365.metpurchtable
# MAGIC     WHERE dataareaid IN (1000, 2000)
# MAGIC ),
# MAGIC reasontableref AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_d365.reasontableref
# MAGIC     WHERE dataareaid IN (1000, 2000)
# MAGIC ),
# MAGIC inventbuyergroup AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_d365.inventbuyergroup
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
# MAGIC dim_employee AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_cdm_cmn.dim_employee
# MAGIC ),
# MAGIC ptv_latest AS (
# MAGIC     SELECT 
# MAGIC         ptv.purchid,
# MAGIC         ptv.purchiddataareaid,
# MAGIC         plh.deliverydate,
# MAGIC         ptv.versiondatetime,
# MAGIC         ROW_NUMBER() OVER (
# MAGIC             PARTITION BY ptv.purchid,
# MAGIC             ptv.purchiddataareaid ORDER BY ptv.versiondatetime DESC
# MAGIC         ) AS rn
# MAGIC     FROM purchtableversion AS ptv
# MAGIC     JOIN purchlinehistory AS plh ON plh.purchid = ptv.purchid
# MAGIC ),
# MAGIC ptv_earliest AS (
# MAGIC     SELECT 
# MAGIC         ptv.purchid,
# MAGIC         ptv.purchiddataareaid,
# MAGIC         plh.purchqty,
# MAGIC         plh.deliverydate,
# MAGIC         ptv.versiondatetime,
# MAGIC         ROW_NUMBER() OVER (
# MAGIC             PARTITION BY ptv.purchid,
# MAGIC             ptv.purchiddataareaid ORDER BY ptv.versiondatetime ASC
# MAGIC         ) AS rn
# MAGIC     FROM purchtableversion AS ptv
# MAGIC     JOIN purchlinehistory AS plh ON plh.purchid = ptv.purchid
# MAGIC ),
# MAGIC final AS (
# MAGIC     SELECT
# MAGIC         SHA2(CONCAT(COALESCE(CAST(pt.dataareaid AS STRING), '_null'), '||', COALESCE(CAST(pt.purchid AS STRING), '_null'), '||', COALESCE(CAST(pl.linenumber AS STRING), '_null')), 256) AS pk_hash_sk,
# MAGIC         CASE 
# MAGIC         WHEN pt.deliverydate IS NULL THEN 19000101
# MAGIC         ELSE CAST(DATE_FORMAT(pt.deliverydate, 'yyyyMMdd') AS INT)
# MAGIC     END AS date_expected_new_sk,
# MAGIC         CASE 
# MAGIC         WHEN ptvE.deliverydate IS NULL THEN 19000101
# MAGIC         ELSE CAST(DATE_FORMAT(ptvE.deliverydate, 'yyyyMMdd') AS INT)
# MAGIC     END AS date_expected_sk,
# MAGIC         CASE 
# MAGIC         WHEN pt.createddatetime IS NULL THEN 19000101
# MAGIC         ELSE CAST(DATE_FORMAT(pt.createddatetime, 'yyyyMMdd') AS INT)
# MAGIC     END AS date_ordered_sk,
# MAGIC         CASE 
# MAGIC         WHEN mpt.poyarddappointmentenddatetime IS NULL THEN 19000101
# MAGIC         ELSE CAST(DATE_FORMAT(mpt.poyarddappointmentenddatetime, 'yyyyMMdd') AS INT)
# MAGIC     END AS po_appointment_end_sk,
# MAGIC         COALESCE(de.employee_sk, -1) AS employee_sk,
# MAGIC         COALESCE(dl.location_sk, -1) AS location_sk,
# MAGIC         COALESCE(dv.vendor_sk, -1) AS vendor_sk,
# MAGIC         COALESCE(di.item_sk, -1) AS item_sk,
# MAGIC         pt.dataareaid AS dataarea_id,
# MAGIC         pt.purchid AS purch_id,
# MAGIC         DATE(pt.createddatetime) AS po_header_created_date,
# MAGIC         pl.linenumber AS line_number,
# MAGIC         DATE(pl.createddatetime) AS po_line_created_date,
# MAGIC         pl.itemid AS item_id,
# MAGIC         pt.orderaccount AS order_account,
# MAGIC         pt.inventlocationid AS invent_location_id,
# MAGIC         ptvL.deliverydate AS expected_delivery_date, -- latest version per PO (ptv_latest)
# MAGIC         pt.currencycode AS currency_code,
# MAGIC         mpcr.changereasondesc AS change_reason_desc,
# MAGIC         mpl.poachangeindicator AS poa_change_indicator,
# MAGIC         mpl.volumeperqty AS volume_per_qty,
# MAGIC         mpl.weightperqty AS po_line_unit_weight,
# MAGIC         mpt.poasnsetting AS po_asn_setting,
# MAGIC         mpt.pobackordersetting AS po_back_order_setting,
# MAGIC         mpt.pochngsubmode AS po_chng_sub_mode,
# MAGIC         mpt.poimpdestinationport AS po_imp_destination_port,
# MAGIC         mpt.poimpgoodsreadynoltrthandate AS po_imp_goods_ready_no_ltr_than_date,
# MAGIC         mpt.posentflag AS po_sent_flag,
# MAGIC         mpt.poyarddappointmentid AS po_yard_d_appointment_id,
# MAGIC         mpt.poyarddappointmentstartdatetime AS po_yard_d_appointment_start_date_time,
# MAGIC         mpt.posubsource AS po_subsource,
# MAGIC         mpt.underbond AS under_bond,
# MAGIC         mpt.eventid AS event_id,
# MAGIC         mpt.poasnresp AS po_asn_resp,
# MAGIC         mpt.poedipoamsg AS edi_po_a_msg, -- Check transformation in CDL mapping
# MAGIC         mpt.poedifamsg AS edi_fa_msg,
# MAGIC         pl.barcode AS bar_code,
# MAGIC         pl.modifiedby AS po_modified_by,
# MAGIC         pt.reqattention AS attention_info,
# MAGIC         pt.confirmeddlv AS confirmed_delivery_date,
# MAGIC         pt.inventsiteid AS invent_site_id,
# MAGIC         pt.changerequestrequired AS change_request_required, -- Question raised in IssueTracker #1
# MAGIC         ptvE.deliverydate AS orig_expected_delivery_date,
# MAGIC         pt.itembuyergroupid AS item_buyer_group_id,
# MAGIC         pt.intercompanyorder AS inter_company_order,
# MAGIC         pt.purchname AS purch_name,
# MAGIC         pt.purchpoolid AS pool_id,
# MAGIC         pt.requester AS requester,
# MAGIC         pt.receiptdateconfirmed AS confirmed_receipt_date,
# MAGIC         pt.dlvterm AS delivery_terms,
# MAGIC         pt.documentstatus AS document_status,
# MAGIC         pt.purchstatus AS purch_status_code,
# MAGIC         ptvE.purchqty AS qty_orig_purch_units, -- earliest version per PO (ptv_earliest)
# MAGIC         rtr.reason AS reason_code,
# MAGIC         rtr.reasoncomment AS reason_comment,
# MAGIC         pl.name AS item_name,
# MAGIC         pl.taxitemgroup AS tax_item_group,
# MAGIC         pl.purchstatus AS line_status_code,
# MAGIC         pl.purchasetype AS purchase_type,
# MAGIC         pl.purchunit AS purch_unit,
# MAGIC         pl.blocked AS blocked,
# MAGIC         pl.taxgroup AS tax_group,
# MAGIC         pl.deliverydate AS requested_receipt_date, -- Question raised in IssueTracker #5
# MAGIC         pl.purchreceivednow AS received,
# MAGIC         pl.lineamount AS purch_line_net_amount,
# MAGIC         pl.pdscwqty AS pds_cw_qty_ord,
# MAGIC         pl.purchprice AS purch_price,
# MAGIC         mpt.poedipoamsg AS po_edi_poa_flag, -- Question raised in IssueTracker #3,4
# MAGIC         mpt.poedipoamsg AS poa_confirm_flag,
# MAGIC         pl.purchqty AS qty_purch_units_ord,
# MAGIC         pl.qtyordered AS qty_invent_units_ord,
# MAGIC         pl.inventtransid AS invent_trans_id,
# MAGIC         mpcr.changereasoncodetype AS change_reason_code_type,
# MAGIC         -- New fields added
# MAGIC         CASE 
# MAGIC             WHEN pt.vendgroup = 'Intercmp'
# MAGIC                 THEN 'Internal'
# MAGIC             ELSE 'Not Internal'
# MAGIC             END AS vend_group,
# MAGIC         dpt.name AS planner_name,
# MAGIC         CASE 
# MAGIC             WHEN pt.purchstatus = 0
# MAGIC                 THEN 'None'
# MAGIC             WHEN pt.purchstatus = 1
# MAGIC                 THEN 'Open order'
# MAGIC             WHEN pt.purchstatus = 2
# MAGIC                 THEN 'Received'
# MAGIC             WHEN pt.purchstatus = 3
# MAGIC                 THEN 'Invoiced'
# MAGIC             WHEN pt.purchstatus = 4
# MAGIC                 THEN 'Canceled'
# MAGIC             ELSE 'UNKNOWN'
# MAGIC             END AS purch_status_description,
# MAGIC         CASE 
# MAGIC             WHEN pt.documentstate = 0
# MAGIC                 THEN 'Draft'
# MAGIC             WHEN pt.documentstate = 10
# MAGIC                 THEN 'In review'
# MAGIC             WHEN pt.documentstate = 20
# MAGIC                 THEN 'Rejected'
# MAGIC             WHEN pt.documentstate = 30
# MAGIC                 THEN 'Approved'
# MAGIC             WHEN pt.documentstate = 35
# MAGIC                 THEN 'In external review'
# MAGIC             WHEN pt.documentstate = 40 -- Changed status mapping after consultation with Rondell
# MAGIC                 THEN 'Confirmed'
# MAGIC             WHEN pt.documentstate = 50
# MAGIC                 THEN 'Finalized'
# MAGIC             ELSE 'UNKNOWN'
# MAGIC             END AS document_state,
# MAGIC         CASE 
# MAGIC             WHEN mpcr.changereasoncodetype = '0'
# MAGIC                 THEN 'Metcash'
# MAGIC             WHEN mpcr.changereasoncodetype = '1'
# MAGIC                 THEN 'Vendor'
# MAGIC             WHEN mpcr.changereasoncodetype = '2'
# MAGIC                 THEN 'External'
# MAGIC             ELSE 'UNKNOWN'
# MAGIC             END AS change_reason_code_type_desc,
# MAGIC         -- (CAST(IFNULL(pl.qtyordered, 0) AS DECIMAL) / di.itemsalespack) * ip.price AS line_amount_at_base_price_inventory,
# MAGIC         --NULL AS line_amount_at_base_price_inventory,          -- Iteration 2 as the item field does not exist in the source table
# MAGIC         -- CAST(IFNULL(pl.qtyordered, 0) AS DECIMAL) /di.salesitempack AS QTY_SALES_UNITS_ORD
# MAGIC         --NULL AS qty_sales_units_ord,                        -- Iteration 2 as the item field does not exist in the source table
# MAGIC         --NULL AS proforma_amt_retained_cost,
# MAGIC         CASE 
# MAGIC             WHEN pt.purchstatus = 1
# MAGIC                 THEN 'Open Order'
# MAGIC             WHEN pt.purchstatus = 2
# MAGIC                 THEN 'Received'
# MAGIC             WHEN pt.purchstatus = 3
# MAGIC                 THEN 'Invoiced'
# MAGIC             WHEN pt.purchstatus = 4
# MAGIC                 THEN 'Canceled'
# MAGIC             ELSE '-'
# MAGIC             END AS line_status_description,
# MAGIC         CAST(IFNULL(pl.qtyordered, 0) AS DECIMAL(18, 2)) - CAST(IFNULL(pl.purchreceivednow, 0) AS DECIMAL(18, 2)) AS remaining_qty,
# MAGIC         CAST(IFNULL(pl.qtyordered, 0) AS DECIMAL(18, 2)) * CAST(IFNULL(di.item_weight, 0) AS DECIMAL(18, 2)) AS invent_weight,
# MAGIC         CAST(IFNULL(pl.qtyordered, 0) AS DECIMAL(18, 2)) * CAST(IFNULL(di.bottle_size, 0) AS DECIMAL(18, 2)) AS extended_literage,
# MAGIC         --NULL AS sticks_in_sales_unit,
# MAGIC         --NULL AS sticks_in_invent_unit,
# MAGIC         GREATEST(
# MAGIC             COALESCE(pt.sinkmodifiedon, TIMESTAMP('1900-01-01')),
# MAGIC             COALESCE(pl.sinkmodifiedon, TIMESTAMP('1900-01-01')),
# MAGIC             COALESCE(mpl.sinkmodifiedon, TIMESTAMP('1900-01-01')),
# MAGIC             COALESCE(mpt.sinkmodifiedon, TIMESTAMP('1900-01-01')),
# MAGIC             COALESCE(mpcr.sinkmodifiedon, TIMESTAMP('1900-01-01')),
# MAGIC             COALESCE(rtr.sinkmodifiedon, TIMESTAMP('1900-01-01'))
# MAGIC         ) AS sink_modified_on,
# MAGIC         CURRENT_TIMESTAMP() AS created_dt,
# MAGIC         CURRENT_TIMESTAMP() AS updated_dt,
# MAGIC         'MANUAL' AS created_by,
# MAGIC         'MANUAL' AS updated_by,
# MAGIC         20 AS source_system_cd,
# MAGIC         (COALESCE(pt.isdelete, false) OR COALESCE(pl.isdelete, false)) AS is_deleted
# MAGIC     FROM purchtable pt
# MAGIC     JOIN purchline pl ON pt.purchid = pl.purchid
# MAGIC         AND pt.dataareaid = pl.dataareaid
# MAGIC     LEFT JOIN metpurchline mpl ON pl.recid = mpl.purchline
# MAGIC         AND pt.dataareaid = mpl.dataareaid
# MAGIC     LEFT JOIN metpochangereasoncodesetup mpcr ON mpl.changereasoncode = mpcr.changereasoncode
# MAGIC     LEFT JOIN metpurchtable mpt ON pt.recid = mpt.purchtable
# MAGIC         AND mpt.dataareaid = pt.dataareaid
# MAGIC     LEFT JOIN reasontableref rtr ON pt.reasontableref = rtr.recid
# MAGIC         AND rtr.dataareaid = pt.dataareaid
# MAGIC     LEFT JOIN inventbuyergroup ibg ON ibg.group = pt.itembuyergroupid
# MAGIC         AND ibg.dataareaid = pt.dataareaid
# MAGIC     LEFT JOIN hcmworker hcm ON hcm.recid = ibg.metorderer
# MAGIC     LEFT JOIN dirpartytable dpt ON hcm.person = dpt.recid
# MAGIC     LEFT JOIN ptv_latest AS ptvL ON ptvL.purchid = pt.purchid
# MAGIC         AND ptvL.purchiddataareaid = pt.dataareaid
# MAGIC         AND ptvL.rn = 1
# MAGIC     LEFT JOIN ptv_earliest AS ptvE ON ptvE.purchid = pt.purchid
# MAGIC         AND ptvE.purchiddataareaid = pt.dataareaid
# MAGIC         AND ptvE.rn = 1
# MAGIC     LEFT JOIN dim_location dl ON dl.branch_num = pt.inventlocationid
# MAGIC     LEFT JOIN dim_employee de ON de.employee_cd = CONCAT(
# MAGIC         dl.bus_pillar_cd,
# MAGIC         dl.branch_num,
# MAGIC         pt.itembuyergroupid
# MAGIC     )
# MAGIC     LEFT JOIN dim_vendor dv 
# MAGIC         ON dv.supplier_cd = pt.orderaccount
# MAGIC         AND dv.assigned_wh = pt.inventlocationid
# MAGIC     LEFT JOIN dim_item di
# MAGIC         ON di.product_cd = pl.itemid
# MAGIC         AND di.brch_num = pt.inventlocationid
# MAGIC         --AND di.dataareaid = pt.dataareaid
# MAGIC         AND di.source_system_cd IN (1, 20)
# MAGIC     -- WHERE pt.documentstate = 40 -- Confirmed POs     -- Removed the filter to include all POs as per the discussion with BAs and modelling team (27/08/2025)
# MAGIC     WHERE IFNULL(pl.purchid,'') <> ''
# MAGIC )
# MAGIC SELECT *
# MAGIC FROM final
# MAGIC WHERE sink_modified_on >= COALESCE((SELECT DATE_SUB(MAX(sink_modified_on), 1) FROM lh_cdm_purch.fct_purchase_orders), '1900-01-01')

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC   merge into lh_cdm_purch.fct_purchase_orders as DBT_INTERNAL_DEST
# MAGIC       using fct_purchase_orders__dbt_tmp as DBT_INTERNAL_SOURCE
# MAGIC       on 
# MAGIC               DBT_INTERNAL_SOURCE.pk_hash_sk = DBT_INTERNAL_DEST.pk_hash_sk
# MAGIC       when matched then update set
# MAGIC             pk_hash_sk = DBT_INTERNAL_SOURCE.pk_hash_sk,
# MAGIC             date_expected_new_sk = DBT_INTERNAL_SOURCE.date_expected_new_sk,
# MAGIC             date_expected_sk = DBT_INTERNAL_SOURCE.date_expected_sk,
# MAGIC             date_ordered_sk = DBT_INTERNAL_SOURCE.date_ordered_sk,
# MAGIC             po_appointment_end_sk = DBT_INTERNAL_SOURCE.po_appointment_end_sk,
# MAGIC             employee_sk = DBT_INTERNAL_SOURCE.employee_sk,
# MAGIC             location_sk = DBT_INTERNAL_SOURCE.location_sk,
# MAGIC             vendor_sk = DBT_INTERNAL_SOURCE.vendor_sk,
# MAGIC             item_sk = DBT_INTERNAL_SOURCE.item_sk,
# MAGIC             dataarea_id = DBT_INTERNAL_SOURCE.dataarea_id,
# MAGIC             purch_id = DBT_INTERNAL_SOURCE.purch_id,
# MAGIC             po_header_created_date = DBT_INTERNAL_SOURCE.po_header_created_date,
# MAGIC             line_number = DBT_INTERNAL_SOURCE.line_number,
# MAGIC             po_line_created_date = DBT_INTERNAL_SOURCE.po_line_created_date,
# MAGIC             item_id = DBT_INTERNAL_SOURCE.item_id,
# MAGIC             order_account = DBT_INTERNAL_SOURCE.order_account,
# MAGIC             invent_location_id = DBT_INTERNAL_SOURCE.invent_location_id,
# MAGIC             expected_delivery_date = DBT_INTERNAL_SOURCE.expected_delivery_date,
# MAGIC             currency_code = DBT_INTERNAL_SOURCE.currency_code,
# MAGIC             change_reason_desc = DBT_INTERNAL_SOURCE.change_reason_desc,
# MAGIC             poa_change_indicator = DBT_INTERNAL_SOURCE.poa_change_indicator,
# MAGIC             volume_per_qty = DBT_INTERNAL_SOURCE.volume_per_qty,
# MAGIC             po_line_unit_weight = DBT_INTERNAL_SOURCE.po_line_unit_weight,
# MAGIC             po_asn_setting = DBT_INTERNAL_SOURCE.po_asn_setting,
# MAGIC             po_back_order_setting = DBT_INTERNAL_SOURCE.po_back_order_setting,
# MAGIC             po_chng_sub_mode = DBT_INTERNAL_SOURCE.po_chng_sub_mode,
# MAGIC             po_imp_destination_port = DBT_INTERNAL_SOURCE.po_imp_destination_port,
# MAGIC             po_imp_goods_ready_no_ltr_than_date = DBT_INTERNAL_SOURCE.po_imp_goods_ready_no_ltr_than_date,
# MAGIC             po_sent_flag = DBT_INTERNAL_SOURCE.po_sent_flag,
# MAGIC             po_yard_d_appointment_id = DBT_INTERNAL_SOURCE.po_yard_d_appointment_id,
# MAGIC             po_yard_d_appointment_start_date_time = DBT_INTERNAL_SOURCE.po_yard_d_appointment_start_date_time,
# MAGIC             po_subsource = DBT_INTERNAL_SOURCE.po_subsource,
# MAGIC             under_bond = DBT_INTERNAL_SOURCE.under_bond,
# MAGIC             event_id = DBT_INTERNAL_SOURCE.event_id,
# MAGIC             po_asn_resp = DBT_INTERNAL_SOURCE.po_asn_resp,
# MAGIC             edi_po_a_msg = DBT_INTERNAL_SOURCE.edi_po_a_msg,
# MAGIC             edi_fa_msg = DBT_INTERNAL_SOURCE.edi_fa_msg,
# MAGIC             bar_code = DBT_INTERNAL_SOURCE.bar_code,
# MAGIC             po_modified_by = DBT_INTERNAL_SOURCE.po_modified_by,
# MAGIC             attention_info = DBT_INTERNAL_SOURCE.attention_info,
# MAGIC             confirmed_delivery_date = DBT_INTERNAL_SOURCE.confirmed_delivery_date,
# MAGIC             invent_site_id = DBT_INTERNAL_SOURCE.invent_site_id,
# MAGIC             change_request_required = DBT_INTERNAL_SOURCE.change_request_required,
# MAGIC             orig_expected_delivery_date = DBT_INTERNAL_SOURCE.orig_expected_delivery_date,
# MAGIC             item_buyer_group_id = DBT_INTERNAL_SOURCE.item_buyer_group_id,
# MAGIC             inter_company_order = DBT_INTERNAL_SOURCE.inter_company_order,
# MAGIC             purch_name = DBT_INTERNAL_SOURCE.purch_name,
# MAGIC             pool_id = DBT_INTERNAL_SOURCE.pool_id,
# MAGIC             requester = DBT_INTERNAL_SOURCE.requester,
# MAGIC             confirmed_receipt_date = DBT_INTERNAL_SOURCE.confirmed_receipt_date,
# MAGIC             delivery_terms = DBT_INTERNAL_SOURCE.delivery_terms,
# MAGIC             document_status = DBT_INTERNAL_SOURCE.document_status,
# MAGIC             purch_status_code = DBT_INTERNAL_SOURCE.purch_status_code,
# MAGIC             qty_orig_purch_units = DBT_INTERNAL_SOURCE.qty_orig_purch_units,
# MAGIC             reason_code = DBT_INTERNAL_SOURCE.reason_code,
# MAGIC             reason_comment = DBT_INTERNAL_SOURCE.reason_comment,
# MAGIC             item_name = DBT_INTERNAL_SOURCE.item_name,
# MAGIC             tax_item_group = DBT_INTERNAL_SOURCE.tax_item_group,
# MAGIC             line_status_code = DBT_INTERNAL_SOURCE.line_status_code,
# MAGIC             purchase_type = DBT_INTERNAL_SOURCE.purchase_type,
# MAGIC             purch_unit = DBT_INTERNAL_SOURCE.purch_unit,
# MAGIC             blocked = DBT_INTERNAL_SOURCE.blocked,
# MAGIC             tax_group = DBT_INTERNAL_SOURCE.tax_group,
# MAGIC             requested_receipt_date = DBT_INTERNAL_SOURCE.requested_receipt_date,
# MAGIC             received = DBT_INTERNAL_SOURCE.received,
# MAGIC             purch_line_net_amount = DBT_INTERNAL_SOURCE.purch_line_net_amount,
# MAGIC             pds_cw_qty_ord = DBT_INTERNAL_SOURCE.pds_cw_qty_ord,
# MAGIC             purch_price = DBT_INTERNAL_SOURCE.purch_price,
# MAGIC             po_edi_poa_flag = DBT_INTERNAL_SOURCE.po_edi_poa_flag,
# MAGIC             poa_confirm_flag = DBT_INTERNAL_SOURCE.poa_confirm_flag,
# MAGIC             qty_purch_units_ord = DBT_INTERNAL_SOURCE.qty_purch_units_ord,
# MAGIC             qty_invent_units_ord = DBT_INTERNAL_SOURCE.qty_invent_units_ord,
# MAGIC             invent_trans_id = DBT_INTERNAL_SOURCE.invent_trans_id,
# MAGIC             change_reason_code_type = DBT_INTERNAL_SOURCE.change_reason_code_type,
# MAGIC             vend_group = DBT_INTERNAL_SOURCE.vend_group,
# MAGIC             planner_name = DBT_INTERNAL_SOURCE.planner_name,
# MAGIC             purch_status_description = DBT_INTERNAL_SOURCE.purch_status_description,
# MAGIC             document_state = DBT_INTERNAL_SOURCE.document_state,
# MAGIC             change_reason_code_type_desc = DBT_INTERNAL_SOURCE.change_reason_code_type_desc,
# MAGIC             line_status_description = DBT_INTERNAL_SOURCE.line_status_description,
# MAGIC             remaining_qty = DBT_INTERNAL_SOURCE.remaining_qty,
# MAGIC             invent_weight = DBT_INTERNAL_SOURCE.invent_weight,
# MAGIC             extended_literage = DBT_INTERNAL_SOURCE.extended_literage,
# MAGIC             sink_modified_on = DBT_INTERNAL_SOURCE.sink_modified_on,
# MAGIC             updated_dt = DBT_INTERNAL_SOURCE.updated_dt,
# MAGIC             updated_by = DBT_INTERNAL_SOURCE.updated_by,
# MAGIC             source_system_cd = DBT_INTERNAL_SOURCE.source_system_cd,
# MAGIC             is_deleted = DBT_INTERNAL_SOURCE.is_deleted
# MAGIC       when not matched then insert (pk_hash_sk, date_expected_new_sk, date_expected_sk, date_ordered_sk, po_appointment_end_sk, employee_sk, location_sk, vendor_sk, item_sk, dataarea_id, purch_id, po_header_created_date, line_number, po_line_created_date, item_id, order_account, invent_location_id, expected_delivery_date, currency_code, change_reason_desc, poa_change_indicator, volume_per_qty, po_line_unit_weight, po_asn_setting, po_back_order_setting, po_chng_sub_mode, po_imp_destination_port, po_imp_goods_ready_no_ltr_than_date, po_sent_flag, po_yard_d_appointment_id, po_yard_d_appointment_start_date_time, po_subsource, under_bond, event_id, po_asn_resp, edi_po_a_msg, edi_fa_msg, bar_code, po_modified_by, attention_info, confirmed_delivery_date, invent_site_id, change_request_required, orig_expected_delivery_date, item_buyer_group_id, inter_company_order, purch_name, pool_id, requester, confirmed_receipt_date, delivery_terms, document_status, purch_status_code, qty_orig_purch_units, reason_code, reason_comment, item_name, tax_item_group, line_status_code, purchase_type, purch_unit, blocked, tax_group, requested_receipt_date, received, purch_line_net_amount, pds_cw_qty_ord, purch_price, po_edi_poa_flag, poa_confirm_flag, qty_purch_units_ord, qty_invent_units_ord, invent_trans_id, change_reason_code_type, vend_group, planner_name, purch_status_description, document_state, change_reason_code_type_desc, line_status_description, remaining_qty, invent_weight, extended_literage, sink_modified_on, created_dt, updated_dt, created_by, updated_by, source_system_cd, is_deleted)
# MAGIC       values (DBT_INTERNAL_SOURCE.pk_hash_sk, DBT_INTERNAL_SOURCE.date_expected_new_sk, DBT_INTERNAL_SOURCE.date_expected_sk, DBT_INTERNAL_SOURCE.date_ordered_sk, DBT_INTERNAL_SOURCE.po_appointment_end_sk, DBT_INTERNAL_SOURCE.employee_sk, DBT_INTERNAL_SOURCE.location_sk, DBT_INTERNAL_SOURCE.vendor_sk, DBT_INTERNAL_SOURCE.item_sk, DBT_INTERNAL_SOURCE.dataarea_id, DBT_INTERNAL_SOURCE.purch_id, DBT_INTERNAL_SOURCE.po_header_created_date, DBT_INTERNAL_SOURCE.line_number, DBT_INTERNAL_SOURCE.po_line_created_date, DBT_INTERNAL_SOURCE.item_id, DBT_INTERNAL_SOURCE.order_account, DBT_INTERNAL_SOURCE.invent_location_id, DBT_INTERNAL_SOURCE.expected_delivery_date, DBT_INTERNAL_SOURCE.currency_code, DBT_INTERNAL_SOURCE.change_reason_desc, DBT_INTERNAL_SOURCE.poa_change_indicator, DBT_INTERNAL_SOURCE.volume_per_qty, DBT_INTERNAL_SOURCE.po_line_unit_weight, DBT_INTERNAL_SOURCE.po_asn_setting, DBT_INTERNAL_SOURCE.po_back_order_setting, DBT_INTERNAL_SOURCE.po_chng_sub_mode, DBT_INTERNAL_SOURCE.po_imp_destination_port, DBT_INTERNAL_SOURCE.po_imp_goods_ready_no_ltr_than_date, DBT_INTERNAL_SOURCE.po_sent_flag, DBT_INTERNAL_SOURCE.po_yard_d_appointment_id, DBT_INTERNAL_SOURCE.po_yard_d_appointment_start_date_time, DBT_INTERNAL_SOURCE.po_subsource, DBT_INTERNAL_SOURCE.under_bond, DBT_INTERNAL_SOURCE.event_id, DBT_INTERNAL_SOURCE.po_asn_resp, DBT_INTERNAL_SOURCE.edi_po_a_msg, DBT_INTERNAL_SOURCE.edi_fa_msg, DBT_INTERNAL_SOURCE.bar_code, DBT_INTERNAL_SOURCE.po_modified_by, DBT_INTERNAL_SOURCE.attention_info, DBT_INTERNAL_SOURCE.confirmed_delivery_date, DBT_INTERNAL_SOURCE.invent_site_id, DBT_INTERNAL_SOURCE.change_request_required, DBT_INTERNAL_SOURCE.orig_expected_delivery_date, DBT_INTERNAL_SOURCE.item_buyer_group_id, DBT_INTERNAL_SOURCE.inter_company_order, DBT_INTERNAL_SOURCE.purch_name, DBT_INTERNAL_SOURCE.pool_id, DBT_INTERNAL_SOURCE.requester, DBT_INTERNAL_SOURCE.confirmed_receipt_date, DBT_INTERNAL_SOURCE.delivery_terms, DBT_INTERNAL_SOURCE.document_status, DBT_INTERNAL_SOURCE.purch_status_code, DBT_INTERNAL_SOURCE.qty_orig_purch_units, DBT_INTERNAL_SOURCE.reason_code, DBT_INTERNAL_SOURCE.reason_comment, DBT_INTERNAL_SOURCE.item_name, DBT_INTERNAL_SOURCE.tax_item_group, DBT_INTERNAL_SOURCE.line_status_code, DBT_INTERNAL_SOURCE.purchase_type, DBT_INTERNAL_SOURCE.purch_unit, DBT_INTERNAL_SOURCE.blocked, DBT_INTERNAL_SOURCE.tax_group, DBT_INTERNAL_SOURCE.requested_receipt_date, DBT_INTERNAL_SOURCE.received, DBT_INTERNAL_SOURCE.purch_line_net_amount, DBT_INTERNAL_SOURCE.pds_cw_qty_ord, DBT_INTERNAL_SOURCE.purch_price, DBT_INTERNAL_SOURCE.po_edi_poa_flag, DBT_INTERNAL_SOURCE.poa_confirm_flag, DBT_INTERNAL_SOURCE.qty_purch_units_ord, DBT_INTERNAL_SOURCE.qty_invent_units_ord, DBT_INTERNAL_SOURCE.invent_trans_id, DBT_INTERNAL_SOURCE.change_reason_code_type, DBT_INTERNAL_SOURCE.vend_group, DBT_INTERNAL_SOURCE.planner_name, DBT_INTERNAL_SOURCE.purch_status_description, DBT_INTERNAL_SOURCE.document_state, DBT_INTERNAL_SOURCE.change_reason_code_type_desc, DBT_INTERNAL_SOURCE.line_status_description, DBT_INTERNAL_SOURCE.remaining_qty, DBT_INTERNAL_SOURCE.invent_weight, DBT_INTERNAL_SOURCE.extended_literage, DBT_INTERNAL_SOURCE.sink_modified_on, DBT_INTERNAL_SOURCE.created_dt, DBT_INTERNAL_SOURCE.updated_dt, DBT_INTERNAL_SOURCE.created_by, DBT_INTERNAL_SOURCE.updated_by, DBT_INTERNAL_SOURCE.source_system_cd, DBT_INTERNAL_SOURCE.is_deleted)

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }
