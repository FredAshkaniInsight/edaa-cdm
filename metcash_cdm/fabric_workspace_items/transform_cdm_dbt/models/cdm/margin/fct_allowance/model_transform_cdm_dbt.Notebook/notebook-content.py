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
CREATE TABLE IF NOT EXISTS lh_cdm_margin.fct_allowance (
          pk_hash_sk STRING,
          date_sk bigint,
          location_sk bigint,
          customer_sk bigint,
          vendor_sk bigint,
          item_sk bigint,
          data_area_id varchar(8000),
          order_num varchar(8000),
          order_number_line bigint,
          invoice_id varchar(22),
          invent_trans_id varchar(8000),
          component_code varchar(100),
          allowance_type_code varchar(8),
          discount_code varchar(25),
          deal_type_code varchar(100),
          allowance_amount float,
          vendor_allowance_amount float,
          internal_sales_flag varchar(8),
          source_system varchar(8),
          created_by varchar(100),
          created_dt timestamp,
          created_batch_no varchar(100),
          component_invoice_indicator varchar(10),
          allowance_override varchar(10),
          price_component_code bigint,
          sink_modified_on timestamp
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
    create or replace temporary view fct_allowance__dbt_tmp as
WITH wm AS (
    SELECT
        --COALESCE(
        --    MAX(CASE WHEN source_system <> 20 THEN created_dt END),
        --    TIMESTAMP('1900-01-01')
        --) AS wm_hana_created_dt,
        COALESCE(
            MAX(CASE WHEN source_system = 20 THEN sink_modified_on END),
            TIMESTAMP('1900-01-01')
        ) AS wm_d365_sink_mod
    FROM lh_cdm_margin.fct_allowance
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
dim_vendor AS (
    SELECT *
    FROM lh_cdm_cmn.dim_vendor
    WHERE active_flag = 'Y'
),
cte_final AS
(
select distinct
    SHA2(CONCAT(COALESCE(CAST(metsaleslinepricecomponentdetail.pricecoderef AS STRING), '_null'), '||', COALESCE(CAST(metsaleslinepricecomponentdetail.code AS STRING), '_null'), '||', COALESCE(CAST(metsaleslinepricecomponentdetail.reference AS STRING), '_null'), '||', COALESCE(CAST(cij.invoicedate AS STRING), '_null'), '||', COALESCE(CAST(inventdim.inventlocationid AS STRING), '_null'), '||', COALESCE(CAST(salestable.custaccount AS STRING), '_null'), '||', COALESCE(CAST(salesline.itemid AS STRING), '_null'), '||', COALESCE(CAST(cij.invoiceid AS STRING), '_null'), '||', COALESCE(CAST(metsaleslinepricecomponentdetail.inventtransid AS STRING), '_null')), 256) AS PK_HASH_SK,
    coalesce(cdl_d.date_sk, -1) AS DATE_SK,
    coalesce(cdl_l.location_sk, -1) AS LOCATION_SK,
    coalesce(cdl_c.customer_sk, -1) AS CUSTOMER_SK,
    coalesce(cdl_v.vendor_sk, -1) AS VENDOR_SK,
    coalesce(cdl_i.item_sk, -1) AS ITEM_SK,
    -- grain (provided by mapping team), some attributes required are not present in original CDL
    salestable.dataareaid AS DATA_AREA_ID,
    salestable.salesid AS ORDER_NUM, -- NEW-055 in "CDL Sales Order & Invoice.xlsx"
    salesline.linenum AS ORDER_NUMBER_LINE, -- 11018 in "CDL Sales Order & Invoice.xlsx"
    cij.invoiceid as INVOICE_ID, -- ALW-010, cdl_Sales_Header.InvoiceNumber, NEW-045 in "CDL Sales Order & Invoice.xlsx"
    metsaleslinepricecomponentdetail.inventtransid as INVENT_TRANS_ID,
    metsaleslinepricecomponentdetail.component as COMPONENT_CODE, -- ALW-002
    metsaleslinepricecomponentdetail.code AS ALLOWANCE_TYPE_CODE, -- 10921
    metsaleslinepricecomponentdetail.pricecoderef as DISCOUNT_CODE, -- 12501
    metsaleslinepricecomponentdetail.reference as DEAL_TYPE_CODE, -- 10930
    -- end grain
    metsaleslinepricecomponentdetail.value as ALLOWANCE_AMOUNT, -- 10922
    metsaleslinepricecomponentdetail.vendorvalue as VENDOR_ALLOWANCE_AMOUNT, -- ALW-003
    cij.custgroup as INTERNAL_SALES_FLAG, -- ALW-013, cdl_Sales_Header.InternalSalesFlag, NEW-035 in "CDL Sales Order & Invoice.xlsx"
    20 AS SOURCE_SYSTEM,
    NULL as CREATED_BY,
    NULL as CREATED_DT,
    NULL as CREATED_BATCH_NO,
    metcomponentcode.cimponentinvoiceindicator as COMPONENT_INVOICE_INDICATOR, -- ALW-001
    case metcomponentcode.cimponentinvoiceindicator
        when 3 then 'O'
      else cast(metcomponentcode.cimponentinvoiceindicator as varchar(10))
    end as ALLOWANCE_OVERRIDE, -- 11108
    metcomponentcode.pricecomponent as PRICE_COMPONENT_CODE, -- ALW-004
    salestable.SinkModifiedOn as sink_modified_on
from lh_sc_d365.salestable
left join lh_sc_d365.salesline 
     on salesline.salesid = salestable.salesid
left join lh_sc_d365.metsaleslinepricecomponent 
     on metsaleslinepricecomponent.inventtransid = salesline.inventtransid
left join lh_sc_d365.metsaleslinepricecomponentdetail
  on metsaleslinepricecomponentdetail.inventtransid = metsaleslinepricecomponent.inventtransid
 and metsaleslinepricecomponentdetail.component      = metsaleslinepricecomponent.component
 and metsaleslinepricecomponentdetail.pricecoderef   = metsaleslinepricecomponent.pricecoderef
left join lh_sc_d365.metcomponentcode 
     on metsaleslinepricecomponent.component = metcomponentcode.component
    and metsaleslinepricecomponent.dataareaid = metcomponentcode.dataareaid
left join lh_sc_d365.custinvoicejour cij 
     on cij.salesid = salestable.salesid
left join lh_sc_d365.custinvoicetrans cit 
     on cit.inventtransid = salesline.inventtransid
left join lh_sc_d365.inventdim
    on inventdim.inventdimid = salesline.inventdimid
LEFT JOIN dim_customer cdl_c on salestable.custaccount = cdl_c.CUSTOMER_CD and
          salestable.inventlocationid = cdl_c.WAREHOUSE
LEFT JOIN dim_item cdl_i on cij.inventlocationid = cdl_i.BRCH_NUM and
          salesline.itemid = cdl_i.PRODUCT_CD
LEFT JOIN dim_location cdl_l on cdl_l.BRANCH_NUM = cij.inventlocationid
LEFT JOIN dim_date cdl_d on cdl_d.GREG_DATE = cij.invoicedate
LEFT JOIN dim_vendor cdl_v on cdl_v.SUPPLIER_CD = salesline.sourcingvendaccount
where
    salestable.salesstatus = 3
    and salestable.metsalesordertype is not null
    and salestable.metsalesordertype NOT IN ('CHARGE THROUGH','')
    and metsaleslinepricecomponentdetail.component is not null
    and salestable.SinkModifiedOn > (select wm_d365_sink_mod from wm)
)
select 
    ic.PK_HASH_SK as pk_hash_sk,
    ic.DATE_SK as date_sk,
    ic.LOCATION_SK as location_sk,
    ic.CUSTOMER_SK as customer_sk,
    ic.VENDOR_SK as vendor_sk,
    ic.ITEM_SK as item_sk,
    ic.DATA_AREA_ID as data_area_id,
    ic.ORDER_NUM as order_num,
    ic.ORDER_NUMBER_LINE as order_number_line,
    ic.INVOICE_ID as invoice_id,
    ic.INVENT_TRANS_ID as invent_trans_id,
    ic.COMPONENT_CODE as component_code,
    ic.ALLOWANCE_TYPE_CODE as allowance_type_code,
    ic.DISCOUNT_CODE as discount_code,
    ic.DEAL_TYPE_CODE as deal_type_code,
    ic.ALLOWANCE_AMOUNT as allowance_amount,
    ic.VENDOR_ALLOWANCE_AMOUNT as vendor_allowance_amount,
    ic.INTERNAL_SALES_FLAG as internal_sales_flag,
    ic.SOURCE_SYSTEM as source_system,
    ic.CREATED_BY as created_by,
    ic.CREATED_DT as created_dt,
    ic.CREATED_BATCH_NO as created_batch_no,
    ic.COMPONENT_INVOICE_INDICATOR as component_invoice_indicator,
    ic.ALLOWANCE_OVERRIDE as allowance_override,
    ic.PRICE_COMPONENT_CODE as price_component_code,
    ic.sink_modified_on
from cte_final ic'''

for s in sql.split(';\n'):
    spark.sql(s)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


sql = '''
    insert into table lh_cdm_margin.fct_allowance (pk_hash_sk, date_sk, location_sk, customer_sk, vendor_sk, item_sk, data_area_id, order_num, order_number_line, invoice_id, invent_trans_id, component_code, allowance_type_code, discount_code, deal_type_code, allowance_amount, vendor_allowance_amount, internal_sales_flag, source_system, created_by, created_dt, created_batch_no, component_invoice_indicator, allowance_override, price_component_code, sink_modified_on)
    select pk_hash_sk, date_sk, location_sk, customer_sk, vendor_sk, item_sk, data_area_id, order_num, order_number_line, invoice_id, invent_trans_id, component_code, allowance_type_code, discount_code, deal_type_code, allowance_amount, vendor_allowance_amount, internal_sales_flag, source_system, created_by, created_dt, created_batch_no, component_invoice_indicator, allowance_override, price_component_code, sink_modified_on from fct_allowance__dbt_tmp'''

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
# MAGIC CREATE TABLE IF NOT EXISTS lh_cdm_margin.fct_allowance (
# MAGIC           pk_hash_sk STRING,
# MAGIC           date_sk bigint,
# MAGIC           location_sk bigint,
# MAGIC           customer_sk bigint,
# MAGIC           vendor_sk bigint,
# MAGIC           item_sk bigint,
# MAGIC           data_area_id varchar(8000),
# MAGIC           order_num varchar(8000),
# MAGIC           order_number_line bigint,
# MAGIC           invoice_id varchar(22),
# MAGIC           invent_trans_id varchar(8000),
# MAGIC           component_code varchar(100),
# MAGIC           allowance_type_code varchar(8),
# MAGIC           discount_code varchar(25),
# MAGIC           deal_type_code varchar(100),
# MAGIC           allowance_amount float,
# MAGIC           vendor_allowance_amount float,
# MAGIC           internal_sales_flag varchar(8),
# MAGIC           source_system varchar(8),
# MAGIC           created_by varchar(100),
# MAGIC           created_dt timestamp,
# MAGIC           created_batch_no varchar(100),
# MAGIC           component_invoice_indicator varchar(10),
# MAGIC           allowance_override varchar(10),
# MAGIC           price_component_code bigint,
# MAGIC           sink_modified_on timestamp
# MAGIC       )

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC     create or replace temporary view fct_allowance__dbt_tmp as
# MAGIC WITH wm AS (
# MAGIC     SELECT
# MAGIC         --COALESCE(
# MAGIC         --    MAX(CASE WHEN source_system <> 20 THEN created_dt END),
# MAGIC         --    TIMESTAMP('1900-01-01')
# MAGIC         --) AS wm_hana_created_dt,
# MAGIC         COALESCE(
# MAGIC             MAX(CASE WHEN source_system = 20 THEN sink_modified_on END),
# MAGIC             TIMESTAMP('1900-01-01')
# MAGIC         ) AS wm_d365_sink_mod
# MAGIC     FROM lh_cdm_margin.fct_allowance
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
# MAGIC dim_vendor AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_cdm_cmn.dim_vendor
# MAGIC     WHERE active_flag = 'Y'
# MAGIC ),
# MAGIC cte_final AS
# MAGIC (
# MAGIC select distinct
# MAGIC     SHA2(CONCAT(COALESCE(CAST(metsaleslinepricecomponentdetail.pricecoderef AS STRING), '_null'), '||', COALESCE(CAST(metsaleslinepricecomponentdetail.code AS STRING), '_null'), '||', COALESCE(CAST(metsaleslinepricecomponentdetail.reference AS STRING), '_null'), '||', COALESCE(CAST(cij.invoicedate AS STRING), '_null'), '||', COALESCE(CAST(inventdim.inventlocationid AS STRING), '_null'), '||', COALESCE(CAST(salestable.custaccount AS STRING), '_null'), '||', COALESCE(CAST(salesline.itemid AS STRING), '_null'), '||', COALESCE(CAST(cij.invoiceid AS STRING), '_null'), '||', COALESCE(CAST(metsaleslinepricecomponentdetail.inventtransid AS STRING), '_null')), 256) AS PK_HASH_SK,
# MAGIC     coalesce(cdl_d.date_sk, -1) AS DATE_SK,
# MAGIC     coalesce(cdl_l.location_sk, -1) AS LOCATION_SK,
# MAGIC     coalesce(cdl_c.customer_sk, -1) AS CUSTOMER_SK,
# MAGIC     coalesce(cdl_v.vendor_sk, -1) AS VENDOR_SK,
# MAGIC     coalesce(cdl_i.item_sk, -1) AS ITEM_SK,
# MAGIC     -- grain (provided by mapping team), some attributes required are not present in original CDL
# MAGIC     salestable.dataareaid AS DATA_AREA_ID,
# MAGIC     salestable.salesid AS ORDER_NUM, -- NEW-055 in "CDL Sales Order & Invoice.xlsx"
# MAGIC     salesline.linenum AS ORDER_NUMBER_LINE, -- 11018 in "CDL Sales Order & Invoice.xlsx"
# MAGIC     cij.invoiceid as INVOICE_ID, -- ALW-010, cdl_Sales_Header.InvoiceNumber, NEW-045 in "CDL Sales Order & Invoice.xlsx"
# MAGIC     metsaleslinepricecomponentdetail.inventtransid as INVENT_TRANS_ID,
# MAGIC     metsaleslinepricecomponentdetail.component as COMPONENT_CODE, -- ALW-002
# MAGIC     metsaleslinepricecomponentdetail.code AS ALLOWANCE_TYPE_CODE, -- 10921
# MAGIC     metsaleslinepricecomponentdetail.pricecoderef as DISCOUNT_CODE, -- 12501
# MAGIC     metsaleslinepricecomponentdetail.reference as DEAL_TYPE_CODE, -- 10930
# MAGIC     -- end grain
# MAGIC     metsaleslinepricecomponentdetail.value as ALLOWANCE_AMOUNT, -- 10922
# MAGIC     metsaleslinepricecomponentdetail.vendorvalue as VENDOR_ALLOWANCE_AMOUNT, -- ALW-003
# MAGIC     cij.custgroup as INTERNAL_SALES_FLAG, -- ALW-013, cdl_Sales_Header.InternalSalesFlag, NEW-035 in "CDL Sales Order & Invoice.xlsx"
# MAGIC     20 AS SOURCE_SYSTEM,
# MAGIC     NULL as CREATED_BY,
# MAGIC     NULL as CREATED_DT,
# MAGIC     NULL as CREATED_BATCH_NO,
# MAGIC     metcomponentcode.cimponentinvoiceindicator as COMPONENT_INVOICE_INDICATOR, -- ALW-001
# MAGIC     case metcomponentcode.cimponentinvoiceindicator
# MAGIC         when 3 then 'O'
# MAGIC       else cast(metcomponentcode.cimponentinvoiceindicator as varchar(10))
# MAGIC     end as ALLOWANCE_OVERRIDE, -- 11108
# MAGIC     metcomponentcode.pricecomponent as PRICE_COMPONENT_CODE, -- ALW-004
# MAGIC     salestable.SinkModifiedOn as sink_modified_on
# MAGIC from lh_sc_d365.salestable
# MAGIC left join lh_sc_d365.salesline 
# MAGIC      on salesline.salesid = salestable.salesid
# MAGIC left join lh_sc_d365.metsaleslinepricecomponent 
# MAGIC      on metsaleslinepricecomponent.inventtransid = salesline.inventtransid
# MAGIC left join lh_sc_d365.metsaleslinepricecomponentdetail
# MAGIC   on metsaleslinepricecomponentdetail.inventtransid = metsaleslinepricecomponent.inventtransid
# MAGIC  and metsaleslinepricecomponentdetail.component      = metsaleslinepricecomponent.component
# MAGIC  and metsaleslinepricecomponentdetail.pricecoderef   = metsaleslinepricecomponent.pricecoderef
# MAGIC left join lh_sc_d365.metcomponentcode 
# MAGIC      on metsaleslinepricecomponent.component = metcomponentcode.component
# MAGIC     and metsaleslinepricecomponent.dataareaid = metcomponentcode.dataareaid
# MAGIC left join lh_sc_d365.custinvoicejour cij 
# MAGIC      on cij.salesid = salestable.salesid
# MAGIC left join lh_sc_d365.custinvoicetrans cit 
# MAGIC      on cit.inventtransid = salesline.inventtransid
# MAGIC left join lh_sc_d365.inventdim
# MAGIC     on inventdim.inventdimid = salesline.inventdimid
# MAGIC LEFT JOIN dim_customer cdl_c on salestable.custaccount = cdl_c.CUSTOMER_CD and
# MAGIC           salestable.inventlocationid = cdl_c.WAREHOUSE
# MAGIC LEFT JOIN dim_item cdl_i on cij.inventlocationid = cdl_i.BRCH_NUM and
# MAGIC           salesline.itemid = cdl_i.PRODUCT_CD
# MAGIC LEFT JOIN dim_location cdl_l on cdl_l.BRANCH_NUM = cij.inventlocationid
# MAGIC LEFT JOIN dim_date cdl_d on cdl_d.GREG_DATE = cij.invoicedate
# MAGIC LEFT JOIN dim_vendor cdl_v on cdl_v.SUPPLIER_CD = salesline.sourcingvendaccount
# MAGIC where
# MAGIC     salestable.salesstatus = 3
# MAGIC     and salestable.metsalesordertype is not null
# MAGIC     and salestable.metsalesordertype NOT IN ('CHARGE THROUGH','')
# MAGIC     and metsaleslinepricecomponentdetail.component is not null
# MAGIC     and salestable.SinkModifiedOn > (select wm_d365_sink_mod from wm)
# MAGIC )
# MAGIC select 
# MAGIC     ic.PK_HASH_SK as pk_hash_sk,
# MAGIC     ic.DATE_SK as date_sk,
# MAGIC     ic.LOCATION_SK as location_sk,
# MAGIC     ic.CUSTOMER_SK as customer_sk,
# MAGIC     ic.VENDOR_SK as vendor_sk,
# MAGIC     ic.ITEM_SK as item_sk,
# MAGIC     ic.DATA_AREA_ID as data_area_id,
# MAGIC     ic.ORDER_NUM as order_num,
# MAGIC     ic.ORDER_NUMBER_LINE as order_number_line,
# MAGIC     ic.INVOICE_ID as invoice_id,
# MAGIC     ic.INVENT_TRANS_ID as invent_trans_id,
# MAGIC     ic.COMPONENT_CODE as component_code,
# MAGIC     ic.ALLOWANCE_TYPE_CODE as allowance_type_code,
# MAGIC     ic.DISCOUNT_CODE as discount_code,
# MAGIC     ic.DEAL_TYPE_CODE as deal_type_code,
# MAGIC     ic.ALLOWANCE_AMOUNT as allowance_amount,
# MAGIC     ic.VENDOR_ALLOWANCE_AMOUNT as vendor_allowance_amount,
# MAGIC     ic.INTERNAL_SALES_FLAG as internal_sales_flag,
# MAGIC     ic.SOURCE_SYSTEM as source_system,
# MAGIC     ic.CREATED_BY as created_by,
# MAGIC     ic.CREATED_DT as created_dt,
# MAGIC     ic.CREATED_BATCH_NO as created_batch_no,
# MAGIC     ic.COMPONENT_INVOICE_INDICATOR as component_invoice_indicator,
# MAGIC     ic.ALLOWANCE_OVERRIDE as allowance_override,
# MAGIC     ic.PRICE_COMPONENT_CODE as price_component_code,
# MAGIC     ic.sink_modified_on
# MAGIC from cte_final ic

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC     insert into table lh_cdm_margin.fct_allowance (pk_hash_sk, date_sk, location_sk, customer_sk, vendor_sk, item_sk, data_area_id, order_num, order_number_line, invoice_id, invent_trans_id, component_code, allowance_type_code, discount_code, deal_type_code, allowance_amount, vendor_allowance_amount, internal_sales_flag, source_system, created_by, created_dt, created_batch_no, component_invoice_indicator, allowance_override, price_component_code, sink_modified_on)
# MAGIC     select pk_hash_sk, date_sk, location_sk, customer_sk, vendor_sk, item_sk, data_area_id, order_num, order_number_line, invoice_id, invent_trans_id, component_code, allowance_type_code, discount_code, deal_type_code, allowance_amount, vendor_allowance_amount, internal_sales_flag, source_system, created_by, created_dt, created_batch_no, component_invoice_indicator, allowance_override, price_component_code, sink_modified_on from fct_allowance__dbt_tmp

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }
