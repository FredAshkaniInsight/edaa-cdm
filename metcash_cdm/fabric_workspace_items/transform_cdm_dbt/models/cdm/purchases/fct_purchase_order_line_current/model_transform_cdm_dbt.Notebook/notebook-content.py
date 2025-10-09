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
        create or replace table lh_cdm_purch.fct_purchase_order_line_current
      as
WITH fct_purchase_order_line_current AS (
    SELECT *
    FROM lh_cdm_stg.HANA_FCT_PURCHASE_ORDER_LINE_CURRENT
)
SELECT
    pk_hash_sk,
    branch_sk,
    date_ordered_sk,
    date_po_sent_sk,
    date_expected_sk,
    date_expected_new_sk,
    date_received_sk,
    po_appointment_date_sk,
    supplier_sk,
    internal_supp_ind,
    product_sk,
    employee_sk,
    sub_vendor_sk,
    warehouse_num,
    po_num,
    po_line_num,
    po_status_dsc,
    po_status_cd,
    po_fulfillment_cd,
    units_ordered_qty,
    cases_ordered_qty,
    product_pack_qty,
    po_ext_weight_qty,
    po_ext_literage_qty,
    po_cost_amt,
    po_cost_xmt,
    po_gst_xmt,
    po_off_invoice_allowance_xmt,
    po_original_ordered_qty,
    po_original_cost_amt,
    po_transaction_typ,
    po_agreed_lead_time,
    broken_case_flg,
    po_edi_confirm_flg,
    po_confirm_flg,
    poa_confirm_flg,
    asn_confirm_flg,
    functional_ack_confirm_flg,
    inter_branch_type,
    invoice_num,
    proforma_num,
    proforma_line_num,
    asn_qty,
    cases_received_qty,
    units_received_qty,
    received_item_weight_qty,
    received_ext_weight_qty,
    proforma_cost_amt,
    proforma_cost_xmt,
    extract_day_num,
    source_system_cd,
    source_extract_dt,
    created_by,
    created_batch_no,
    created_dt,
    final_po_line_num,
    source_create_dt
FROM fct_purchase_order_line_current'''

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
# MAGIC         create or replace table lh_cdm_purch.fct_purchase_order_line_current
# MAGIC       as
# MAGIC WITH fct_purchase_order_line_current AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_cdm_stg.HANA_FCT_PURCHASE_ORDER_LINE_CURRENT
# MAGIC )
# MAGIC SELECT
# MAGIC     pk_hash_sk,
# MAGIC     branch_sk,
# MAGIC     date_ordered_sk,
# MAGIC     date_po_sent_sk,
# MAGIC     date_expected_sk,
# MAGIC     date_expected_new_sk,
# MAGIC     date_received_sk,
# MAGIC     po_appointment_date_sk,
# MAGIC     supplier_sk,
# MAGIC     internal_supp_ind,
# MAGIC     product_sk,
# MAGIC     employee_sk,
# MAGIC     sub_vendor_sk,
# MAGIC     warehouse_num,
# MAGIC     po_num,
# MAGIC     po_line_num,
# MAGIC     po_status_dsc,
# MAGIC     po_status_cd,
# MAGIC     po_fulfillment_cd,
# MAGIC     units_ordered_qty,
# MAGIC     cases_ordered_qty,
# MAGIC     product_pack_qty,
# MAGIC     po_ext_weight_qty,
# MAGIC     po_ext_literage_qty,
# MAGIC     po_cost_amt,
# MAGIC     po_cost_xmt,
# MAGIC     po_gst_xmt,
# MAGIC     po_off_invoice_allowance_xmt,
# MAGIC     po_original_ordered_qty,
# MAGIC     po_original_cost_amt,
# MAGIC     po_transaction_typ,
# MAGIC     po_agreed_lead_time,
# MAGIC     broken_case_flg,
# MAGIC     po_edi_confirm_flg,
# MAGIC     po_confirm_flg,
# MAGIC     poa_confirm_flg,
# MAGIC     asn_confirm_flg,
# MAGIC     functional_ack_confirm_flg,
# MAGIC     inter_branch_type,
# MAGIC     invoice_num,
# MAGIC     proforma_num,
# MAGIC     proforma_line_num,
# MAGIC     asn_qty,
# MAGIC     cases_received_qty,
# MAGIC     units_received_qty,
# MAGIC     received_item_weight_qty,
# MAGIC     received_ext_weight_qty,
# MAGIC     proforma_cost_amt,
# MAGIC     proforma_cost_xmt,
# MAGIC     extract_day_num,
# MAGIC     source_system_cd,
# MAGIC     source_extract_dt,
# MAGIC     created_by,
# MAGIC     created_batch_no,
# MAGIC     created_dt,
# MAGIC     final_po_line_num,
# MAGIC     source_create_dt
# MAGIC FROM fct_purchase_order_line_current

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }
