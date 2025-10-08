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
        create or replace table lh_cdm_cmn.dim_customer_denorm
      as
WITH hana_dim_customer_denorm AS (
    SELECT *
    FROM lh_cdm_stg.HANA_DIM_CUSTOMER_DENORM
)
SELECT
    customer_sk,
    customer_cd,
    customer_nm,
    store_id,
    recent_store_nm,
    administration_state_cd,
    supp_division_cd,
    internal_flag,
    customer_int_branch,
    customer_channel_cd,
    customer_channel_nm,
    wa_cds_include_flg,
    competition_fy_start_date_code,
    competition_fy_group,
    ref_basket,
    store_grouping_code,
    customer_class_cd,
    customer_class_dsc,
    chan_g3,
    chan_g2,
    chan_g1,
    area_mgr_name,
    region,
    competition_fy_flag,
    rl4l_fy,
    closed_fy,
    open_fy,
    w_intermittent_flag,
    wl4l_mat,
    rl4l_mat,
    dsa_flag,
    dsa_activation_status,
    dsa_program_type,
    dsa_start_date_code,
    dsa_start_yr_code,
    wl4l_fy,
    qld_cds_include_flg,
    pe_mso_cd,
    mso_desc,
    first_ord_dt,
    last_ord_dt,
    trade_model_flag,
    sales_rep_type,
    sales_representative_nm,
    ban_grp_nm,
    current_cds_state_cd,
    history_cds_state_cd,
    cds_include_flg,
    bill_to_address_suburb_txt,
    bill_to_address_post_code_txt,
    bill_to_address_state_txt,
    liq_lic_num,
    sales_representative_cd,
    national_banner_group,
    main_address_line_2_txt,
    main_address_suburb_txt,
    main_address_post_code_txt,
    main_address_state_txt,
    bill_to_address_line_1_txt,
    bill_to_address_line_2_txt,
    reference_basket,
    mso,
    store_channel,
    bus_pillar_cd,
    ban_grp_cd,
    main_address_line_1_txt,
    retail_smtrs,
    store_channel_cd,
    store_status_dsc,
    village_cd,
    village_dsc,
    store_smtrs,
    exception_type,
    mso_cd,
    mso_nm,
    product_range_type,
    program_type,
    rebate_type
FROM hana_dim_customer_denorm'''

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
# MAGIC         create or replace table lh_cdm_cmn.dim_customer_denorm
# MAGIC       as
# MAGIC WITH hana_dim_customer_denorm AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_cdm_stg.HANA_DIM_CUSTOMER_DENORM
# MAGIC )
# MAGIC SELECT
# MAGIC     customer_sk,
# MAGIC     customer_cd,
# MAGIC     customer_nm,
# MAGIC     store_id,
# MAGIC     recent_store_nm,
# MAGIC     administration_state_cd,
# MAGIC     supp_division_cd,
# MAGIC     internal_flag,
# MAGIC     customer_int_branch,
# MAGIC     customer_channel_cd,
# MAGIC     customer_channel_nm,
# MAGIC     wa_cds_include_flg,
# MAGIC     competition_fy_start_date_code,
# MAGIC     competition_fy_group,
# MAGIC     ref_basket,
# MAGIC     store_grouping_code,
# MAGIC     customer_class_cd,
# MAGIC     customer_class_dsc,
# MAGIC     chan_g3,
# MAGIC     chan_g2,
# MAGIC     chan_g1,
# MAGIC     area_mgr_name,
# MAGIC     region,
# MAGIC     competition_fy_flag,
# MAGIC     rl4l_fy,
# MAGIC     closed_fy,
# MAGIC     open_fy,
# MAGIC     w_intermittent_flag,
# MAGIC     wl4l_mat,
# MAGIC     rl4l_mat,
# MAGIC     dsa_flag,
# MAGIC     dsa_activation_status,
# MAGIC     dsa_program_type,
# MAGIC     dsa_start_date_code,
# MAGIC     dsa_start_yr_code,
# MAGIC     wl4l_fy,
# MAGIC     qld_cds_include_flg,
# MAGIC     pe_mso_cd,
# MAGIC     mso_desc,
# MAGIC     first_ord_dt,
# MAGIC     last_ord_dt,
# MAGIC     trade_model_flag,
# MAGIC     sales_rep_type,
# MAGIC     sales_representative_nm,
# MAGIC     ban_grp_nm,
# MAGIC     current_cds_state_cd,
# MAGIC     history_cds_state_cd,
# MAGIC     cds_include_flg,
# MAGIC     bill_to_address_suburb_txt,
# MAGIC     bill_to_address_post_code_txt,
# MAGIC     bill_to_address_state_txt,
# MAGIC     liq_lic_num,
# MAGIC     sales_representative_cd,
# MAGIC     national_banner_group,
# MAGIC     main_address_line_2_txt,
# MAGIC     main_address_suburb_txt,
# MAGIC     main_address_post_code_txt,
# MAGIC     main_address_state_txt,
# MAGIC     bill_to_address_line_1_txt,
# MAGIC     bill_to_address_line_2_txt,
# MAGIC     reference_basket,
# MAGIC     mso,
# MAGIC     store_channel,
# MAGIC     bus_pillar_cd,
# MAGIC     ban_grp_cd,
# MAGIC     main_address_line_1_txt,
# MAGIC     retail_smtrs,
# MAGIC     store_channel_cd,
# MAGIC     store_status_dsc,
# MAGIC     village_cd,
# MAGIC     village_dsc,
# MAGIC     store_smtrs,
# MAGIC     exception_type,
# MAGIC     mso_cd,
# MAGIC     mso_nm,
# MAGIC     product_range_type,
# MAGIC     program_type,
# MAGIC     rebate_type
# MAGIC FROM hana_dim_customer_denorm

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }
