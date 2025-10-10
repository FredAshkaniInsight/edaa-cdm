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
        create or replace table lh_cdm_cmn.dim_customer_alm_denorm
      as
WITH hana_dim_customer_alm_denorm AS (
    SELECT *
    FROM lh_cdm_stg.HANA_DIM_CUSTOMER_ALM_DENORM
)
SELECT
    customer_sk,
    customer_cd,
    customer_nm,
    store_id,
    recent_store_nm,
    administration_state_cd,
    aus_company_num,
    debtor_owner_nm,
    internal_flag,
    customer_int_branch,
    customer_channel_cd,
    customer_channel_nm,
    ship_to_ar_contact_email,
    mdm_mso_cd,
    company_nm,
    aus_business_num,
    legal_mso,
    legal_entity_id,
    branch_num,
    status_cd,
    bill_to_phone_num,
    bill_to_fax_num,
    bill_to_mobile_num,
    bill_to_ar_contact_email,
    payment_type,
    key_retail_start_date,
    key_retail_end_date,
    store_size_sqm,
    promo_price_region,
    no_pos_kits_required,
    rtds_doors,
    soft_drinks_doors,
    cider_doors,
    beer_exclusion_doors,
    coolroom,
    rewards_group,
    register_for_key_retail,
    key_retail_deleted_status,
    promo_state,
    beer_doors,
    spirits_bays,
    wine_doors,
    manager_cd,
    manager_nm,
    employee_state_cd,
    coopers_customer_no,
    lna_customer_no,
    cub_customer_no,
    finance_report_sort,
    finance_report_group_nm,
    super_banner_group_cd,
    super_banner_group_nm,
    mega_banner_group_cd,
    mega_banner_group_nm,
    terrirory_nm,
    reporting_group_cd,
    reporting_group_nm,
    alm_banner_group_cd,
    alm_banner_group_nm,
    channel_nm,
    alm_store_typ,
    alm_store_venue_typ,
    crm_called_non_called,
    employee_cd,
    employee_nm,
    territory_cd,
    ban_grp_nm,
    outlet_cd,
    outlet_nm,
    crm_banner_group_cd,
    crm_banner_group_nm,
    alm_store_image_lvl,
    bill_to_address_state_txt,
    liq_lic_num,
    sales_representative_cd,
    national_banner_group,
    sales_rep_type,
    sales_representative_nm,
    main_address_post_code_txt,
    main_address_state_txt,
    bill_to_address_line_1_txt,
    bill_to_address_line_2_txt,
    bill_to_address_suburb_txt,
    bill_to_address_post_code_txt,
    dsa_exit_date,
    bus_pillar_cd,
    ban_grp_cd,
    main_address_line_1_txt,
    main_address_line_2_txt,
    main_address_suburb_txt,
    village_dsc,
    store_smtrs,
    reference_basket,
    mso,
    store_channel,
    dsa_commencement_date,
    program_type,
    rebate_type,
    retail_smtrs,
    store_channel_cd,
    store_status_dsc,
    village_cd,
    dsa_commencement,
    dsa_exit_dt,
    exception_type,
    mso_cd,
    mso_nm,
    product_range_type
FROM hana_dim_customer_alm_denorm'''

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
# MAGIC         create or replace table lh_cdm_cmn.dim_customer_alm_denorm
# MAGIC       as
# MAGIC WITH hana_dim_customer_alm_denorm AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_cdm_stg.HANA_DIM_CUSTOMER_ALM_DENORM
# MAGIC )
# MAGIC SELECT
# MAGIC     customer_sk,
# MAGIC     customer_cd,
# MAGIC     customer_nm,
# MAGIC     store_id,
# MAGIC     recent_store_nm,
# MAGIC     administration_state_cd,
# MAGIC     aus_company_num,
# MAGIC     debtor_owner_nm,
# MAGIC     internal_flag,
# MAGIC     customer_int_branch,
# MAGIC     customer_channel_cd,
# MAGIC     customer_channel_nm,
# MAGIC     ship_to_ar_contact_email,
# MAGIC     mdm_mso_cd,
# MAGIC     company_nm,
# MAGIC     aus_business_num,
# MAGIC     legal_mso,
# MAGIC     legal_entity_id,
# MAGIC     branch_num,
# MAGIC     status_cd,
# MAGIC     bill_to_phone_num,
# MAGIC     bill_to_fax_num,
# MAGIC     bill_to_mobile_num,
# MAGIC     bill_to_ar_contact_email,
# MAGIC     payment_type,
# MAGIC     key_retail_start_date,
# MAGIC     key_retail_end_date,
# MAGIC     store_size_sqm,
# MAGIC     promo_price_region,
# MAGIC     no_pos_kits_required,
# MAGIC     rtds_doors,
# MAGIC     soft_drinks_doors,
# MAGIC     cider_doors,
# MAGIC     beer_exclusion_doors,
# MAGIC     coolroom,
# MAGIC     rewards_group,
# MAGIC     register_for_key_retail,
# MAGIC     key_retail_deleted_status,
# MAGIC     promo_state,
# MAGIC     beer_doors,
# MAGIC     spirits_bays,
# MAGIC     wine_doors,
# MAGIC     manager_cd,
# MAGIC     manager_nm,
# MAGIC     employee_state_cd,
# MAGIC     coopers_customer_no,
# MAGIC     lna_customer_no,
# MAGIC     cub_customer_no,
# MAGIC     finance_report_sort,
# MAGIC     finance_report_group_nm,
# MAGIC     super_banner_group_cd,
# MAGIC     super_banner_group_nm,
# MAGIC     mega_banner_group_cd,
# MAGIC     mega_banner_group_nm,
# MAGIC     terrirory_nm,
# MAGIC     reporting_group_cd,
# MAGIC     reporting_group_nm,
# MAGIC     alm_banner_group_cd,
# MAGIC     alm_banner_group_nm,
# MAGIC     channel_nm,
# MAGIC     alm_store_typ,
# MAGIC     alm_store_venue_typ,
# MAGIC     crm_called_non_called,
# MAGIC     employee_cd,
# MAGIC     employee_nm,
# MAGIC     territory_cd,
# MAGIC     ban_grp_nm,
# MAGIC     outlet_cd,
# MAGIC     outlet_nm,
# MAGIC     crm_banner_group_cd,
# MAGIC     crm_banner_group_nm,
# MAGIC     alm_store_image_lvl,
# MAGIC     bill_to_address_state_txt,
# MAGIC     liq_lic_num,
# MAGIC     sales_representative_cd,
# MAGIC     national_banner_group,
# MAGIC     sales_rep_type,
# MAGIC     sales_representative_nm,
# MAGIC     main_address_post_code_txt,
# MAGIC     main_address_state_txt,
# MAGIC     bill_to_address_line_1_txt,
# MAGIC     bill_to_address_line_2_txt,
# MAGIC     bill_to_address_suburb_txt,
# MAGIC     bill_to_address_post_code_txt,
# MAGIC     dsa_exit_date,
# MAGIC     bus_pillar_cd,
# MAGIC     ban_grp_cd,
# MAGIC     main_address_line_1_txt,
# MAGIC     main_address_line_2_txt,
# MAGIC     main_address_suburb_txt,
# MAGIC     village_dsc,
# MAGIC     store_smtrs,
# MAGIC     reference_basket,
# MAGIC     mso,
# MAGIC     store_channel,
# MAGIC     dsa_commencement_date,
# MAGIC     program_type,
# MAGIC     rebate_type,
# MAGIC     retail_smtrs,
# MAGIC     store_channel_cd,
# MAGIC     store_status_dsc,
# MAGIC     village_cd,
# MAGIC     dsa_commencement,
# MAGIC     dsa_exit_dt,
# MAGIC     exception_type,
# MAGIC     mso_cd,
# MAGIC     mso_nm,
# MAGIC     product_range_type
# MAGIC FROM hana_dim_customer_alm_denorm

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }
