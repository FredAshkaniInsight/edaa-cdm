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
        create or replace table lh_cdm_cmn.dim_customer_denorm_cds_audit
      as
WITH hana_dim_customer_denorm_cds_audit AS (
    SELECT *
    FROM lh_cdm_stg.HANA_DIM_CUSTOMER_DENORM_CDS_AUDIT
)
SELECT
	customer_sk
	,customer_cd
	,customer_nm
	,store_id
	,recent_store_nm
	,administration_state_cd
	,dsa_commencement
	,dsa_exit_dt
	,exception_type
	,mso_cd
	,mso_nm
	,product_range_type
	,program_type
	,rebate_type
	,retail_smtrs
	,store_channel_cd
	,store_status_dsc
	,village_cd
	,village_dsc
	,store_smtrs
	,reference_basket
	,mso
	,store_channel
	,dsa_commencement_date
	,dsa_exit_date
	,bus_pillar_cd
	,ban_grp_cd
	,main_address_line_1_txt
	,main_address_line_2_txt
	,main_address_suburb_txt
	,main_address_post_code_txt
	,main_address_state_txt
	,bill_to_address_line_1_txt
	,bill_to_address_line_2_txt
	,bill_to_address_suburb_txt
	,bill_to_address_post_code_txt
	,bill_to_address_state_txt
	,liq_lic_num
	,sales_representative_cd
	,national_banner_group
	,sales_rep_type
	,sales_representative_nm
	,ban_grp_nm
	,current_cds_state_cd
	,history_cds_state_cd
	,cds_include_flg
	,qld_cds_include_flg
	,natfin_year_num
	,extract_day_num
	,created_dt
	,wa_cds_include_flg
FROM hana_dim_customer_denorm_cds_audit'''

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
# MAGIC         create or replace table lh_cdm_cmn.dim_customer_denorm_cds_audit
# MAGIC       as
# MAGIC WITH hana_dim_customer_denorm_cds_audit AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_cdm_stg.HANA_DIM_CUSTOMER_DENORM_CDS_AUDIT
# MAGIC )
# MAGIC SELECT
# MAGIC 	customer_sk
# MAGIC 	,customer_cd
# MAGIC 	,customer_nm
# MAGIC 	,store_id
# MAGIC 	,recent_store_nm
# MAGIC 	,administration_state_cd
# MAGIC 	,dsa_commencement
# MAGIC 	,dsa_exit_dt
# MAGIC 	,exception_type
# MAGIC 	,mso_cd
# MAGIC 	,mso_nm
# MAGIC 	,product_range_type
# MAGIC 	,program_type
# MAGIC 	,rebate_type
# MAGIC 	,retail_smtrs
# MAGIC 	,store_channel_cd
# MAGIC 	,store_status_dsc
# MAGIC 	,village_cd
# MAGIC 	,village_dsc
# MAGIC 	,store_smtrs
# MAGIC 	,reference_basket
# MAGIC 	,mso
# MAGIC 	,store_channel
# MAGIC 	,dsa_commencement_date
# MAGIC 	,dsa_exit_date
# MAGIC 	,bus_pillar_cd
# MAGIC 	,ban_grp_cd
# MAGIC 	,main_address_line_1_txt
# MAGIC 	,main_address_line_2_txt
# MAGIC 	,main_address_suburb_txt
# MAGIC 	,main_address_post_code_txt
# MAGIC 	,main_address_state_txt
# MAGIC 	,bill_to_address_line_1_txt
# MAGIC 	,bill_to_address_line_2_txt
# MAGIC 	,bill_to_address_suburb_txt
# MAGIC 	,bill_to_address_post_code_txt
# MAGIC 	,bill_to_address_state_txt
# MAGIC 	,liq_lic_num
# MAGIC 	,sales_representative_cd
# MAGIC 	,national_banner_group
# MAGIC 	,sales_rep_type
# MAGIC 	,sales_representative_nm
# MAGIC 	,ban_grp_nm
# MAGIC 	,current_cds_state_cd
# MAGIC 	,history_cds_state_cd
# MAGIC 	,cds_include_flg
# MAGIC 	,qld_cds_include_flg
# MAGIC 	,natfin_year_num
# MAGIC 	,extract_day_num
# MAGIC 	,created_dt
# MAGIC 	,wa_cds_include_flg
# MAGIC FROM hana_dim_customer_denorm_cds_audit

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }
