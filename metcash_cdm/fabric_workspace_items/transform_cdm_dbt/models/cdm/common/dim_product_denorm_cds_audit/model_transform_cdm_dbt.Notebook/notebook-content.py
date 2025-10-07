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
CREATE TABLE IF NOT EXISTS lh_cdm_cmn.dim_product_denorm_cds_audit (
          item_sk bigint,
          product_cd string,
          product_desc string,
          active_flag string,
          item_type_cd string,
          item_type_desc string,
          corporate_brand_cd string,
          corporate_brand_dsc string,
          msc_sub_comm_cd string,
          msc_sub_comm_nm string,
          msc_commodity_cd string,
          msc_commodity_nm string,
          msc_category_cd string,
          msc_category_nm string,
          msc_section_cd string,
          msc_section_nm string,
          sub_range_cd string,
          sub_range_nm string,
          msc_dept_cd_orig string,
          msc_dept_nm_orig string,
          finance_department_cd string,
          finance_department_nm string,
          fp_retail_product_category_cd string,
          tobacco_flag string,
          liquor_flag string,
          count int,
          mso_brand string,
          corporate_brand_type string,
          private_label_type string,
          category_manager string,
          category_manager_code string,
          segment_gm string,
          segment_hom string,
          private_label_gm string,
          private_label_pdm string,
          pdm_code string,
          category_manager_code01 string,
          segment_gm01 string,
          segment_hom01 string,
          general_manager_nm01 string,
          hom_nm01 string,
          fresh_flag string,
          cds_item_ind string,
          prod_mat_cd string,
          prod_mat_nm string,
          consumer_unit_qty int,
          slot_area string,
          product_storage_typ string,
          order_split_category_cd string,
          bus_pillar_cd string,
          pillar_state_cd string,
          brch_num string,
          contract_bottler_flg string,
          supplier_cds_levy_amt double,
          natfin_year_num decimal(5,0),
          extract_day_num int,
          created_dt date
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
    create or replace temporary view dim_product_denorm_cds_audit__dbt_tmp as
WITH dim_product_denorm AS (
    SELECT *
    FROM lh_cdm_cmn.dim_product_denorm
),
hana_dim_date AS (
    SELECT *
    FROM lh_cdm_stg.HANA_DIM_DATE
),
final AS (
    SELECT 
        a.item_sk,
        a.product_cd,
        a.product_desc,
        a.active_flag,
        a.item_type_cd,
        a.item_type_desc,
        a.msc_sub_comm_cd,
        a.msc_sub_comm_nm,
        a.msc_commodity_cd,
        a.msc_commodity_nm,
        a.msc_category_cd,
        a.msc_category_nm,
        a.msc_section_cd,
        a.msc_section_nm,
        a.sub_range_cd,
        a.sub_range_nm,
        a.msc_dept_cd_orig,
        a.msc_dept_nm_orig,
        a.retail_department_cd AS finance_department_cd,
        a.retail_department_nm AS finance_department_nm,
        a.fp_retail_product_category_cd,
        a.tobacco_flag,
        a.liquor_flag,
        a.count,
        a.category_manager,
        a.category_manager_code,
        a.segment_gm,
        a.segment_hom,
        a.private_label_gm,
        a.private_label_pdm,
        a.pdm_code,
        a.category_manager_code01,
        a.segment_gm01,
        a.segment_hom01,
        a.general_manager_nm01,
        a.hom_nm01,
        a.fresh_flag,
        a.prod_mat_nm,
        a.consumer_unit_qty,
        a.slot_area,
        a.product_storage_typ,
        a.order_split_category_cd,
        a.bus_pillar_cd,
        a.pillar_state_cd,
        a.brch_num,
        a.contract_bottler_flg,
        a.supplier_cds_levy_amt,
        CAST(NULL AS STRING) corporate_brand_cd,
        CAST(NULL AS STRING) corporate_brand_dsc,
        CAST(NULL AS STRING) AS mso_brand,
        CAST(NULL AS STRING) AS corporate_brand_type,
        CAST(NULL AS STRING) AS private_label_type,
        CAST(NULL AS STRING) AS cds_item_ind,
        CAST(NULL AS STRING) AS prod_mat_cd,
        b.natfin_year_num,
        CAST(DATE_FORMAT(CURRENT_DATE, 'yyyyMMdd') AS INT) AS extract_day_num,
        CURRENT_DATE AS created_dt
    FROM dim_product_denorm a
    JOIN hana_dim_date b
        ON CAST(CONCAT(YEAR(CURRENT_DATE), '0101') AS INT) = b.date_sk
)
SELECT * 
FROM final'''

for s in sql.split(';\n'):
    spark.sql(s)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


sql = '''
  merge into lh_cdm_cmn.dim_product_denorm_cds_audit as DBT_INTERNAL_DEST
      using dim_product_denorm_cds_audit__dbt_tmp as DBT_INTERNAL_SOURCE
      on 
                  DBT_INTERNAL_SOURCE.item_sk = DBT_INTERNAL_DEST.item_sk
               and 
                  DBT_INTERNAL_SOURCE.natfin_year_num = DBT_INTERNAL_DEST.natfin_year_num
               and 
                  DBT_INTERNAL_SOURCE.extract_day_num = DBT_INTERNAL_DEST.extract_day_num
      when matched then update set
            item_sk = DBT_INTERNAL_SOURCE.item_sk,
            product_cd = DBT_INTERNAL_SOURCE.product_cd,
            product_desc = DBT_INTERNAL_SOURCE.product_desc,
            active_flag = DBT_INTERNAL_SOURCE.active_flag,
            item_type_cd = DBT_INTERNAL_SOURCE.item_type_cd,
            item_type_desc = DBT_INTERNAL_SOURCE.item_type_desc,
            corporate_brand_cd = DBT_INTERNAL_SOURCE.corporate_brand_cd,
            corporate_brand_dsc = DBT_INTERNAL_SOURCE.corporate_brand_dsc,
            msc_sub_comm_cd = DBT_INTERNAL_SOURCE.msc_sub_comm_cd,
            msc_sub_comm_nm = DBT_INTERNAL_SOURCE.msc_sub_comm_nm,
            msc_commodity_cd = DBT_INTERNAL_SOURCE.msc_commodity_cd,
            msc_commodity_nm = DBT_INTERNAL_SOURCE.msc_commodity_nm,
            msc_category_cd = DBT_INTERNAL_SOURCE.msc_category_cd,
            msc_category_nm = DBT_INTERNAL_SOURCE.msc_category_nm,
            msc_section_cd = DBT_INTERNAL_SOURCE.msc_section_cd,
            msc_section_nm = DBT_INTERNAL_SOURCE.msc_section_nm,
            sub_range_cd = DBT_INTERNAL_SOURCE.sub_range_cd,
            sub_range_nm = DBT_INTERNAL_SOURCE.sub_range_nm,
            msc_dept_cd_orig = DBT_INTERNAL_SOURCE.msc_dept_cd_orig,
            msc_dept_nm_orig = DBT_INTERNAL_SOURCE.msc_dept_nm_orig,
            finance_department_cd = DBT_INTERNAL_SOURCE.finance_department_cd,
            finance_department_nm = DBT_INTERNAL_SOURCE.finance_department_nm,
            fp_retail_product_category_cd = DBT_INTERNAL_SOURCE.fp_retail_product_category_cd,
            tobacco_flag = DBT_INTERNAL_SOURCE.tobacco_flag,
            liquor_flag = DBT_INTERNAL_SOURCE.liquor_flag,
            count = DBT_INTERNAL_SOURCE.count,
            mso_brand = DBT_INTERNAL_SOURCE.mso_brand,
            corporate_brand_type = DBT_INTERNAL_SOURCE.corporate_brand_type,
            private_label_type = DBT_INTERNAL_SOURCE.private_label_type,
            category_manager = DBT_INTERNAL_SOURCE.category_manager,
            category_manager_code = DBT_INTERNAL_SOURCE.category_manager_code,
            segment_gm = DBT_INTERNAL_SOURCE.segment_gm,
            segment_hom = DBT_INTERNAL_SOURCE.segment_hom,
            private_label_gm = DBT_INTERNAL_SOURCE.private_label_gm,
            private_label_pdm = DBT_INTERNAL_SOURCE.private_label_pdm,
            pdm_code = DBT_INTERNAL_SOURCE.pdm_code,
            category_manager_code01 = DBT_INTERNAL_SOURCE.category_manager_code01,
            segment_gm01 = DBT_INTERNAL_SOURCE.segment_gm01,
            segment_hom01 = DBT_INTERNAL_SOURCE.segment_hom01,
            general_manager_nm01 = DBT_INTERNAL_SOURCE.general_manager_nm01,
            hom_nm01 = DBT_INTERNAL_SOURCE.hom_nm01,
            fresh_flag = DBT_INTERNAL_SOURCE.fresh_flag,
            cds_item_ind = DBT_INTERNAL_SOURCE.cds_item_ind,
            prod_mat_cd = DBT_INTERNAL_SOURCE.prod_mat_cd,
            prod_mat_nm = DBT_INTERNAL_SOURCE.prod_mat_nm,
            consumer_unit_qty = DBT_INTERNAL_SOURCE.consumer_unit_qty,
            slot_area = DBT_INTERNAL_SOURCE.slot_area,
            product_storage_typ = DBT_INTERNAL_SOURCE.product_storage_typ,
            order_split_category_cd = DBT_INTERNAL_SOURCE.order_split_category_cd,
            bus_pillar_cd = DBT_INTERNAL_SOURCE.bus_pillar_cd,
            pillar_state_cd = DBT_INTERNAL_SOURCE.pillar_state_cd,
            brch_num = DBT_INTERNAL_SOURCE.brch_num,
            contract_bottler_flg = DBT_INTERNAL_SOURCE.contract_bottler_flg,
            supplier_cds_levy_amt = DBT_INTERNAL_SOURCE.supplier_cds_levy_amt,
            natfin_year_num = DBT_INTERNAL_SOURCE.natfin_year_num,
            extract_day_num = DBT_INTERNAL_SOURCE.extract_day_num,
            created_dt = DBT_INTERNAL_SOURCE.created_dt
      when not matched then insert (item_sk, product_cd, product_desc, active_flag, item_type_cd, item_type_desc, corporate_brand_cd, corporate_brand_dsc, msc_sub_comm_cd, msc_sub_comm_nm, msc_commodity_cd, msc_commodity_nm, msc_category_cd, msc_category_nm, msc_section_cd, msc_section_nm, sub_range_cd, sub_range_nm, msc_dept_cd_orig, msc_dept_nm_orig, finance_department_cd, finance_department_nm, fp_retail_product_category_cd, tobacco_flag, liquor_flag, count, mso_brand, corporate_brand_type, private_label_type, category_manager, category_manager_code, segment_gm, segment_hom, private_label_gm, private_label_pdm, pdm_code, category_manager_code01, segment_gm01, segment_hom01, general_manager_nm01, hom_nm01, fresh_flag, cds_item_ind, prod_mat_cd, prod_mat_nm, consumer_unit_qty, slot_area, product_storage_typ, order_split_category_cd, bus_pillar_cd, pillar_state_cd, brch_num, contract_bottler_flg, supplier_cds_levy_amt, natfin_year_num, extract_day_num, created_dt)
      values (DBT_INTERNAL_SOURCE.item_sk, DBT_INTERNAL_SOURCE.product_cd, DBT_INTERNAL_SOURCE.product_desc, DBT_INTERNAL_SOURCE.active_flag, DBT_INTERNAL_SOURCE.item_type_cd, DBT_INTERNAL_SOURCE.item_type_desc, DBT_INTERNAL_SOURCE.corporate_brand_cd, DBT_INTERNAL_SOURCE.corporate_brand_dsc, DBT_INTERNAL_SOURCE.msc_sub_comm_cd, DBT_INTERNAL_SOURCE.msc_sub_comm_nm, DBT_INTERNAL_SOURCE.msc_commodity_cd, DBT_INTERNAL_SOURCE.msc_commodity_nm, DBT_INTERNAL_SOURCE.msc_category_cd, DBT_INTERNAL_SOURCE.msc_category_nm, DBT_INTERNAL_SOURCE.msc_section_cd, DBT_INTERNAL_SOURCE.msc_section_nm, DBT_INTERNAL_SOURCE.sub_range_cd, DBT_INTERNAL_SOURCE.sub_range_nm, DBT_INTERNAL_SOURCE.msc_dept_cd_orig, DBT_INTERNAL_SOURCE.msc_dept_nm_orig, DBT_INTERNAL_SOURCE.finance_department_cd, DBT_INTERNAL_SOURCE.finance_department_nm, DBT_INTERNAL_SOURCE.fp_retail_product_category_cd, DBT_INTERNAL_SOURCE.tobacco_flag, DBT_INTERNAL_SOURCE.liquor_flag, DBT_INTERNAL_SOURCE.count, DBT_INTERNAL_SOURCE.mso_brand, DBT_INTERNAL_SOURCE.corporate_brand_type, DBT_INTERNAL_SOURCE.private_label_type, DBT_INTERNAL_SOURCE.category_manager, DBT_INTERNAL_SOURCE.category_manager_code, DBT_INTERNAL_SOURCE.segment_gm, DBT_INTERNAL_SOURCE.segment_hom, DBT_INTERNAL_SOURCE.private_label_gm, DBT_INTERNAL_SOURCE.private_label_pdm, DBT_INTERNAL_SOURCE.pdm_code, DBT_INTERNAL_SOURCE.category_manager_code01, DBT_INTERNAL_SOURCE.segment_gm01, DBT_INTERNAL_SOURCE.segment_hom01, DBT_INTERNAL_SOURCE.general_manager_nm01, DBT_INTERNAL_SOURCE.hom_nm01, DBT_INTERNAL_SOURCE.fresh_flag, DBT_INTERNAL_SOURCE.cds_item_ind, DBT_INTERNAL_SOURCE.prod_mat_cd, DBT_INTERNAL_SOURCE.prod_mat_nm, DBT_INTERNAL_SOURCE.consumer_unit_qty, DBT_INTERNAL_SOURCE.slot_area, DBT_INTERNAL_SOURCE.product_storage_typ, DBT_INTERNAL_SOURCE.order_split_category_cd, DBT_INTERNAL_SOURCE.bus_pillar_cd, DBT_INTERNAL_SOURCE.pillar_state_cd, DBT_INTERNAL_SOURCE.brch_num, DBT_INTERNAL_SOURCE.contract_bottler_flg, DBT_INTERNAL_SOURCE.supplier_cds_levy_amt, DBT_INTERNAL_SOURCE.natfin_year_num, DBT_INTERNAL_SOURCE.extract_day_num, DBT_INTERNAL_SOURCE.created_dt)'''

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
# MAGIC CREATE TABLE IF NOT EXISTS lh_cdm_cmn.dim_product_denorm_cds_audit (
# MAGIC           item_sk bigint,
# MAGIC           product_cd string,
# MAGIC           product_desc string,
# MAGIC           active_flag string,
# MAGIC           item_type_cd string,
# MAGIC           item_type_desc string,
# MAGIC           corporate_brand_cd string,
# MAGIC           corporate_brand_dsc string,
# MAGIC           msc_sub_comm_cd string,
# MAGIC           msc_sub_comm_nm string,
# MAGIC           msc_commodity_cd string,
# MAGIC           msc_commodity_nm string,
# MAGIC           msc_category_cd string,
# MAGIC           msc_category_nm string,
# MAGIC           msc_section_cd string,
# MAGIC           msc_section_nm string,
# MAGIC           sub_range_cd string,
# MAGIC           sub_range_nm string,
# MAGIC           msc_dept_cd_orig string,
# MAGIC           msc_dept_nm_orig string,
# MAGIC           finance_department_cd string,
# MAGIC           finance_department_nm string,
# MAGIC           fp_retail_product_category_cd string,
# MAGIC           tobacco_flag string,
# MAGIC           liquor_flag string,
# MAGIC           count int,
# MAGIC           mso_brand string,
# MAGIC           corporate_brand_type string,
# MAGIC           private_label_type string,
# MAGIC           category_manager string,
# MAGIC           category_manager_code string,
# MAGIC           segment_gm string,
# MAGIC           segment_hom string,
# MAGIC           private_label_gm string,
# MAGIC           private_label_pdm string,
# MAGIC           pdm_code string,
# MAGIC           category_manager_code01 string,
# MAGIC           segment_gm01 string,
# MAGIC           segment_hom01 string,
# MAGIC           general_manager_nm01 string,
# MAGIC           hom_nm01 string,
# MAGIC           fresh_flag string,
# MAGIC           cds_item_ind string,
# MAGIC           prod_mat_cd string,
# MAGIC           prod_mat_nm string,
# MAGIC           consumer_unit_qty int,
# MAGIC           slot_area string,
# MAGIC           product_storage_typ string,
# MAGIC           order_split_category_cd string,
# MAGIC           bus_pillar_cd string,
# MAGIC           pillar_state_cd string,
# MAGIC           brch_num string,
# MAGIC           contract_bottler_flg string,
# MAGIC           supplier_cds_levy_amt double,
# MAGIC           natfin_year_num decimal(5,0),
# MAGIC           extract_day_num int,
# MAGIC           created_dt date
# MAGIC       )

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC     create or replace temporary view dim_product_denorm_cds_audit__dbt_tmp as
# MAGIC WITH dim_product_denorm AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_cdm_cmn.dim_product_denorm
# MAGIC ),
# MAGIC hana_dim_date AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_cdm_stg.HANA_DIM_DATE
# MAGIC ),
# MAGIC final AS (
# MAGIC     SELECT 
# MAGIC         a.item_sk,
# MAGIC         a.product_cd,
# MAGIC         a.product_desc,
# MAGIC         a.active_flag,
# MAGIC         a.item_type_cd,
# MAGIC         a.item_type_desc,
# MAGIC         a.msc_sub_comm_cd,
# MAGIC         a.msc_sub_comm_nm,
# MAGIC         a.msc_commodity_cd,
# MAGIC         a.msc_commodity_nm,
# MAGIC         a.msc_category_cd,
# MAGIC         a.msc_category_nm,
# MAGIC         a.msc_section_cd,
# MAGIC         a.msc_section_nm,
# MAGIC         a.sub_range_cd,
# MAGIC         a.sub_range_nm,
# MAGIC         a.msc_dept_cd_orig,
# MAGIC         a.msc_dept_nm_orig,
# MAGIC         a.retail_department_cd AS finance_department_cd,
# MAGIC         a.retail_department_nm AS finance_department_nm,
# MAGIC         a.fp_retail_product_category_cd,
# MAGIC         a.tobacco_flag,
# MAGIC         a.liquor_flag,
# MAGIC         a.count,
# MAGIC         a.category_manager,
# MAGIC         a.category_manager_code,
# MAGIC         a.segment_gm,
# MAGIC         a.segment_hom,
# MAGIC         a.private_label_gm,
# MAGIC         a.private_label_pdm,
# MAGIC         a.pdm_code,
# MAGIC         a.category_manager_code01,
# MAGIC         a.segment_gm01,
# MAGIC         a.segment_hom01,
# MAGIC         a.general_manager_nm01,
# MAGIC         a.hom_nm01,
# MAGIC         a.fresh_flag,
# MAGIC         a.prod_mat_nm,
# MAGIC         a.consumer_unit_qty,
# MAGIC         a.slot_area,
# MAGIC         a.product_storage_typ,
# MAGIC         a.order_split_category_cd,
# MAGIC         a.bus_pillar_cd,
# MAGIC         a.pillar_state_cd,
# MAGIC         a.brch_num,
# MAGIC         a.contract_bottler_flg,
# MAGIC         a.supplier_cds_levy_amt,
# MAGIC         CAST(NULL AS STRING) corporate_brand_cd,
# MAGIC         CAST(NULL AS STRING) corporate_brand_dsc,
# MAGIC         CAST(NULL AS STRING) AS mso_brand,
# MAGIC         CAST(NULL AS STRING) AS corporate_brand_type,
# MAGIC         CAST(NULL AS STRING) AS private_label_type,
# MAGIC         CAST(NULL AS STRING) AS cds_item_ind,
# MAGIC         CAST(NULL AS STRING) AS prod_mat_cd,
# MAGIC         b.natfin_year_num,
# MAGIC         CAST(DATE_FORMAT(CURRENT_DATE, 'yyyyMMdd') AS INT) AS extract_day_num,
# MAGIC         CURRENT_DATE AS created_dt
# MAGIC     FROM dim_product_denorm a
# MAGIC     JOIN hana_dim_date b
# MAGIC         ON CAST(CONCAT(YEAR(CURRENT_DATE), '0101') AS INT) = b.date_sk
# MAGIC )
# MAGIC SELECT * 
# MAGIC FROM final

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC   merge into lh_cdm_cmn.dim_product_denorm_cds_audit as DBT_INTERNAL_DEST
# MAGIC       using dim_product_denorm_cds_audit__dbt_tmp as DBT_INTERNAL_SOURCE
# MAGIC       on 
# MAGIC                   DBT_INTERNAL_SOURCE.item_sk = DBT_INTERNAL_DEST.item_sk
# MAGIC                and 
# MAGIC                   DBT_INTERNAL_SOURCE.natfin_year_num = DBT_INTERNAL_DEST.natfin_year_num
# MAGIC                and 
# MAGIC                   DBT_INTERNAL_SOURCE.extract_day_num = DBT_INTERNAL_DEST.extract_day_num
# MAGIC       when matched then update set
# MAGIC             item_sk = DBT_INTERNAL_SOURCE.item_sk,
# MAGIC             product_cd = DBT_INTERNAL_SOURCE.product_cd,
# MAGIC             product_desc = DBT_INTERNAL_SOURCE.product_desc,
# MAGIC             active_flag = DBT_INTERNAL_SOURCE.active_flag,
# MAGIC             item_type_cd = DBT_INTERNAL_SOURCE.item_type_cd,
# MAGIC             item_type_desc = DBT_INTERNAL_SOURCE.item_type_desc,
# MAGIC             corporate_brand_cd = DBT_INTERNAL_SOURCE.corporate_brand_cd,
# MAGIC             corporate_brand_dsc = DBT_INTERNAL_SOURCE.corporate_brand_dsc,
# MAGIC             msc_sub_comm_cd = DBT_INTERNAL_SOURCE.msc_sub_comm_cd,
# MAGIC             msc_sub_comm_nm = DBT_INTERNAL_SOURCE.msc_sub_comm_nm,
# MAGIC             msc_commodity_cd = DBT_INTERNAL_SOURCE.msc_commodity_cd,
# MAGIC             msc_commodity_nm = DBT_INTERNAL_SOURCE.msc_commodity_nm,
# MAGIC             msc_category_cd = DBT_INTERNAL_SOURCE.msc_category_cd,
# MAGIC             msc_category_nm = DBT_INTERNAL_SOURCE.msc_category_nm,
# MAGIC             msc_section_cd = DBT_INTERNAL_SOURCE.msc_section_cd,
# MAGIC             msc_section_nm = DBT_INTERNAL_SOURCE.msc_section_nm,
# MAGIC             sub_range_cd = DBT_INTERNAL_SOURCE.sub_range_cd,
# MAGIC             sub_range_nm = DBT_INTERNAL_SOURCE.sub_range_nm,
# MAGIC             msc_dept_cd_orig = DBT_INTERNAL_SOURCE.msc_dept_cd_orig,
# MAGIC             msc_dept_nm_orig = DBT_INTERNAL_SOURCE.msc_dept_nm_orig,
# MAGIC             finance_department_cd = DBT_INTERNAL_SOURCE.finance_department_cd,
# MAGIC             finance_department_nm = DBT_INTERNAL_SOURCE.finance_department_nm,
# MAGIC             fp_retail_product_category_cd = DBT_INTERNAL_SOURCE.fp_retail_product_category_cd,
# MAGIC             tobacco_flag = DBT_INTERNAL_SOURCE.tobacco_flag,
# MAGIC             liquor_flag = DBT_INTERNAL_SOURCE.liquor_flag,
# MAGIC             count = DBT_INTERNAL_SOURCE.count,
# MAGIC             mso_brand = DBT_INTERNAL_SOURCE.mso_brand,
# MAGIC             corporate_brand_type = DBT_INTERNAL_SOURCE.corporate_brand_type,
# MAGIC             private_label_type = DBT_INTERNAL_SOURCE.private_label_type,
# MAGIC             category_manager = DBT_INTERNAL_SOURCE.category_manager,
# MAGIC             category_manager_code = DBT_INTERNAL_SOURCE.category_manager_code,
# MAGIC             segment_gm = DBT_INTERNAL_SOURCE.segment_gm,
# MAGIC             segment_hom = DBT_INTERNAL_SOURCE.segment_hom,
# MAGIC             private_label_gm = DBT_INTERNAL_SOURCE.private_label_gm,
# MAGIC             private_label_pdm = DBT_INTERNAL_SOURCE.private_label_pdm,
# MAGIC             pdm_code = DBT_INTERNAL_SOURCE.pdm_code,
# MAGIC             category_manager_code01 = DBT_INTERNAL_SOURCE.category_manager_code01,
# MAGIC             segment_gm01 = DBT_INTERNAL_SOURCE.segment_gm01,
# MAGIC             segment_hom01 = DBT_INTERNAL_SOURCE.segment_hom01,
# MAGIC             general_manager_nm01 = DBT_INTERNAL_SOURCE.general_manager_nm01,
# MAGIC             hom_nm01 = DBT_INTERNAL_SOURCE.hom_nm01,
# MAGIC             fresh_flag = DBT_INTERNAL_SOURCE.fresh_flag,
# MAGIC             cds_item_ind = DBT_INTERNAL_SOURCE.cds_item_ind,
# MAGIC             prod_mat_cd = DBT_INTERNAL_SOURCE.prod_mat_cd,
# MAGIC             prod_mat_nm = DBT_INTERNAL_SOURCE.prod_mat_nm,
# MAGIC             consumer_unit_qty = DBT_INTERNAL_SOURCE.consumer_unit_qty,
# MAGIC             slot_area = DBT_INTERNAL_SOURCE.slot_area,
# MAGIC             product_storage_typ = DBT_INTERNAL_SOURCE.product_storage_typ,
# MAGIC             order_split_category_cd = DBT_INTERNAL_SOURCE.order_split_category_cd,
# MAGIC             bus_pillar_cd = DBT_INTERNAL_SOURCE.bus_pillar_cd,
# MAGIC             pillar_state_cd = DBT_INTERNAL_SOURCE.pillar_state_cd,
# MAGIC             brch_num = DBT_INTERNAL_SOURCE.brch_num,
# MAGIC             contract_bottler_flg = DBT_INTERNAL_SOURCE.contract_bottler_flg,
# MAGIC             supplier_cds_levy_amt = DBT_INTERNAL_SOURCE.supplier_cds_levy_amt,
# MAGIC             natfin_year_num = DBT_INTERNAL_SOURCE.natfin_year_num,
# MAGIC             extract_day_num = DBT_INTERNAL_SOURCE.extract_day_num,
# MAGIC             created_dt = DBT_INTERNAL_SOURCE.created_dt
# MAGIC       when not matched then insert (item_sk, product_cd, product_desc, active_flag, item_type_cd, item_type_desc, corporate_brand_cd, corporate_brand_dsc, msc_sub_comm_cd, msc_sub_comm_nm, msc_commodity_cd, msc_commodity_nm, msc_category_cd, msc_category_nm, msc_section_cd, msc_section_nm, sub_range_cd, sub_range_nm, msc_dept_cd_orig, msc_dept_nm_orig, finance_department_cd, finance_department_nm, fp_retail_product_category_cd, tobacco_flag, liquor_flag, count, mso_brand, corporate_brand_type, private_label_type, category_manager, category_manager_code, segment_gm, segment_hom, private_label_gm, private_label_pdm, pdm_code, category_manager_code01, segment_gm01, segment_hom01, general_manager_nm01, hom_nm01, fresh_flag, cds_item_ind, prod_mat_cd, prod_mat_nm, consumer_unit_qty, slot_area, product_storage_typ, order_split_category_cd, bus_pillar_cd, pillar_state_cd, brch_num, contract_bottler_flg, supplier_cds_levy_amt, natfin_year_num, extract_day_num, created_dt)
# MAGIC       values (DBT_INTERNAL_SOURCE.item_sk, DBT_INTERNAL_SOURCE.product_cd, DBT_INTERNAL_SOURCE.product_desc, DBT_INTERNAL_SOURCE.active_flag, DBT_INTERNAL_SOURCE.item_type_cd, DBT_INTERNAL_SOURCE.item_type_desc, DBT_INTERNAL_SOURCE.corporate_brand_cd, DBT_INTERNAL_SOURCE.corporate_brand_dsc, DBT_INTERNAL_SOURCE.msc_sub_comm_cd, DBT_INTERNAL_SOURCE.msc_sub_comm_nm, DBT_INTERNAL_SOURCE.msc_commodity_cd, DBT_INTERNAL_SOURCE.msc_commodity_nm, DBT_INTERNAL_SOURCE.msc_category_cd, DBT_INTERNAL_SOURCE.msc_category_nm, DBT_INTERNAL_SOURCE.msc_section_cd, DBT_INTERNAL_SOURCE.msc_section_nm, DBT_INTERNAL_SOURCE.sub_range_cd, DBT_INTERNAL_SOURCE.sub_range_nm, DBT_INTERNAL_SOURCE.msc_dept_cd_orig, DBT_INTERNAL_SOURCE.msc_dept_nm_orig, DBT_INTERNAL_SOURCE.finance_department_cd, DBT_INTERNAL_SOURCE.finance_department_nm, DBT_INTERNAL_SOURCE.fp_retail_product_category_cd, DBT_INTERNAL_SOURCE.tobacco_flag, DBT_INTERNAL_SOURCE.liquor_flag, DBT_INTERNAL_SOURCE.count, DBT_INTERNAL_SOURCE.mso_brand, DBT_INTERNAL_SOURCE.corporate_brand_type, DBT_INTERNAL_SOURCE.private_label_type, DBT_INTERNAL_SOURCE.category_manager, DBT_INTERNAL_SOURCE.category_manager_code, DBT_INTERNAL_SOURCE.segment_gm, DBT_INTERNAL_SOURCE.segment_hom, DBT_INTERNAL_SOURCE.private_label_gm, DBT_INTERNAL_SOURCE.private_label_pdm, DBT_INTERNAL_SOURCE.pdm_code, DBT_INTERNAL_SOURCE.category_manager_code01, DBT_INTERNAL_SOURCE.segment_gm01, DBT_INTERNAL_SOURCE.segment_hom01, DBT_INTERNAL_SOURCE.general_manager_nm01, DBT_INTERNAL_SOURCE.hom_nm01, DBT_INTERNAL_SOURCE.fresh_flag, DBT_INTERNAL_SOURCE.cds_item_ind, DBT_INTERNAL_SOURCE.prod_mat_cd, DBT_INTERNAL_SOURCE.prod_mat_nm, DBT_INTERNAL_SOURCE.consumer_unit_qty, DBT_INTERNAL_SOURCE.slot_area, DBT_INTERNAL_SOURCE.product_storage_typ, DBT_INTERNAL_SOURCE.order_split_category_cd, DBT_INTERNAL_SOURCE.bus_pillar_cd, DBT_INTERNAL_SOURCE.pillar_state_cd, DBT_INTERNAL_SOURCE.brch_num, DBT_INTERNAL_SOURCE.contract_bottler_flg, DBT_INTERNAL_SOURCE.supplier_cds_levy_amt, DBT_INTERNAL_SOURCE.natfin_year_num, DBT_INTERNAL_SOURCE.extract_day_num, DBT_INTERNAL_SOURCE.created_dt)

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }
