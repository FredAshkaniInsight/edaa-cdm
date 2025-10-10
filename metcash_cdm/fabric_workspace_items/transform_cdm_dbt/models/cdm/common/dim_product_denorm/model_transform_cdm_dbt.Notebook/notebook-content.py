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
        create or replace table lh_cdm_cmn.dim_product_denorm
      as
WITH dim_item AS (
    SELECT *
    FROM lh_cdm_cmn.dim_item
),
dim_corporate_brand AS (
    SELECT *
    FROM lh_cdm_stg.HANA_DIM_CORPORATE_BRAND
),
dim_product_manager AS (
    SELECT *
    FROM lh_cdm_stg.HANA_DIM_PRODUCT_MANAGER
),
dim_pmg_cd AS (
    SELECT *
    FROM lh_cdm_stg.HANA_DIM_PMG_CD
),
category_manager AS (
    SELECT 
        dpm.product_manager_sk,
        CASE 
            WHEN 
                dpc.fresh_flag IS NULL OR dpc.fresh_flag = ''
                THEN 'Non Fresh' 
                ELSE dpc.fresh_flag
        END AS fresh_flag,
        CASE 
            WHEN 
                dpc.tobacco_flag IS NULL OR dpc.tobacco_flag = ''
                THEN 'Non Tobacco' 
                ELSE dpc.tobacco_flag
        END AS tobacco_flag,
        dpm.product_manager_nm AS category_manager,
        dpm.product_manager_group_cd AS category_manager_cd,
        dpc.segment_gm,
        dpc.segment_hom,
        dpm.general_manager_nm,
        dpm.head_of_merchandise_nm
    FROM dim_product_manager dpm
    LEFT JOIN dim_pmg_cd dpc
        ON dpm.product_manager_group_cd = dpc.product_manager_group_cd
),
product_manager AS (
    SELECT 
        dpm.product_manager_sk,
        dpm.general_manager_nm AS private_label_gm,
        dpm.product_manager_nm AS private_label_pdm,
        dpm.product_manager_group_cd AS pdm_code,
        LPAD(dpm.product_manager_group_cd, 10, '0') AS pdm_code01
    FROM dim_product_manager dpm
    LEFT JOIN dim_pmg_cd dpc
        ON dpm.product_manager_group_cd = dpc.product_manager_group_cd
)
SELECT 
    dp.item_sk,
    dp.product_cd,
    dp.product_desc,
    dp.active_flag,
    TRIM(dp.item_type_cd) as item_type_cd,
    dp.item_type_desc,
    dp.msc_sub_comm_cd,
    dp.msc_sub_comm_nm,
    dp.msc_commodity_cd,
    dp.msc_commodity_nm,
    dp.msc_category_cd,
    dp.msc_category_nm,
    dp.msc_section_cd,
    dp.msc_section_nm,
    dp.sub_range_cd,
    dp.sub_range_nm,
    dp.msc_dept_cd AS msc_dept_cd_orig,
    dp.msc_dept_nm AS msc_dept_nm_orig,
    dp.retail_department_cd,
    dp.retail_department_nm,
    dp.fp_retail_product_category_cd,
    CASE
        WHEN 
            dp.retail_department_cd = '05' AND dp.brch_num LIKE 'S0%' 
            THEN 'Tobacco'
        WHEN 
            UPPER(dp.msc_section_nm) = 'TOBACCO' 
            THEN 'Tobacco'
            ELSE 'Non Tobacco'
    END AS tobacco_flag,
    CASE
        WHEN 
            dp.retail_department_cd = '06' AND dp.brch_num LIKE 'S0%' 
            THEN 'Liquor'
        WHEN 
            UPPER(dp.msc_section_nm) = 'LIQUOR' 
            THEN 'Liquor'
            ELSE 'Non Liquor'
    END AS liquor_flag,
    1 AS count,
    dcm.category_manager,
    dcm.category_manager_cd AS category_manager_code,
    CASE 
        WHEN 
            dcm.segment_gm ='' OR dcm.segment_gm='-' OR dcm.segment_gm IS NULL
            THEN 'Unknown' 
            ELSE dcm.segment_gm
    END AS segment_gm,
    CASE 
        WHEN 
            dcm.segment_hom ='' OR dcm.segment_hom='-' OR dcm.segment_hom IS NULL
            THEN 'Unknown' 
            ELSE dcm.segment_hom
    END AS segment_hom,
    CASE 
        WHEN 
            dpc.private_label_gm = '' OR dpc.private_label_gm ='-' OR dpc.private_label_gm IS NULL
            THEN 'Unknown' 
            ELSE dpc.private_label_gm
    END AS private_label_gm,
    CASE 
        WHEN 
            dpc.private_label_pdm ='' OR dpc.private_label_pdm ='-' OR dpc.private_label_pdm IS NULL
            THEN 'Unknown' 
            ELSE dpc.private_label_pdm
    END AS private_label_pdm,
    CASE 
        WHEN 
            dpc.pdm_code ='' OR dpc.pdm_code ='-' OR dpc.pdm_code IS NULL
            THEN 'Unknown' 
            ELSE dpc.pdm_code
    END AS pdm_code,
    CASE 
        WHEN 
            dcm.category_manager_cd = '-' OR dcm.category_manager_cd IS NULL OR dcm.category_manager_cd = ''
            THEN 'Unknown' 
            ELSE dcm.category_manager_cd
    END AS category_manager_code01,
    CASE 
        WHEN 
            dcm.segment_gm = '-' OR dcm.segment_gm = '' OR dcm.segment_gm IS NULL
            THEN 'Unknown' 
            ELSE dcm.segment_gm
    END AS segment_gm01,
    CASE 
        WHEN 
            dcm.segment_hom = '-' OR dcm.segment_hom='' OR dcm.segment_hom IS NULL
            THEN 'Unknown' 
            ELSE dcm.segment_hom
    END AS segment_hom01,
    CASE 
        WHEN 
            dcm.general_manager_nm ='-' OR dcm.general_manager_nm ='' OR dcm.general_manager_nm IS NULL
            THEN 'Unknown' 
            ELSE dcm.general_manager_nm
    END AS general_manager_nm01,
    CASE 
        WHEN 
            dcm.head_of_merchandise_nm ='-' OR dcm.head_of_merchandise_nm ='' OR dcm.head_of_merchandise_nm IS NULL
            THEN 'Unknown' 
            ELSE dcm.head_of_merchandise_nm
    END AS hom_nm01,
    CASE 
        WHEN 
            dcm.fresh_flag = '-' OR dcm.fresh_flag = '' OR dcm.fresh_flag IS NULL
            THEN 'Non Fresh' 
            ELSE dcm.fresh_flag
    END AS fresh_flag,
    dp.prod_mat_nm,
    dp.consumer_unit_qty,
    CASE 
        WHEN 
            dp.slot_area = '-' OR dp.slot_area IS NULL
            THEN 'Unknown' 
            ELSE dp.slot_area
    END AS slot_area,
    CASE 
        WHEN 
            dp.product_storage_typ = '-' OR dp.product_storage_typ IS NULL
            THEN 'Unknown' 
            ELSE dp.product_storage_typ
    END AS product_storage_typ,
    CASE 
        WHEN 
            dp.order_split_category_cd = '-' OR dp.order_split_category_cd IS NULL
            THEN 'Unknown' 
            ELSE dp.order_split_category_cd
    END AS order_split_category_cd,
    dp.bus_pillar_cd,
    dp.pillar_state_cd,
    dp.brch_num,
    dp.contract_bottler_flg,    
    dp.supplier_cds_levy_amt,
    CASE 
        WHEN 
            TRIM(dp.random_weight_ind) = '' OR dp.random_weight_ind IS NULL
            THEN 'N' 
            ELSE dp.random_weight_ind
    END AS random_weight_ind,
    dp.basunit_p_itu_qty,
    TRIM(dp.product_status_flg) as product_status_flg,
    dp.mb_grade_cd as product_grade,
    TRIM(dp.tax_cd) as tax_cd,
    dp.tax_cd_nm,
    dp.gst_rate,
    dp.wet_rate,
    dp.unit_of_measure,
    dp.supplier_ti,
    dp.supplier_hi,
    dp.deletion_date,
    dp.discontinued_date,
    dp.code_dated_flag,
    dp.cool_code,
    dp.cool_code_level,
    dp.food_non_food_flag,
    dp.despatch_limit_days,
    dp.receiving_limit_days,
    dp.market_cost_per_retailer_case,
    dp.standard_cost_per_retailer_case,
    dp.new_line_base_srp,
    dp.strata_amount,
    dp.temporary_product_code,
    dp.final_product_code,
    dp.temporary_product_flag,
    dp.common_srp,
    dp.units_per_pallet,
    dp.min_sell_qty,
    dp.shipping_qty,
    dp.layers_per_pallet_qty,
    dp.outers_per_layer_qty,
    dp.product_pack_qty,
    dp.basunit_p_otu_qty,
    dp.wet_applicable_ind,
    dp.max_order_qty,
    dp.package_type,
    dp.pharmacy_item_ind,
    dp.pay_to_supp_cd,
    dp.gti_num,
    dp.trade_gti_num,
    dp.inner_gtin,
    dp.outer_gtin,
    -- Unmapped fields in dim_item
    CAST(NULL AS STRING) AS australian_made_and_grown_flag,
    CAST(NULL AS STRING) AS catch_weight_ind,
    CAST(NULL AS STRING) AS prod_mat_cd,
    CAST(NULL AS STRING) AS cds_item_ind,
    CAST(NULL AS STRING) AS corporate_brand_cd,
    CAST(NULL AS STRING) AS corporate_brand_dsc,
    CAST(NULL AS STRING) AS mso_brand,
    CAST(NULL AS STRING) AS corporate_brand_type,
    CAST(NULL AS STRING) AS private_label_type
FROM dim_item dp
LEFT JOIN category_manager dcm
    ON dp.national_category_manager_sk = dcm.product_manager_sk
LEFT JOIN product_manager dpc
    ON dp.pdm_category_manager_sk = dpc.product_manager_sk'''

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
# MAGIC         create or replace table lh_cdm_cmn.dim_product_denorm
# MAGIC       as
# MAGIC WITH dim_item AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_cdm_cmn.dim_item
# MAGIC ),
# MAGIC dim_corporate_brand AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_cdm_stg.HANA_DIM_CORPORATE_BRAND
# MAGIC ),
# MAGIC dim_product_manager AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_cdm_stg.HANA_DIM_PRODUCT_MANAGER
# MAGIC ),
# MAGIC dim_pmg_cd AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_cdm_stg.HANA_DIM_PMG_CD
# MAGIC ),
# MAGIC category_manager AS (
# MAGIC     SELECT 
# MAGIC         dpm.product_manager_sk,
# MAGIC         CASE 
# MAGIC             WHEN 
# MAGIC                 dpc.fresh_flag IS NULL OR dpc.fresh_flag = ''
# MAGIC                 THEN 'Non Fresh' 
# MAGIC                 ELSE dpc.fresh_flag
# MAGIC         END AS fresh_flag,
# MAGIC         CASE 
# MAGIC             WHEN 
# MAGIC                 dpc.tobacco_flag IS NULL OR dpc.tobacco_flag = ''
# MAGIC                 THEN 'Non Tobacco' 
# MAGIC                 ELSE dpc.tobacco_flag
# MAGIC         END AS tobacco_flag,
# MAGIC         dpm.product_manager_nm AS category_manager,
# MAGIC         dpm.product_manager_group_cd AS category_manager_cd,
# MAGIC         dpc.segment_gm,
# MAGIC         dpc.segment_hom,
# MAGIC         dpm.general_manager_nm,
# MAGIC         dpm.head_of_merchandise_nm
# MAGIC     FROM dim_product_manager dpm
# MAGIC     LEFT JOIN dim_pmg_cd dpc
# MAGIC         ON dpm.product_manager_group_cd = dpc.product_manager_group_cd
# MAGIC ),
# MAGIC product_manager AS (
# MAGIC     SELECT 
# MAGIC         dpm.product_manager_sk,
# MAGIC         dpm.general_manager_nm AS private_label_gm,
# MAGIC         dpm.product_manager_nm AS private_label_pdm,
# MAGIC         dpm.product_manager_group_cd AS pdm_code,
# MAGIC         LPAD(dpm.product_manager_group_cd, 10, '0') AS pdm_code01
# MAGIC     FROM dim_product_manager dpm
# MAGIC     LEFT JOIN dim_pmg_cd dpc
# MAGIC         ON dpm.product_manager_group_cd = dpc.product_manager_group_cd
# MAGIC )
# MAGIC SELECT 
# MAGIC     dp.item_sk,
# MAGIC     dp.product_cd,
# MAGIC     dp.product_desc,
# MAGIC     dp.active_flag,
# MAGIC     TRIM(dp.item_type_cd) as item_type_cd,
# MAGIC     dp.item_type_desc,
# MAGIC     dp.msc_sub_comm_cd,
# MAGIC     dp.msc_sub_comm_nm,
# MAGIC     dp.msc_commodity_cd,
# MAGIC     dp.msc_commodity_nm,
# MAGIC     dp.msc_category_cd,
# MAGIC     dp.msc_category_nm,
# MAGIC     dp.msc_section_cd,
# MAGIC     dp.msc_section_nm,
# MAGIC     dp.sub_range_cd,
# MAGIC     dp.sub_range_nm,
# MAGIC     dp.msc_dept_cd AS msc_dept_cd_orig,
# MAGIC     dp.msc_dept_nm AS msc_dept_nm_orig,
# MAGIC     dp.retail_department_cd,
# MAGIC     dp.retail_department_nm,
# MAGIC     dp.fp_retail_product_category_cd,
# MAGIC     CASE
# MAGIC         WHEN 
# MAGIC             dp.retail_department_cd = '05' AND dp.brch_num LIKE 'S0%' 
# MAGIC             THEN 'Tobacco'
# MAGIC         WHEN 
# MAGIC             UPPER(dp.msc_section_nm) = 'TOBACCO' 
# MAGIC             THEN 'Tobacco'
# MAGIC             ELSE 'Non Tobacco'
# MAGIC     END AS tobacco_flag,
# MAGIC     CASE
# MAGIC         WHEN 
# MAGIC             dp.retail_department_cd = '06' AND dp.brch_num LIKE 'S0%' 
# MAGIC             THEN 'Liquor'
# MAGIC         WHEN 
# MAGIC             UPPER(dp.msc_section_nm) = 'LIQUOR' 
# MAGIC             THEN 'Liquor'
# MAGIC             ELSE 'Non Liquor'
# MAGIC     END AS liquor_flag,
# MAGIC     1 AS count,
# MAGIC     dcm.category_manager,
# MAGIC     dcm.category_manager_cd AS category_manager_code,
# MAGIC     CASE 
# MAGIC         WHEN 
# MAGIC             dcm.segment_gm ='' OR dcm.segment_gm='-' OR dcm.segment_gm IS NULL
# MAGIC             THEN 'Unknown' 
# MAGIC             ELSE dcm.segment_gm
# MAGIC     END AS segment_gm,
# MAGIC     CASE 
# MAGIC         WHEN 
# MAGIC             dcm.segment_hom ='' OR dcm.segment_hom='-' OR dcm.segment_hom IS NULL
# MAGIC             THEN 'Unknown' 
# MAGIC             ELSE dcm.segment_hom
# MAGIC     END AS segment_hom,
# MAGIC     CASE 
# MAGIC         WHEN 
# MAGIC             dpc.private_label_gm = '' OR dpc.private_label_gm ='-' OR dpc.private_label_gm IS NULL
# MAGIC             THEN 'Unknown' 
# MAGIC             ELSE dpc.private_label_gm
# MAGIC     END AS private_label_gm,
# MAGIC     CASE 
# MAGIC         WHEN 
# MAGIC             dpc.private_label_pdm ='' OR dpc.private_label_pdm ='-' OR dpc.private_label_pdm IS NULL
# MAGIC             THEN 'Unknown' 
# MAGIC             ELSE dpc.private_label_pdm
# MAGIC     END AS private_label_pdm,
# MAGIC     CASE 
# MAGIC         WHEN 
# MAGIC             dpc.pdm_code ='' OR dpc.pdm_code ='-' OR dpc.pdm_code IS NULL
# MAGIC             THEN 'Unknown' 
# MAGIC             ELSE dpc.pdm_code
# MAGIC     END AS pdm_code,
# MAGIC     CASE 
# MAGIC         WHEN 
# MAGIC             dcm.category_manager_cd = '-' OR dcm.category_manager_cd IS NULL OR dcm.category_manager_cd = ''
# MAGIC             THEN 'Unknown' 
# MAGIC             ELSE dcm.category_manager_cd
# MAGIC     END AS category_manager_code01,
# MAGIC     CASE 
# MAGIC         WHEN 
# MAGIC             dcm.segment_gm = '-' OR dcm.segment_gm = '' OR dcm.segment_gm IS NULL
# MAGIC             THEN 'Unknown' 
# MAGIC             ELSE dcm.segment_gm
# MAGIC     END AS segment_gm01,
# MAGIC     CASE 
# MAGIC         WHEN 
# MAGIC             dcm.segment_hom = '-' OR dcm.segment_hom='' OR dcm.segment_hom IS NULL
# MAGIC             THEN 'Unknown' 
# MAGIC             ELSE dcm.segment_hom
# MAGIC     END AS segment_hom01,
# MAGIC     CASE 
# MAGIC         WHEN 
# MAGIC             dcm.general_manager_nm ='-' OR dcm.general_manager_nm ='' OR dcm.general_manager_nm IS NULL
# MAGIC             THEN 'Unknown' 
# MAGIC             ELSE dcm.general_manager_nm
# MAGIC     END AS general_manager_nm01,
# MAGIC     CASE 
# MAGIC         WHEN 
# MAGIC             dcm.head_of_merchandise_nm ='-' OR dcm.head_of_merchandise_nm ='' OR dcm.head_of_merchandise_nm IS NULL
# MAGIC             THEN 'Unknown' 
# MAGIC             ELSE dcm.head_of_merchandise_nm
# MAGIC     END AS hom_nm01,
# MAGIC     CASE 
# MAGIC         WHEN 
# MAGIC             dcm.fresh_flag = '-' OR dcm.fresh_flag = '' OR dcm.fresh_flag IS NULL
# MAGIC             THEN 'Non Fresh' 
# MAGIC             ELSE dcm.fresh_flag
# MAGIC     END AS fresh_flag,
# MAGIC     dp.prod_mat_nm,
# MAGIC     dp.consumer_unit_qty,
# MAGIC     CASE 
# MAGIC         WHEN 
# MAGIC             dp.slot_area = '-' OR dp.slot_area IS NULL
# MAGIC             THEN 'Unknown' 
# MAGIC             ELSE dp.slot_area
# MAGIC     END AS slot_area,
# MAGIC     CASE 
# MAGIC         WHEN 
# MAGIC             dp.product_storage_typ = '-' OR dp.product_storage_typ IS NULL
# MAGIC             THEN 'Unknown' 
# MAGIC             ELSE dp.product_storage_typ
# MAGIC     END AS product_storage_typ,
# MAGIC     CASE 
# MAGIC         WHEN 
# MAGIC             dp.order_split_category_cd = '-' OR dp.order_split_category_cd IS NULL
# MAGIC             THEN 'Unknown' 
# MAGIC             ELSE dp.order_split_category_cd
# MAGIC     END AS order_split_category_cd,
# MAGIC     dp.bus_pillar_cd,
# MAGIC     dp.pillar_state_cd,
# MAGIC     dp.brch_num,
# MAGIC     dp.contract_bottler_flg,    
# MAGIC     dp.supplier_cds_levy_amt,
# MAGIC     CASE 
# MAGIC         WHEN 
# MAGIC             TRIM(dp.random_weight_ind) = '' OR dp.random_weight_ind IS NULL
# MAGIC             THEN 'N' 
# MAGIC             ELSE dp.random_weight_ind
# MAGIC     END AS random_weight_ind,
# MAGIC     dp.basunit_p_itu_qty,
# MAGIC     TRIM(dp.product_status_flg) as product_status_flg,
# MAGIC     dp.mb_grade_cd as product_grade,
# MAGIC     TRIM(dp.tax_cd) as tax_cd,
# MAGIC     dp.tax_cd_nm,
# MAGIC     dp.gst_rate,
# MAGIC     dp.wet_rate,
# MAGIC     dp.unit_of_measure,
# MAGIC     dp.supplier_ti,
# MAGIC     dp.supplier_hi,
# MAGIC     dp.deletion_date,
# MAGIC     dp.discontinued_date,
# MAGIC     dp.code_dated_flag,
# MAGIC     dp.cool_code,
# MAGIC     dp.cool_code_level,
# MAGIC     dp.food_non_food_flag,
# MAGIC     dp.despatch_limit_days,
# MAGIC     dp.receiving_limit_days,
# MAGIC     dp.market_cost_per_retailer_case,
# MAGIC     dp.standard_cost_per_retailer_case,
# MAGIC     dp.new_line_base_srp,
# MAGIC     dp.strata_amount,
# MAGIC     dp.temporary_product_code,
# MAGIC     dp.final_product_code,
# MAGIC     dp.temporary_product_flag,
# MAGIC     dp.common_srp,
# MAGIC     dp.units_per_pallet,
# MAGIC     dp.min_sell_qty,
# MAGIC     dp.shipping_qty,
# MAGIC     dp.layers_per_pallet_qty,
# MAGIC     dp.outers_per_layer_qty,
# MAGIC     dp.product_pack_qty,
# MAGIC     dp.basunit_p_otu_qty,
# MAGIC     dp.wet_applicable_ind,
# MAGIC     dp.max_order_qty,
# MAGIC     dp.package_type,
# MAGIC     dp.pharmacy_item_ind,
# MAGIC     dp.pay_to_supp_cd,
# MAGIC     dp.gti_num,
# MAGIC     dp.trade_gti_num,
# MAGIC     dp.inner_gtin,
# MAGIC     dp.outer_gtin,
# MAGIC     -- Unmapped fields in dim_item
# MAGIC     CAST(NULL AS STRING) AS australian_made_and_grown_flag,
# MAGIC     CAST(NULL AS STRING) AS catch_weight_ind,
# MAGIC     CAST(NULL AS STRING) AS prod_mat_cd,
# MAGIC     CAST(NULL AS STRING) AS cds_item_ind,
# MAGIC     CAST(NULL AS STRING) AS corporate_brand_cd,
# MAGIC     CAST(NULL AS STRING) AS corporate_brand_dsc,
# MAGIC     CAST(NULL AS STRING) AS mso_brand,
# MAGIC     CAST(NULL AS STRING) AS corporate_brand_type,
# MAGIC     CAST(NULL AS STRING) AS private_label_type
# MAGIC FROM dim_item dp
# MAGIC LEFT JOIN category_manager dcm
# MAGIC     ON dp.national_category_manager_sk = dcm.product_manager_sk
# MAGIC LEFT JOIN product_manager dpc
# MAGIC     ON dp.pdm_category_manager_sk = dpc.product_manager_sk

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }
