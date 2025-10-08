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
        create or replace table lh_cdm_cmn.dim_product_cat_denorm
      as
WITH distinct_categories AS (
    SELECT DISTINCT 
        msc_category_cd
    FROM lh_cdm_cmn.dim_item
),
dim_product_denorm_filtered AS (
    SELECT *,
        ROW_NUMBER() OVER (PARTITION BY msc_category_cd ORDER BY msc_category_cd) as rn
    FROM lh_cdm_cmn.dim_product_denorm
    WHERE active_flag = 'Y' 
        AND bus_pillar_cd <> 'ALM'
        AND brch_num NOT IN ('S01', 'S02')
        AND category_manager_code NOT IN ('-', 'Unknown', 'IBS')
),
dim_product_denorm AS (
    SELECT *
    FROM dim_product_denorm_filtered
    WHERE rn = 1
),
final AS (
    SELECT 
        dc.msc_category_cd,
        ca.msc_category_nm,
        ca.msc_sub_comm_cd,
        ca.msc_sub_comm_nm,
        ca.msc_commodity_cd,
        ca.msc_commodity_nm,
        ca.msc_section_cd,
        ca.msc_section_nm,
        CASE 
            WHEN dc.msc_category_cd IN ('-', '-1', '-2') THEN 'Unknown'
            ELSE ca.category_manager_code
        END AS category_manager_code,
        ca.category_manager,
        ca.segment_gm,
        ca.segment_hom,
        CASE 
            WHEN dc.msc_category_cd IN ('292', '293', '294') THEN 'Tobacco'
            ELSE 'Non Tobacco'
        END AS tobacco_flag,
        ca.private_label_gm,
        ca.pdm_code,
        ca.private_label_pdm
    FROM distinct_categories dc
    LEFT JOIN dim_product_denorm ca
        ON dc.msc_category_cd = ca.msc_category_cd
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
# MAGIC         create or replace table lh_cdm_cmn.dim_product_cat_denorm
# MAGIC       as
# MAGIC WITH distinct_categories AS (
# MAGIC     SELECT DISTINCT 
# MAGIC         msc_category_cd
# MAGIC     FROM lh_cdm_cmn.dim_item
# MAGIC ),
# MAGIC dim_product_denorm_filtered AS (
# MAGIC     SELECT *,
# MAGIC         ROW_NUMBER() OVER (PARTITION BY msc_category_cd ORDER BY msc_category_cd) as rn
# MAGIC     FROM lh_cdm_cmn.dim_product_denorm
# MAGIC     WHERE active_flag = 'Y' 
# MAGIC         AND bus_pillar_cd <> 'ALM'
# MAGIC         AND brch_num NOT IN ('S01', 'S02')
# MAGIC         AND category_manager_code NOT IN ('-', 'Unknown', 'IBS')
# MAGIC ),
# MAGIC dim_product_denorm AS (
# MAGIC     SELECT *
# MAGIC     FROM dim_product_denorm_filtered
# MAGIC     WHERE rn = 1
# MAGIC ),
# MAGIC final AS (
# MAGIC     SELECT 
# MAGIC         dc.msc_category_cd,
# MAGIC         ca.msc_category_nm,
# MAGIC         ca.msc_sub_comm_cd,
# MAGIC         ca.msc_sub_comm_nm,
# MAGIC         ca.msc_commodity_cd,
# MAGIC         ca.msc_commodity_nm,
# MAGIC         ca.msc_section_cd,
# MAGIC         ca.msc_section_nm,
# MAGIC         CASE 
# MAGIC             WHEN dc.msc_category_cd IN ('-', '-1', '-2') THEN 'Unknown'
# MAGIC             ELSE ca.category_manager_code
# MAGIC         END AS category_manager_code,
# MAGIC         ca.category_manager,
# MAGIC         ca.segment_gm,
# MAGIC         ca.segment_hom,
# MAGIC         CASE 
# MAGIC             WHEN dc.msc_category_cd IN ('292', '293', '294') THEN 'Tobacco'
# MAGIC             ELSE 'Non Tobacco'
# MAGIC         END AS tobacco_flag,
# MAGIC         ca.private_label_gm,
# MAGIC         ca.pdm_code,
# MAGIC         ca.private_label_pdm
# MAGIC     FROM distinct_categories dc
# MAGIC     LEFT JOIN dim_product_denorm ca
# MAGIC         ON dc.msc_category_cd = ca.msc_category_cd
# MAGIC )
# MAGIC SELECT *
# MAGIC FROM final

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }
