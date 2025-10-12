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
        create or replace table lh_cdm_int.dim_employee_d365
      as
WITH metvendsitesettingssetup AS (
    SELECT * FROM lh_sc_d365.metvendsitesettingssetup
),
inventbuyergroup AS (
    SELECT * FROM lh_sc_d365.inventbuyergroup
),
hcmworker AS (
    SELECT * FROM lh_sc_d365.hcmworker
),
dirpartytable AS (
    SELECT * FROM lh_sc_d365.dirpartytable
),
inventlocation AS (
    SELECT * FROM lh_sc_d365.inventlocation
),
met_industrykeysetup AS (
    SELECT * FROM lh_sc_d365.met_industrykeysetup
),
final AS (
    SELECT DISTINCT
        NULL AS employee_sk,
        mvss.dataareaid AS dataarea_id,
        CONCAT(
            miks.met_businesspillar,
            mvss.assignedwh,
            mvss.itembuyergroupid
        ) AS employee_cd,
        dpt.name AS first_name,
        NULL AS middle_name,
        NULL AS last_name,
        NULL AS warehouse_num,
        NULL AS hire_date,
        NULL AS stock_controller_flg,
        NULL AS warehouse_employee_flg,
        NULL AS associate_num,
        NULL AS associate_birth_date,
        NULL AS social_security_num,
        NULL AS employment_typ,
        NULL AS supervisor_flg,
        NULL AS work_schedule_cd,
        NULL AS associate_status_id,
        NULL AS reporting_group_cd,
        NULL AS extract_dtm,
        NULL AS pk_hash_sk,
        NULL AS created_batch_no,
        NULL AS updated_batch_no,
        CURRENT_TIMESTAMP AS created_dt,
        CURRENT_TIMESTAMP AS updated_dt,
        'MANUAL' AS created_by,
        'MANUAL' AS updated_by,
        20 AS source_system_cd
    FROM metvendsitesettingssetup mvss
    LEFT JOIN inventbuyergroup ibg
        ON ibg.group = mvss.itembuyergroupid
        AND mvss.dataareaid = ibg.dataareaid
    LEFT JOIN hcmworker hcm
        ON ibg.metorderer = hcm.recid
    LEFT JOIN dirpartytable dpt
        ON dpt.recid = hcm.person
    LEFT JOIN inventlocation il
        ON il.inventlocationid = mvss.assignedwh
        AND mvss.dataareaid = il.dataareaid
    LEFT JOIN met_industrykeysetup miks
        ON miks.met_industrykey = il.metwhsubentity
    WHERE mvss.dataareaid IN ('1000', '2000')
        AND mvss.IsDelete IS NULL
)
SELECT * FROM final'''

for s in sql.split(';\n'):
    spark.sql(s)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


sql = '''
        create or replace table lh_cdm_int.dim_employee_d365
      as
WITH metvendsitesettingssetup AS (
    SELECT * FROM lh_sc_d365.metvendsitesettingssetup
),
inventbuyergroup AS (
    SELECT * FROM lh_sc_d365.inventbuyergroup
),
hcmworker AS (
    SELECT * FROM lh_sc_d365.hcmworker
),
dirpartytable AS (
    SELECT * FROM lh_sc_d365.dirpartytable
),
inventlocation AS (
    SELECT * FROM lh_sc_d365.inventlocation
),
met_industrykeysetup AS (
    SELECT * FROM lh_sc_d365.met_industrykeysetup
),
final AS (
    SELECT DISTINCT
        NULL AS employee_sk,
        mvss.dataareaid AS dataarea_id,
        CONCAT(
            miks.met_businesspillar,
            mvss.assignedwh,
            mvss.itembuyergroupid
        ) AS employee_cd,
        dpt.name AS first_name,
        NULL AS middle_name,
        NULL AS last_name,
        NULL AS warehouse_num,
        NULL AS hire_date,
        NULL AS stock_controller_flg,
        NULL AS warehouse_employee_flg,
        NULL AS associate_num,
        NULL AS associate_birth_date,
        NULL AS social_security_num,
        NULL AS employment_typ,
        NULL AS supervisor_flg,
        NULL AS work_schedule_cd,
        NULL AS associate_status_id,
        NULL AS reporting_group_cd,
        NULL AS extract_dtm,
        NULL AS pk_hash_sk,
        NULL AS created_batch_no,
        NULL AS updated_batch_no,
        CURRENT_TIMESTAMP AS created_dt,
        CURRENT_TIMESTAMP AS updated_dt,
        'MANUAL' AS created_by,
        'MANUAL' AS updated_by,
        20 AS source_system_cd
    FROM metvendsitesettingssetup mvss
    LEFT JOIN inventbuyergroup ibg
        ON ibg.group = mvss.itembuyergroupid
        AND mvss.dataareaid = ibg.dataareaid
    LEFT JOIN hcmworker hcm
        ON ibg.metorderer = hcm.recid
    LEFT JOIN dirpartytable dpt
        ON dpt.recid = hcm.person
    LEFT JOIN inventlocation il
        ON il.inventlocationid = mvss.assignedwh
        AND mvss.dataareaid = il.dataareaid
    LEFT JOIN met_industrykeysetup miks
        ON miks.met_industrykey = il.metwhsubentity
    WHERE mvss.dataareaid IN ('1000', '2000')
        AND mvss.IsDelete IS NULL
)
SELECT * FROM final'''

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
# MAGIC         create or replace table lh_cdm_int.dim_employee_d365
# MAGIC       as
# MAGIC WITH metvendsitesettingssetup AS (
# MAGIC     SELECT * FROM lh_sc_d365.metvendsitesettingssetup
# MAGIC ),
# MAGIC inventbuyergroup AS (
# MAGIC     SELECT * FROM lh_sc_d365.inventbuyergroup
# MAGIC ),
# MAGIC hcmworker AS (
# MAGIC     SELECT * FROM lh_sc_d365.hcmworker
# MAGIC ),
# MAGIC dirpartytable AS (
# MAGIC     SELECT * FROM lh_sc_d365.dirpartytable
# MAGIC ),
# MAGIC inventlocation AS (
# MAGIC     SELECT * FROM lh_sc_d365.inventlocation
# MAGIC ),
# MAGIC met_industrykeysetup AS (
# MAGIC     SELECT * FROM lh_sc_d365.met_industrykeysetup
# MAGIC ),
# MAGIC final AS (
# MAGIC     SELECT DISTINCT
# MAGIC         NULL AS employee_sk,
# MAGIC         mvss.dataareaid AS dataarea_id,
# MAGIC         CONCAT(
# MAGIC             miks.met_businesspillar,
# MAGIC             mvss.assignedwh,
# MAGIC             mvss.itembuyergroupid
# MAGIC         ) AS employee_cd,
# MAGIC         dpt.name AS first_name,
# MAGIC         NULL AS middle_name,
# MAGIC         NULL AS last_name,
# MAGIC         NULL AS warehouse_num,
# MAGIC         NULL AS hire_date,
# MAGIC         NULL AS stock_controller_flg,
# MAGIC         NULL AS warehouse_employee_flg,
# MAGIC         NULL AS associate_num,
# MAGIC         NULL AS associate_birth_date,
# MAGIC         NULL AS social_security_num,
# MAGIC         NULL AS employment_typ,
# MAGIC         NULL AS supervisor_flg,
# MAGIC         NULL AS work_schedule_cd,
# MAGIC         NULL AS associate_status_id,
# MAGIC         NULL AS reporting_group_cd,
# MAGIC         NULL AS extract_dtm,
# MAGIC         NULL AS pk_hash_sk,
# MAGIC         NULL AS created_batch_no,
# MAGIC         NULL AS updated_batch_no,
# MAGIC         CURRENT_TIMESTAMP AS created_dt,
# MAGIC         CURRENT_TIMESTAMP AS updated_dt,
# MAGIC         'MANUAL' AS created_by,
# MAGIC         'MANUAL' AS updated_by,
# MAGIC         20 AS source_system_cd
# MAGIC     FROM metvendsitesettingssetup mvss
# MAGIC     LEFT JOIN inventbuyergroup ibg
# MAGIC         ON ibg.group = mvss.itembuyergroupid
# MAGIC         AND mvss.dataareaid = ibg.dataareaid
# MAGIC     LEFT JOIN hcmworker hcm
# MAGIC         ON ibg.metorderer = hcm.recid
# MAGIC     LEFT JOIN dirpartytable dpt
# MAGIC         ON dpt.recid = hcm.person
# MAGIC     LEFT JOIN inventlocation il
# MAGIC         ON il.inventlocationid = mvss.assignedwh
# MAGIC         AND mvss.dataareaid = il.dataareaid
# MAGIC     LEFT JOIN met_industrykeysetup miks
# MAGIC         ON miks.met_industrykey = il.metwhsubentity
# MAGIC     WHERE mvss.dataareaid IN ('1000', '2000')
# MAGIC         AND mvss.IsDelete IS NULL
# MAGIC )
# MAGIC SELECT * FROM final

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }
