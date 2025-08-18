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
        create or replace table lh_cdm_cmn.dim_employee
      as
WITH CTE_TEST AS (
    SELECT mvss.dataareaid,
    hcm.personnelnumber,
    CONCAT(
        miks.met_businesspillar,
        mvss.assignedwh,
        mvss.itembuyergroupid
    ) AS employee_code,
    dpt.name
FROM lh_sc_d365.metvendsitesettingssetup mvss  
LEFT JOIN lh_sc_d365.inventbuyergroup ibg
    ON ibg.[group] = mvss.itembuyergroupid
    AND mvss.dataareaid = ibg.dataareaid
LEFT JOIN lh_sc_d365.hcmworker hcm
    ON ibg.metorderer = hcm.recid
LEFT JOIN lh_sc_d365.dirpartytable dpt
    ON dpt.recid = hcm.person
LEFT JOIN lh_sc_d365.inventlocation il
    ON il.inventlocationid = mvss.assignedwh
    AND mvss.dataareaid = il.dataareaid
LEFT JOIN lh_sc_d365.met_industrykeysetup miks
    ON miks.met_industrykey = il.metwhsubentity
    where mvss.dataareaid in (1000, 2000 )
)
SELECT 
    * 
FROM CTE_TEST'''

for s in sql.split(';\n'):
    spark.sql(s)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


sql = '''
        create or replace table lh_cdm_cmn.dim_employee
      as
WITH CTE_TEST AS (
    SELECT mvss.dataareaid,
    hcm.personnelnumber,
    CONCAT(
        miks.met_businesspillar,
        mvss.assignedwh,
        mvss.itembuyergroupid
    ) AS employee_code,
    dpt.name
FROM lh_sc_d365.metvendsitesettingssetup mvss  
LEFT JOIN lh_sc_d365.inventbuyergroup ibg
    ON ibg.[group] = mvss.itembuyergroupid
    AND mvss.dataareaid = ibg.dataareaid
LEFT JOIN lh_sc_d365.hcmworker hcm
    ON ibg.metorderer = hcm.recid
LEFT JOIN lh_sc_d365.dirpartytable dpt
    ON dpt.recid = hcm.person
LEFT JOIN lh_sc_d365.inventlocation il
    ON il.inventlocationid = mvss.assignedwh
    AND mvss.dataareaid = il.dataareaid
LEFT JOIN lh_sc_d365.met_industrykeysetup miks
    ON miks.met_industrykey = il.metwhsubentity
    where mvss.dataareaid in (1000, 2000 )
)
SELECT 
    * 
FROM CTE_TEST'''

for s in sql.split(';\n'):
    spark.sql(s)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


sql = '''
        create or replace table lh_cdm_cmn.dim_employee
      as
WITH CTE_TEST AS (
    SELECT mvss.dataareaid,
    hcm.personnelnumber,
    CONCAT(
        miks.met_businesspillar,
        mvss.assignedwh,
        mvss.itembuyergroupid
    ) AS employee_code,
    dpt.name
FROM lh_sc_d365.metvendsitesettingssetup mvss  
LEFT JOIN lh_sc_d365.inventbuyergroup ibg
    ON ibg.[group] = mvss.itembuyergroupid
    AND mvss.dataareaid = ibg.dataareaid
LEFT JOIN lh_sc_d365.hcmworker hcm
    ON ibg.metorderer = hcm.recid
LEFT JOIN lh_sc_d365.dirpartytable dpt
    ON dpt.recid = hcm.person
LEFT JOIN lh_sc_d365.inventlocation il
    ON il.inventlocationid = mvss.assignedwh
    AND mvss.dataareaid = il.dataareaid
LEFT JOIN lh_sc_d365.met_industrykeysetup miks
    ON miks.met_industrykey = il.metwhsubentity
    where mvss.dataareaid in (1000, 2000 )
)
SELECT 
    * 
FROM CTE_TEST'''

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
# MAGIC         create or replace table lh_cdm_cmn.dim_employee
# MAGIC       as
# MAGIC WITH CTE_TEST AS (
# MAGIC     SELECT mvss.dataareaid,
# MAGIC     hcm.personnelnumber,
# MAGIC     CONCAT(
# MAGIC         miks.met_businesspillar,
# MAGIC         mvss.assignedwh,
# MAGIC         mvss.itembuyergroupid
# MAGIC     ) AS employee_code,
# MAGIC     dpt.name
# MAGIC FROM lh_sc_d365.metvendsitesettingssetup mvss  
# MAGIC LEFT JOIN lh_sc_d365.inventbuyergroup ibg
# MAGIC     ON ibg.[group] = mvss.itembuyergroupid
# MAGIC     AND mvss.dataareaid = ibg.dataareaid
# MAGIC LEFT JOIN lh_sc_d365.hcmworker hcm
# MAGIC     ON ibg.metorderer = hcm.recid
# MAGIC LEFT JOIN lh_sc_d365.dirpartytable dpt
# MAGIC     ON dpt.recid = hcm.person
# MAGIC LEFT JOIN lh_sc_d365.inventlocation il
# MAGIC     ON il.inventlocationid = mvss.assignedwh
# MAGIC     AND mvss.dataareaid = il.dataareaid
# MAGIC LEFT JOIN lh_sc_d365.met_industrykeysetup miks
# MAGIC     ON miks.met_industrykey = il.metwhsubentity
# MAGIC     where mvss.dataareaid in (1000, 2000 )
# MAGIC )
# MAGIC SELECT 
# MAGIC     * 
# MAGIC FROM CTE_TEST

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }
