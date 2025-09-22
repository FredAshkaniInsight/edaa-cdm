# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "jupyter",
# META     "jupyter_kernel_name": "python3.11"
# META   },
# META   "dependencies": {}
# META }

# MARKDOWN ********************

# [comment]: # (Attach Default Lakehouse Markdown Cell)
# # 📌 Attach Default Lakehouse
# ❗**Note the code in the cell that follows is required to programatically attach the lakehouse and enable the running of spark.sql(). If this cell fails simply restart your session as this cell MUST be the first command executed on session start.**

# CELL ********************

# MAGIC %%configure
# MAGIC {
# MAGIC     "defaultLakehouse": {  
# MAGIC         "name": "config",
# MAGIC     }
# MAGIC }

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# MARKDOWN ********************

# # 📦 Pip
# Install dbt and dbt-fabric

# CELL ********************

!pip install dbt
!pip install git+https://github.com/Insight-Services-APAC/APAC-Capability-DAI-DbtFabric

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "python"
# META }

# MARKDOWN ********************

# # 🔗 Imports and dbt execution

# CELL ********************

import os
from dbt.cli.main import dbtRunner, dbtRunnerResult


dbt_project_dir = "/lakehouse/default/Files/transform_pdm_dbt/"
os.environ['PDM_WAREHOUSE_SQL_ENDPOINT'] = notebookutils.variableLibrary.get("$(/**/var_lib/wh_pdm_sql_endpoint)")
os.environ['PDM_WAREHOUSE_NAME'] = notebookutils.variableLibrary.get("$(/**/var_lib/wh_pdm_name)")

cli_args = [
    "build",
    "--project-dir", dbt_project_dir,
    "--profiles-dir", dbt_project_dir,
    "--select", "tag:shared tag:food"
]

dbt = dbtRunner()

dbtRunnerResult = dbt.invoke(cli_args)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "python"
# META }
