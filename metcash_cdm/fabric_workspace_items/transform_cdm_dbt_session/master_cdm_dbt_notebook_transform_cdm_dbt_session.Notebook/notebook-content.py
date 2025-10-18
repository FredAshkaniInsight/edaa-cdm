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
# MAGIC         "name": "config"
# MAGIC     }
# MAGIC }

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 📋 Parameters

# PARAMETERS CELL ********************

# Default parameters
dbt_command = "build"
dbt_select = ""
dbt_exclude = ""

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

%pip install -q --no-warn-conflicts git+https://github.com/aitil-insight/dbt-fabricsparksession.git

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import os
from dbt.cli.main import dbtRunner, dbtRunnerResult

dbt = dbtRunner()

dbt_project_dir = "/lakehouse/default/Files/transform_cdm_dbt/"
dbt_profiles_dir = "/lakehouse/default/Files/transform_cdm_dbt/profiles/"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

cli_args = [
    "deps",
    "--project-dir", dbt_project_dir,
]

dbtRunnerResult = dbt.invoke(cli_args)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

cli_args = [
    dbt_command,
    "--project-dir", dbt_project_dir,
    "--profiles-dir", dbt_profiles_dir,
    "--target", "session",
]

# Add select option if provided
if dbt_select:
    cli_args.extend(["--select", dbt_select])

# Add exclude option if provided
if dbt_exclude:
    cli_args.extend(["--exclude", dbt_exclude])

dbt = dbtRunner()

dbtRunnerResult = dbt.invoke(cli_args)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
