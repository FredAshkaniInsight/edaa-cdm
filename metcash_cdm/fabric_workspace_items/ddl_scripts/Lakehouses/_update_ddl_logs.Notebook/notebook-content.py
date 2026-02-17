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
# MAGIC         "name": "config",
# MAGIC     }
# MAGIC }

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# # Update DDL Logs and Truncate Config Tables for Re-run

# CELL ********************

from pyspark.sql.utils import AnalysisException

errors = []
success_count = 0

# Update ddl_script_executions records
try:
    if spark.catalog.tableExists("config.ddl_script_executions"):
        spark.sql("""
            UPDATE config.ddl_script_executions 
            SET execution_status = 'Archived' 
            WHERE execution_status = 'Success' 
            AND script_name LIKE '%insert'
        """)
        print("Updated script execution records in config.ddl_script_executions for re-runs")
        success_count += 1
    else:
        print("Table config.ddl_script_executions does not exist - skipping update")
except AnalysisException as e:
    error_msg = f"Failed to update config.ddl_script_executions: {str(e)}"
    print(error_msg)
    errors.append(error_msg)
except Exception as e:
    error_msg = f"Unexpected error updating config.ddl_script_executions: {str(e)}"
    print(error_msg)
    errors.append(error_msg)

# Truncate synapse_extract_objects table
try:
    if spark.catalog.tableExists("config.synapse_extract_objects"):
        spark.sql("TRUNCATE TABLE config.synapse_extract_objects")
        print("Truncated table config.synapse_extract_objects")
        success_count += 1
    else:
        print("Table config.synapse_extract_objects does not exist - skipping truncate")
except AnalysisException as e:
    error_msg = f"Failed to truncate config.synapse_extract_objects: {str(e)}"
    print(error_msg)
    errors.append(error_msg)
except Exception as e:
    error_msg = f"Unexpected error truncating config.synapse_extract_objects: {str(e)}"
    print(error_msg)
    errors.append(error_msg)

# Truncate parquet_load_objects table
try:
    if spark.catalog.tableExists("config.parquet_load_objects"):
        spark.sql("TRUNCATE TABLE config.parquet_load_objects")
        print("Truncated table config.parquet_load_objects")
        success_count += 1
    else:
        print("Table config.parquet_load_objects does not exist - skipping truncate")
except AnalysisException as e:
    error_msg = f"Failed to truncate config.parquet_load_objects: {str(e)}"
    print(error_msg)
    errors.append(error_msg)
except Exception as e:
    error_msg = f"Unexpected error truncating config.parquet_load_objects: {str(e)}"
    print(error_msg)
    errors.append(error_msg)

# Summary and exit
print(f"\nSummary: {success_count} operations succeeded, {len(errors)} errors")

if errors:
    print("\nErrors encountered:")
    for error in errors:
        print(f"  - {error}")
    notebookutils.mssparkutils.notebook.exit("failed")
else:
    print("\nAll operations completed successfully")
    notebookutils.mssparkutils.notebook.exit("success")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }