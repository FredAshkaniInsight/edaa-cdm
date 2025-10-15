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

# # #️⃣ Parameters

# PARAMETERS CELL ********************

pm_batch_id = None
pm_master_notebook = None

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# # 📦 Pip
# Pip installs reqired specifically for this template should occur here

# CELL ********************

import importlib

jsonpickle_loader = importlib.find_loader('jsonpickle')
if jsonpickle_loader is None:
    print("Install jsonpickle")
    !pip install jsonpickle
else:
    print("jsonpickle Already Installed")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# # 🔗 Imports

# CELL ********************

from notebookutils import mssparkutils # type: ignore
from dataclasses import dataclass
from concurrent.futures import ThreadPoolExecutor
import json
import time
import jsonpickle # type: ignore
import json
from pyspark.sql.types import * # type: ignore
from pyspark.sql.functions import * # type: ignore
import os

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# # #️⃣ Functions

# CELL ********************

notebook_files1 = ['model.transform_cdm_dbt.dim_customer', 'model.transform_cdm_dbt.dim_employee_merge', 'model.transform_cdm_dbt.dim_item_base', 'model.transform_cdm_dbt.dim_location_merge', 'model.transform_cdm_dbt.dim_vendor_merge', 'model.transform_cdm_dbt.logistics_gis_operational_compliance_base', 'test.transform_cdm_dbt.dbt_utils_unique_combination_of_columns_dim_timeperiod_group_group__timeperiod.80524a9c89', 'test.transform_cdm_dbt.dbt_utils_unique_combination_of_columns_fct_operational_event_pk_hash_sk__fisc_year.aa46be5573', 'test.transform_cdm_dbt.not_null_dim_checklist_checklist_sk.3815d4b8a7', 'test.transform_cdm_dbt.not_null_dim_date_date_sk.de88650994', 'test.transform_cdm_dbt.not_null_dim_retail_location_competition_list_nm.2e3b1baf4c', 'test.transform_cdm_dbt.not_null_dim_retail_location_extract_dtm.dc0d85dd7f', 'test.transform_cdm_dbt.not_null_dim_retail_location_retail_location_cd.3bdcddce96', 'test.transform_cdm_dbt.not_null_dim_retail_location_retail_location_nm.217cc16e18', 'test.transform_cdm_dbt.not_null_dim_retail_location_retail_location_type_cd.8811a392bb', 'test.transform_cdm_dbt.not_null_dim_retail_location_retail_location_type_desc.298a44c5bb', 'test.transform_cdm_dbt.not_null_dim_retail_location_retail_pillar_state_cd.050fb6f3e6', 'test.transform_cdm_dbt.not_null_dim_retail_location_retail_sales_range_group_cd.2d5d9c713a', 'test.transform_cdm_dbt.not_null_dim_retail_location_source_system_cd.a7d17d67c9', 'test.transform_cdm_dbt.not_null_dim_retail_location_store_benchmark_group_cd.6d8cf2536b', 'test.transform_cdm_dbt.not_null_dim_retail_location_store_channel_cd.8eb9e1ca63', 'test.transform_cdm_dbt.not_null_dim_retail_location_store_id.41585adbdc', 'test.transform_cdm_dbt.not_null_dim_retail_location_store_location_cd.f185d927aa', 'test.transform_cdm_dbt.not_null_dim_retail_location_store_retail_m2_range_cd.9ffd160ec5', 'test.transform_cdm_dbt.not_null_dim_retail_location_store_type_cd.6be575d1a1', 'test.transform_cdm_dbt.not_null_dim_retail_product_bus_pillar_cd.6b27b8a2ba', 'test.transform_cdm_dbt.not_null_dim_retail_product_comp_cd.1ea73b5b26', 'test.transform_cdm_dbt.not_null_dim_retail_product_country_cd.99bd507e09', 'test.transform_cdm_dbt.not_null_dim_retail_product_created_batch_no.c51a44cd19', 'test.transform_cdm_dbt.not_null_dim_retail_product_mn_comp_cd.f3e6120dde', 'test.transform_cdm_dbt.not_null_dim_retail_product_pillar_state_cd.9d02d5a3ca', 'test.transform_cdm_dbt.not_null_dim_retail_product_rec_hash_key.e6c55b90c5', 'test.transform_cdm_dbt.not_null_dim_retail_product_retail_group_cd.9012dafe39', 'test.transform_cdm_dbt.not_null_dim_retail_product_retail_group_nm.4768ed8f84', 'test.transform_cdm_dbt.not_null_dim_retail_product_retail_master_group_cd.5659fe1d90', 'test.transform_cdm_dbt.not_null_dim_retail_product_retail_master_group_nm.ff5b30ee46', 'test.transform_cdm_dbt.not_null_dim_retail_product_retail_product_cd.5f0397fb2d', 'test.transform_cdm_dbt.not_null_dim_retail_product_retail_product_desc.b44368ba47', 'test.transform_cdm_dbt.not_null_dim_retail_product_retail_product_lt.322eb178a9', 'test.transform_cdm_dbt.not_null_dim_retail_product_source_system_cd.93145b1716', 'test.transform_cdm_dbt.not_null_dim_retail_product_upd_batch_no.8951b6f6be', 'test.transform_cdm_dbt.not_null_dim_store_store_sk.f7183740f3', 'test.transform_cdm_dbt.not_null_dim_sub_vendor_pk_hash_sk.26572c25cc', 'test.transform_cdm_dbt.not_null_dim_warehouse_job_job_sk.bf1986d669', 'test.transform_cdm_dbt.not_null_fct_inventory_fin_pk_hash_sk.59a987fbeb', 'test.transform_cdm_dbt.not_null_fct_inventory_opn_pk_hash_sk.ac90503261', 'test.transform_cdm_dbt.not_null_fct_receipt_compliance_pk_hash_sk.20cd9e1680', 'test.transform_cdm_dbt.not_null_fct_retail_sales_alm_product_sk.f8978bc0c5', 'test.transform_cdm_dbt.not_null_fct_retail_sales_alm_sales_excl_gst_xmt.f6b1feb6f9', 'test.transform_cdm_dbt.not_null_fct_retail_sales_item_fisc_yearperiod.486960b3ab', 'test.transform_cdm_dbt.not_null_fct_retail_sales_item_pk_hash_sk.a4b5824cdd', 'test.transform_cdm_dbt.not_null_fct_sales_line_fees_pk_hash_sk.27c0796e66', 'test.transform_cdm_dbt.not_null_fct_yard_appointment_pk_hash_key.1d2134c3d6', 'test.transform_cdm_dbt.unique_dim_checklist_checklist_sk.889c8f4f1b', 'test.transform_cdm_dbt.unique_dim_date_date_sk.22c3358c34', 'test.transform_cdm_dbt.unique_dim_store_store_sk.dd33e909cc', 'test.transform_cdm_dbt.unique_dim_sub_vendor_pk_hash_sk.5f3b9ebc3b', 'test.transform_cdm_dbt.unique_dim_warehouse_job_job_sk.f8cb13366a', 'test.transform_cdm_dbt.unique_fct_inventory_fin_pk_hash_sk.b703d99084', 'test.transform_cdm_dbt.unique_fct_inventory_opn_pk_hash_sk.97c8e56ecc', 'test.transform_cdm_dbt.unique_fct_receipt_compliance_pk_hash_sk.a3ab248bff', 'test.transform_cdm_dbt.unique_fct_retail_sales_alm_product_sk.129e8acd94', 'test.transform_cdm_dbt.unique_fct_retail_sales_item_fisc_yearperiod.092695d0f6', 'test.transform_cdm_dbt.unique_fct_retail_sales_item_pk_hash_sk.4c88cf48eb', 'test.transform_cdm_dbt.unique_fct_sales_line_fees_pk_hash_sk.ccd25fca1e', 'test.transform_cdm_dbt.unique_fct_yard_appointment_pk_hash_key.5555a1fb10'] # type: ignore
run_order1 = 1 # type: ignore

# Define a function to execute a notebook and return the results
@dataclass
class NotebookResult:    
    notebook: str
    start_time: int
    status: str
    error: str
    execution_time: int
    run_order: int

def execute_notebook(notebook_file):
    start_time = time.time()

    try:
        mssparkutils.notebook.run(notebook_file, 1800)
        status = 'success'
        error = None
    except Exception as e:
        status = 'error'
        error = str(e)

    execution_time = time.time() - start_time
    run_order = run_order1

    result = NotebookResult(notebook_file, start_time, status, error, execution_time,run_order)
    return result

@dataclass
class FileListing:
    """Class for Files - Attributes: name, directory"""
    name: str
    directory: str

def get_file_content_using_notebookutils(file):
    """Get the content of a file using notebookutils."""
    #return self.mssparkutils.fs.head(file, 1000000000)
    data = spark.sparkContext.wholeTextFiles(file).collect() # type: ignore

    # data is a list of tuples, where the first element is the file path and the second element is the content of the file
    file_content = data[0][1]

    return file_content

def create_path_using_notebookutils(path):
    """Create a path using notebookutils."""
    mssparkutils.fs.mkdirs(path)

def walk_directory_using_notebookutils(path):
    """Walk a directory using notebookutils."""
    # List the files in the directory
    files = mssparkutils.fs.ls(path)

    # Initialize the list of all files
    all_files = []

    # Iterate over the files
    for file in files:
        # If the file is a directory, recursively walk the directory
        if file.isDir:
            all_files.extend(
                walk_directory_using_notebookutils(file.path))
        else:
            # If the file is not a directory, add it to the list of all files
            directory = os.path.dirname(file.path)
            name = file.name
            all_files.append(FileListing(
                name=name, directory=directory))

    return all_files


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# # Load the Execution Log


# CELL ********************

# Define the schema for the DataFrame
schema = StructType([ # type: ignore
    StructField("notebook", StringType(), True), # type: ignore
    StructField("start_time", DoubleType(), True), # type: ignore
    StructField("status", StringType(), True), # type: ignore
    StructField("error", StringType(), True), # type: ignore
    StructField("execution_time", DoubleType(), True), # type: ignore
    StructField("run_order", IntegerType(), True), # type: ignore
    StructField("batch_id", StringType(), True) # type: ignore
])

# Create an empty DataFrame with the defined schema
failed_results = spark.createDataFrame([], schema=schema) # type: ignore
# Read the log for this batch execution
df_execution_log = spark.sql(f"SELECT * FROM lh_cdm_cmn.execution_log WHERE batch_id = '{pm_batch_id}' AND master_notebook = '{pm_master_notebook}'") # type: ignore
if df_execution_log.count() > 0:
    
    # Check if any have not succeeded
    failed_results = df_execution_log.filter(col("status") != "success") # type: ignore

    # Print the failed results
    for row in failed_results.collect():
        print(f"Notebook {row['notebook']} failed with error: {row['error']}")

    # Check if have succeeded
    succeeded_results = df_execution_log.filter(col("status") == "success") # type: ignore

    # Print the succeeded results
    for row in succeeded_results.collect():
        print(f"Notebook {row['notebook']} succeeded")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# # Execute Notebooks 

# CELL ********************

# Define the schema for the Log DataFrame
schema = StructType([ # type: ignore
    StructField("notebook", StringType(), True), # type: ignore
    StructField("start_time", DoubleType(), True), # type: ignore
    StructField("status", StringType(), True), # type: ignore
    StructField("error", StringType(), True), # type: ignore
    StructField("execution_time", DoubleType(), True), # type: ignore
    StructField("run_order", IntegerType(), True) # type: ignore
])

if failed_results.count() == 0:
    new_results = []
    # Use a ThreadPoolExecutor to run the notebooks in parallel
    # Execute the notebooks and collect the results
    with ThreadPoolExecutor(max_workers=10) as executor: # type: ignore
        new_results = list(executor.map(execute_notebook, notebook_files1)) # type: ignore

    # Write the results to the log file
    df_log = spark.createDataFrame(new_results, schema=schema) # type: ignore
    df_log = df_log.withColumn("batch_id", lit(f'{pm_batch_id}')) # type: ignore
    df_log = df_log.withColumn("master_notebook", lit(f'{pm_master_notebook}')) # type: ignore
    df_log.write.format("delta").mode("append").saveAsTable("lh_cdm_cmn.execution_log")
else:
    print("Failures in previous run_order... supressing execution")
    raise Exception("Failures in previous run_order... supressing execution")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
