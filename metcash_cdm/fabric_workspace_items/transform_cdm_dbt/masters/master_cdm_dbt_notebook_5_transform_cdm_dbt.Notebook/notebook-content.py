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

notebook_files1 = ['test.transform_cdm_dbt.not_null_fct_claims_d365_pk_hash_sk.03ef53b96f', 'test.transform_cdm_dbt.unique_fct_claim_invoices_d365_pk_hash_sk.058213c1e5', 'test.transform_cdm_dbt.unique_fct_sales_order_invoices_d365_pk_hash_sk.28c761346c', 'test.transform_cdm_dbt.unique_fct_claims_d365_pk_hash_sk.6698b8aade', 'model.transform_cdm_dbt.dim_product_cat_denorm', 'test.transform_cdm_dbt.not_null_fct_purchase_orders_pk_hash_sk.c4a578f175', 'test.transform_cdm_dbt.not_null_fct_purchase_invoices_pk_hash_sk.4632e76fd9', 'test.transform_cdm_dbt.not_null_fct_purchase_asns_pk_hash_sk.4b9cfd499c', 'test.transform_cdm_dbt.unique_fct_purchase_orders_pk_hash_sk.c9af42282c', 'test.transform_cdm_dbt.unique_fct_purchase_imports_pk_hash_sk.4d9737a62d', 'test.transform_cdm_dbt.unique_fct_sales_orders_d365_pk_hash_sk.e33b73b25d', 'model.transform_cdm_dbt.dim_product_denorm_cds_audit', 'test.transform_cdm_dbt.unique_fct_transfer_orders_pk_hash_sk.74afbc5a5d', 'test.transform_cdm_dbt.not_null_fct_inventory_sum_pk_hash_sk.68217d8809', 'test.transform_cdm_dbt.unique_fct_inventory_trans_pk_hash_sk.cbef0a0250', 'test.transform_cdm_dbt.not_null_fct_claim_invoices_d365_pk_hash_sk.fc1ab68d92', 'test.transform_cdm_dbt.unique_fct_inventory_sum_pk_hash_sk.e19362c994', 'test.transform_cdm_dbt.unique_dim_product_denorm_product_sk.81039e9792', 'test.transform_cdm_dbt.unique_fct_purchase_asns_pk_hash_sk.b88bf44590', 'test.transform_cdm_dbt.not_null_fct_inventory_trans_pk_hash_sk.8cdaa39175', 'test.transform_cdm_dbt.unique_fct_purchase_invoices_pk_hash_sk.809d354b47', 'test.transform_cdm_dbt.not_null_fct_purchase_receipts_pk_hash_sk.aa061cd675', 'test.transform_cdm_dbt.not_null_fct_transfer_orders_pk_hash_sk.a0f989e687', 'test.transform_cdm_dbt.not_null_fct_sales_orders_d365_pk_hash_sk.095551163e', 'test.transform_cdm_dbt.unique_fct_purchase_receipts_pk_hash_sk.9abe3c053c', 'test.transform_cdm_dbt.not_null_fct_purchase_imports_pk_hash_sk.74cd485018', 'test.transform_cdm_dbt.not_null_dim_product_denorm_product_sk.ecabd67cc2', 'test.transform_cdm_dbt.not_null_fct_sales_order_invoices_d365_pk_hash_sk.20f741259a'] # type: ignore
run_order1 = 5 # type: ignore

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
df_execution_log = spark.sql(f"SELECT * FROM Lakehouse.execution_log WHERE batch_id = '{pm_batch_id}' AND master_notebook = '{pm_master_notebook}'") # type: ignore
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
    df_log.write.format("delta").mode("append").saveAsTable("Lakehouse.execution_log")
else:
    print("Failures in previous run_order... supressing execution")
    raise Exception("Failures in previous run_order... supressing execution")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
