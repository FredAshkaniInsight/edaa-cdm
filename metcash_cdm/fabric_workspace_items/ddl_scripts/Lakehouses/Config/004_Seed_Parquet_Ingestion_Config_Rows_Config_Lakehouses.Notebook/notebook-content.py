# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark",
# META     "display_name": "PySpark (Synapse)"
# META   },
# META   "language_info": {
# META     "name": "python",
# META     "language_group": "synapse_pyspark"
# META   }
# META }

# MARKDOWN ********************

# ## 『』Parameters


# PARAMETERS CELL ********************


# Default parameters
# Add default parameters here



# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 📦 Load Python Libraries and Initialize Environment

# CELL ********************

import sys

# Check if running in Fabric environment
if "notebookutils" in sys.modules:
    import sys
    
    notebookutils.fs.mount("abfss://{{varlib:config_workspace_name}}@onelake.dfs.fabric.microsoft.com/{{varlib:config_lakehouse_name}}.Lakehouse/Files/", "/config_files")  # type: ignore # noqa: F821
    mount_path = notebookutils.fs.getMountPath("/config_files")  # type: ignore # noqa: F821
    
    
    run_mode = "fabric"
    sys.path.insert(0, mount_path)

    
    # PySpark environment - spark session should be available
    
else:
    print("NotebookUtils not available, assumed running in local mode.")
    from ingen_fab.python_libs.pyspark.notebook_utils_abstraction import (
        NotebookUtilsFactory,
    )
    notebookutils = NotebookUtilsFactory.create_instance()
        
    spark = None
    
    mount_path = None
    run_mode = "local"

import traceback

def load_python_modules_from_path(base_path: str, relative_files: list[str], max_chars: int = 1_000_000_000):
    """
    Executes Python files from a Fabric-mounted file path using notebookutils.fs.head.
    
    Args:
        base_path (str): The root directory where modules are located.
        relative_files (list[str]): List of relative paths to Python files (from base_path).
        max_chars (int): Max characters to read from each file (default: 1,000,000).
    """
    success_files = []
    failed_files = []

    for relative_path in relative_files:
        if base_path.startswith("file:") or base_path.startswith("abfss:"):
            full_path = f"{base_path}/{relative_path}"
        else:
            full_path = f"file:{base_path}/{relative_path}"
        try:
            print(f"🔄 Loading: {full_path}")
            code = notebookutils.fs.head(full_path, max_chars)
            exec(code, globals())  # Use globals() to share context across modules
            success_files.append(relative_path)
        except Exception as e:
            failed_files.append(relative_path)
            print(f"❌ Error loading {relative_path}")
            print(f"   Error type: {type(e).__name__}")
            print(f"   Error message: {str(e)}")
            print(f"   Stack trace:")
            traceback.print_exc()

    print("\n✅ Successfully loaded:")
    for f in success_files:
        print(f" - {f}")

    if failed_files:
        print("\n⚠️ Failed to load:")
        for f in failed_files:
            print(f" - {f}")

def clear_module_cache(prefix: str):
    """Clear module cache for specified prefix"""
    for mod in list(sys.modules):
        if mod.startswith(prefix):
            print("deleting..." + mod)
            del sys.modules[mod]

# Clear the module cache only when running in Fabric environment
# When running locally, module caching conflicts can occur in parallel execution
if run_mode == "fabric":
    # Check if ingen_fab modules are present in cache (indicating they need clearing)
    ingen_fab_modules = [mod for mod in sys.modules.keys() if mod.startswith(('ingen_fab.python_libs', 'ingen_fab'))]
    
    if ingen_fab_modules:
        print(f"Found {len(ingen_fab_modules)} ingen_fab modules to clear from cache")
        clear_module_cache("ingen_fab.python_libs")
        clear_module_cache("ingen_fab")
        print("✓ Module cache cleared for ingen_fab libraries")
    else:
        print("ℹ No ingen_fab modules found in cache - already cleared or first load")




# METADATA ********************

# META {
# META   "language": "python"
# META }
# MARKDOWN ********************

# Add markdown content here

# ## 🗂️ Now Load the Custom Python Libraries

# CELL ********************


if run_mode == "local":
    from ingen_fab.python_libs.common.config_utils import *
    from ingen_fab.python_libs.pyspark.lakehouse_utils import lakehouse_utils
    from ingen_fab.python_libs.pyspark.ddl_utils import ddl_utils
    from ingen_fab.python_libs.pyspark.notebook_utils_abstraction import NotebookUtilsFactory
    notebookutils = NotebookUtilsFactory.create_instance() 
else:
    files_to_load = [
        "ingen_fab/python_libs/common/config_utils.py",
        "ingen_fab/python_libs/pyspark/lakehouse_utils.py",
        "ingen_fab/python_libs/pyspark/ddl_utils.py",
        "ingen_fab/python_libs/pyspark/notebook_utils_abstraction.py"
    ]

    load_python_modules_from_path(mount_path, files_to_load)



# METADATA ********************

# META {
# META   "language": "python"
# META }
# MARKDOWN ********************

# Add markdown content here

# ## 🆕 Instantiate Required Classes 

# CELL ********************


target_lakehouse_config_prefix = "Config"
configs: ConfigsObject = get_configs_as_object()
target_lakehouse_id = get_config_value(f"{target_lakehouse_config_prefix.lower()}_lakehouse_id")
target_workspace_id = get_config_value(f"{target_lakehouse_config_prefix.lower()}_workspace_id")

target_lakehouse = lakehouse_utils(
    target_workspace_id=target_workspace_id,
    target_lakehouse_id=target_lakehouse_id,
    spark=spark  # Pass the Spark session if available
)

du = ddl_utils(
    target_workspace_id=target_workspace_id,
    target_lakehouse_id=target_lakehouse_id,
    spark=spark  # Pass the Spark session if available
)

from pyspark.sql.types import (
    DateType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType
)




# METADATA ********************

# META {
# META   "language": "python"
# META }
# MARKDOWN ********************

# Add markdown content here

# ## 🏃‍♂️‍➡️ Run DDL Cells 

# CELL ********************


# DDL cells are injected below:



# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 📄 Cell for 001_EDL_insert.py

# CELL ********************

guid="aaa1e83373c7"
object_name = "001_EDL_insert"

def script_to_execute():
    # Schema: EDL
    
    data = [
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_HANA_FCT_RECEIPT_COMPLIANCE",
            "source_partition_column": "CREATED_DT",
            "business_key": "PK_HASH_SK",
            "target_schema_name": "",
            "target_table_name": "HANA_FCT_RECEIPT_COMPLIANCE",
            "target_partition_columns": "P_YEAR,P_MONTH",
            "target_sort_columns": "",
            "target_load_type": "merge",
            "execution_group": 1,
            "active_yn": "Y"
        },
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_HANA_DIM_CHECKLIST",
            "source_partition_column": "",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "HANA_DIM_CHECKLIST",
            "target_partition_columns": "",
            "target_sort_columns": "",
            "target_load_type": "overwrite",
            "execution_group": 1,
            "active_yn": "Y"
        },
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_HANA_FCT_SALES_CLAIM_LINE_ITEM",
            "source_partition_column": "CREATED_DT",
            "business_key": "PK_HASH_SK",
            "target_schema_name": "",
            "target_table_name": "HANA_FCT_SALES_CLAIM_LINE_ITEM",
            "target_partition_columns": "P_YEAR,P_MONTH",
            "target_sort_columns": "",
            "target_load_type": "merge",
            "execution_group": 1,
            "active_yn": "Y"
        },
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_HANA_FCT_PURCHASE_ORDER_LINE_CURRENT",
            "source_partition_column": "CREATED_DT",
            "business_key": "PK_HASH_SK",
            "target_schema_name": "",
            "target_table_name": "HANA_FCT_PURCHASE_ORDER_LINE_CURRENT",
            "target_partition_columns": "P_YEAR,P_MONTH",
            "target_sort_columns": "",
            "target_load_type": "merge",
            "execution_group": 1,
            "active_yn": "Y"
        },
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_HANA_FCT_OPERATIONAL_EVENT",
            "source_partition_column": "CREATED_DT",
            "business_key": "PK_HASH_SK",
            "target_schema_name": "",
            "target_table_name": "HANA_FCT_OPERATIONAL_EVENT",
            "target_partition_columns": "P_YEAR,P_MONTH",
            "target_sort_columns": "",
            "target_load_type": "merge",
            "execution_group": 1,
            "active_yn": "Y"
        },        
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_HANA_FCT_YARD_APPOINTMENT",
            "source_partition_column": "CREATED_DT",
            "business_key": "PK_HASH_KEY",
            "target_schema_name": "",
            "target_table_name": "HANA_FCT_YARD_APPOINTMENT",
            "target_partition_columns": "P_YEAR,P_MONTH",
            "target_sort_columns": "",
            "target_load_type": "merge",
            "execution_group": 1,
            "active_yn": "Y"
        },        
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_HANA_FCT_INVENTORY_FIN",
            "source_partition_column": "CREATED_DT",
            "business_key": "PK_HASH_SK",
            "target_schema_name": "",
            "target_table_name": "HANA_FCT_INVENTORY_FIN",
            "target_partition_columns": "P_YEAR,P_MONTH",
            "target_sort_columns": "",
            "target_load_type": "merge",
            "execution_group": 1,
            "active_yn": "Y"
        },        
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_PE_REPORT_K48",
            "source_partition_column": "CREATED_DT",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "PE_REPORT_K48",
            "target_partition_columns": "P_YEAR,P_MONTH,P_DATE",
            "target_sort_columns": "",
            "target_load_type": "insert_overwrite",
            "execution_group": 1,
            "active_yn": "Y"
        },        
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_PE_REPORT_K49",
            "source_partition_column": "CREATED_DT",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "PE_REPORT_K49",
            "target_partition_columns": "P_YEAR,P_MONTH,P_DATE",
            "target_sort_columns": "",
            "target_load_type": "insert_overwrite",
            "execution_group": 1,
            "active_yn": "Y"
        },        
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_MAN_SHARED_SERVICES_ADMIN_COSTS_WAREHOUSE",
            "source_partition_column": "",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "MAN_SHARED_SERVICES_ADMIN_COSTS_WAREHOUSE",
            "target_partition_columns": "",
            "target_sort_columns": "",
            "target_load_type": "overwrite",
            "execution_group": 1,
            "active_yn": "Y"
        },        
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_MAN_SHARED_SERVICES_CROSS_DOCK_COSTS",
            "source_partition_column": "",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "MAN_SHARED_SERVICES_CROSS_DOCK_COSTS",
            "target_partition_columns": "",
            "target_sort_columns": "",
            "target_load_type": "overwrite",
            "execution_group": 1,
            "active_yn": "Y"
        },
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_HANA_FCT_SALES_BEER_DIRECT",
            "source_partition_column": "CREATED_DT",
            "business_key": "PK_HASH_SK",
            "target_schema_name": "",
            "target_table_name": "HANA_FCT_SALES_BEER_DIRECT",
            "target_partition_columns": "P_YEAR,P_MONTH",
            "target_sort_columns": "",
            "target_load_type": "merge",
            "execution_group": 1,
            "active_yn": "Y"
        },
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_PE_FFDCSTBP",
            "source_partition_column": "CREATED_DT",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "PE_FFDCSTBP",
            "target_partition_columns": "P_YEAR,P_MONTH,P_DATE",
            "target_sort_columns": "",
            "target_load_type": "insert_overwrite",
            "execution_group": 1,
            "active_yn": "Y"
        },        
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_PE_REPORT_G34",
            "source_partition_column": "CREATED_DT",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "PE_REPORT_G34",
            "target_partition_columns": "P_YEAR,P_MONTH,P_DATE",
            "target_sort_columns": "",
            "target_load_type": "insert_overwrite",
            "execution_group": 1,
            "active_yn": "Y"
        },
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_PE_FCT_REPORT_G34R3",
            "source_partition_column": "CREATED_DT",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "PE_FCT_REPORT_G34R3",
            "target_partition_columns": "P_YEAR,P_MONTH,P_DATE",
            "target_sort_columns": "",
            "target_load_type": "insert_overwrite",
            "execution_group": 1,
            "active_yn": "Y"
        },
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_PE_REPORT_G63",
            "source_partition_column": "CREATED_DT",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "PE_REPORT_G63",
            "target_partition_columns": "P_YEAR,P_MONTH,P_DATE",
            "target_sort_columns": "",
            "target_load_type": "insert_overwrite",
            "execution_group": 1,
            "active_yn": "Y"
        },        
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_PE_REPORT_V70",
            "source_partition_column": "CREATED_DT",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "PE_REPORT_V70",
            "target_partition_columns": "P_YEAR,P_MONTH,P_DATE",
            "target_sort_columns": "",
            "target_load_type": "insert_overwrite",
            "execution_group": 1,
            "active_yn": "Y"
        },
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_PE_REPORT_V71",
            "source_partition_column": "CREATED_DT",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "PE_REPORT_V71",
            "target_partition_columns": "P_YEAR,P_MONTH,P_DATE",
            "target_sort_columns": "",
            "target_load_type": "insert_overwrite",
            "execution_group": 1,
            "active_yn": "Y"
        },
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_HANA_REF_MDM_CATEGORY_SPLIT",
            "source_partition_column": "",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "HANA_REF_MDM_CATEGORY_SPLIT",
            "target_partition_columns": "",
            "target_sort_columns": "",
            "target_load_type": "overwrite",
            "execution_group": 1,
            "active_yn": "Y"
        },
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_HANA_REF_CATEGORY_SPLIT",
            "source_partition_column": "",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "HANA_REF_CATEGORY_SPLIT",
            "target_partition_columns": "",
            "target_sort_columns": "",
            "target_load_type": "overwrite",
            "execution_group": 1,
            "active_yn": "Y"
        },        
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_HANA_REF_MDM_AGREEMENT",
            "source_partition_column": "",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "HANA_REF_MDM_AGREEMENT",
            "target_partition_columns": "",
            "target_sort_columns": "",
            "target_load_type": "overwrite",
            "execution_group": 1,
            "active_yn": "Y"
        },        
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_HANA_REF_MDM_TERM",
            "source_partition_column": "",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "HANA_REF_MDM_TERM",
            "target_partition_columns": "",
            "target_sort_columns": "",
            "target_load_type": "overwrite",
            "execution_group": 1,
            "active_yn": "Y"
        },        
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_HANA_FCT_SALES_LINE_FEES",
            "source_partition_column": "CREATED_DT",
            "business_key": "PK_HASH_SK",
            "target_schema_name": "",
            "target_table_name": "HANA_FCT_SALES_LINE_FEES",
            "target_partition_columns": "P_YEAR,P_MONTH",
            "target_sort_columns": "",
            "target_load_type": "merge",
            "execution_group": 1,
            "active_yn": "Y"
        },
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_MAN_CODB",
            "source_partition_column": "",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "MAN_CODB",
            "target_partition_columns": "",
            "target_sort_columns": "",
            "target_load_type": "overwrite",
            "execution_group": 1,
            "active_yn": "Y"
        },        
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_MAN_CREDITOR_DAYS",
            "source_partition_column": "",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "MAN_CREDITOR_DAYS",
            "target_partition_columns": "",
            "target_sort_columns": "",
            "target_load_type": "overwrite",
            "execution_group": 1,
            "active_yn": "Y"
        },        
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_MAN_DEAL_SHEETS",
            "source_partition_column": "",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "MAN_DEAL_SHEETS",
            "target_partition_columns": "",
            "target_sort_columns": "",
            "target_load_type": "overwrite",
            "execution_group": 1,
            "active_yn": "Y"
        },        
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_MAN_DEBTOR_DAYS",
            "source_partition_column": "",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "MAN_DEBTOR_DAYS",
            "target_partition_columns": "",
            "target_sort_columns": "",
            "target_load_type": "overwrite",
            "execution_group": 1,
            "active_yn": "Y"
        },        
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_MAN_DEFERRED_CODB",
            "source_partition_column": "",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "MAN_DEFERRED_CODB",
            "target_partition_columns": "",
            "target_sort_columns": "",
            "target_load_type": "overwrite",
            "execution_group": 1,
            "active_yn": "Y"
        },        
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_MAN_DTS_INCOME",
            "source_partition_column": "",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "MAN_DTS_INCOME",
            "target_partition_columns": "",
            "target_sort_columns": "",
            "target_load_type": "overwrite",
            "execution_group": 1,
            "active_yn": "Y"
        },        
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_MAN_INCOME_MAPPING",
            "source_partition_column": "",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "MAN_INCOME_MAPPING",
            "target_partition_columns": "",
            "target_sort_columns": "",
            "target_load_type": "overwrite",
            "execution_group": 1,
            "active_yn": "Y"
        },        
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_MAN_LOGISTICS_CODB",
            "source_partition_column": "",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "MAN_LOGISTICS_CODB",
            "target_partition_columns": "",
            "target_sort_columns": "",
            "target_load_type": "overwrite",
            "execution_group": 1,
            "active_yn": "Y"
        },        
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_MAN_METPAY_REGISTER",
            "source_partition_column": "",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "MAN_METPAY_REGISTER",
            "target_partition_columns": "",
            "target_sort_columns": "",
            "target_load_type": "overwrite",
            "execution_group": 1,
            "active_yn": "Y"
        },        
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_MAN_RETAIL_PATH_MARKETING_ACTIVITY",
            "source_partition_column": "",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "MAN_RETAIL_PATH_MARKETING_ACTIVITY",
            "target_partition_columns": "",
            "target_sort_columns": "",
            "target_load_type": "overwrite",
            "execution_group": 1,
            "active_yn": "Y"
        },        
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_MAN_RETAIL_PATH_RATE_CARD",
            "source_partition_column": "",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "MAN_RETAIL_PATH_RATE_CARD",
            "target_partition_columns": "",
            "target_sort_columns": "",
            "target_load_type": "overwrite",
            "execution_group": 1,
            "active_yn": "Y"
        },        
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_MAN_SHARED_SERVICES_ADMIN_COSTS_CHARGE_THROUGH",
            "source_partition_column": "",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "MAN_SHARED_SERVICES_ADMIN_COSTS_CHARGE_THROUGH",
            "target_partition_columns": "",
            "target_sort_columns": "",
            "target_load_type": "overwrite",
            "execution_group": 1,
            "active_yn": "Y"
        },
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_HANA_DIM_PRODUCT",
            "source_partition_column": "",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "HANA_DIM_PRODUCT",
            "target_partition_columns": "",
            "target_sort_columns": "",
            "target_load_type": "overwrite",
            "execution_group": 1,
            "active_yn": "Y"
        },        
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_HANA_DIM_DATE",
            "source_partition_column": "",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "HANA_DIM_DATE",
            "target_partition_columns": "",
            "target_sort_columns": "",
            "target_load_type": "overwrite",
            "execution_group": 1,
            "active_yn": "Y"
        },        
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_HANA_DIM_CUSTOMER",
            "source_partition_column": "",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "HANA_DIM_CUSTOMER",
            "target_partition_columns": "",
            "target_sort_columns": "",
            "target_load_type": "overwrite",
            "execution_group": 1,
            "active_yn": "Y"
        },        
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_HANA_DIM_SUPPLIER_DENORM",
            "source_partition_column": "",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "HANA_DIM_SUPPLIER_DENORM",
            "target_partition_columns": "",
            "target_sort_columns": "",
            "target_load_type": "overwrite",
            "execution_group": 1,
            "active_yn": "Y"
        },        
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_HANA_DIM_CUSTOMER_ALM_DENORM",
            "source_partition_column": "",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "HANA_DIM_CUSTOMER_ALM_DENORM",
            "target_partition_columns": "",
            "target_sort_columns": "",
            "target_load_type": "overwrite",
            "execution_group": 1,
            "active_yn": "Y"
        },        
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_HANA_DIM_CUSTOMER_DENORM_CDS_AUDIT",
            "source_partition_column": "",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "HANA_DIM_CUSTOMER_DENORM_CDS_AUDIT",
            "target_partition_columns": "",
            "target_sort_columns": "",
            "target_load_type": "overwrite",
            "execution_group": 1,
            "active_yn": "Y"
        },        
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_HANA_DIM_SUPPLIER",
            "source_partition_column": "",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "HANA_DIM_SUPPLIER",
            "target_partition_columns": "",
            "target_sort_columns": "",
            "target_load_type": "overwrite",
            "execution_group": 1,
            "active_yn": "Y"
        },        
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_HANA_DIM_BRANCH",
            "source_partition_column": "",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "HANA_DIM_BRANCH",
            "target_partition_columns": "",
            "target_sort_columns": "",
            "target_load_type": "overwrite",
            "execution_group": 1,
            "active_yn": "Y"
        },        
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_DIM_TIMEPERIOD_GROUP",
            "source_partition_column": "",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "DIM_TIMEPERIOD_GROUP",
            "target_partition_columns": "",
            "target_sort_columns": "",
            "target_load_type": "overwrite",
            "execution_group": 1,
            "active_yn": "Y"
        },        
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_HANA_REF_FEES_MASTER",
            "source_partition_column": "",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "HANA_REF_FEES_MASTER",
            "target_partition_columns": "",
            "target_sort_columns": "",
            "target_load_type": "overwrite",
            "execution_group": 1,
            "active_yn": "Y"
        },        
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_HANA_DIM_EMPLOYEE",
            "source_partition_column": "",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "HANA_DIM_EMPLOYEE",
            "target_partition_columns": "",
            "target_sort_columns": "",
            "target_load_type": "overwrite",
            "execution_group": 1,
            "active_yn": "Y"
        },        
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_HANA_DIM_RETAIL_LOCATION",
            "source_partition_column": "",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "HANA_DIM_RETAIL_LOCATION",
            "target_partition_columns": "",
            "target_sort_columns": "",
            "target_load_type": "overwrite",
            "execution_group": 1,
            "active_yn": "Y"
        },        
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_HANA_DIM_CUSTOMER_DENORM",
            "source_partition_column": "",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "HANA_DIM_CUSTOMER_DENORM",
            "target_partition_columns": "",
            "target_sort_columns": "",
            "target_load_type": "overwrite",
            "execution_group": 1,
            "active_yn": "Y"
        },
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_HANA_DIM_TIME_PERIODS",
            "source_partition_column": "",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "HANA_DIM_TIME_PERIODS",
            "target_partition_columns": "",
            "target_sort_columns": "",
            "target_load_type": "overwrite",
            "execution_group": 1,
            "active_yn": "Y"
        },        
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_HANA_DIM_RETAIL_PRODUCT",
            "source_partition_column": "",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "HANA_DIM_RETAIL_PRODUCT",
            "target_partition_columns": "",
            "target_sort_columns": "",
            "target_load_type": "overwrite",
            "execution_group": 1,
            "active_yn": "Y"
        },
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_HANA_DIM_PRODUCT_DISTRIBUTION",
            "source_partition_column": "",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "HANA_DIM_PRODUCT_DISTRIBUTION",
            "target_partition_columns": "",
            "target_sort_columns": "",
            "target_load_type": "overwrite",
            "execution_group": 1,
            "active_yn": "Y"
        },        
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_HANA_DIM_SUB_VENDOR",
            "source_partition_column": "",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "HANA_DIM_SUB_VENDOR",
            "target_partition_columns": "",
            "target_sort_columns": "",
            "target_load_type": "overwrite",
            "execution_group": 1,
            "active_yn": "Y"
        },        
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_HANA_DIM_STORE",
            "source_partition_column": "",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "HANA_DIM_STORE",
            "target_partition_columns": "",
            "target_sort_columns": "",
            "target_load_type": "overwrite",
            "execution_group": 1,
            "active_yn": "Y"
        },        
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_HANA_DIM_PRODUCT_MANAGER",
            "source_partition_column": "",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "HANA_DIM_PRODUCT_MANAGER",
            "target_partition_columns": "",
            "target_sort_columns": "",
            "target_load_type": "overwrite",
            "execution_group": 1,
            "active_yn": "Y"
        },
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_HANA_FCT_RETAIL_SALES_ALM",
            "source_partition_column": "CREATED_DT",
            "business_key": "PK_HASH_SK",
            "target_schema_name": "",
            "target_table_name": "HANA_FCT_RETAIL_SALES_ALM",
            "target_partition_columns": "P_YEAR,P_MONTH",
            "target_sort_columns": "",
            "target_load_type": "merge",
            "execution_group": 1,
            "active_yn": "Y"
        },
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_HANA_FCT_RETAIL_SALES_ITEM",
            "source_partition_column": "CREATED_DT",
            "business_key": "PK_HASH_SK",
            "target_schema_name": "",
            "target_table_name": "HANA_FCT_RETAIL_SALES_ITEM",
            "target_partition_columns": "P_YEAR,P_MONTH",
            "target_sort_columns": "",
            "target_load_type": "merge",
            "execution_group": 1,
            "active_yn": "Y"
        },
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_HANA_FCT_SALES_INVOICE_LINE_ITEM",
            "source_partition_column": "CREATED_DT",
            "business_key": "PK_HASH_SK",
            "target_schema_name": "",
            "target_table_name": "HANA_FCT_SALES_INVOICE_LINE_ITEM",
            "target_partition_columns": "P_YEAR,P_MONTH",
            "target_sort_columns": "",
            "target_load_type": "merge",
            "execution_group": 1,
            "active_yn": "Y"
        },
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_HANA_FCT_INVENTORY_OPN",
            "source_partition_column": "CREATED_DT",
            "business_key": "PK_HASH_SK",
            "target_schema_name": "",
            "target_table_name": "HANA_FCT_INVENTORY_OPN",
            "target_partition_columns": "P_YEAR,P_MONTH",
            "target_sort_columns": "",
            "target_load_type": "merge",
            "execution_group": 1,
            "active_yn": "Y"
        },
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_HANA_DIM_WAREHOUSE_JOB",
            "source_partition_column": "",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "HANA_DIM_WAREHOUSE_JOB",
            "target_partition_columns": "",
            "target_sort_columns": "",
            "target_load_type": "overwrite",
            "execution_group": 1,
            "active_yn": "Y"
        },
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_MAN_REF_CATEGORY_SPLIT",
            "source_partition_column": "",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "MAN_REF_CATEGORY_SPLIT",
            "target_partition_columns": "",
            "target_sort_columns": "",
            "target_load_type": "overwrite",
            "execution_group": 1,
            "active_yn": "Y"
        },
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "REF_Ref_STIBO_LocationItem",
            "source_partition_column": "",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "Ref_STIBO_LocationItem",
            "target_partition_columns": "",
            "target_sort_columns": "",
            "target_load_type": "overwrite",
            "execution_group": 1,
            "active_yn": "Y"
        },
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_HANA_DIM_SUPPLIER_STOCK_CONTROLLER",
            "source_partition_column": "",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "HANA_DIM_SUPPLIER_STOCK_CONTROLLER",
            "target_partition_columns": "",
            "target_sort_columns": "",
            "target_load_type": "overwrite",
            "execution_group": 1,
            "active_yn": "Y"
        },
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_HANA_DIM_CORPORATE_BRAND",
            "source_partition_column": "",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "HANA_DIM_CORPORATE_BRAND",
            "target_partition_columns": "",
            "target_sort_columns": "",
            "target_load_type": "overwrite",
            "execution_group": 1,
            "active_yn": "Y"
        },
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_HANA_DIM_PMG_CD",
            "source_partition_column": "",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "HANA_DIM_PMG_CD",
            "target_partition_columns": "",
            "target_sort_columns": "",
            "target_load_type": "overwrite",
            "execution_group": 1,
            "active_yn": "Y"
        },
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_HANA_REF_PRODUCT_BRANCH",
            "source_partition_column": "",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "HANA_REF_PRODUCT_BRANCH",
            "target_partition_columns": "",
            "target_sort_columns": "",
            "target_load_type": "overwrite",
            "execution_group": 1,
            "active_yn": "Y"
        },
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_HANA_REF_SUPPLIER",
            "source_partition_column": "",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "HANA_REF_SUPPLIER",
            "target_partition_columns": "",
            "target_sort_columns": "",
            "target_load_type": "overwrite",
            "execution_group": 1,
            "active_yn": "Y"
        },
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_MAN_ALM_PRODUCT",
            "source_partition_column": "",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "MAN_ALM_PRODUCT",
            "target_partition_columns": "",
            "target_sort_columns": "",
            "target_load_type": "overwrite",
            "execution_group": 1,
            "active_yn": "Y"
        },
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_MAN_IRI_SUPPLIER_MAPPING_TABLE",
            "source_partition_column": "",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "MAN_IRI_SUPPLIER_MAPPING_TABLE",
            "target_partition_columns": "",
            "target_sort_columns": "",
            "target_load_type": "overwrite",
            "execution_group": 1,
            "active_yn": "Y"
        },
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_MAN_STICKS_RETAIL_MAPPING",
            "source_partition_column": "",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "MAN_STICKS_RETAIL_MAPPING",
            "target_partition_columns": "",
            "target_sort_columns": "",
            "target_load_type": "overwrite",
            "execution_group": 1,
            "active_yn": "Y"
        },
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_MAN_POA_SALES",
            "source_partition_column": "",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "MAN_POA_SALES",
            "target_partition_columns": "",
            "target_sort_columns": "",
            "target_load_type": "overwrite",
            "execution_group": 1,
            "active_yn": "Y"
        },
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_HANA_FCT_DIRECT_INVOICE_LN",
            "source_partition_column": "CREATED_DT",
            "business_key": "PK_HASH_SK",
            "target_schema_name": "",
            "target_table_name": "HANA_FCT_DIRECT_INVOICE_LN",
            "target_partition_columns": "P_YEAR,P_MONTH",
            "target_sort_columns": "",
            "target_load_type": "merge",
            "execution_group": 1,
            "active_yn": "Y"
        },
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_HANA_REF_MSO",
            "source_partition_column": "",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "HANA_REF_MSO",
            "target_partition_columns": "",
            "target_sort_columns": "",
            "target_load_type": "overwrite",
            "execution_group": 1,
            "active_yn": "Y"
        },
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_HANA_DIM_CHANNEL",
            "source_partition_column": "",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "HANA_DIM_CHANNEL",
            "target_partition_columns": "",
            "target_sort_columns": "",
            "target_load_type": "overwrite",
            "execution_group": 1,
            "active_yn": "Y"
        },        
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_PE_REPORT_Q57",
            "source_partition_column": "CREATED_DT",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "PE_REPORT_Q57",
            "target_partition_columns": "P_YEAR,P_MONTH,P_DATE",
            "target_sort_columns": "",
            "target_load_type": "insert_overwrite",
            "execution_group": 1,
            "active_yn": "Y"
        },        
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_HANA_REF_PRODUCT_SCAN",
            "source_partition_column": "",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "HANA_REF_PRODUCT_SCAN",
            "target_partition_columns": "",
            "target_sort_columns": "",
            "target_load_type": "overwrite",
            "execution_group": 1,
            "active_yn": "Y"
        },
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_HANA_FCT_ALLOWANCE_TYPE",
            "source_partition_column": "CREATED_DT",
            "business_key": "PK_HASH_SK",
            "target_schema_name": "",
            "target_table_name": "HANA_FCT_ALLOWANCE_TYPE",
            "target_partition_columns": "P_YEAR,P_MONTH",
            "target_sort_columns": "",
            "target_load_type": "merge",
            "execution_group": 1,
            "active_yn": "Y"
        },
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_HANA_DIM_PRODUCT_ALM_DENORM",
            "source_partition_column": "",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "HANA_DIM_PRODUCT_ALM_DENORM",
            "target_partition_columns": "",
            "target_sort_columns": "",
            "target_load_type": "overwrite",
            "execution_group": 2,
            "active_yn": "Y"
        },
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_BW_PURCHASE_IBS",
            "source_partition_column": "",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "BW_PURCHASE_IBS",
            "target_partition_columns": "",
            "target_sort_columns": "",
            "target_load_type": "overwrite",
            "execution_group": 1,
            "active_yn": "Y"
        },
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_BW_PURCHASE_NT",
            "source_partition_column": "",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "BW_PURCHASE_NT",
            "target_partition_columns": "",
            "target_sort_columns": "",
            "target_load_type": "overwrite",
            "execution_group": 1,
            "active_yn": "Y"
        },
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_DIM_PRODUCT_DENORM_CDS_AUDIT",
            "source_partition_column": "",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "DIM_PRODUCT_DENORM_CDS_AUDIT",
            "target_partition_columns": "",
            "target_sort_columns": "",
            "target_load_type": "overwrite",
            "execution_group": 1,
            "active_yn": "Y"
        },
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_HANA_DIM_PRODUCT_ALM_DENORM",
            "source_partition_column": "",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "HANA_DIM_PRODUCT_ALM_DENORM",
            "target_partition_columns": "",
            "target_sort_columns": "",
            "target_load_type": "overwrite",
            "execution_group": 1,
            "active_yn": "Y"
        },
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_HANA_DIM_PRODUCT_CAT_DENORM",
            "source_partition_column": "",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "HANA_DIM_PRODUCT_CAT_DENORM",
            "target_partition_columns": "",
            "target_sort_columns": "",
            "target_load_type": "overwrite",
            "execution_group": 1,
            "active_yn": "Y"
        },
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_HANA_DIM_PRODUCT_DENORM",
            "source_partition_column": "",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "HANA_DIM_PRODUCT_DENORM",
            "target_partition_columns": "",
            "target_sort_columns": "",
            "target_load_type": "overwrite",
            "execution_group": 1,
            "active_yn": "Y"
        },
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_HANA_FCT_BRANCH_TEC_HOUR",
            "source_partition_column": "UPDATED_DT",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "HANA_FCT_BRANCH_TEC_HOUR",
            "target_partition_columns": "P_YEAR,P_MONTH",
            "target_sort_columns": "",
            "target_load_type": "merge",
            "execution_group": 2,
            "active_yn": "Y"
        },
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_HANA_FCT_DIRECTS_ALLOCATION",
            "source_partition_column": "CREATED_DT",
            "business_key": "PK_HASH_SK",
            "target_schema_name": "",
            "target_table_name": "HANA_FCT_DIRECTS_ALLOCATION",
            "target_partition_columns": "P_YEAR,P_MONTH",
            "target_sort_columns": "",
            "target_load_type": "merge",
            "execution_group": 2,
            "active_yn": "Y"
        },
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_HANA_FCT_ETRADE",
            "source_partition_column": "UPDATED_DT",
            "business_key": "PK_HASH_SK",
            "target_schema_name": "",
            "target_table_name": "HANA_FCT_ETRADE",
            "target_partition_columns": "P_YEAR,P_MONTH",
            "target_sort_columns": "",
            "target_load_type": "merge",
            "execution_group": 2,
            "active_yn": "Y"
        },
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_HANA_FCT_ETRADE_ERROR",
            "source_partition_column": "UPDATED_DT",
            "business_key": "PK_HASH_SK",
            "target_schema_name": "",
            "target_table_name": "HANA_FCT_ETRADE_ERROR",
            "target_partition_columns": "P_YEAR,P_MONTH",
            "target_sort_columns": "",
            "target_load_type": "merge",
            "execution_group": 2,
            "active_yn": "Y"
        },
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_HANA_FCT_PURCHASE_ORDER_LINE",
            "source_partition_column": "CREATED_DT",
            "business_key": "PK_HASH_SK",
            "target_schema_name": "",
            "target_table_name": "HANA_FCT_PURCHASE_ORDER_LINE",
            "target_partition_columns": "P_YEAR,P_MONTH",
            "target_sort_columns": "",
            "target_load_type": "merge",
            "execution_group": 2,
            "active_yn": "Y"
        },
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_HANA_FCT_STORELINE_POS",
            "source_partition_column": "CREATED_DT",
            "business_key": "PK_HASH_SK",
            "target_schema_name": "",
            "target_table_name": "HANA_FCT_STORELINE_POS",
            "target_partition_columns": "P_YEAR,P_MONTH",
            "target_sort_columns": "",
            "target_load_type": "merge",
            "execution_group": 2,
            "active_yn": "Y"
        },
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_PE_REPORT_B65",
            "source_partition_column": "UPDATED_DT",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "PE_REPORT_B65",
            "target_partition_columns": "P_YEAR,P_MONTH",
            "target_sort_columns": "",
            "target_load_type": "merge",
            "execution_group": 2,
            "active_yn": "Y"
        },
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_PE_REPORT_G34R3",
            "source_partition_column": "UPDATED_DT",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "PE_REPORT_G34R3",
            "target_partition_columns": "P_YEAR,P_MONTH",
            "target_sort_columns": "",
            "target_load_type": "merge",
            "execution_group": 2,
            "active_yn": "Y"
        },
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_PE_REPORT_MT01R30",
            "source_partition_column": "UPDATED_DT",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "PE_REPORT_MT01R30",
            "target_partition_columns": "P_YEAR,P_MONTH",
            "target_sort_columns": "",
            "target_load_type": "merge",
            "execution_group": 2,
            "active_yn": "Y"
        },
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_PE_REPORT_P53",
            "source_partition_column": "UPDATED_DT",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "PE_REPORT_P53",
            "target_partition_columns": "P_YEAR,P_MONTH",
            "target_sort_columns": "",
            "target_load_type": "merge",
            "execution_group": 2,
            "active_yn": "Y"
        }
    ]
    
    # schema for table insertion
    schema = StructType([
        StructField("cfg_source_lakehouse_workspace_id", StringType(), False),
        StructField("cfg_source_lakehouse_id", StringType(), False),
        StructField("cfg_target_lakehouse_workspace_id", StringType(), False),
        StructField("cfg_target_lakehouse_id", StringType(), False),
        StructField("source_file_name", StringType(), False),
        StructField("source_partition_column", StringType(), True),
        StructField("business_key", StringType(), True),
        StructField("target_schema_name", StringType(), True),
        StructField("target_table_name", StringType(), False),
        StructField("target_partition_columns", StringType(), True),
        StructField("target_sort_columns", StringType(), True),
        StructField("target_load_type", StringType(), False),
        StructField("execution_group", IntegerType(), False),
        StructField("active_yn", StringType(), False)
    ])
    
    df = target_lakehouse.spark.createDataFrame(data, schema)
    
    target_lakehouse.write_to_table(
        df=df,
        table_name="parquet_load_objects",
        mode="append"
    )
    
    
    

du.run_once(script_to_execute, "001_EDL_insert","aaa1e83373c7")

def script_to_execute():
    print("Script block is empty. No action taken.")



# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 📄 Cell for 002_EDL_MDATA_insert.py

# CELL ********************

guid="7a22d54c7c76"
object_name = "002_EDL_MDATA_insert"

def script_to_execute():
    # Schema: EDL_MDATA
    
    data = [
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_MDATA_STIBO_SupplierItem",
            "source_partition_column": "",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "STIBO_SupplierItem",
            "target_partition_columns": "",
            "target_sort_columns": "",
            "target_load_type": "overwrite",
            "execution_group": 1,
            "active_yn": "Y"
        },
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_MDATA_RS_Site",
            "source_partition_column": "",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "RS_Site",
            "target_partition_columns": "",
            "target_sort_columns": "",
            "target_load_type": "overwrite",
            "execution_group": 1,
            "active_yn": "Y"
        },
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_MDATA_RS_Tender",
            "source_partition_column": "CreatedDate",
            "business_key": "", #"SiteId,SaleTimeStamp,POSId,POSSaleId,SaleLineNumber",
            "target_schema_name": "",
            "target_table_name": "RS_Tender",
            "target_partition_columns": "P_YEAR,P_MONTH",
            "target_sort_columns": "",
            "target_load_type": "insert_overwrite", # Partition-level overwrite (dynamic partition overwrite)
            "execution_group": 2,
            "active_yn": "Y"
        },
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_MDATA_RS_Product",
            "source_partition_column": "CreatedDate",
            "business_key": "", #"SiteId,SaleTimeStamp,POSId,POSSaleId,SaleLineNumber",
            "target_schema_name": "",
            "target_table_name": "RS_Product",
            "target_partition_columns": "P_YEAR,P_MONTH",
            "target_sort_columns": "",
            "target_load_type": "insert_overwrite", # Partition-level overwrite (dynamic partition overwrite)
            "execution_group": 2,
            "active_yn": "Y"
        },
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_MDATA_SF_LoyaltyProgramMember",
            "source_partition_column": "",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "SF_LoyaltyProgramMember",
            "target_partition_columns": "",
            "target_sort_columns": "",
            "target_load_type": "overwrite",
            "execution_group": 1,
            "active_yn": "Y"
        },
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDL_MDATA_STIBO_LocationItem",
            "source_partition_column": "",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "STIBO_LocationItem",
            "target_partition_columns": "",
            "target_sort_columns": "",
            "target_load_type": "overwrite",
            "execution_group": 1,
            "active_yn": "Y"
        },
    ]
    
    # schema for table insertion
    schema = StructType([
        StructField("cfg_source_lakehouse_workspace_id", StringType(), False),
        StructField("cfg_source_lakehouse_id", StringType(), False),
        StructField("cfg_target_lakehouse_workspace_id", StringType(), False),
        StructField("cfg_target_lakehouse_id", StringType(), False),
        StructField("source_file_name", StringType(), False),
        StructField("source_partition_column", StringType(), True),
        StructField("business_key", StringType(), True),
        StructField("target_schema_name", StringType(), True),
        StructField("target_table_name", StringType(), False),
        StructField("target_partition_columns", StringType(), True),
        StructField("target_sort_columns", StringType(), True),
        StructField("target_load_type", StringType(), False),
        StructField("execution_group", IntegerType(), False),
        StructField("active_yn", StringType(), False)
    ])
    
    df = target_lakehouse.spark.createDataFrame(data, schema)
    
    target_lakehouse.write_to_table(
        df=df,
        table_name="parquet_load_objects",
        mode="append"
    )
    
    
    

du.run_once(script_to_execute, "002_EDL_MDATA_insert","7a22d54c7c76")

def script_to_execute():
    print("Script block is empty. No action taken.")



# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 📄 Cell for 003_EDW_insert.py

# CELL ********************

guid="e397c6a8f02f"
object_name = "003_EDW_insert"

def script_to_execute():
    # Schema: EDW
    
    data = [
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDW_ALM_DW_FCT_DAILY_FORECAST_ALLOC",
            "source_partition_column": "CREATED_DT",
            "business_key": "BRANCH_CODE,CUSTOMER_GRP_CD,VALUETYPE,CAL_DT",
            "target_schema_name": "",
            "target_table_name": "ALM_DW_FCT_DAILY_FORECAST_ALLOC",
            "target_partition_columns": "P_YEAR,P_MONTH",
            "target_sort_columns": "",
            "target_load_type": "merge",
            "execution_group": 1,
            "active_yn": "Y"
        },
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDW_ALM_DW_FCT_DAILY_BUDGET_ALLOC",
            "source_partition_column": "CREATED_DT",
            "business_key": "BRANCH_CODE,CAL_DT,CUSTOMER_GRP_CD,VALUETYPE",
            "target_schema_name": "",
            "target_table_name": "ALM_DW_FCT_DAILY_BUDGET_ALLOC",
            "target_partition_columns": "P_YEAR,P_MONTH",
            "target_sort_columns": "",
            "target_load_type": "merge",
            "execution_group": 1,
            "active_yn": "Y"
        },
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDW_FCT_AGG_BUDGET_FOOD",
            "source_partition_column": "",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "FCT_AGG_BUDGET_FOOD",
            "target_partition_columns": "",
            "target_sort_columns": "",
            "target_load_type": "overwrite",
            "execution_group": 1,
            "active_yn": "Y"
        },
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDW_FCT_MAN_POA_SALES",
            "source_partition_column": "",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "FCT_MAN_POA_SALES",
            "target_partition_columns": "",
            "target_sort_columns": "",
            "target_load_type": "overwrite",
            "execution_group": 1,
            "active_yn": "Y"
        },
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDW_HANA_FCT_INVENTORYOPN_CODEDATE_INT",
            "source_partition_column": "CODE_DATE",
            "business_key": "PK_HASH_SK",
            "target_schema_name": "",
            "target_table_name": "HANA_FCT_INVENTORYOPN_CODEDATE_INT",
            "target_partition_columns": "P_YEAR,P_MONTH",
            "target_sort_columns": "",
            "target_load_type": "merge",
            "execution_group": 2,
            "active_yn": "Y"
        }
    ]
    
    # schema for table insertion
    schema = StructType([
        StructField("cfg_source_lakehouse_workspace_id", StringType(), False),
        StructField("cfg_source_lakehouse_id", StringType(), False),
        StructField("cfg_target_lakehouse_workspace_id", StringType(), False),
        StructField("cfg_target_lakehouse_id", StringType(), False),
        StructField("source_file_name", StringType(), False),
        StructField("source_partition_column", StringType(), True),
        StructField("business_key", StringType(), True),
        StructField("target_schema_name", StringType(), True),
        StructField("target_table_name", StringType(), False),
        StructField("target_partition_columns", StringType(), True),
        StructField("target_sort_columns", StringType(), True),
        StructField("target_load_type", StringType(), False),
        StructField("execution_group", IntegerType(), False),
        StructField("active_yn", StringType(), False)
    ])
    
    df = target_lakehouse.spark.createDataFrame(data, schema)
    
    target_lakehouse.write_to_table(
        df=df,
        table_name="parquet_load_objects",
        mode="append"
    )
    
    
    

du.run_once(script_to_execute, "003_EDW_insert","e397c6a8f02f")

def script_to_execute():
    print("Script block is empty. No action taken.")



# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 📄 Cell for 004_EDW_MODEL_insert.py

# CELL ********************

guid="0978a7dd4831"
object_name = "004_EDW_MODEL_insert"

def script_to_execute():
    # Schema: EDW_MODEL
    
    data = [
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDW_MODEL_BY_FCT_OrderSkuSupplierToDC",
            "source_partition_column": "CreatedDt",
            "business_key": "loadid,item,source,loc,createdate",
            "target_schema_name": "",
            "target_table_name": "BY_FCT_OrderSkuSupplierToDC",
            "target_partition_columns": "P_YEAR,P_MONTH",
            "target_sort_columns": "",
            "target_load_type": "merge",
            "execution_group": 1,
            "active_yn": "Y"
        },
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDW_MODEL_BY_FCT_SkuProjections_Daily",
            "source_partition_column": "CreatedDt",
            "business_key": "item,loc,startdate,processdate,updateddt",
            "target_schema_name": "",
            "target_table_name": "BY_FCT_SkuProjections_Daily",
            "target_partition_columns": "P_YEAR,P_MONTH",
            "target_sort_columns": "",
            "target_load_type": "merge",
            "execution_group": 1,
            "active_yn": "Y"
        },
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDW_MODEL_BY_FCT_SkuProjections_Weekly",
            "source_partition_column": "CreatedDt",
            "business_key": "item,loc,startdate,processdate,updateddt",
            "target_schema_name": "",
            "target_table_name": "BY_FCT_SkuProjections_Weekly",
            "target_partition_columns": "P_YEAR,P_MONTH",
            "target_sort_columns": "",
            "target_load_type": "merge",
            "execution_group": 1,
            "active_yn": "Y"
        },
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDW_MODEL_BY_FCT_SkuSpecifications",
            "source_partition_column": "CreatedDt",
            "business_key": "item,loc,processdate,updateddt",
            "target_schema_name": "",
            "target_table_name": "BY_FCT_SkuSpecifications",
            "target_partition_columns": "P_YEAR,P_MONTH",
            "target_sort_columns": "",
            "target_load_type": "merge",
            "execution_group": 1,
            "active_yn": "Y"
        },
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDW_MODEL_BY_FCT_OrderSkuDCToDC",
            "source_partition_column": "CreatedDt",
            "business_key": "loadid,item,source,dest,createdate",
            "target_schema_name": "",
            "target_table_name": "BY_FCT_OrderSkuDCToDC",
            "target_partition_columns": "P_YEAR,P_MONTH",
            "target_sort_columns": "",
            "target_load_type": "merge",
            "execution_group": 1,
            "active_yn": "Y"
        },
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDW_MODEL_BY_FCT_FcstSpecs",
            "source_partition_column": "CreatedDt",
            "business_key": "dmdunit,dmdgroup,loc,fcstdate,startdate,createddt",
            "target_schema_name": "",
            "target_table_name": "BY_FCT_FcstSpecs",
            "target_partition_columns": "P_YEAR,P_MONTH",
            "target_sort_columns": "",
            "target_load_type": "merge",
            "execution_group": 1,
            "active_yn": "Y"
        },
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDW_MODEL_BY_FCT_FcstPerfStatic",
            "source_partition_column": "CreatedDt",
            "business_key": "dmdunit,dmdgroup,loc,model,fcstdate,startdate",
            "target_schema_name": "",
            "target_table_name": "BY_FCT_FcstPerfStatic",
            "target_partition_columns": "P_YEAR,P_MONTH",
            "target_sort_columns": "",
            "target_load_type": "merge",
            "execution_group": 1,
            "active_yn": "Y"
        },
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDW_MODEL_BY_FCT_SourcingSpecifications",
            "source_partition_column": "CreatedDt",
            "business_key": "processdate,product,source,dest,createddt",
            "target_schema_name": "",
            "target_table_name": "BY_FCT_SourcingSpecifications",
            "target_partition_columns": "P_YEAR,P_MONTH",
            "target_sort_columns": "",
            "target_load_type": "merge",
            "execution_group": 1,
            "active_yn": "Y"
        },
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDW_MODEL_FRUGL_Market_Pricing",
            "source_partition_column": "",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "FRUGL_Market_Pricing",
            "target_partition_columns": "",
            "target_sort_columns": "",
            "target_load_type": "overwrite",
            "execution_group": 1,
            "active_yn": "Y"
        },
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDW_MODEL_SF_DIM_Supplier",
            "source_partition_column": "",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "SF_DIM_Supplier",
            "target_partition_columns": "",
            "target_sort_columns": "",
            "target_load_type": "overwrite",
            "execution_group": 1,
            "active_yn": "Y"
        },
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDW_MODEL_SF_DIM_Product",
            "source_partition_column": "",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "SF_DIM_Product",
            "target_partition_columns": "",
            "target_sort_columns": "",
            "target_load_type": "overwrite",
            "execution_group": 1,
            "active_yn": "Y"
        },
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDW_MODEL_SF_DIM_Member",
            "source_partition_column": "",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "SF_DIM_Member",
            "target_partition_columns": "",
            "target_sort_columns": "",
            "target_load_type": "overwrite",
            "execution_group": 1,
            "active_yn": "Y"
        },
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDW_MODEL_SF_FCT_Loyalty",
            "source_partition_column": "CREATEDDATE",
            "business_key": "LOYALTY_ID",
            "target_schema_name": "",
            "target_table_name": "SF_FCT_Loyalty",
            "target_partition_columns": "P_YEAR,P_MONTH",
            "target_sort_columns": "",
            "target_load_type": "overwrite",
            "execution_group": 1,
            "active_yn": "Y"
        },
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDW_MODEL_SF_FCT_OrderItem",
            "source_partition_column": "CREATEDDATE",
            "business_key": "ORDERITEM_ID,ORDERITEMSORT",
            "target_schema_name": "",
            "target_table_name": "SF_FCT_OrderItem",
            "target_partition_columns": "P_YEAR,P_MONTH",
            "target_sort_columns": "",
            "target_load_type": "overwrite",
            "execution_group": 1,
            "active_yn": "Y"
        },
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDW_MODEL_SF_DIM_PricebookEntry",
            "source_partition_column": "",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "SF_DIM_PricebookEntry",
            "target_partition_columns": "",
            "target_sort_columns": "",
            "target_load_type": "overwrite",
            "execution_group": 1,
            "active_yn": "Y"
        },
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "EDW_MODEL_SF_DIM_STORE",
            "source_partition_column": "",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "SF_DIM_STORE",
            "target_partition_columns": "",
            "target_sort_columns": "",
            "target_load_type": "overwrite",
            "execution_group": 1,
            "active_yn": "Y"
        },
    ]
    
    # schema for table insertion
    schema = StructType([
        StructField("cfg_source_lakehouse_workspace_id", StringType(), False),
        StructField("cfg_source_lakehouse_id", StringType(), False),
        StructField("cfg_target_lakehouse_workspace_id", StringType(), False),
        StructField("cfg_target_lakehouse_id", StringType(), False),
        StructField("source_file_name", StringType(), False),
        StructField("source_partition_column", StringType(), True),
        StructField("business_key", StringType(), True),
        StructField("target_schema_name", StringType(), True),
        StructField("target_table_name", StringType(), False),
        StructField("target_partition_columns", StringType(), True),
        StructField("target_sort_columns", StringType(), True),
        StructField("target_load_type", StringType(), False),
        StructField("execution_group", IntegerType(), False),
        StructField("active_yn", StringType(), False)
    ])
    
    df = target_lakehouse.spark.createDataFrame(data, schema)
    
    target_lakehouse.write_to_table(
        df=df,
        table_name="parquet_load_objects",
        mode="append"
    )
    
    
    

du.run_once(script_to_execute, "004_EDW_MODEL_insert","0978a7dd4831")

def script_to_execute():
    print("Script block is empty. No action taken.")



# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 📄 Cell for 005_FOOD_DW_insert.py

# CELL ********************

guid="6297ffa3ea49"
object_name = "005_FOOD_DW_insert"

def script_to_execute():
    # Schema: FOOD_DW
    
    data = [
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "FOOD_DW_FCT_AGG_REBATES_BXFR_MV",
            "source_partition_column": "",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "FCT_AGG_REBATES_BXFR_MV",
            "target_partition_columns": "",
            "target_sort_columns": "",
            "target_load_type": "overwrite",
            "execution_group": 1,
            "active_yn": "Y"
        },
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "FOOD_DW_FCT_AGG_PM_REBATE_WKLY_MV",
            "source_partition_column": "",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "FCT_AGG_PM_REBATE_WKLY_MV",
            "target_partition_columns": "",
            "target_sort_columns": "",
            "target_load_type": "overwrite",
            "execution_group": 1,
            "active_yn": "Y"
        },
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "FOOD_DW_DIM_PRODUCT_CATEGORY",
            "source_partition_column": "",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "DIM_PRODUCT_CATEGORY",
            "target_partition_columns": "",
            "target_sort_columns": "",
            "target_load_type": "overwrite",
            "execution_group": 1,
            "active_yn": "Y"
        },
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "FOOD_DW_SPL_MISSING_PRICING_COND",
            "source_partition_column": "",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "SPL_MISSING_PRICING_COND",
            "target_partition_columns": "",
            "target_sort_columns": "",
            "target_load_type": "overwrite",
            "execution_group": 1,
            "active_yn": "Y"
        } ,
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "FOOD_DW_FCT_AGG_PCOND_FIN_MTHLY",
            "source_partition_column": "",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "FCT_AGG_PCOND_FIN_MTHLY",
            "target_partition_columns": "",
            "target_sort_columns": "",
            "target_load_type": "overwrite",
            "execution_group": 1,
            "active_yn": "Y"
        },
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "FOOD_DW_FCT_AGG_MIPS_WKLY",
            "source_partition_column": "",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "FCT_AGG_MIPS_WKLY",
            "target_partition_columns": "",
            "target_sort_columns": "",
            "target_load_type": "overwrite",
            "execution_group": 1,
            "active_yn": "Y"
      }
    ]
    
    # schema for table insertion
    schema = StructType([
        StructField("cfg_source_lakehouse_workspace_id", StringType(), False),
        StructField("cfg_source_lakehouse_id", StringType(), False),
        StructField("cfg_target_lakehouse_workspace_id", StringType(), False),
        StructField("cfg_target_lakehouse_id", StringType(), False),
        StructField("source_file_name", StringType(), False),
        StructField("source_partition_column", StringType(), True),
        StructField("business_key", StringType(), True),
        StructField("target_schema_name", StringType(), True),
        StructField("target_table_name", StringType(), False),
        StructField("target_partition_columns", StringType(), True),
        StructField("target_sort_columns", StringType(), True),
        StructField("target_load_type", StringType(), False),
        StructField("execution_group", IntegerType(), False),
        StructField("active_yn", StringType(), False)
    ])
    
    df = target_lakehouse.spark.createDataFrame(data, schema)
    
    target_lakehouse.write_to_table(
        df=df,
        table_name="parquet_load_objects",
        mode="append"
    )
    
    
    

du.run_once(script_to_execute, "005_FOOD_DW_insert","6297ffa3ea49")

def script_to_execute():
    print("Script block is empty. No action taken.")



# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 📄 Cell for 006_ALM_DW_insert.py

# CELL ********************

guid="12a4d0568b45"
object_name = "006_ALM_DW_insert"

def script_to_execute():
    # Schema: ALM_DW
    
    data = [
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "ALM_DW_FCT_CONSOLIDATED_WHOLESALES",
            "source_partition_column": "UPDATED_DATE",
            "business_key": "",             
            "target_schema_name": "",
            "target_table_name": "FCT_CONSOLIDATED_WHOLESALES",
            "target_partition_columns": "P_YEAR,P_MONTH,P_DATE",
            "target_sort_columns": "",
            "target_load_type": "insert_overwrite", 
            "execution_group": 2,
            "active_yn": "Y"
        }
    ]
    
    # schema for table insertion
    schema = StructType([
        StructField("cfg_source_lakehouse_workspace_id", StringType(), False),
        StructField("cfg_source_lakehouse_id", StringType(), False),
        StructField("cfg_target_lakehouse_workspace_id", StringType(), False),
        StructField("cfg_target_lakehouse_id", StringType(), False),
        StructField("source_file_name", StringType(), False),
        StructField("source_partition_column", StringType(), True),
        StructField("business_key", StringType(), True),
        StructField("target_schema_name", StringType(), True),
        StructField("target_table_name", StringType(), False),
        StructField("target_partition_columns", StringType(), True),
        StructField("target_sort_columns", StringType(), True),
        StructField("target_load_type", StringType(), False),
        StructField("execution_group", IntegerType(), False),
        StructField("active_yn", StringType(), False)
    ])
    
    df = target_lakehouse.spark.createDataFrame(data, schema)
    
    target_lakehouse.write_to_table(
        df=df,
        table_name="parquet_load_objects",
        mode="append"
    )
    
    
    

du.run_once(script_to_execute, "006_ALM_DW_insert","12a4d0568b45")

def script_to_execute():
    print("Script block is empty. No action taken.")



# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 📄 Cell for 007_REF_insert.py

# CELL ********************

guid="b57ee7429bdc"
object_name = "007_REF_insert"

def script_to_execute():
    # Schema: REF
    
    data = [
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "REF_SRC_PE_FFJITMBP_ITM_WHS_BAL",
            "source_partition_column": "",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "SRC_PE_FFJITMBP_ITM_WHS_BAL",
            "target_partition_columns": "",
            "target_sort_columns": "",
            "target_load_type": "overwrite",
            "execution_group": 1,
            "active_yn": "Y"
        },
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "REF_BY_LocationChamberStorageCapacities",
            "source_partition_column": "",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "BY_LocationChamberStorageCapacities",
            "target_partition_columns": "",
            "target_sort_columns": "",
            "target_load_type": "overwrite",
            "execution_group": 1,
            "active_yn": "Y"
        },
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "REF_BY_MediaType",
            "source_partition_column": "",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "BY_MediaType",
            "target_partition_columns": "",
            "target_sort_columns": "",
            "target_load_type": "overwrite",
            "execution_group": 1,
            "active_yn": "Y"
        },
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "REF_BY_DCInboundCapacities",
            "source_partition_column": "",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "BY_DCInboundCapacities",
            "target_partition_columns": "",
            "target_sort_columns": "",
            "target_load_type": "overwrite",
            "execution_group": 1,
            "active_yn": "Y"
        },
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "REF_BY_ForecastCustomerGroup",
            "source_partition_column": "",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "BY_ForecastCustomerGroup",
            "target_partition_columns": "",
            "target_sort_columns": "",
            "target_load_type": "overwrite",
            "execution_group": 1,
            "active_yn": "Y"
        },
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "REF_BY_PortfolioMapping",
            "source_partition_column": "",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "BY_PortfolioMapping",
            "target_partition_columns": "",
            "target_sort_columns": "",
            "target_load_type": "overwrite",
            "execution_group": 1,
            "active_yn": "Y"
        },
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "REF_BY_TeamMembers",
            "source_partition_column": "",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "BY_TeamMembers",
            "target_partition_columns": "",
            "target_sort_columns": "",
            "target_load_type": "overwrite",
            "execution_group": 1,
            "active_yn": "Y"
        },
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "REF_Ref_STIBO_CorporateItem",
            "source_partition_column": "",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "Ref_STIBO_CorporateItem",
            "target_partition_columns": "",
            "target_sort_columns": "",
            "target_load_type": "overwrite",
            "execution_group": 1,
            "active_yn": "Y"
        }
    ]
    
    # schema for table insertion
    schema = StructType([
        StructField("cfg_source_lakehouse_workspace_id", StringType(), False),
        StructField("cfg_source_lakehouse_id", StringType(), False),
        StructField("cfg_target_lakehouse_workspace_id", StringType(), False),
        StructField("cfg_target_lakehouse_id", StringType(), False),
        StructField("source_file_name", StringType(), False),
        StructField("source_partition_column", StringType(), True),
        StructField("business_key", StringType(), True),
        StructField("target_schema_name", StringType(), True),
        StructField("target_table_name", StringType(), False),
        StructField("target_partition_columns", StringType(), True),
        StructField("target_sort_columns", StringType(), True),
        StructField("target_load_type", StringType(), False),
        StructField("execution_group", IntegerType(), False),
        StructField("active_yn", StringType(), False)
    ])
    
    df = target_lakehouse.spark.createDataFrame(data, schema)
    
    target_lakehouse.write_to_table(
        df=df,
        table_name="parquet_load_objects",
        mode="append"
    )
    

du.run_once(script_to_execute, "007_REF_insert","b57ee7429bdc")

def script_to_execute():
    print("Script block is empty. No action taken.")



# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 📄 Cell for 008_MATADATA_insert.py

# CELL ********************

guid="bb93bf96d9dd"
object_name = "008_MATADATA_insert"

def script_to_execute():
    # Schema: metadata
    
    data = [
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "metadata_MTD_SOURCE_TRANSLATION",
            "source_partition_column": "",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "MTD_SOURCE_TRANSLATION",
            "target_partition_columns": "",
            "target_sort_columns": "",
            "target_load_type": "overwrite",
            "execution_group": 1,
            "active_yn": "Y"
        }
    ]
    
    # schema for table insertion
    schema = StructType([
        StructField("cfg_source_lakehouse_workspace_id", StringType(), False),
        StructField("cfg_source_lakehouse_id", StringType(), False),
        StructField("cfg_target_lakehouse_workspace_id", StringType(), False),
        StructField("cfg_target_lakehouse_id", StringType(), False),
        StructField("source_file_name", StringType(), False),
        StructField("source_partition_column", StringType(), True),
        StructField("business_key", StringType(), True),
        StructField("target_schema_name", StringType(), True),
        StructField("target_table_name", StringType(), False),
        StructField("target_partition_columns", StringType(), True),
        StructField("target_sort_columns", StringType(), True),
        StructField("target_load_type", StringType(), False),
        StructField("execution_group", IntegerType(), False),
        StructField("active_yn", StringType(), False)
    ])
    
    df = target_lakehouse.spark.createDataFrame(data, schema)
    
    target_lakehouse.write_to_table(
        df=df,
        table_name="parquet_load_objects",
        mode="append"
    )
    

du.run_once(script_to_execute, "008_MATADATA_insert","bb93bf96d9dd")

def script_to_execute():
    print("Script block is empty. No action taken.")



# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 📄 Cell for 009_LOGISTICS_insert.py

# CELL ********************

guid="04751ff10dfb"
object_name = "009_LOGISTICS_insert"

def script_to_execute():
    # Schema: LOGISTICS
    
    data = [
        {
            "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
            "cfg_source_lakehouse_id": "edw_lakehouse_id",
            "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
            "cfg_target_lakehouse_id": "cdm_lakehouse_id",
            "source_file_name": "LOGISTICS_FCT_CONSOLIDATED_EVENTS_COMPLIANCE",
            "source_partition_column": "UPDATED_DT",
            "business_key": "",
            "target_schema_name": "",
            "target_table_name": "FCT_CONSOLIDATED_EVENTS_COMPLIANCE",
            "target_partition_columns": "P_YEAR,P_MONTH",
            "target_sort_columns": "",
            "target_load_type": "merge",
            "execution_group": 2,
            "active_yn": "Y"
        }
    ]
    
    
    # schema for table insertion
    schema = StructType([
        StructField("cfg_source_lakehouse_workspace_id", StringType(), False),
        StructField("cfg_source_lakehouse_id", StringType(), False),
        StructField("cfg_target_lakehouse_workspace_id", StringType(), False),
        StructField("cfg_target_lakehouse_id", StringType(), False),
        StructField("source_file_name", StringType(), False),
        StructField("source_partition_column", StringType(), True),
        StructField("business_key", StringType(), True),
        StructField("target_schema_name", StringType(), True),
        StructField("target_table_name", StringType(), False),
        StructField("target_partition_columns", StringType(), True),
        StructField("target_sort_columns", StringType(), True),
        StructField("target_load_type", StringType(), False),
        StructField("execution_group", IntegerType(), False),
        StructField("active_yn", StringType(), False)
    ])
    
    df = target_lakehouse.spark.createDataFrame(data, schema)
    
    target_lakehouse.write_to_table(
        df=df,
        table_name="parquet_load_objects",
        mode="append"
    )
    

du.run_once(script_to_execute, "009_LOGISTICS_insert","04751ff10dfb")

def script_to_execute():
    print("Script block is empty. No action taken.")






# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 📇 Print the execution log

# CELL ********************



du.print_log() 




# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## ✔️ If we make it to the end return a successful result

# CELL ********************



notebookutils.mssparkutils.notebook.exit("success")




# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

