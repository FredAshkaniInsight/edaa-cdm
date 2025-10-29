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

guid="09324c4a0826"
object_name = "001_EDL_insert"

def script_to_execute():
    # Schema: EDL
    
    data = [
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDL",
            "source_table_name": "PE_REPORT_K48",
            "export_base_dir": "exports",
            "extract_mode": "incremental",
            "single_date_filter": "WHERE UPDATED_DT >= '@date' AND UPDATED_DT < DATEADD(DAY, 1, '@date')",
            "date_range_filter": "WHERE UPDATED_DT >= '@start_date' AND UPDATED_DT < DATEADD(DAY, 1, '@end_date')",
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "Y",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDL",
            "source_table_name": "PE_REPORT_K49",
            "export_base_dir": "exports",
            "extract_mode": "incremental",
            "single_date_filter": "WHERE UPDATED_DT >= '@date' AND UPDATED_DT < DATEADD(DAY, 1, '@date')",
            "date_range_filter": "WHERE UPDATED_DT >= '@start_date' AND UPDATED_DT < DATEADD(DAY, 1, '@end_date')",
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "Y",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDL",
            "source_table_name": "PE_REPORT_Q57",
            "export_base_dir": "exports",
            "extract_mode": "incremental",
            "single_date_filter": "WHERE UPDATED_DT >= '@date' AND UPDATED_DT < DATEADD(DAY, 1, '@date')",
            "date_range_filter": "WHERE UPDATED_DT >= '@start_date' AND UPDATED_DT < DATEADD(DAY, 1, '@end_date')",
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "N",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDL",
            "source_table_name": "HANA_FCT_PURCHASE_ORDER_LINE",
            "export_base_dir": "exports",
            "extract_mode": "incremental",
            "single_date_filter": "WHERE CREATED_DT >= '@date' AND CREATED_DT < DATEADD(DAY, 1, '@date')",
            "date_range_filter": "WHERE CREATED_DT >= '@start_date' AND CREATED_DT < DATEADD(DAY, 1, '@end_date')",
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "Y",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDL",
            "source_table_name": "HANA_FCT_INVENTORY_FIN",
            "export_base_dir": "exports",
            "extract_mode": "incremental",
            "single_date_filter": "WHERE UPDATED_DT >= '@date' AND UPDATED_DT < DATEADD(DAY, 1, '@date')",
            "date_range_filter": "WHERE UPDATED_DT >= '@start_date' AND UPDATED_DT < DATEADD(DAY, 1, '@end_date')",
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "Y",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDL",
            "source_table_name": "HANA_FCT_OPERATIONAL_EVENT",
            "export_base_dir": "exports",
            "extract_mode": "incremental",
            "single_date_filter": "WHERE UPDATED_DT >= '@date' AND UPDATED_DT < DATEADD(DAY, 1, '@date')",
            "date_range_filter": "WHERE UPDATED_DT >= '@start_date' AND UPDATED_DT < DATEADD(DAY, 1, '@end_date')",
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "Y",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDL",
            "source_table_name": "HANA_FCT_YARD_APPOINTMENT",
            "export_base_dir": "exports",
            "extract_mode": "incremental",
            "single_date_filter": "WHERE UPDATED_DT >= '@date' AND UPDATED_DT < DATEADD(DAY, 1, '@date')",
            "date_range_filter": "WHERE UPDATED_DT >= '@start_date' AND UPDATED_DT < DATEADD(DAY, 1, '@end_date')",
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "Y",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDL",
            "source_table_name": "HANA_FCT_INVENTORY_OPN",
            "export_base_dir": "exports",
            "extract_mode": "incremental",
            "single_date_filter": "WHERE UPDATED_DT >= '@date' AND UPDATED_DT < DATEADD(DAY, 1, '@date')",
            "date_range_filter": "WHERE UPDATED_DT >= '@start_date' AND UPDATED_DT < DATEADD(DAY, 1, '@end_date')",
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "Y",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDL",
            "source_table_name": "HANA_DIM_RETAIL_LOCATION",
            "export_base_dir": "exports",
            "extract_mode": "snapshot",
            "single_date_filter": None,
            "date_range_filter": None,
            "custom_select_sql": """
                SELECT
                    [RETAIL_LOCATION_SK],
                    [PK_HASH_KEY],
                    [RETAIL_LOCATION_CD],
                    [RETAIL_LOCATION_NM],
                    [RETAIL_PILLAR_STATE_CD],
                    [RETAIL_LOCATION_TYPE_CD],
                    [RETAIL_LOCATION_TYPE_DESC],
                    [STORE_LOCATION_CD],
                    [STORE_CHANNEL_CD],
                    [STORE_TYPE_CD],
                    CAST([STORE_RETAIL_M2_RANGE_CD] AS NVARCHAR) AS [STORE_RETAIL_M2_RANGE_CD],
                    [COMPETITION_LIST_NM],
                    [RETAIL_SALES_RANGE_GROUP_CD],
                    [STORE_BENCHMARK_GROUP_CD],
                    [STORE_ID],
                    [SOURCE_SYSTEM_CD],
                    [EXTRACT_DTM],
                    [REC_HASH_KEY],
                    [COUNTRY_CD],
                    [COMP_CD],
                    [MN_COMP_CD],
                    [BUS_PILLAR_CD],
                    [CREATED_BATCH_NO],
                    [UPD_BATCH_NO],
                    [CREATED_DT],
                    [UPDATED_DT],
                    [CREATED_BY],
                    [UPDATED_BY]
                FROM [@TableSchema].[@TableName]
            """,
            "execution_group": 1,
            "active_yn": "Y",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDL",
            "source_table_name": "HANA_DIM_RETAIL_PRODUCT",
            "export_base_dir": "exports",
            "extract_mode": "snapshot",
            "single_date_filter": None,
            "date_range_filter": None,
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "Y",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDL",
            "source_table_name": "HANA_FCT_RETAIL_SALES_ALM",
            "export_base_dir": "exports",
            "extract_mode": "incremental",
            "single_date_filter": "WHERE UPDATED_DT >= '@date' AND UPDATED_DT < DATEADD(DAY, 1, '@date')",
            "date_range_filter": "WHERE UPDATED_DT >= '@start_date' AND UPDATED_DT < DATEADD(DAY, 1, '@end_date')",
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "Y",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDL",
            "source_table_name": "HANA_FCT_RETAIL_SALES_ITEM",
            "export_base_dir": "exports",
            "extract_mode": "incremental",
            "single_date_filter": "WHERE UPDATED_DT >= '@date' AND UPDATED_DT < DATEADD(DAY, 1, '@date')",
            "date_range_filter": "WHERE UPDATED_DT >= '@start_date' AND UPDATED_DT < DATEADD(DAY, 1, '@end_date')",
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "Y",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDL",
            "source_table_name": "HANA_FCT_BUDGET",
            "export_base_dir": "exports",
            "extract_mode": "incremental",
            "single_date_filter": "WHERE CREATED_DT >= '@date' AND CREATED_DT < DATEADD(DAY, 1, '@date')",
            "date_range_filter": "WHERE CREATED_DT >= '@start_date' AND CREATED_DT < DATEADD(DAY, 1, '@end_date')",
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "N",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDL",
            "source_table_name": "DIM_PRODUCT_DENORM_CDS_AUDIT",
            "export_base_dir": "exports",
            "extract_mode": "snapshot",
            "single_date_filter": None,
            "date_range_filter": None,
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "Y",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDL",
            "source_table_name": "HANA_REF_CATEGORY_SPLIT",
            "export_base_dir": "exports",
            "extract_mode": "snapshot",
            "single_date_filter": None,
            "date_range_filter": None,
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "Y",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDL",
            "source_table_name": "HANA_REF_FEES_MASTER",
            "export_base_dir": "exports",
            "extract_mode": "snapshot",
            "single_date_filter": None,
            "date_range_filter": None,
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "Y",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDL",
            "source_table_name": "HANA_REF_MDM_AGREEMENT",
            "export_base_dir": "exports",
            "extract_mode": "snapshot",
            "single_date_filter": None,
            "date_range_filter": None,
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "N",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDL",
            "source_table_name": "HANA_REF_MDM_CATEGORY_SPLIT",
            "export_base_dir": "exports",
            "extract_mode": "snapshot",
            "single_date_filter": None,
            "date_range_filter": None,
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "Y",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDL",
            "source_table_name": "HANA_REF_MDM_TERM",
            "export_base_dir": "exports",
            "extract_mode": "snapshot",
            "single_date_filter": None,
            "date_range_filter": None,
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "Y",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDL",
            "source_table_name": "HANA_FCT_RECEIPT_COMPLIANCE",
            "export_base_dir": "exports",
            "extract_mode": "incremental",
            "single_date_filter": "WHERE UPDATED_DT >= '@date' AND UPDATED_DT < DATEADD(DAY, 1, '@date')",
            "date_range_filter": "WHERE UPDATED_DT >= '@start_date' AND UPDATED_DT < DATEADD(DAY, 1, '@end_date')",
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "Y",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDL",
            "source_table_name": "HANA_FCT_BRANCH_TEC_HOUR",
            "export_base_dir": "exports",
            "extract_mode": "incremental",
            "single_date_filter": "WHERE UPDATED_DT >= '@date' AND UPDATED_DT < DATEADD(DAY, 1, '@date')",
            "date_range_filter": "WHERE UPDATED_DT >= '@start_date' AND UPDATED_DT < DATEADD(DAY, 1, '@end_date')",
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "N",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDL",
            "source_table_name": "HANA_DIM_CHECKLIST",
            "export_base_dir": "exports",
            "extract_mode": "snapshot",
            "single_date_filter": None,
            "date_range_filter": None,
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "Y",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDL",
            "source_table_name": "HANA_FCT_ETRADE",
            "export_base_dir": "exports",
            "extract_mode": "incremental",
            "single_date_filter": "WHERE UPDATED_DT >= '@date' AND UPDATED_DT < DATEADD(DAY, 1, '@date')",
            "date_range_filter": "WHERE UPDATED_DT >= '@start_date' AND UPDATED_DT < DATEADD(DAY, 1, '@end_date')",
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "N",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDL",
            "source_table_name": "HANA_FCT_ETRADE_ERROR",
            "export_base_dir": "exports",
            "extract_mode": "incremental",
            "single_date_filter": "WHERE UPDATED_DT >= '@date' AND UPDATED_DT < DATEADD(DAY, 1, '@date')",
            "date_range_filter": "WHERE UPDATED_DT >= '@start_date' AND UPDATED_DT < DATEADD(DAY, 1, '@end_date')",
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "N",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDL",
            "source_table_name": "HANA_FCT_STORELINE_POS",
            "export_base_dir": "exports",
            "extract_mode": "incremental",
            "single_date_filter": "WHERE CREATED_DT >= '@date' AND CREATED_DT < DATEADD(DAY, 1, '@date')",
            "date_range_filter": "WHERE CREATED_DT >= '@start_date' AND CREATED_DT < DATEADD(DAY, 1, '@end_date')",
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "N",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDL",
            "source_table_name": "PE_FFDCSTBP",
            "export_base_dir": "exports",
            "extract_mode": "incremental",
            "single_date_filter": "WHERE UPDATED_DT >= '@date' AND UPDATED_DT < DATEADD(DAY, 1, '@date')",
            "date_range_filter": "WHERE UPDATED_DT >= '@start_date' AND UPDATED_DT < DATEADD(DAY, 1, '@end_date')",
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "Y",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDL",
            "source_table_name": "PE_REPORT_G34",
            "export_base_dir": "exports",
            "extract_mode": "incremental",
            "single_date_filter": "WHERE UPDATED_DT >= '@date' AND UPDATED_DT < DATEADD(DAY, 1, '@date')",
            "date_range_filter": "WHERE UPDATED_DT >= '@start_date' AND UPDATED_DT < DATEADD(DAY, 1, '@end_date')",
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "N",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDL",
            "source_table_name": "PE_REPORT_G34R3",
            "export_base_dir": "exports",
            "extract_mode": "incremental",
            "single_date_filter": "WHERE UPDATED_DT >= '@date' AND UPDATED_DT < DATEADD(DAY, 1, '@date')",
            "date_range_filter": "WHERE UPDATED_DT >= '@start_date' AND UPDATED_DT < DATEADD(DAY, 1, '@end_date')",
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "N",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDL",
            "source_table_name": "PE_REPORT_G63",
            "export_base_dir": "exports",
            "extract_mode": "incremental",
            "single_date_filter": "WHERE UPDATED_DT >= '@date' AND UPDATED_DT < DATEADD(DAY, 1, '@date')",
            "date_range_filter": "WHERE UPDATED_DT >= '@start_date' AND UPDATED_DT < DATEADD(DAY, 1, '@end_date')",
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "N",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDL",
            "source_table_name": "PE_REPORT_V70",
            "export_base_dir": "exports",
            "extract_mode": "incremental",
            "single_date_filter": "WHERE UPDATED_DT >= '@date' AND UPDATED_DT < DATEADD(DAY, 1, '@date')",
            "date_range_filter": "WHERE UPDATED_DT >= '@start_date' AND UPDATED_DT < DATEADD(DAY, 1, '@end_date')",
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "N",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDL",
            "source_table_name": "MAN_CODB",
            "export_base_dir": "exports",
            "extract_mode": "snapshot",
            "single_date_filter": None,
            "date_range_filter": None,
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "N",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDL",
            "source_table_name": "MAN_CREDITOR_DAYS",
            "export_base_dir": "exports",
            "extract_mode": "snapshot",
            "single_date_filter": None,
            "date_range_filter": None,
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "N",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDL",
            "source_table_name": "MAN_DEAL_SHEETS",
            "export_base_dir": "exports",
            "extract_mode": "snapshot",
            "single_date_filter": None,
            "date_range_filter": None,
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "N",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDL",
            "source_table_name": "MAN_DEBTOR_DAYS",
            "export_base_dir": "exports",
            "extract_mode": "snapshot",
            "single_date_filter": None,
            "date_range_filter": None,
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "N",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDL",
            "source_table_name": "MAN_DEFERRED_CODB",
            "export_base_dir": "exports",
            "extract_mode": "snapshot",
            "single_date_filter": None,
            "date_range_filter": None,
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "N",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDL",
            "source_table_name": "MAN_DTS_INCOME",
            "export_base_dir": "exports",
            "extract_mode": "snapshot",
            "single_date_filter": None,
            "date_range_filter": None,
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "N",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDL",
            "source_table_name": "MAN_INCOME_MAPPING",
            "export_base_dir": "exports",
            "extract_mode": "snapshot",
            "single_date_filter": None,
            "date_range_filter": None,
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "N",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDL",
            "source_table_name": "MAN_LOGISTICS_CODB",
            "export_base_dir": "exports",
            "extract_mode": "snapshot",
            "single_date_filter": None,
            "date_range_filter": None,
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "N",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDL",
            "source_table_name": "MAN_METPAY_REGISTER",
            "export_base_dir": "exports",
            "extract_mode": "snapshot",
            "single_date_filter": None,
            "date_range_filter": None,
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "N",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDL",
            "source_table_name": "MAN_RETAIL_PATH_MARKETING_ACTIVITY",
            "export_base_dir": "exports",
            "extract_mode": "snapshot",
            "single_date_filter": None,
            "date_range_filter": None,
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "N",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDL",
            "source_table_name": "MAN_RETAIL_PATH_RATE_CARD",
            "export_base_dir": "exports",
            "extract_mode": "snapshot",
            "single_date_filter": None,
            "date_range_filter": None,
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "N",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDL",
            "source_table_name": "MAN_SHARED_SERVICES_ADMIN_COSTS_CHARGE_THROUGH",
            "export_base_dir": "exports",
            "extract_mode": "snapshot",
            "single_date_filter": None,
            "date_range_filter": None,
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "N",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDL",
            "source_table_name": "MAN_SHARED_SERVICES_ADMIN_COSTS_WAREHOUSE",
            "export_base_dir": "exports",
            "extract_mode": "snapshot",
            "single_date_filter": None,
            "date_range_filter": None,
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "N",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDL",
            "source_table_name": "MAN_SHARED_SERVICES_CROSS_DOCK_COSTS",
            "export_base_dir": "exports",
            "extract_mode": "snapshot",
            "single_date_filter": None,
            "date_range_filter": None,
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "N",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDL",
            "source_table_name": "BW_PURCHASE_IBS",
            "export_base_dir": "exports",
            "extract_mode": "snapshot",
            "single_date_filter": None,
            "date_range_filter": None,
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "N",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDL",
            "source_table_name": "BW_PURCHASE_NT",
            "export_base_dir": "exports",
            "extract_mode": "snapshot",
            "single_date_filter": None,
            "date_range_filter": None,
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "N",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDL",
            "source_table_name": "PE_REPORT_MT01R30",
            "export_base_dir": "exports",
            "extract_mode": "incremental",
            "single_date_filter": "WHERE UPDATED_DT >= '@date' AND UPDATED_DT < DATEADD(DAY, 1, '@date')",
            "date_range_filter": "WHERE UPDATED_DT >= '@start_date' AND UPDATED_DT < DATEADD(DAY, 1, '@end_date')",
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "N",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDL",
            "source_table_name": "PE_REPORT_P53",
            "export_base_dir": "exports",
            "extract_mode": "incremental",
            "single_date_filter": "WHERE UPDATED_DT >= '@date' AND UPDATED_DT < DATEADD(DAY, 1, '@date')",
            "date_range_filter": "WHERE UPDATED_DT >= '@start_date' AND UPDATED_DT < DATEADD(DAY, 1, '@end_date')",
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "N",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDL",
            "source_table_name": "PE_REPORT_B65",
            "export_base_dir": "exports",
            "extract_mode": "incremental",
            "single_date_filter": "WHERE UPDATED_DT >= '@date' AND UPDATED_DT < DATEADD(DAY, 1, '@date')",
            "date_range_filter": "WHERE UPDATED_DT >= '@start_date' AND UPDATED_DT < DATEADD(DAY, 1, '@end_date')",
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "N",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDL",
            "source_table_name": "PE_REPORT_V71",
            "export_base_dir": "exports",
            "extract_mode": "incremental",
            "single_date_filter": "WHERE CREATED_DT >= '@date' AND CREATED_DT < DATEADD(DAY, 1, '@date')",
            "date_range_filter": "WHERE CREATED_DT >= '@start_date' AND CREATED_DT < DATEADD(DAY, 1, '@end_date')",
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "N",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDL",
            "source_table_name": "HANA_FCT_ALLOWANCE_TYPE",
            "export_base_dir": "exports",
            "extract_mode": "incremental",
            "single_date_filter": "WHERE CREATED_DT >= '@date' AND CREATED_DT < DATEADD(DAY, 1, '@date')",
            "date_range_filter": "WHERE CREATED_DT >= '@start_date' AND CREATED_DT < DATEADD(DAY, 1, '@end_date')",
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "Y",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDL",
            "source_table_name": "HANA_FCT_DIRECT_INVOICE_LN",
            "export_base_dir": "exports",
            "extract_mode": "incremental",
            "single_date_filter": "WHERE UPDATED_DT >= '@date' AND UPDATED_DT < DATEADD(DAY, 1, '@date')",
            "date_range_filter": "WHERE UPDATED_DT >= '@start_date' AND UPDATED_DT < DATEADD(DAY, 1, '@end_date')",
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "Y",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDL",
            "source_table_name": "HANA_FCT_SALES_BEER_DIRECT",
            "export_base_dir": "exports",
            "extract_mode": "incremental",
            "single_date_filter": "WHERE UPDATED_DT >= '@date' AND UPDATED_DT < DATEADD(DAY, 1, '@date')",
            "date_range_filter": "WHERE UPDATED_DT >= '@start_date' AND UPDATED_DT < DATEADD(DAY, 1, '@end_date')",
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "Y",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDL",
            "source_table_name": "HANA_FCT_PURCHASE_ORDER_LINE_CURRENT",
            "export_base_dir": "exports",
            "extract_mode": "incremental",
            "single_date_filter": "WHERE CREATED_DT >= '@date' AND CREATED_DT < DATEADD(DAY, 1, '@date')",
            "date_range_filter": "WHERE CREATED_DT >= '@start_date' AND CREATED_DT < DATEADD(DAY, 1, '@end_date')",
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "Y",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDL",
            "source_table_name": "HANA_DIM_PRODUCT_DISTRIBUTION",
            "export_base_dir": "exports",
            "extract_mode": "snapshot",
            "single_date_filter": None,
            "date_range_filter": None,
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "Y",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDL",
            "source_table_name": "HANA_DIM_SUPPLIER_DENORM",
            "export_base_dir": "exports",
            "extract_mode": "snapshot",
            "single_date_filter": None,
            "date_range_filter": None,
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "Y",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDL",
            "source_table_name": "HANA_DIM_SUB_VENDOR",
            "export_base_dir": "exports",
            "extract_mode": "snapshot",
            "single_date_filter": None,
            "date_range_filter": None,
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "Y",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDL",
            "source_table_name": "HANA_FCT_DIRECTS_ALLOCATION",
            "export_base_dir": "exports",
            "extract_mode": "snapshot",
            "single_date_filter": None,
            "date_range_filter": None,
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "N",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDL",
            "source_table_name": "HANA_FCT_SALES_CLAIM_LINE_ITEM",
            "export_base_dir": "exports",
            "extract_mode": "incremental",
            "single_date_filter": "WHERE UPDATED_DT >= '@date' AND UPDATED_DT < DATEADD(DAY, 1, '@date')",
            "date_range_filter": "WHERE UPDATED_DT >= '@start_date' AND UPDATED_DT < DATEADD(DAY, 1, '@end_date')",
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "Y",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDL",
            "source_table_name": "HANA_FCT_SALES_INVOICE_LINE_ITEM",
            "export_base_dir": "exports",
            "extract_mode": "incremental",
            "single_date_filter": "WHERE UPDATED_DT >= '@date' AND UPDATED_DT < DATEADD(DAY, 1, '@date')",
            "date_range_filter": "WHERE UPDATED_DT >= '@start_date' AND UPDATED_DT < DATEADD(DAY, 1, '@end_date')",
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "Y",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDL",
            "source_table_name": "HANA_FCT_SALES_LINE_FEES",
            "export_base_dir": "exports",
            "extract_mode": "incremental",
            "single_date_filter": "WHERE UPDATED_DT >= '@date' AND UPDATED_DT < DATEADD(DAY, 1, '@date')",
            "date_range_filter": "WHERE UPDATED_DT >= '@start_date' AND UPDATED_DT < DATEADD(DAY, 1, '@end_date')",
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "Y",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDL",
            "source_table_name": "HANA_DIM_SUPPLIER",
            "export_base_dir": "exports",
            "extract_mode": "snapshot",
            "single_date_filter": None,
            "date_range_filter": None,
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "Y",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDL",
            "source_table_name": "HANA_DIM_CUSTOMER_DENORM_CDS_AUDIT",
            "export_base_dir": "exports",
            "extract_mode": "snapshot",
            "single_date_filter": None,
            "date_range_filter": None,
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "Y",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDL",
            "source_table_name": "DIM_TIMEPERIOD_GROUP",
            "export_base_dir": "exports",
            "extract_mode": "snapshot",
            "single_date_filter": None,
            "date_range_filter": None,
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "Y",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDL",
            "source_table_name": "HANA_DIM_BRANCH",
            "export_base_dir": "exports",
            "extract_mode": "snapshot",
            "single_date_filter": None,
            "date_range_filter": None,
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "Y",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDL",
            "source_table_name": "HANA_DIM_CUSTOMER",
            "export_base_dir": "exports",
            "extract_mode": "snapshot",
            "single_date_filter": None,
            "date_range_filter": None,
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "Y",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDL",
            "source_table_name": "HANA_DIM_DATE",
            "export_base_dir": "exports",
            "extract_mode": "snapshot",
            "single_date_filter": None,
            "date_range_filter": None,
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "Y",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDL",
            "source_table_name": "HANA_DIM_CUSTOMER_ALM_DENORM",
            "export_base_dir": "exports",
            "extract_mode": "snapshot",
            "single_date_filter": None,
            "date_range_filter": None,
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "Y",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDL",
            "source_table_name": "HANA_DIM_PRODUCT",
            "export_base_dir": "exports",
            "extract_mode": "snapshot",
            "single_date_filter": None,
            "date_range_filter": None,
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "Y",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDL",
            "source_table_name": "HANA_DIM_PRODUCT_DENORM",
            "export_base_dir": "exports",
            "extract_mode": "snapshot",
            "single_date_filter": None,
            "date_range_filter": None,
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "Y",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDL",
            "source_table_name": "HANA_DIM_PRODUCT_MANAGER",
            "export_base_dir": "exports",
            "extract_mode": "snapshot",
            "single_date_filter": None,
            "date_range_filter": None,
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "Y",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDL",
            "source_table_name": "HANA_DIM_STORE",
            "export_base_dir": "exports",
            "extract_mode": "snapshot",
            "single_date_filter": None,
            "date_range_filter": None,
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "Y",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDL",
            "source_table_name": "HANA_DIM_CUSTOMER_DENORM",
            "export_base_dir": "exports",
            "extract_mode": "snapshot",
            "single_date_filter": None,
            "date_range_filter": None,
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "Y",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDL",
            "source_table_name": "HANA_DIM_TIME_PERIODS",
            "export_base_dir": "exports",
            "extract_mode": "snapshot",
            "single_date_filter": None,
            "date_range_filter": None,
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "N",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDL",
            "source_table_name": "HANA_DIM_EMPLOYEE",
            "export_base_dir": "exports",
            "extract_mode": "snapshot",
            "single_date_filter": None,
            "date_range_filter": None,
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "Y",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDL",
            "source_table_name": "HANA_DIM_PRODUCT_ALM_DENORM",
            "export_base_dir": "exports",
            "extract_mode": "snapshot",
            "single_date_filter": None,
            "date_range_filter": None,
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "Y",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDL",
            "source_table_name": "HANA_DIM_PRODUCT_CAT_DENORM",
            "export_base_dir": "exports",
            "extract_mode": "snapshot",
            "single_date_filter": None,
            "date_range_filter": None,
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "Y",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDL",
            "source_table_name": "HANA_DIM_SUPPLIER_STOCK_CONTROLLER",
            "export_base_dir": "exports",
            "extract_mode": "snapshot",
            "single_date_filter": None,
            "date_range_filter": None,
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "Y",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDL",
            "source_table_name": "HANA_DIM_WAREHOUSE_JOB",
            "export_base_dir": "exports",
            "extract_mode": "snapshot",
            "single_date_filter": None,
            "date_range_filter": None,
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "Y",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDL",
            "source_table_name": "MAN_REF_CATEGORY_SPLIT",
            "export_base_dir": "exports",
            "extract_mode": "snapshot",
            "single_date_filter": None,
            "date_range_filter": None,
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "Y",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDL",
            "source_table_name": "HANA_DIM_CORPORATE_BRAND",
            "export_base_dir": "exports",
            "extract_mode": "snapshot",
            "single_date_filter": None,
            "date_range_filter": None,
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "Y",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDL",
            "source_table_name": "HANA_DIM_PMG_CD",
            "export_base_dir": "exports",
            "extract_mode": "snapshot",
            "single_date_filter": None,
            "date_range_filter": None,
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "Y",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
            {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDL",
            "source_table_name": "HANA_REF_PRODUCT_BRANCH",
            "export_base_dir": "exports",
            "extract_mode": "snapshot",
            "single_date_filter": None,
            "date_range_filter": None,
            "custom_select_sql": None,
            "execution_group": 2,
            "active_yn": "Y",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDL",
            "source_table_name": "HANA_REF_SUPPLIER",
            "export_base_dir": "exports",
            "extract_mode": "snapshot",
            "single_date_filter": None,
            "date_range_filter": None,
            "custom_select_sql": None,
            "execution_group": 2,
            "active_yn": "Y",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDL",
            "source_table_name": "MAN_ALM_PRODUCT",
            "export_base_dir": "exports",
            "extract_mode": "snapshot",
            "single_date_filter": None,
            "date_range_filter": None,
            "custom_select_sql": None,
            "execution_group": 2,
            "active_yn": "Y",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDL",
            "source_table_name": "MAN_IRI_SUPPLIER_MAPPING_TABLE",
            "export_base_dir": "exports",
            "extract_mode": "snapshot",
            "single_date_filter": None,
            "date_range_filter": None,
            "custom_select_sql": None,
            "execution_group": 2,
            "active_yn": "Y",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDL",
            "source_table_name": "MAN_STICKS_RETAIL_MAPPING",
            "export_base_dir": "exports",
            "extract_mode": "snapshot",
            "single_date_filter": None,
            "date_range_filter": None,
            "custom_select_sql": None,
            "execution_group": 2,
            "active_yn": "Y",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDL",
            "source_table_name": "MAN_POA_SALES",
            "export_base_dir": "exports",
            "extract_mode": "snapshot",
            "single_date_filter": None,
            "date_range_filter": None,
            "custom_select_sql": None,
            "execution_group": 2,
            "active_yn": "Y",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
    ]
    
    # Define schema for the table
    schema = StructType([
        StructField("synapse_connection_name", StringType(), False),
        StructField("source_schema_name", StringType(), False),
        StructField("source_table_name", StringType(), False),
        StructField("export_base_dir", StringType(), True),
        StructField("extract_mode", StringType(), False),
        StructField("single_date_filter", StringType(), True),
        StructField("date_range_filter", StringType(), True),
        StructField("custom_select_sql", StringType(), True),
        StructField("execution_group", IntegerType(), False),
        StructField("active_yn", StringType(), False),
        # Pipeline/datasource now inferred from varlib; keep nullable in config
        StructField("synapse_sync_fabric_pipeline_id", StringType(), True),
        StructField("synapse_datasource_name", StringType(), True),
        StructField("synapse_datasource_location", StringType(), True)
    ])
    
    df = target_lakehouse.spark.createDataFrame(data, schema)
    
    target_lakehouse.write_to_table(
        df=df,
        table_name="synapse_extract_objects",
        mode="append"
    )
    
    

du.run_once(script_to_execute, "001_EDL_insert","09324c4a0826")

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

guid="bba10f019f51"
object_name = "002_EDL_MDATA_insert"

def script_to_execute():
    # Schema: EDL_MDATA
    
    data = [
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDL_MDATA",
            "source_table_name": "RS_SITE",
            "export_base_dir": "exports",
            "extract_mode": "incremental",
            "single_date_filter": "WHERE CreatedTimestamp >= '@date' AND CreatedTimestamp < DATEADD(DAY, 1, '@date')",
            "date_range_filter": "WHERE CreatedTimestamp >= '@start_date' AND CreatedTimestamp < DATEADD(DAY, 1, '@end_date')",
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "N",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDL_MDATA",
            "source_table_name": "RS_TENDER",
            "export_base_dir": "exports",
            "extract_mode": "incremental",
            "single_date_filter": "WHERE CreatedDate >= '@date' AND CreatedDate < DATEADD(DAY, 1, '@date')",
            "date_range_filter": "WHERE CreatedDate >= '@start_date' AND CreatedDate < DATEADD(DAY, 1, '@end_date')",
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "N",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDL_MDATA",
            "source_table_name": "STIBO_SupplierItem",
            "export_base_dir": "exports",
            "extract_mode": "snapshot",
            "single_date_filter": None,
            "date_range_filter": None,
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "Y",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        }
    ]
    
    # Define schema for the table
    schema = StructType([
        StructField("synapse_connection_name", StringType(), False),
        StructField("source_schema_name", StringType(), False),
        StructField("source_table_name", StringType(), False),
        StructField("export_base_dir", StringType(), True),
        StructField("extract_mode", StringType(), False),
        StructField("single_date_filter", StringType(), True),
        StructField("date_range_filter", StringType(), True),
        StructField("custom_select_sql", StringType(), True),
        StructField("execution_group", IntegerType(), False),
        StructField("active_yn", StringType(), False),
        # Pipeline/datasource now inferred from varlib; keep nullable in config
        StructField("synapse_sync_fabric_pipeline_id", StringType(), True),
        StructField("synapse_datasource_name", StringType(), True),
        StructField("synapse_datasource_location", StringType(), True)
    ])
    
    df = target_lakehouse.spark.createDataFrame(data, schema)
    
    target_lakehouse.write_to_table(
        df=df,
        table_name="synapse_extract_objects",
        mode="append"
    )
    

du.run_once(script_to_execute, "002_EDL_MDATA_insert","bba10f019f51")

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

guid="04525972ac8f"
object_name = "003_EDW_insert"

def script_to_execute():
    # Schema: EDW
    
    data = [
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDW",
            "source_table_name": "HANA_FCT_INVENTORYOPN_CODEDATE_INT",
            "export_base_dir": "exports",
            "extract_mode": "snapshot",
            "single_date_filter": None,
            "date_range_filter": None,
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "N",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDW",
            "source_table_name": "FCT_MAN_POA_SALES",
            "export_base_dir": "exports",
            "extract_mode": "snapshot",
            "single_date_filter": None,
            "date_range_filter": None,
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "N",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDW",
            "source_table_name": "ALM_DW_FCT_DAILY_FORECAST_ALLOC",
            "export_base_dir": "exports",
            "extract_mode": "incremental",
            "single_date_filter": "WHERE CREATED_DT >= '@date' AND CREATED_DT < DATEADD(DAY, 1, '@date')",
            "date_range_filter": "WHERE CREATED_DT >= '@start_date' AND CREATED_DT < DATEADD(DAY, 1, '@end_date')",
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "Y",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDW",
            "source_table_name": "ALM_DW_FCT_DAILY_BUDGET_ALLOC",
            "export_base_dir": "exports",
            "extract_mode": "incremental",
            "single_date_filter": "WHERE CREATED_DT >= '@date' AND CREATED_DT < DATEADD(DAY, 1, '@date')",
            "date_range_filter": "WHERE CREATED_DT >= '@start_date' AND CREATED_DT < DATEADD(DAY, 1, '@end_date')",
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "Y",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDW",
            "source_table_name": "DIM_TIME_INTELLIGENCE_GROUP_V",
            "export_base_dir": "exports",
            "extract_mode": "snapshot",
            "single_date_filter": None,
            "date_range_filter": None,
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "N",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDW",
            "source_table_name": "FCT_AGG_BUDGET_FOOD",
            "export_base_dir": "exports",
            "extract_mode": "snapshot",
            "single_date_filter": None,
            "date_range_filter": None,
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "Y",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDW",
            "source_table_name": "DIM_BRANCH_V",
            "export_base_dir": "exports",
            "extract_mode": "snapshot",
            "single_date_filter": None,
            "date_range_filter": None,
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "N",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDW",
            "source_table_name": "DIM_DATE_V",
            "export_base_dir": "exports",
            "extract_mode": "snapshot",
            "single_date_filter": None,
            "date_range_filter": None,
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "N",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDW",
            "source_table_name": "DIM_PRODUCT_V",
            "export_base_dir": "exports",
            "extract_mode": "snapshot",
            "single_date_filter": None,
            "date_range_filter": None,
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "N",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDW",
            "source_table_name": "DIM_SUPPLIER_V",
            "export_base_dir": "exports",
            "extract_mode": "snapshot",
            "single_date_filter": None,
            "date_range_filter": None,
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "N",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
    ]
    
    # Define schema for the table
    schema = StructType([
        StructField("synapse_connection_name", StringType(), False),
        StructField("source_schema_name", StringType(), False),
        StructField("source_table_name", StringType(), False),
        StructField("export_base_dir", StringType(), True),
        StructField("extract_mode", StringType(), False),
        StructField("single_date_filter", StringType(), True),
        StructField("date_range_filter", StringType(), True),
        StructField("custom_select_sql", StringType(), True),
        StructField("execution_group", IntegerType(), False),
        StructField("active_yn", StringType(), False),
        # Pipeline/datasource now inferred from varlib; keep nullable in config
        StructField("synapse_sync_fabric_pipeline_id", StringType(), True),
        StructField("synapse_datasource_name", StringType(), True),
        StructField("synapse_datasource_location", StringType(), True)
    ])
    
    df = target_lakehouse.spark.createDataFrame(data, schema)
    
    target_lakehouse.write_to_table(
        df=df,
        table_name="synapse_extract_objects",
        mode="append"
    )
    

du.run_once(script_to_execute, "003_EDW_insert","04525972ac8f")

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

guid="5d1b9ad0ba0d"
object_name = "004_EDW_MODEL_insert"

def script_to_execute():
    # Schema: EDW_MODEL
    
    data = [
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDW_MODEL",
            "source_table_name": "BY_FCT_FcstSpecs",
            "export_base_dir": "exports",
            "extract_mode": "incremental",
            "single_date_filter": "WHERE UpdatedDt >= '@date' AND UpdatedDt < DATEADD(DAY, 1, '@date')",
            "date_range_filter": "WHERE UpdatedDt >= '@start_date' AND UpdatedDt < DATEADD(DAY, 1, '@end_date')",
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "Y",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDW_MODEL",
            "source_table_name": "BY_FCT_FcstPerfStatic",
            "export_base_dir": "exports",
            "extract_mode": "incremental",
            "single_date_filter": "WHERE UpdatedDt >= '@date' AND UpdatedDt < DATEADD(DAY, 1, '@date')",
            "date_range_filter": "WHERE UpdatedDt >= '@start_date' AND UpdatedDt < DATEADD(DAY, 1, '@end_date')",
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "Y",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDW_MODEL",
            "source_table_name": "BY_FCT_OrderSkuDCToDC",
            "export_base_dir": "exports",
            "extract_mode": "incremental",
            "single_date_filter": "WHERE UpdatedDt >= '@date' AND UpdatedDt < DATEADD(DAY, 1, '@date')",
            "date_range_filter": "WHERE UpdatedDt >= '@start_date' AND UpdatedDt < DATEADD(DAY, 1, '@end_date')",
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "Y",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDW_MODEL",
            "source_table_name": "BY_FCT_OrderSkuSupplierToDC",
            "export_base_dir": "exports",
            "extract_mode": "incremental",
            "single_date_filter": "WHERE UpdatedDt >= '@date' AND UpdatedDt < DATEADD(DAY, 1, '@date')",
            "date_range_filter": "WHERE UpdatedDt >= '@start_date' AND UpdatedDt < DATEADD(DAY, 1, '@end_date')",
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "Y",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDW_MODEL",
            "source_table_name": "BY_FCT_SkuSpecifications",
            "export_base_dir": "exports",
            "extract_mode": "incremental",
            "single_date_filter": "WHERE UpdatedDt >= '@date' AND UpdatedDt < DATEADD(DAY, 1, '@date')",
            "date_range_filter": "WHERE UpdatedDt >= '@start_date' AND UpdatedDt < DATEADD(DAY, 1, '@end_date')",
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "Y",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDW_MODEL",
            "source_table_name": "BY_FCT_SourcingSpecifications",
            "export_base_dir": "exports",
            "extract_mode": "incremental",
            "single_date_filter": "WHERE UpdatedDt >= '@date' AND UpdatedDt < DATEADD(DAY, 1, '@date')",
            "date_range_filter": "WHERE UpdatedDt >= '@start_date' AND UpdatedDt < DATEADD(DAY, 1, '@end_date')",
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "Y",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDW_MODEL",
            "source_table_name": "BY_FCT_SkuProjections_Daily",
            "export_base_dir": "exports",
            "extract_mode": "incremental",
            "single_date_filter": "WHERE UpdatedDt >= '@date' AND UpdatedDt < DATEADD(DAY, 1, '@date')",
            "date_range_filter": "WHERE UpdatedDt >= '@start_date' AND UpdatedDt < DATEADD(DAY, 1, '@end_date')",
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "Y",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDW_MODEL",
            "source_table_name": "BY_FCT_SkuProjections_Weekly",
            "export_base_dir": "exports",
            "extract_mode": "incremental",
            "single_date_filter": "WHERE UpdatedDt >= '@date' AND UpdatedDt < DATEADD(DAY, 1, '@date')",
            "date_range_filter": "WHERE UpdatedDt >= '@start_date' AND UpdatedDt < DATEADD(DAY, 1, '@end_date')",
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "Y",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDW_MODEL",
            "source_table_name": "SF_DIM_STORE",
            "export_base_dir": "exports",
            "extract_mode": "snapshot",
            "single_date_filter": None,
            "date_range_filter": None,
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "Y",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDW_MODEL",
            "source_table_name": "SF_DIM_Member",
            "export_base_dir": "exports",
            "extract_mode": "snapshot",
            "single_date_filter": None,
            "date_range_filter": None,
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "Y",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDW_MODEL",
            "source_table_name": "SF_DIM_PricebookEntry",
            "export_base_dir": "exports",
            "extract_mode": "snapshot",
            "single_date_filter": None,
            "date_range_filter": None,
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "Y",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDW_MODEL",
            "source_table_name": "SF_DIM_Product",
            "export_base_dir": "exports",
            "extract_mode": "snapshot",
            "single_date_filter": None,
            "date_range_filter": None,
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "Y",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDW_MODEL",
            "source_table_name": "SF_DIM_Supplier",
            "export_base_dir": "exports",
            "extract_mode": "snapshot",
            "single_date_filter": None,
            "date_range_filter": None,
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "Y",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDW_MODEL",
            "source_table_name": "SF_FCT_Loyalty",
            "export_base_dir": "exports",
            "extract_mode": "incremental",
            "single_date_filter": "WHERE UpdatedDate >= '@date' AND UpdatedDate < DATEADD(DAY, 1, '@date')",
            "date_range_filter": "WHERE UpdatedDate >= '@start_date' AND UpdatedDate < DATEADD(DAY, 1, '@end_date')",
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "Y",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "EDW_MODEL",
            "source_table_name": "SF_FCT_OrderItem",
            "export_base_dir": "exports",
            "extract_mode": "incremental",
            "single_date_filter": "WHERE UpdatedDate >= '@date' AND UpdatedDate < DATEADD(DAY, 1, '@date')",
            "date_range_filter": "WHERE UpdatedDate >= '@start_date' AND UpdatedDate < DATEADD(DAY, 1, '@end_date')",
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "Y",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
    ]
    
    # Define schema for the table
    schema = StructType([
        StructField("synapse_connection_name", StringType(), False),
        StructField("source_schema_name", StringType(), False),
        StructField("source_table_name", StringType(), False),
        StructField("export_base_dir", StringType(), True),
        StructField("extract_mode", StringType(), False),
        StructField("single_date_filter", StringType(), True),
        StructField("date_range_filter", StringType(), True),
        StructField("custom_select_sql", StringType(), True),
        StructField("execution_group", IntegerType(), False),
        StructField("active_yn", StringType(), False),
        # Pipeline/datasource now inferred from varlib; keep nullable in config
        StructField("synapse_sync_fabric_pipeline_id", StringType(), True),
        StructField("synapse_datasource_name", StringType(), True),
        StructField("synapse_datasource_location", StringType(), True)
    ])
    
    df = target_lakehouse.spark.createDataFrame(data, schema)
    
    target_lakehouse.write_to_table(
        df=df,
        table_name="synapse_extract_objects",
        mode="append"
    )
    
    

du.run_once(script_to_execute, "004_EDW_MODEL_insert","5d1b9ad0ba0d")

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

guid="30959b75d264"
object_name = "005_FOOD_DW_insert"

def script_to_execute():
    # Schema: FOOD_DW
    
    data = [
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "FOOD_DW",
            "source_table_name": "FCT_AGG_REBATES_BXFR_MV",
            "export_base_dir": "exports",
            "extract_mode": "snapshot",
            "single_date_filter": None,
            "date_range_filter": None,
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "N",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "FOOD_DW",
            "source_table_name": "FCT_AGG_MIPS_WKLY",
            "export_base_dir": "exports",
            "extract_mode": "snapshot",
            "single_date_filter": None,
            "date_range_filter": None,
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "N",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "FOOD_DW",
            "source_table_name": "FCT_AGG_PM_REBATE_WKLY_MV",
            "export_base_dir": "exports",
            "extract_mode": "snapshot",
            "single_date_filter": None,
            "date_range_filter": None,
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "N",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "FOOD_DW",
            "source_table_name": "FCT_FOOD_SALES_ALLOWANCE_DAILY_V",
            "export_base_dir": "exports",
            "extract_mode": "incremental",
            "single_date_filter": "WHERE DATE_SK = CAST(REPLACE('@date', '-', '') AS bigint)",
            "date_range_filter": "WHERE DATE_SK BETWEEN CAST(REPLACE('@start_date', '-', '') AS bigint) AND CAST(REPLACE('@end_date', '-', '') AS bigint)",
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "N",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "FOOD_DW",
            "source_table_name": "FCT_FOOD_SALES_CT_DAILY_V",
            "export_base_dir": "exports",
            "extract_mode": "incremental",
            "single_date_filter": "WHERE DATE_SK = CAST(REPLACE('@date', '-', '') AS bigint)",
            "date_range_filter": "WHERE DATE_SK BETWEEN CAST(REPLACE('@start_date', '-', '') AS bigint) AND CAST(REPLACE('@end_date', '-', '') AS bigint)",
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "N",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "FOOD_DW",
            "source_table_name": "FCT_FOOD_SALES_EXT_CLAIM_DAILY_V",
            "export_base_dir": "exports",
            "extract_mode": "incremental",
            "single_date_filter": "WHERE DATE_SK = CAST(REPLACE('@date', '-', '') AS bigint)",
            "date_range_filter": "WHERE DATE_SK BETWEEN CAST(REPLACE('@start_date', '-', '') AS bigint) AND CAST(REPLACE('@end_date', '-', '') AS bigint)",
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "N",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "FOOD_DW",
            "source_table_name": "FCT_FOOD_SALES_FEES_DAILY_V",
            "export_base_dir": "exports",
            "extract_mode": "incremental",
            "single_date_filter": "WHERE DATE_SK = CAST(REPLACE('@date', '-', '') AS bigint)",
            "date_range_filter": "WHERE DATE_SK BETWEEN CAST(REPLACE('@start_date', '-', '') AS bigint) AND CAST(REPLACE('@end_date', '-', '') AS bigint)",
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "N",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "FOOD_DW",
            "source_table_name": "DIM_FOOD_PRODUCT_DETAIL_V",
            "export_base_dir": "exports",
            "extract_mode": "snapshot",
            "single_date_filter": None,
            "date_range_filter": None,
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "N",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "FOOD_DW",
            "source_table_name": "DIM_PRODUCT_CATEGORY",
            "export_base_dir": "exports",
            "extract_mode": "snapshot",
            "single_date_filter": None,
            "date_range_filter": None,
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "Y",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "FOOD_DW",
            "source_table_name": "DIM_STORE_V",
            "export_base_dir": "exports",
            "extract_mode": "snapshot",
            "single_date_filter": None,
            "date_range_filter": None,
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "N",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "FOOD_DW",
            "source_table_name": "FCT_FOOD_SALES_BUDGET_V",
            "export_base_dir": "exports",
            "extract_mode": "snapshot",
            "single_date_filter": None,
            "date_range_filter": None,
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "N",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "FOOD_DW",
            "source_table_name": "REF_PE_K49_PRODUCT_GRADE_V",
            "export_base_dir": "exports",
            "extract_mode": "snapshot",
            "single_date_filter": None,
            "date_range_filter": None,
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "N",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "FOOD_DW",
            "source_table_name": "DIM_CUSTOMER_V",
            "export_base_dir": "exports",
            "extract_mode": "snapshot",
            "single_date_filter": None,
            "date_range_filter": None,
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "N",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "FOOD_DW",
            "source_table_name": "DIM_FOOD_PRODUCT_CATEGORY_V",
            "export_base_dir": "exports",
            "extract_mode": "snapshot",
            "single_date_filter": None,
            "date_range_filter": None,
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "N",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
            {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "FOOD_DW",
            "source_table_name": "SPL_MISSING_PRICING_COND",
            "export_base_dir": "exports",
            "extract_mode": "snapshot",
            "single_date_filter": None,
            "date_range_filter": None,
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "Y",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "FOOD_DW",
            "source_table_name": "FCT_AGG_PCOND_FIN_MTHLY",
            "export_base_dir": "exports",
            "extract_mode": "incremental",
            "single_date_filter": "WHERE DATE_SK = CAST(REPLACE('@date', '-', '') AS bigint)",
            "date_range_filter": "WHERE DATE_SK BETWEEN CAST(REPLACE('@start_date', '-', '') AS bigint) AND CAST(REPLACE('@end_date', '-', '') AS bigint)",
            "custom_select_sql": None,
            "execution_group": 2,
            "active_yn": "Y",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
    ]
    
    # Define schema for the table
    schema = StructType([
        StructField("synapse_connection_name", StringType(), False),
        StructField("source_schema_name", StringType(), False),
        StructField("source_table_name", StringType(), False),
        StructField("export_base_dir", StringType(), True),
        StructField("extract_mode", StringType(), False),
        StructField("single_date_filter", StringType(), True),
        StructField("date_range_filter", StringType(), True),
        StructField("custom_select_sql", StringType(), True),
        StructField("execution_group", IntegerType(), False),
        StructField("active_yn", StringType(), False),
        # Pipeline/datasource now inferred from varlib; keep nullable in config
        StructField("synapse_sync_fabric_pipeline_id", StringType(), True),
        StructField("synapse_datasource_name", StringType(), True),
        StructField("synapse_datasource_location", StringType(), True)
    ])
    
    df = target_lakehouse.spark.createDataFrame(data, schema)
    
    target_lakehouse.write_to_table(
        df=df,
        table_name="synapse_extract_objects",
        mode="append"
    )
    

du.run_once(script_to_execute, "005_FOOD_DW_insert","30959b75d264")

def script_to_execute():
    print("Script block is empty. No action taken.")



# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 📄 Cell for 006_LOGISTICS_insert.py

# CELL ********************

guid="69f546fb1020"
object_name = "006_LOGISTICS_insert"

def script_to_execute():
    # Schema: LOGISTICS
    
    data = [
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "LOGISTICS",
            "source_table_name": "FCT_CONSOLIDATED_EVENTS_COMPLIANCE",
            "export_base_dir": "exports",
            "extract_mode": "incremental",
            "single_date_filter": "WHERE UPDATED_DT >= '@date' AND UPDATED_DT < DATEADD(DAY, 1, '@date')",
            "date_range_filter": "WHERE UPDATED_DT >= '@start_date' AND UPDATED_DT < DATEADD(DAY, 1, '@end_date')",
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "N",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
    ]
    
    # Define schema for the table
    schema = StructType([
        StructField("synapse_connection_name", StringType(), False),
        StructField("source_schema_name", StringType(), False),
        StructField("source_table_name", StringType(), False),
        StructField("export_base_dir", StringType(), True),
        StructField("extract_mode", StringType(), False),
        StructField("single_date_filter", StringType(), True),
        StructField("date_range_filter", StringType(), True),
        StructField("custom_select_sql", StringType(), True),
        StructField("execution_group", IntegerType(), False),
        StructField("active_yn", StringType(), False),
        # Pipeline/datasource now inferred from varlib; keep nullable in config
        StructField("synapse_sync_fabric_pipeline_id", StringType(), True),
        StructField("synapse_datasource_name", StringType(), True),
        StructField("synapse_datasource_location", StringType(), True)
    ])
    
    df = target_lakehouse.spark.createDataFrame(data, schema)
    
    target_lakehouse.write_to_table(
        df=df,
        table_name="synapse_extract_objects",
        mode="append"
    )
    

du.run_once(script_to_execute, "006_LOGISTICS_insert","69f546fb1020")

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

guid="6dd893f5343f"
object_name = "007_REF_insert"

def script_to_execute():
    # Schema: REF
    
    data = [
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "REF",
            "source_table_name": "BY_ForecastCustomerGroup",
            "export_base_dir": "exports",
            "extract_mode": "snapshot",
            "single_date_filter": None,
            "date_range_filter": None,
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "Y",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "REF",
            "source_table_name": "BY_PortfolioMapping",
            "export_base_dir": "exports",
            "extract_mode": "snapshot",
            "single_date_filter": None,
            "date_range_filter": None,
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "Y",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "REF",
            "source_table_name": "BY_TeamMembers",
            "export_base_dir": "exports",
            "extract_mode": "snapshot",
            "single_date_filter": None,
            "date_range_filter": None,
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "Y",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "REF",
            "source_table_name": "BY_DCInboundCapacities",
            "export_base_dir": "exports",
            "extract_mode": "snapshot",
            "single_date_filter": None,
            "date_range_filter": None,
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "Y",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "REF",
            "source_table_name": "BY_LocationChamberStorageCapacities",
            "export_base_dir": "exports",
            "extract_mode": "snapshot",
            "single_date_filter": None,
            "date_range_filter": None,
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "Y",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "REF",
            "source_table_name": "BY_MediaType",
            "export_base_dir": "exports",
            "extract_mode": "snapshot",
            "single_date_filter": None,
            "date_range_filter": None,
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "Y",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "REF",
            "source_table_name": "SRC_PE_FFJITMBP_ITM_WHS_BAL",
            "export_base_dir": "exports",
            "extract_mode": "snapshot",
            "single_date_filter": None,
            "date_range_filter": None,
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "Y",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "REF",
            "source_table_name": "Ref_STIBO_CorporateItem",
            "export_base_dir": "exports",
            "extract_mode": "snapshot",
            "single_date_filter": None,
            "date_range_filter": None,
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "Y",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        },
        {
            "synapse_connection_name": "EIMUATG2LAKE",
            "source_schema_name": "REF",
            "source_table_name": "Ref_STIBO_LocationItem",
            "export_base_dir": "exports",
            "extract_mode": "snapshot",
            "single_date_filter": None,
            "date_range_filter": None,
            "custom_select_sql": None,
            "execution_group": 1,
            "active_yn": "Y",
            "synapse_sync_fabric_pipeline_id": None,
            "synapse_datasource_name": None,
            "synapse_datasource_location": None,
        }
    ]
    
    # Define schema for the table
    schema = StructType([
        StructField("synapse_connection_name", StringType(), False),
        StructField("source_schema_name", StringType(), False),
        StructField("source_table_name", StringType(), False),
        StructField("export_base_dir", StringType(), True),
        StructField("extract_mode", StringType(), False),
        StructField("single_date_filter", StringType(), True),
        StructField("date_range_filter", StringType(), True),
        StructField("custom_select_sql", StringType(), True),
        StructField("execution_group", IntegerType(), False),
        StructField("active_yn", StringType(), False),
        # Pipeline/datasource now inferred from varlib; keep nullable in config
        StructField("synapse_sync_fabric_pipeline_id", StringType(), True),
        StructField("synapse_datasource_name", StringType(), True),
        StructField("synapse_datasource_location", StringType(), True)
    ])
    
    df = target_lakehouse.spark.createDataFrame(data, schema)
    
    target_lakehouse.write_to_table(
        df=df,
        table_name="synapse_extract_objects",
        mode="append"
    )
    

du.run_once(script_to_execute, "007_REF_insert","6dd893f5343f")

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

