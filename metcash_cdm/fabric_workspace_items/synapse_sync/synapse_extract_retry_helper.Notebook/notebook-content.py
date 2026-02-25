# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark",
# META     "display_name": "Synapse PySpark"
# META   },
# META   "language_info": {
# META     "name": "python"
# META   }
# META }


# MARKDOWN ********************

# ## 『』Parameters

# PARAMETERS CELL ********************




# Default parameters for retry processing
MASTER_EXECUTION_ID = None     # Required: master_execution_id of the original run
MAX_RETRIES = 3                # Maximum retry attempts per failed extraction
MAX_CONCURRENCY = 5            # Concurrency for retry operations
STATUS_FILTER = ["Failed", "Cancelled", "Timeout"]  # Statuses to consider for retry



# METADATA ********************

# META {
# META   "language": "python"
# META }
# MARKDOWN ********************

# Add markdown content here

# ## Synapse Extract Retry Helper

# CELL ********************


# **Synapse Extract Retry Helper**
# 
# ## Overview
# 
# The Retry Helper provides retry functionality for failed Synapse extractions. This notebook:
# 
# 1. **Intelligent Retry** - Identifies and retries failed extractions with exponential backoff
# 2. **Selective Processing** - Can target specific execution IDs or time windows
# 3. **Enhanced Error Analysis** - Provides detailed failure analysis and retry recommendations
# 4. **Configurable Attempts** - Supports multiple retry attempts with incremental delay
# 
# The process uses enhanced retry mechanisms with jitter and concurrent write detection.





# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 📦 Load Python Libraries and Initialize Environment

# CELL ********************

# Upgrade semantic-link to latest version to support SPN authentication
!pip install -U semantic-link

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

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

# ## Load configuration

# CELL ********************

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 🔧 Load Configuration and Initialize Utilities

# CELL ********************


if run_mode == "local":
    from ingen_fab.python_libs.common.config_utils import get_configs_as_object, ConfigsObject
    from ingen_fab.python_libs.pyspark.lakehouse_utils import lakehouse_utils
    
    from ingen_fab.python_libs.pyspark.notebook_utils_abstraction import NotebookUtilsFactory
    notebookutils = NotebookUtilsFactory.get_instance()
else:
    files_to_load = [
        "ingen_fab/python_libs/common/config_utils.py",
        "ingen_fab/python_libs/pyspark/lakehouse_utils.py",
        
        "ingen_fab/python_libs/pyspark/notebook_utils_abstraction.py"
    ]
    load_python_modules_from_path(mount_path, files_to_load)


# Initialize configuration
configs: ConfigsObject = get_configs_as_object()





# METADATA ********************

# META {
# META   "language": "python"
# META }
# MARKDOWN ********************

# Add markdown content here

# ## Import libraries

# CELL ********************


from ingen_fab.python_libs.pyspark.synapse_orchestrator import SynapseOrchestrator
from ingen_fab.python_libs.pyspark.synapse_extract_utils import SynapseExtractUtils

import asyncio
import json
import logging
import uuid
import time
import random
from datetime import datetime, timedelta, timezone
from typing import Dict, List, Optional, Any
from types import SimpleNamespace

import nest_asyncio
import numpy as np
from delta.tables import DeltaTable
import sempy.fabric as fabric
from sempy.fabric.exceptions import FabricHTTPException, WorkspaceNotFoundException
import pyspark.sql.functions as F
from pyspark.sql.types import *



# METADATA ********************

# META {
# META   "language": "python"
# META }
# MARKDOWN ********************

# Add markdown content here

# ## Configure logging

# CELL ********************


# Configure logging for retry processing tracking
logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')
logger = logging.getLogger(__name__)

# Apply nest_asyncio for Jupyter compatibility
nest_asyncio.apply()



# METADATA ********************

# META {
# META   "language": "python"
# META }
# MARKDOWN ********************

# Add markdown content here

# ## Define constants

# CELL ********************


# Inject Fabric variables from Variable Library value set
SYNAPSE_DATASOURCE_NAME = "{{varlib:synapse_datasource_name}}"
SYNAPSE_DATASOURCE_LOCATION = "{{varlib:synapse_datasource_location}}"
SYNAPSE_EXTERNAL_TABLE_SCHEMA = "{{varlib:synapse_external_table_schema}}"
FABRIC_WORKSPACE_ID = "{{varlib:fabric_deployment_workspace_id}}"
FABRIC_LAKEHOUSE_ID = "{{varlib:config_lakehouse_id}}"
FABRIC_ENVIRONMENT = "{{varlib:fabric_environment}}"
PIPELINE_NAME = "{{varlib:synapse_sync_fabric_pipeline_name}}"

# Resolve pipeline ID by name
try:
    FABRIC_PIPELINE_ID = SynapseOrchestrator.resolve_pipeline_id_by_name(
        FABRIC_WORKSPACE_ID,
        PIPELINE_NAME,
    )
except Exception as e:
    raise RuntimeError(f"Cannot proceed without valid pipeline ID: {e}") from e

# Generate retry master execution ID
retry_master_execution_id = str(uuid.uuid4())

TRIGGER_TYPE = "Manual-Retry"



# METADATA ********************

# META {
# META   "language": "python"
# META }
# MARKDOWN ********************

# Add markdown content here

# ## Initialise utilities

# CELL ********************


lakehouse = lakehouse_utils(
    target_workspace_id=FABRIC_WORKSPACE_ID, 
    target_lakehouse_id=FABRIC_LAKEHOUSE_ID,
    spark=spark
)

# Initialise orchestrator and extract utils
orchestrator = SynapseOrchestrator(lakehouse=lakehouse)
extract_utils = SynapseExtractUtils(lakehouse=lakehouse)

logger.info(f"Loaded configuration for environment: {FABRIC_ENVIRONMENT}")
logger.info(f"Using datasource: {SYNAPSE_DATASOURCE_NAME}")



# METADATA ********************

# META {
# META   "language": "python"
# META }
# MARKDOWN ********************

# Add markdown content here

# ## Identify incomplete extractions

# CELL ********************


logger.info(f"RETRY HELPER MODE - Retry Master Execution ID: {retry_master_execution_id}")
logger.info(f"Target Master Execution ID: {MASTER_EXECUTION_ID or 'Not provided'}")
logger.info(f"Max Retry Attempts: {MAX_RETRIES}")
logger.info(f"Max Concurrency: {MAX_CONCURRENCY}")

# Validate required parameter
if not MASTER_EXECUTION_ID:
    raise ValueError("MASTER_EXECUTION_ID is required for retry processing")

# Get original master parameters so retry logs match the original
ORIGINAL_MASTER_EXECUTION_PARAMETERS = extract_utils.get_master_execution_parameters(MASTER_EXECUTION_ID)

# Get candidate extractions using enhanced utils
incomplete_extractions = extract_utils.get_incomplete_extracts(
    master_execution_id=MASTER_EXECUTION_ID,
    status_filter=STATUS_FILTER
)

if not incomplete_extractions:
    logger.info("No failed extractions found matching the criteria")
    print("ℹ️  No failed extractions found")
    if MASTER_EXECUTION_ID:
        print(f"   - No failures found for Master Execution ID: {MASTER_EXECUTION_ID}")
    else:
        print(f"   - No failures found for execution ID: {MASTER_EXECUTION_ID}")
    print("\n✅ Nothing to retry!")
else:
    logger.info(f"Found {len(incomplete_extractions)} incomplete extractions for retry")
    logger.info(f"Found {len(incomplete_extractions)} candidate extractions for retry")



# METADATA ********************

# META {
# META   "language": "python"
# META }
# MARKDOWN ********************

# Add markdown content here

# ## Construct retry work items

# CELL ********************


if incomplete_extractions:
    # Convert failed extractions to work item dicts for retry
    retry_work_items = []
    for failure in incomplete_extractions:
        # Honour a true override only: keep custom_select_sql if it existed originally.
        # Otherwise, omit it and rely on partition_clause to mirror default behaviour.
        # Keep the custom SELECT only when it was explicitly set in the original run
        custom_select_sql = (failure.get("custom_select_sql") or "").strip()
        # Derive export_base_dir from original output_path to preserve paths
        export_base_dir = None
        try:
            original_output_path = (failure.get("output_path") or "").strip()
            if original_output_path:
                subdir_marker = "/incremental/" if "/incremental/" in original_output_path else (
                    "/snapshot/" if "/snapshot/" in original_output_path else None
                )
                if subdir_marker:
                    export_base_dir = original_output_path.split(subdir_marker, 1)[0]
        except Exception:
            export_base_dir = None
        # Attempt to preserve export path exactness by validating expected output_path
        # Normalise date fields to strings (align with daily driver behavior)
        _start_dt = failure.get("extract_start_dt")
        _end_dt = failure.get("extract_end_dt")
        retry_item = {
            "source_schema_name": failure.get("source_schema_name"),
            "source_table_name": failure.get("source_table_name"),
            "extract_mode": failure.get("extract_mode", "snapshot"),
            "execution_group": failure.get("execution_group", 1),
            "extract_start_dt": str(_start_dt) if _start_dt is not None else None,
            "extract_end_dt": str(_end_dt) if _end_dt is not None else None,
            # Preserve the original partition clause so default SELECTs match prior run
            "partition_clause": (failure.get("partition_clause") or ""),
            # Preserve export base dir when recoverable from output_path
            "export_base_dir": export_base_dir,
            "synapse_connection_name": None,
            "single_date_filter": None,
            "date_range_filter": None,
            # Provide pipeline id on the work item (varlib-derived)
            "synapse_sync_fabric_pipeline_id": failure.get("synapse_sync_fabric_pipeline_id") or FABRIC_PIPELINE_ID,
            # Prefer var-lib injected values
            "synapse_datasource_name": failure.get("synapse_datasource_name") or SYNAPSE_DATASOURCE_NAME,
            "synapse_datasource_location": failure.get("synapse_datasource_location") or SYNAPSE_DATASOURCE_LOCATION,
            "synapse_external_table_schema": failure.get("synapse_external_table_schema") or SYNAPSE_EXTERNAL_TABLE_SCHEMA,
            # Run-scoped metadata for logging
            "trigger_type": TRIGGER_TYPE,
            "master_execution_parameters": ORIGINAL_MASTER_EXECUTION_PARAMETERS,
        }
        if custom_select_sql:
            retry_item["custom_select_sql"] = custom_select_sql
        # Validate that the path we would generate matches the failure's path (best-effort)
        try:
            path_components = extract_utils.build_path_components(
                source_schema_name=retry_item["source_schema_name"],
                source_table_name=retry_item["source_table_name"],
                extract_mode=retry_item.get("extract_mode", "snapshot"),
                export_base_dir=retry_item.get("export_base_dir"),
                extract_start_dt=retry_item.get("extract_start_dt"),
                extract_end_dt=retry_item.get("extract_end_dt"),
            )
            expected_output_path = path_components.get("output_path")
            original_output_path = failure.get("output_path")
            if expected_output_path and original_output_path and expected_output_path != original_output_path:
                logger.warning(
                    f"Retry path differs from original: expected '{expected_output_path}', original '{original_output_path}'. "
                    "Proceeding with preserved export_base_dir."
                )
        except Exception:
            # Non-fatal; continue with retry_item as constructed
            pass
        retry_work_items.append(retry_item)
    logger.info(f"Prepared {len(retry_work_items)} work items for retry processing")
    
    # Display retry summary
    print(f"\n🔄 RETRY PROCESSING SUMMARY")
    print(f"   Total Candidate Extractions: {len(incomplete_extractions)}")
    print(f"   Work Items Prepared for Retry: {len(retry_work_items)}")
    print(f"   Max Retry Attempts per Item: {MAX_RETRIES}")
    print(f"   Retry Concurrency: {MAX_CONCURRENCY}")



# METADATA ********************

# META {
# META   "language": "python"
# META }
# MARKDOWN ********************

# Add markdown content here

# ## Orchestrate retry processing

# CELL ********************


if incomplete_extractions:
    # Pre-log retry payloads and map execution IDs (WorkItem carries all metadata)
    extraction_payloads = extract_utils.prepare_extract_payloads(
        work_items=retry_work_items,
        master_execution_id=retry_master_execution_id,
    )
    execution_id_map = extract_utils.bulk_insert_queued_extracts(extraction_payloads) if extraction_payloads else {}
    external_table_map = {}
    for r in (extraction_payloads or []):
        key = f"{r['source_schema_name']}.{r['source_table_name']}|{r.get('extract_start_dt') or ''}|{r.get('extract_end_dt') or ''}|{r.get('extract_mode') or ''}"
        external_table_map[key] = r.get('external_table')

   
    CONCURRENCY_LIMITER = asyncio.Semaphore(MAX_CONCURRENCY)

    async def process_extract_with_retry(work_item: dict, max_retries: int = MAX_RETRIES):
        wi = SimpleNamespace(
            source_schema_name=work_item["source_schema_name"],
            source_table_name=work_item["source_table_name"],
            extract_mode=work_item.get("extract_mode", "snapshot"),
            execution_group=work_item.get("execution_group", 1),
            extract_start_dt=work_item.get("extract_start_dt"),
            extract_end_dt=work_item.get("extract_end_dt"),
            partition_clause=work_item.get("partition_clause"),
            export_base_dir=work_item.get("export_base_dir"),
            # Pass through SQL and datasource details so CETAS matches original
            custom_select_sql=work_item.get("custom_select_sql"),
            synapse_datasource_name=work_item.get("synapse_datasource_name"),
            synapse_datasource_location=work_item.get("synapse_datasource_location"),
            synapse_sync_fabric_pipeline_id=work_item.get("synapse_sync_fabric_pipeline_id"),
        )
        attempt = 0
        last_error = None
        base_delay = 1.0
        max_backoff = 60.0
        while attempt < max_retries:
            attempt += 1
            # Look up execution_id by external_table derived from payload key
            key = f"{work_item['source_schema_name']}.{work_item['source_table_name']}|{work_item.get('extract_start_dt') or ''}|{work_item.get('extract_end_dt') or ''}|{work_item.get('extract_mode', 'snapshot')}"
            ext_tbl = external_table_map.get(key)
            execution_id = execution_id_map.get(ext_tbl) if ext_tbl else None
            success, error = await orchestrator.process_extract(
                wi,
                None,
                retry_master_execution_id,
                CONCURRENCY_LIMITER,
                synapse_sync_fabric_pipeline_id=FABRIC_PIPELINE_ID,
                workspace_id=FABRIC_WORKSPACE_ID,
                extract_utils=extract_utils,
                execution_id=execution_id,
            )
            if success:
                return True, None
            last_error = error
            # Exponential backoff with jitter
            delay = min(base_delay * (2 ** (attempt - 1)), max_backoff)
            # Jitter in [0, delay)
            delay = delay + random.uniform(0, delay)
            await asyncio.sleep(delay)
        return False, last_error

    async def run_retries():
        # Group by execution group
        groups = {}
        for item in retry_work_items:
            groups.setdefault(item.get("execution_group", 1), []).append(item)
        all_results = []
        for group in sorted(groups.keys()):
            items = groups[group]
            tasks = []
            for item in items:
                key = f"{item['source_schema_name']}.{item['source_table_name']}"
                # Execution id is looked up inside the retry function based on the external table mapping
                tasks.append(process_extract_with_retry(item, MAX_RETRIES))
            if tasks:
                results = await asyncio.gather(*tasks, return_exceptions=False)
                all_results.extend(results)
        total = len(all_results)
        successes = sum(1 for r in all_results if r[0])
        failed = total - successes
        rate = f"{(successes/total*100):.1f}%" if total else "N/A"
        return {
            "retry_master_execution_id": retry_master_execution_id,
            "total_tables": total,
            "successful_retries": successes,
            "failed_retries": failed,
            "success_rate": rate,
        }

    if extraction_payloads:
        logger.info("Starting retry processing")
        retry_summary = await run_retries()
        logger.info(f"RETRY SUMMARY - Master Execution ID: {retry_summary['retry_master_execution_id']}")
        logger.info(f"Total: {retry_summary['total_tables']}, Succeeded: {retry_summary['successful_retries']}, Failed: {retry_summary['failed_retries']}")
        logger.info(f"Success Rate: {retry_summary['success_rate']}")
    else:
        print("No retry payloads prepared.")
else:
    logger.info("No failed extractions to retry - nothing to do")
    print("\n✅ No retry processing needed!")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## ✔️ Exit notebook with result

# CELL ********************


notebookutils.mssparkutils.notebook.exit("success")



# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

