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



MASTER_EXECUTION_ID = None  # auto-UUID if None
MAX_CONCURRENCY = 15
INCLUDE_SNAPSHOTS = True  # include snapshot tables in the extraction
EXTRACTION_START_DATE = None  # string YYYY-MM-DD; defaults to current date - 4 days
EXTRACTION_END_DATE = None    # string YYYY-MM-DD; defaults to current date
BATCH_SIZE = 1 # number of days to process per work item
TABLE_NAMES = None  # space-separated list of tables to extract; if None or empty, all tables from config will be processed



# METADATA ********************

# META {
# META   "language": "python"
# META }
# MARKDOWN ********************

# Add markdown content here

# ## Synapse Extract Daily Driver

# CELL ********************


# **Synapse Extract Daily Driver**
# 
# ## Overview
# 
# The Synapse extraction process automates the extraction of data from Azure Synapse Analytics to Parquet files stored in ADLS. It supports two primary modes:
# 
# 1. **Daily Extraction** – Date-windowed incremental extracts, with snapshots for other objects
# 2. **Historical Extraction** – Processes specific tables/dates via JSON input
# 
# The process leverages Microsoft Fabric's REST API to trigger pipelines that execute CETAS (CREATE EXTERNAL TABLE AS SELECT) operations in Synapse.
# 
# ## Architecture
# 
# ### Key Components
# - Driver Notebook (this notebook): Main orchestration
# - Configuration table: `synapse_extract_objects`
# - Fabric Pipeline: Executes CETAS operations
# - Retry Helper: `synapse_extract_retry_helper`
# 
# ## Extraction Process
# 1. Initialisation: load env, initialise utilities and parameters
# 2. Work Item Construction: from config (daily) or JSON (historical)
# 3. Payload Preparation: script content, paths, pipeline parameters
# 4. Orchestration: pre-log queued, process groups with bounded concurrency
# 5. Monitoring & Logging: update states, poll pipelines, record metrics
# 6. Summary: success/failure counts and details
# 
# ## Extraction Modes
# 
# ### Incremental Mode
# Uses date filters and writes to: `exports/incremental/{SCHEMA}_{OBJECT}/YYYY/MM/DD/`
# 
# ### Snapshot Mode
# Full extract, writes to: `exports/snapshot/{SCHEMA}_{OBJECT}/`
# 
# ## Execution Groups
# Control extraction order; groups run sequentially, items within a group can run in parallel.
# 
# ## Error Handling
# Retries with jitter, detailed logging, and a retry helper notebook for incomplete runs.
# 
# ## Monitoring and Troubleshooting
# 
# ### Log Table Queries
# Example:
#   select * from synapse_extract_run_log where master_execution_id = '<id>'
# 
# ### Retry Process
# Use `synapse_extract_retry_helper` with a prior master_execution_id to reprocess incomplete items.
# 
# ## Performance Considerations
# Tune `MAX_CONCURRENCY`, group related tables, and optionally exclude snapshots during historical runs.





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


import asyncio
import nest_asyncio
import json
import logging
import uuid
import time
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from typing import Dict, List, Tuple, Optional, Any

import numpy as np
import pyarrow as pa
from delta.tables import DeltaTable

import pyspark.sql.functions as F
from pyspark.sql.types import *

from ingen_fab.python_libs.pyspark.synapse_orchestrator import SynapseOrchestrator
from ingen_fab.python_libs.pyspark.synapse_extract_utils import SynapseExtractUtils

import sempy.fabric as fabric
from sempy.fabric.exceptions import FabricHTTPException, WorkspaceNotFoundException



# METADATA ********************

# META {
# META   "language": "python"
# META }
# MARKDOWN ********************

# Add markdown content here

# ## Configure logging

# CELL ********************

logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')
logger = logging.getLogger(__name__)

nest_asyncio.apply()



# METADATA ********************

# META {
# META   "language": "python"
# META }
# MARKDOWN ********************

# Add markdown content here

# ## Define constants

# CELL ********************


# Parse global date params (strings) or apply defaults
if EXTRACTION_START_DATE is None:
    EXTRACTION_START_DATE = (datetime.now(timezone.utc) - timedelta(days=4)).date()
else:
    EXTRACTION_START_DATE = datetime.strptime(EXTRACTION_START_DATE, "%Y-%m-%d").date()

if EXTRACTION_END_DATE is None:
    EXTRACTION_END_DATE = datetime.now(timezone.utc).date()
else:
    EXTRACTION_END_DATE = datetime.strptime(EXTRACTION_END_DATE, "%Y-%m-%d").date()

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

MASTER_EXECUTION_PARAMETERS = {
    "start_date": {
        "year": EXTRACTION_START_DATE.year,
        "month": EXTRACTION_START_DATE.month,
        "day": EXTRACTION_START_DATE.day
    },
    "end_date": {
        "year": EXTRACTION_END_DATE.year,
        "month": EXTRACTION_END_DATE.month,
        "day": EXTRACTION_END_DATE.day
    }
}

TRIGGER_TYPE = "Manual"



# METADATA ********************

# META {
# META   "language": "python"
# META }
# MARKDOWN ********************

# Add markdown content here

# ## Initialise utilities

# CELL ********************


# Initialise lakehouse utilities
lakehouse = lakehouse_utils(
    target_workspace_id=FABRIC_WORKSPACE_ID,
    target_lakehouse_id=FABRIC_LAKEHOUSE_ID,
    spark=spark
)

extract_utils = SynapseExtractUtils(lakehouse=lakehouse)
orchestrator = SynapseOrchestrator(lakehouse=lakehouse)

logger.info(f"Loaded configuration for environment: {FABRIC_ENVIRONMENT}")



# METADATA ********************

# META {
# META   "language": "python"
# META }
# MARKDOWN ********************

# Add markdown content here

# ## Construct extract work items

# CELL ********************


# Generate master execution ID
if MASTER_EXECUTION_ID is None:
    master_execution_id = str(uuid.uuid4())
else:
    master_execution_id = MASTER_EXECUTION_ID

logger.info(f"DAILY EXTRACTION MODE - Master Execution ID: {master_execution_id}")
logger.info(f"Date Range: {EXTRACTION_START_DATE} to {EXTRACTION_END_DATE}")
logger.info(f"Include Snapshots: {INCLUDE_SNAPSHOTS}")
logger.info(f"Max Concurrency: {MAX_CONCURRENCY}")
logger.info(f"Using datasource: {SYNAPSE_DATASOURCE_NAME}")

# Prepare work items
work_items = orchestrator.prepare_work_items(
    synapse_sync_fabric_pipeline_id = FABRIC_PIPELINE_ID,
    synapse_datasource_name = SYNAPSE_DATASOURCE_NAME,
    synapse_datasource_location = SYNAPSE_DATASOURCE_LOCATION,
    synapse_external_table_schema = SYNAPSE_EXTERNAL_TABLE_SCHEMA,
    trigger_type=TRIGGER_TYPE,
    master_execution_parameters=MASTER_EXECUTION_PARAMETERS,
    work_items_json=None,  # None for daily mode
    include_snapshots=INCLUDE_SNAPSHOTS,
    extraction_start_date=str(EXTRACTION_START_DATE),
    extraction_end_date=str(EXTRACTION_END_DATE),
    batch_size=BATCH_SIZE
)

if not work_items:
    logger.warning("No work items found for processing")
    print("No tables configured for extraction.")
else:
    logger.info(f"Prepared {len(work_items)} work items for processing")
    
    if TABLE_NAMES and TABLE_NAMES.strip():
        # Parse the space-separated table names into a set for efficient lookup
        allowed_tables = set(TABLE_NAMES.strip().split())
        
        # Get original count for logging
        original_count = len(work_items)
        
        # Filter work_items to only include those with source_table_name in allowed_tables
        work_items = [
            item for item in work_items 
            if item.source_table_name in allowed_tables
        ]
        
        # Log the filtering results
        filtered_count = len(work_items)
        print(f"Filtered work_items: {filtered_count} of {original_count} items match TABLE_NAMES")
        
        # Validate that all specified table names were found
        found_tables = {item.source_table_name for item in work_items}
        missing_tables = allowed_tables - found_tables
        
        if missing_tables:
            print(f"Warning: The following tables in TABLE_NAMES were not found in work_items:")
            for table in sorted(missing_tables):
                print(f"   - {table}")
    else:
        print(f"TABLE_NAMES not specified - processing all {len(work_items)} work items")

    # Build extraction payloads and pre-log as 'Queued' to the run log
    work_item_dicts = [
        {
            "source_schema_name": wi.source_schema_name,
            "source_table_name": wi.source_table_name,
            "extract_mode": wi.extract_mode,
            "execution_group": wi.execution_group,
            "export_base_dir": wi.export_base_dir,
            "extract_start_dt": wi.extract_start_dt,
            "extract_end_dt": wi.extract_end_dt,
            "synapse_connection_name": wi.synapse_connection_name,
            "single_date_filter": wi.single_date_filter,
            "date_range_filter": wi.date_range_filter,
            "custom_select_sql": wi.custom_select_sql,
            "synapse_sync_fabric_pipeline_id": wi.synapse_sync_fabric_pipeline_id,
            "synapse_datasource_name": wi.synapse_datasource_name,
            "synapse_datasource_location": wi.synapse_datasource_location,
            "synapse_external_table_schema": wi.synapse_external_table_schema,
        }
        for wi in work_items
    ]


    # Attach run-scoped metadata to each work item dict (single source of truth)
    for wi in work_item_dicts:
        wi["trigger_type"] = TRIGGER_TYPE
        wi["master_execution_parameters"] = MASTER_EXECUTION_PARAMETERS

    extraction_payloads = extract_utils.prepare_extract_payloads(
        work_items=work_item_dicts,
        master_execution_id=master_execution_id,
    )
    if not extraction_payloads:
        logger.warning("No extraction payloads prepared; skipping execution")
        print("ℹ️  No extraction payloads prepared.")
    else:
        execution_id_map = extract_utils.bulk_insert_queued_extracts(
            extraction_payloads
        )
        # Build external_table map keyed by schema.table|start|end|mode
        external_table_map = {}
        for r in extraction_payloads:
            key = f"{r['source_schema_name']}.{r['source_table_name']}|{r.get('extract_start_dt') or ''}|{r.get('extract_end_dt') or ''}|{r.get('extract_mode') or ''}"
            external_table_map[key] = r.get('external_table')
    
    # Group by execution group for summary
    execution_groups = {}
    for item in work_items:
        group = item.execution_group
        if group not in execution_groups:
            execution_groups[group] = 0
        execution_groups[group] += 1
    
    logger.info(f"Execution groups: {dict(sorted(execution_groups.items()))}")



# METADATA ********************

# META {
# META   "language": "python"
# META }
# MARKDOWN ********************

# Add markdown content here

# ## Orchestrate extraction

# CELL ********************


if work_items and extraction_payloads:
    logger.info("Starting extraction process")
    
    extraction_summary = await orchestrator.run_async_orchestration(
        work_items=work_items,
        master_execution_id=master_execution_id,
        max_concurrency=MAX_CONCURRENCY,
        synapse_sync_fabric_pipeline_id=FABRIC_PIPELINE_ID,
        workspace_id=FABRIC_WORKSPACE_ID,
        extract_utils=extract_utils,
        execution_id_map=execution_id_map,
        external_table_map=external_table_map
    )

    logger.info("Extraction orchestration process completed")

    # Display comprehensive summary
    logger.info("=" * 60)
    logger.info("EXTRACTION SUMMARY")
    logger.info("=" * 60)
    logger.info(f"Master Execution ID: {extraction_summary['master_execution_id']}")
    logger.info(f"Mode: Daily • Completed: {extraction_summary['completion_time']}")
    logger.info(f"Total Tables: {extraction_summary['total_tables']}")
    logger.info(f"Successful: {extraction_summary['successful_extractions']}")
    logger.info(f"Failed: {extraction_summary['failed_extractions']}")
    logger.info(f"Success Rate: {extraction_summary['success_rate']}")
    logger.info(f"Execution Groups Processed: {extraction_summary['execution_groups']}")
    
    if extraction_summary['failed_extractions'] > 0:
        logger.warning("FAILED EXTRACTIONS DETAILS:")
        for i, failed_item in enumerate(extraction_summary['failed_details'], 1):
            logger.error(f"  {i}. {failed_item['table']} - Error: {failed_item.get('error', 'Unknown error')}")
        
        # Calculate failure rate and provide guidance
        failure_rate = extraction_summary['failed_extractions'] / extraction_summary['total_tables']
        if failure_rate > 0.25:
            logger.warning(f"HIGH FAILURE RATE DETECTED! ({failure_rate:.1%})")
            logger.warning("Consider using the retry helper notebook to reprocess failed extractions")
        
        print(f"\n⚠️  {extraction_summary['failed_extractions']} extractions failed - Check logs above for details")
        print(f"✅ {extraction_summary['successful_extractions']} extractions completed successfully")
    else:
        logger.info("🎉 All extractions completed successfully!")
        print("✅ All daily extractions completed successfully!")
    
    print(f"\n📊 Daily extraction completed at: {datetime.now(timezone.utc)}")
    print(f"📋 Master Execution ID: {master_execution_id}")
else:
    logger.info("No work items to process - Daily extraction completed with no operations")
    print("ℹ️  No tables configured for daily extraction")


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

