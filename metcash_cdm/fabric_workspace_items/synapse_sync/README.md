# Synapse Extract Daily Driver Notebook

## Overview

The **Synapse Extract Daily Driver** (`synapse_extract_daily_driver.Notebook`) is a PySpark-based Fabric notebook that orchestrates automated data extraction from Azure Synapse Analytics to Parquet files in ADLS (Azure Data Lake Storage). It supports two primary extraction modes:

1. **Daily Extraction** – Date-windowed incremental extracts with optional snapshot tables
2. **Historical Extraction** – Processes specific tables/dates via JSON input (via retry helper notebook)

The notebook leverages Microsoft Fabric's REST API to trigger pipelines that execute CETAS (CREATE EXTERNAL TABLE AS SELECT) operations in Synapse, enabling scalable, parallelized data extraction.

## Key Features

- **Dual Extraction Modes**: Daily incremental or historical full extracts
- **Configuration-Driven**: Reads extraction specifications from `synapse_extract_objects` Delta table
- **Parallel Execution**: Async orchestration with configurable concurrency control
- **Execution Groups**: Sequential group processing with parallel items within each group
- **Snapshot Support**: Optionally extracts full table snapshots alongside incremental data
- **Comprehensive Logging**: Detailed extraction metrics and error tracking
- **Retry Capability**: Built-in retry helper for reprocessing failed extractions
- **Flexible Date Handling**: Supports custom date ranges or defaults to recent 4 days

## Parameters

The notebook uses six key parameters (defined in the Parameters cell) to control extraction behavior:

### Parameter Definitions

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `MASTER_EXECUTION_ID` | String or None | `None` | UUID for batch execution; auto-generated if None |
| `MAX_CONCURRENCY` | Integer | `15` | Max parallel pipeline triggers allowed simultaneously |
| `INCLUDE_SNAPSHOTS` | Boolean | `True` | Include full snapshot extracts for configured tables |
| `EXTRACTION_START_DATE` | String or None | `None` | Start date for extraction (YYYY-MM-DD format; defaults to 4 days ago) |
| `EXTRACTION_END_DATE` | String or None | `None` | End date for extraction (YYYY-MM-DD format; defaults to today) |
| `BATCH_SIZE` | Integer | `1` | Number of days to process per work item (1 = daily granularity) |

### Parameter Usage Across the Code

#### 1. **Master Execution ID Generation**
```python
if MASTER_EXECUTION_ID is None:
    master_execution_id = str(uuid.uuid4())
else:
    master_execution_id = MASTER_EXECUTION_ID
```

The `MASTER_EXECUTION_ID` serves as a tracking identifier for the entire extraction batch. If not provided, a UUID is auto-generated. This ID is used to:
- Group all extraction work items into a single batch
- Link all log records to this execution
- Enable retry operations on a specific execution batch

#### 2. **Date Range Processing**
```python
if EXTRACTION_START_DATE is None:
    EXTRACTION_START_DATE = (datetime.now(timezone.utc) - timedelta(days=4)).date()
else:
    EXTRACTION_START_DATE = datetime.strptime(EXTRACTION_START_DATE, "%Y-%m-%d").date()

if EXTRACTION_END_DATE is None:
    EXTRACTION_END_DATE = datetime.now(timezone.utc).date()
else:
    EXTRACTION_END_DATE = datetime.strptime(EXTRACTION_END_DATE, "%Y-%m-%d").date()
```

Date parameters define the temporal window for incremental extractions:
- Default behavior: Extracts last 4 days (today - 4 days through today)
- Supports custom ranges for catch-up or backfill operations
- Dates are converted to structured format for Synapse pipeline parameters

#### 3. **Work Item Preparation**
```python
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
```

Work items are constructed using:
- `INCLUDE_SNAPSHOTS`: Determines whether snapshot tables are included
- `EXTRACTION_START_DATE` & `EXTRACTION_END_DATE`: Define the date window
- `BATCH_SIZE`: Controls temporal granularity (1 = per-day, 7 = per-week, etc.)

#### 4. **Concurrency Control**
```python
extraction_summary = await orchestrator.run_async_orchestration(
    work_items=work_items,
    master_execution_id=master_execution_id,
    max_concurrency=MAX_CONCURRENCY,  # Limits simultaneous pipeline triggers
    synapse_sync_fabric_pipeline_id=FABRIC_PIPELINE_ID,
    workspace_id=FABRIC_WORKSPACE_ID,
    extract_utils=extract_utils,
    execution_id_map=execution_id_map,
    external_table_map=external_table_map
)
```

`MAX_CONCURRENCY` controls how many Fabric pipelines can be triggered simultaneously, preventing resource exhaustion.

## Parameter Examples

### Example 1: Daily Default (Most Common)

```python
MASTER_EXECUTION_ID = None  # Auto-generate UUID
MAX_CONCURRENCY = 15
INCLUDE_SNAPSHOTS = True
EXTRACTION_START_DATE = None  # Default: 4 days ago
EXTRACTION_END_DATE = None    # Default: Today
BATCH_SIZE = 1
```

**Behavior**:
- Extracts last 4 days of incremental data (daily granularity)
- Includes full table snapshots
- Processes up to 15 pipelines in parallel
- Generates new execution ID automatically

**Resulting Date Range** (example for Feb 4, 2026):
- Start: Feb 0, 2026
- End: Feb 4, 2026
- Dates processed: Feb 1, Feb 2, Feb 3, Feb 4 (4 days)

### Example 2: Weekly Backfill

```python
MASTER_EXECUTION_ID = None
MAX_CONCURRENCY = 5           # Conservative concurrency
INCLUDE_SNAPSHOTS = False     # Skip snapshots for speed
EXTRACTION_START_DATE = "2026-01-01"
EXTRACTION_END_DATE = "2026-01-31"
BATCH_SIZE = 7                # Process weekly chunks
```

**Behavior**:
- Extracts January 2026 (full month) in weekly batches
- Skips snapshot extracts to focus on incremental data
- Limits concurrency to 5 to be conservative during backfill
- Work items created: ~4-5 items (one per week)

**Work Items Generated**:
- Week 1: Jan 1-7
- Week 2: Jan 8-14
- Week 3: Jan 15-21
- Week 4: Jan 22-28
- Remaining: Jan 29-31

### Example 3: Specific Date Retry

```python
MASTER_EXECUTION_ID = "20260204-prod-extraction"  # Specific execution ID
MAX_CONCURRENCY = 10
INCLUDE_SNAPSHOTS = False
EXTRACTION_START_DATE = "2026-02-03"
EXTRACTION_END_DATE = "2026-02-03"
BATCH_SIZE = 1
```

**Behavior**:
- Re-extracts a specific date (Feb 3, 2026)
- Assigns a meaningful execution ID for tracking
- Skips snapshots (already extracted)
- Creates daily work items

**Use Case**: Reprocessing failed extractions from a previous run

### Example 4: High-Concurrency Daily

```python
MASTER_EXECUTION_ID = None
MAX_CONCURRENCY = 30          # Aggressive concurrency
INCLUDE_SNAPSHOTS = True
EXTRACTION_START_DATE = None  # Last 4 days
EXTRACTION_END_DATE = None
BATCH_SIZE = 1
```

**Behavior**:
- Aggressive parallel processing (30 simultaneous pipelines)
- Includes snapshots
- Ideal for high-capacity Fabric environments

**Risk**: May throttle or exceed resource limits if environment is constrained

### Example 5: Single Day Manual Extraction

```python
MASTER_EXECUTION_ID = "manual-feb-02-2026"
MAX_CONCURRENCY = 8
INCLUDE_SNAPSHOTS = False
EXTRACTION_START_DATE = "2026-02-02"
EXTRACTION_END_DATE = "2026-02-02"
BATCH_SIZE = 1
```

**Behavior**:
- Extracts only February 2, 2026
- Single day precision
- Useful for ad-hoc validation or gap-filling

## Extraction Modes

### Incremental Mode

**Configuration Example**:
```
extract_mode = "incremental"
EXTRACTION_START_DATE = "2026-02-01"
EXTRACTION_END_DATE = "2026-02-04"
```

**Behavior**:
- Uses date filters in SQL queries
- Extracts only data changed/added within date window
- Writes to: `exports/incremental/{SCHEMA}_{OBJECT}/YYYY/MM/DD/`

**Example Output Path**:
```
exports/incremental/EDL_HANA_FCT_SALES_CLAIM_LINE_ITEM/2026/02/01/
exports/incremental/EDL_HANA_FCT_SALES_CLAIM_LINE_ITEM/2026/02/02/
exports/incremental/EDL_HANA_FCT_SALES_CLAIM_LINE_ITEM/2026/02/03/
exports/incremental/EDL_HANA_FCT_SALES_CLAIM_LINE_ITEM/2026/02/04/
```

**Advantages**:
- Smaller file sizes
- Faster processing
- Better for high-volume tables

### Snapshot Mode

**Configuration Example**:
```
extract_mode = "snapshot"
INCLUDE_SNAPSHOTS = True
```

**Behavior**:
- Full table extract (no date filters)
- Overwrites previous snapshot
- Writes to: `exports/snapshot/{SCHEMA}_{OBJECT}/`

**Example Output Path**:
```
exports/snapshot/EDL_HANA_DIM_RETAIL_PRODUCT/
exports/snapshot/EDW_MODEL_SF_DIM_Member/
```

**When Used**:
- Reference/dimension tables (change infrequently)
- One-time full extracts
- Archive purposes

## Execution Groups

The notebook respects `execution_group` values from the configuration table to control extraction order:

```python
# Configuration example
execution_group = 1  -> Reference tables (PRODUCT_MASTER, CUSTOMER_DIM)
execution_group = 2  -> Transactional tables (ORDERS, ORDER_DETAILS)
execution_group = 3  -> Aggregate tables (DAILY_SUMMARY)
```

**Processing Flow**:
1. Group 1 tables extract sequentially (with internal parallelism)
2. Group 1 completes → Group 2 begins
3. Group 2 processes in parallel (up to `MAX_CONCURRENCY` items)
4. Within each item, extraction happens in configured mode

**Why Execution Groups Matter**:
- Ensures dependent data is available before consuming it
- Stabilizes system load by pacing extractions
- Allows priority-based scheduling

### Execution Group Example

**Configuration Setup**:
```
| table_name       | execution_group | extract_mode   |
|---|---|---|
| PRODUCT_MASTER   | 1 | snapshot   |
| CUSTOMER_DIM     | 1 | snapshot   |
| ORDERS           | 2 | incremental|
| ORDER_LINES      | 2 | incremental|
| DAILY_SUMMARY    | 3 | overwrite  |
```

**With Parameters**:
```python
EXTRACTION_START_DATE = "2026-02-01"
EXTRACTION_END_DATE = "2026-02-01"
BATCH_SIZE = 1
MAX_CONCURRENCY = 15
```

**Execution Flow**:
```
Time 0:00-1:00   → Group 1: PRODUCT_MASTER, CUSTOMER_DIM (parallel)
Time 1:00-2:00   → Group 2: ORDERS, ORDER_LINES (parallel, up to 15 concurrent)
Time 2:00-3:00   → Group 3: DAILY_SUMMARY (sequential)
```

## Configuration Table

The notebook reads extraction specifications from `synapse_extract_objects` Delta table:

| Column | Type | Purpose |
|--------|------|---------|
| `synapse_connection_name` | String | Connection string to Synapse |
| `source_schema_name` | String | Synapse schema name |
| `source_table_name` | String | Synapse table name |
| `extract_mode` | String | "incremental" or "snapshot" |
| `single_date_filter` | String | SQL filter for single dates |
| `date_range_filter` | String | SQL filter for date ranges |
| `custom_select_sql` | String | Custom SELECT statement (overrides standard) |
| `execution_group` | Integer | Order group (1=first, 2=second, etc.) |
| `active_yn` | String | "Y" or "N" to enable/disable |
| `pipeline_id` | String | Fabric pipeline identifier |
| `synapse_datasource_name` | String | External data source name |
| `synapse_datasource_location` | String | ADLS location |

## Date Parameter Defaults and Calculations

### Default Logic

```python
# No EXTRACTION_START_DATE provided
→ Start Date = Now - 4 days

# No EXTRACTION_END_DATE provided
→ End Date = Now

# Both None (most common case)
→ Extract 5-day window (today-4 through today)
```

### Date String Format

Dates must be provided in ISO format: `YYYY-MM-DD`

**Valid Examples**:
- `"2026-02-04"`
- `"2025-12-31"`
- `"2026-01-01"`

**Invalid Examples**:
- `"02/04/2026"` ❌
- `"2026-2-4"` ❌
- `"Feb 4, 2026"` ❌

### Batch Size Impact on Work Items

The `BATCH_SIZE` parameter determines temporal granularity:

**Example**: Extract Jan 1-31, 2026

```python
BATCH_SIZE = 1
→ 31 work items (one per day)

BATCH_SIZE = 7
→ 5 work items (weekly chunks)

BATCH_SIZE = 14
→ 3 work items (fortnightly chunks)

BATCH_SIZE = 31
→ 1 work item (entire month)
```

**Trade-offs**:
- Smaller batch: More granular recovery, slower overall
- Larger batch: Fewer items, faster processing, coarser recovery granularity

## Concurrency and Performance

### MAX_CONCURRENCY Tuning

```python
# Conservative (limited resources)
MAX_CONCURRENCY = 5
→ Max 5 Synapse pipelines simultaneously
→ Slower overall, reduced load on Synapse

# Standard (balanced)
MAX_CONCURRENCY = 15
→ Max 15 pipelines simultaneously
→ Good balance of speed and resource usage

# Aggressive (high capacity)
MAX_CONCURRENCY = 30+
→ Max 30+ pipelines simultaneously
→ Fast completion, risk of throttling
```

### Performance Recommendations

| Environment | Recommended MAX_CONCURRENCY | Notes |
|---|---|---|
| Development | 3-5 | Shared resources |
| Staging | 10-15 | Moderate resources |
| Production | 20-30 | Dedicated capacity |
| High-Volume Production | 30-50 | Enterprise setup |

### Snapshot vs. Incremental Impact on Performance

```python
INCLUDE_SNAPSHOTS = True
→ Additional work items for snapshot tables

INCLUDE_SNAPSHOTS = False
→ Only incremental extracts
→ Faster completion
```

## Complete End-to-End Examples

### Scenario 1: Standard Daily Run (Production)

**Notebook Parameters**:
```python
MASTER_EXECUTION_ID = None
MAX_CONCURRENCY = 20
INCLUDE_SNAPSHOTS = True
EXTRACTION_START_DATE = None      # Auto: 4 days ago
EXTRACTION_END_DATE = None        # Auto: today
BATCH_SIZE = 1
```

**Execution Timeline**:
- January 31, 2026 (4 days back): Extract all tables
- Feb 1, 2026: Extract all tables
- Feb 2, 2026: Extract all tables  
- Feb 3, 2026: Extract all tables
- Feb 4, 2026 (today): Extract all tables

**Output**:
```
✅ Master Execution ID: 550e8400-e29b-41d4-a716-446655440000
✅ Total Tables: 45
✅ Successful Extracts: 45
✅ Failed: 0
✅ Success Rate: 100%
📋 Execution Time: ~12 minutes
```

### Scenario 2: Backfill Missing Month

**Notebook Parameters**:
```python
MASTER_EXECUTION_ID = "backfill-jan-2026"
MAX_CONCURRENCY = 10              # Conservative during backfill
INCLUDE_SNAPSHOTS = False         # Skip snapshots, focus on data
EXTRACTION_START_DATE = "2026-01-01"
EXTRACTION_END_DATE = "2026-01-31"
BATCH_SIZE = 7                    # Weekly chunks
```

**Expected Work Items**: ~4-5 (one per week)

**Execution**:
- Week 1 (Jan 1-7): 45 tables × 7 days = 315 extracts
- Week 2 (Jan 8-14): 45 tables × 7 days = 315 extracts
- Week 3 (Jan 15-21): 45 tables × 7 days = 315 extracts
- Week 4 (Jan 22-28): 45 tables × 7 days = 315 extracts
- Remaining (Jan 29-31): 45 tables × 3 days = 135 extracts

**Total Work Items**: ~1,470 extracts spread across 4-5 phases

### Scenario 3: Ad-Hoc Single-Day Extract

**Notebook Parameters**:
```python
MASTER_EXECUTION_ID = "ad-hoc-feb-02"
MAX_CONCURRENCY = 15
INCLUDE_SNAPSHOTS = False
EXTRACTION_START_DATE = "2026-02-02"
EXTRACTION_END_DATE = "2026-02-02"
BATCH_SIZE = 1
```

**Work Items**: 45 tables (one per configured table)

**Use Case**: 
- Investigate data discrepancy for specific date
- Manual data validation
- Reprocessing after Synapse maintenance

### Scenario 4: High-Capacity Environment Daily

**Notebook Parameters**:
```python
MASTER_EXECUTION_ID = None
MAX_CONCURRENCY = 40              # Aggressive
INCLUDE_SNAPSHOTS = True
EXTRACTION_START_DATE = None
EXTRACTION_END_DATE = None
BATCH_SIZE = 1
```

**Expected Behavior**:
- All 4 days processed in parallel
- Up to 40 Synapse pipelines running simultaneously
- Completion in ~5-8 minutes (vs. 12+ minutes with MAX_CONCURRENCY=20)

## Error Handling and Retries

### Automatic Retry Behavior

Failed extractions are logged but don't stop the execution. The notebook continues with remaining items.

**Failure Scenario**:
```
Extraction of ORDERS table fails due to Synapse timeout
→ Logged as "Failed"
→ Notebook continues with ORDER_DETAILS
→ Other tables complete successfully
→ Summary shows: 44 successful, 1 failed
```

### Retry Helper Notebook

Use `Synapse Extract Retry Helper` to reprocess failed items:

```python
# Run retry helper with previous execution ID
MASTER_EXECUTION_ID = "550e8400-e29b-41d4-a716-446655440000"  # From failed run
# Retry helper reads failed items from log and re-extracts
```

## Logging and Monitoring

### Log Table Structure

All extractions are logged to `synapse_extract_run_log` table with schema:

| Column | Type | Purpose |
|--------|------|---------|
| `master_execution_id` | String | Batch execution identifier |
| `execution_group` | Integer | Processing order group |
| `trigger_type` | String | "Manual" (from this notebook) |
| `source_schema_name` | String | Synapse schema |
| `source_table_name` | String | Synapse table |
| `extract_mode` | String | "incremental" or "snapshot" |
| `partition_clause` | String | Date filter applied |
| `output_path` | String | ADLS output location |
| `extract_file_name` | String | Generated parquet filename |
| `status` | String | "Queued", "In Progress", "Completed", "Failed" |
| `end_timestamp_int` | Long | Completion timestamp |

### Monitoring Queries

**View today's extractions**:
```sql
SELECT source_schema_name, source_table_name, status, extract_mode
FROM synapse_extract_run_log
WHERE DATE(end_timestamp_int) = CURRENT_DATE()
AND master_execution_id LIKE '%2026-02-04%'
ORDER BY end_timestamp_int DESC
```

**Find failed extractions**:
```sql
SELECT *
FROM synapse_extract_run_log
WHERE status = 'Failed'
AND DATE(end_timestamp_int) >= CURRENT_DATE() - INTERVAL 7 DAY
ORDER BY end_timestamp_int DESC
```

**Success rate by day**:
```sql
SELECT 
  DATE(end_timestamp_int) as extraction_date,
  COUNT(*) as total_extracts,
  COUNTIF(status = 'Completed') as successful,
  COUNTIF(status = 'Failed') as failed,
  ROUND(COUNTIF(status = 'Completed') / COUNT(*) * 100, 2) as success_rate
FROM synapse_extract_run_log
GROUP BY extraction_date
ORDER BY extraction_date DESC
```

## Common Issues and Troubleshooting

| Issue | Cause | Solution |
|-------|-------|----------|
| "No work items found" | No tables active in config | Check `active_yn = 'Y'` in `synapse_extract_objects` |
| HIGH FAILURE RATE | Synapse connectivity issues | Check datasource name and location parameters |
| Extraction timeout | Large table, insufficient concurrency | Reduce `MAX_CONCURRENCY`, increase timeouts in pipeline |
| Duplicate data in output | `BATCH_SIZE` too large, date overlap | Set `BATCH_SIZE = 1` for daily precision |
| Missing snapshot data | `INCLUDE_SNAPSHOTS = False` | Set to `True` to include snapshots |
| Wrong date range processed | Date string format incorrect | Use ISO format: YYYY-MM-DD |

## Summary

The Synapse Extract Daily Driver provides enterprise-grade data extraction orchestration with flexible parameter control:

- **MASTER_EXECUTION_ID**: Track execution batches
- **MAX_CONCURRENCY**: Tune parallel processing
- **INCLUDE_SNAPSHOTS**: Control snapshot vs. incremental balance
- **EXTRACTION_START_DATE / END_DATE**: Define temporal window
- **BATCH_SIZE**: Control temporal granularity

By understanding and configuring these parameters, you can adapt the notebook to various scenarios: daily incremental extracts, historical backfills, performance tuning, and ad-hoc validations.
