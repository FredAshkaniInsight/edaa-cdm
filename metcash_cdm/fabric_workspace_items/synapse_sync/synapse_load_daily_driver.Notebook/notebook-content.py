# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   }
# META }



# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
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

# ## 『』Parameters

# PARAMETERS CELL ********************


FABRIC_ENVIRONMENT = "{{varlib:fabric_environment}}"
CONFIG_WORKSPACE_NAME = "{{varlib:config_workspace_name}}"
CONFIG_LAKEHOUSE_NAME = "{{varlib:config_lakehouse_name}}"
CDM_WORKSPACE_NAME = "{{varlib:config_workspace_name}}"
CDM_LAKEHOUSE_NAME = "lh_cdm_stg"


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Upgrade semantic-link to latest version to support SPN authentication
!pip install -U semantic-link

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

params = dict(**locals())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# config_utils
from dataclasses import dataclass
from typing import List, Optional
from datetime import datetime
from pyspark.sql.types import StructType, StructField, StringType, Dict

class config_utils:
    @dataclass
    class FabricConfig:
        FABRIC_ENVIRONMENT: str
        CONFIG_WORKSPACE_NAME: str
        CONFIG_LAKEHOUSE_NAME: str
        CDM_WORKSPACE_NAME: str
        CDM_LAKEHOUSE_NAME: str
        
        def get_attribute(self, attr_name: str) -> any:
            """Get attribute value by string name with error handling."""
            if hasattr(self, attr_name):
                return getattr(self, attr_name)
            else:
                raise AttributeError(f"FabricConfig has no attribute '{attr_name}'")


    @staticmethod
    def get_config_from_params(params: Dict[str, object]) -> "FabricConfig":
        required = [
            "FABRIC_ENVIRONMENT",
            "CONFIG_WORKSPACE_NAME",
            "CONFIG_LAKEHOUSE_NAME",
            "CDM_WORKSPACE_NAME",
            "CDM_LAKEHOUSE_NAME"
        ]
        missing = [k for k in required if k not in params or params[k] in (None, "")]
        if missing:
            raise ValueError(f"Missing required config params: {', '.join(missing)}")
        return params

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# lakehouse_utils

class lakehouse_utils:
    def __init__(self, target_workspace_name, target_lakehouse_name):
        self.target_workspace_name = target_workspace_name
        self.target_lakehouse_name = target_lakehouse_name
        self.filesdir = f"abfss://{target_workspace_name}@onelake.dfs.fabric.microsoft.com/{target_lakehouse_name}.Lakehouse/Files/"

    @staticmethod
    def check_if_table_exists(table_path):
        table_exists = False
        try:
            if DeltaTable.isDeltaTable(spark, table_path):
                table_exists = True
                #print(f"Delta table already exists at path: {table_path}, skipping creation.")
        except Exception as e:
            # If the path does not exist or is inaccessible, isDeltaTable returns False or may throw.
            # Treat exceptions as "table does not exist".
            print(f"Could not verify Delta table existence at {table_path} (exception: {e}); assuming it does not exist.")
            table_exists = False
        return table_exists

    def lakehouse_tables_uri(self):
        return f"abfss://{self.target_workspace_name}@onelake.dfs.fabric.microsoft.com/{self.target_lakehouse_name}.Lakehouse/Tables/"        


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# parquet_load_utils
from dataclasses import dataclass
from pyspark.sql import Window
from pyspark.sql.functions import col, row_number, lower
from pyspark.sql.types import StructType, StructField, StringType, LongType

class parquet_load_utils: 
    def __init__(self, lu: lakehouse_utils):
        self.config_table_uri = f"{lu_config.lakehouse_tables_uri()}parquet_load_objects"
        self.log_table_uri = f"{lu_config.lakehouse_tables_uri()}parquet_load_run_log"


    @dataclass
    class ParquetLoadConfig:
        cfg_source_lakehouse_workspace_id: str
        cfg_source_lakehouse_id: str
        cfg_target_lakehouse_workspace_id: str
        cfg_target_lakehouse_id: str
        source_file_name: str
        source_partition_column: str
        business_key: str
        target_schema_name:str
        target_table_name:str
        target_partition_columns: str
        target_sort_columns: str
        target_load_type: str
        execution_group: int
        active_yn: str

    @dataclass
    class ExecutionLog:
        master_execution_id: str
        execution_id: str
        cfg_target_lakehouse_workspace_id: str
        cfg_target_lakehouse_id: str
        schema_name: Optional[str]
        table_name: str
        partition_clause: Optional[str]
        status: str
        error_message: Optional[str]
        start_timestamp: int
        end_timestamp: Optional[int]
        duration_sec: Optional[int]
        record_count: Optional[int]

        def get_struct_type():            
            schema = StructType([
                StructField("master_execution_id", StringType(), nullable=False),
                StructField("execution_id", StringType(), nullable=False),
                StructField("cfg_target_lakehouse_workspace_id", StringType(), nullable=False),
                StructField("cfg_target_lakehouse_id", StringType(), nullable=False),
                StructField("schema_name", StringType(), nullable=True),
                StructField("table_name", StringType(), nullable=False),
                StructField("partition_clause", StringType(), nullable=True),
                StructField("status", StringType(), nullable=False),
                StructField("error_message", StringType(), nullable=True),
                StructField("start_timestamp", LongType(), nullable=False),
                StructField("end_timestamp", LongType(), nullable=True),
                StructField("duration_sec", LongType(), nullable=True),
                StructField("record_count", LongType(), nullable=True)
            ])
            return schema

        def to_tuple(instance):
            result = []
            for f in fields(instance):
                val = getattr(instance, f.name)
                result.append(val)
            return tuple(result)

    def insert_log_record(self, record: ExecutionLog):
        def now_int64():
            return int(datetime.utcnow().strftime('%Y%m%d%H%M%S%f')[:-3])

        # Default the start_timestamp only if it is not provided
        if record.start_timestamp is None:
            record.start_timestamp = now_int64()
        
        df = spark.createDataFrame([record.to_tuple()], schema=parquet_load_utils.ExecutionLog.get_struct_type())
        df.write.format("delta").mode("append").partitionBy("master_execution_id").save(self.log_table_uri)

    def update_log_record(self, record: ExecutionLog, retries=3, delay=2):
        def now_int64():
            return int(datetime.utcnow().strftime('%Y%m%d%H%M%S%f')[:-3])

        end_ts = now_int64()

        for attempt in range(retries):
            try:
                delta_table = DeltaTable.forPath(spark, self.log_table_uri)

                update_values = {
                    "status": lit(record.status),
                    "error_message": lit(record.error_message),
                    "end_timestamp": lit(end_ts),
                    "duration_sec": lit((end_ts - record.start_timestamp) / 1000).cast("int"),
                    "record_count": lit(record.record_count)
                }

                delta_table.alias("log").update(
                    condition=col("execution_id") == record.execution_id,
                    set=update_values
                )
                return  # success
            except Exception as e:
                logging.warning(f"[Retry {attempt+1}] Update failed for log {record.execution_id}: {e}")
                if attempt == retries - 1:
                    raise
                import time
                time.sleep(delay * (attempt + 1))

    def get_config_items_as_df(self):
        df = spark.read.format("delta").load(self.config_table_uri)    
        active_df = df.filter(lower(col("active_yn")) == "y")            
        return active_df

    def get_config_items_as_object(self):
        active_df = self.get_config_items_as_df()            
        return [parquet_load_utils.ParquetLoadConfig(**row.asDict()) for row in active_df.collect()]

    def get_log_items_as_df(self, status_filter = None):
        df = spark.read.format("delta").load(self.log_table_uri)
        
        if status_filter:
            df = df.filter(lower(col("status")) == status_filter)  # optional, adjust if needed

        # Define window to get max start_timestamp per unique combination
        window_spec = Window.partitionBy(
            "execution_id"
        ).orderBy(col("start_timestamp").desc())

        # Assign row number and filter to only the latest record per group
        df_latest = df.withColumn("row_num", row_number().over(window_spec)) \
                    .filter(col("row_num") == 1) \
                    .drop("row_num")   

        return df_latest
    
    def get_log_items_as_object(self, status_filter = None):
        df_latest = self.get_log_items_as_df(status_filter) 
        return [parquet_load_utils.ExecutionLog(**row.asDict()) for row in df_latest.collect()]

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# synapse_extract_utils
from dataclasses import dataclass, fields
from pyspark.sql import Window
from pyspark.sql.functions import col, row_number, lower
from pyspark.sql.types import StructType, StructField, StringType, LongType
class synapse_extract_utils: 
    def __init__(self, lu: lakehouse_utils):
        self.config_table_uri = f"{lu_config.lakehouse_tables_uri()}synapse_extract_objects"
        self.log_table_uri = f"{lu_config.lakehouse_tables_uri()}synapse_extract_run_log"        


    @dataclass
    class SynapseExtractConfig:
        synapse_connection_name: str
        source_schema_name: str
        source_table_name: str
        extract_mode: str
        single_date_filter: str
        date_range_filter: str
        custom_select_sql: str
        execution_group: int
        active_yn: str
        pipeline_id: str
        synapse_datasource_name: str
        synapse_datasource_location: str

    @dataclass
    class ExecutionLog:
        master_execution_id: str
        execution_group: str
        trigger_type: str
        source_schema_name: str
        source_table_name: str
        extract_mode: str
        partition_clause: str
        output_path: str
        extract_file_name: str
        status: str
        end_timestamp_int: int

        def get_struct_type():            
            schema = StructType([
                StructField("master_execution_id", StringType(), nullable=False),
                StructField("execution_group", StringType(), nullable=False),
                StructField("trigger_type", StringType(), nullable=False),
                StructField("source_schema_name", StringType(), nullable=False),
                StructField("source_table_name", StringType(), nullable=False),
                StructField("extract_mode", StringType(), nullable=False),
                StructField("partition_clause", StringType(), nullable=False),
                StructField("output_path", StringType(), nullable=False),
                StructField("extract_file_name", StringType(), nullable=True),
                StructField("status", StringType(), nullable=False),
                StructField("end_timestamp_int", LongType(), nullable=False)
            ])

            return schema        

        def to_tuple(instance):
            result = []
            for f in fields(instance):
                val = getattr(instance, f.name)
                result.append(val)
            return tuple(result)

    def insert_log_record(self, record: ExecutionLog):
        def now_int64():
            return int(datetime.utcnow().strftime('%Y%m%d%H%M%S%f')[:-3])

        # Default the dates only if they are not provided
        if record.start_timestamp_int is None:
            record.start_timestamp_int = now_int64()

        if record.end_timestamp_int is None:
            record.end_timestamp_int = now_int64()
        #print(record.to_tuple())       
        df = spark.createDataFrame([record.to_tuple()], schema=synapse_extract_utils.ExecutionLog.get_struct_type())
        df.write.format("delta").mode("append").save(self.log_table_uri)

    def get_config_items_as_df(self):
        df = spark.read.format("delta").load(self.config_table_uri)
        df_active = df.filter(lower(col("active_yn")) == "y") 
        return df_active
        
    def get_config_items_as_object(self):
        df_active = self.get_config_items_as_df()
        return [synapse_extract_utils.SynapseExtractConfig(**row.asDict()) for row in df_active.collect()]

    def get_log_items_as_df(self, status_filter=None):
        # Retrieve expected schema columns from ExecutionLog
        schema_columns = [field.name for field in synapse_extract_utils.ExecutionLog.get_struct_type().fields]
        df = spark.read.format("delta").load(self.log_table_uri)

        if status_filter:
            df = df.filter(lower(col("status")) == status_filter)

        window_spec = Window.partitionBy(
            "source_schema_name",
            "source_table_name",
            "partition_clause"
        ).orderBy(col("end_timestamp_int").desc())

        df_latest = df.withColumn("row_num", row_number().over(window_spec)) \
                    .filter(col("row_num") == 1) \
                    .drop("row_num")

        df_selected = df_latest.select(*[col(name) for name in schema_columns if name in df_latest.columns])
        return df_selected


    def get_log_items_as_object(self, status_filter=None):
        df_latest = self.get_log_items_as_df(status_filter)
        return [synapse_extract_utils.ExecutionLog(**row.asDict()) for row in df_latest.collect()]

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Initialize Utils
configs = config_utils.get_config_from_params(params)
lu_config = lakehouse_utils(configs["CONFIG_WORKSPACE_NAME"], configs["CONFIG_LAKEHOUSE_NAME"])
su = synapse_extract_utils(lu_config)
plu = parquet_load_utils(lu_config)

# Read to DF and convert to Temp Views
su.get_config_items_as_df().createOrReplaceTempView("se_config")
plu.get_config_items_as_df().createOrReplaceTempView("pl_config")
su.get_log_items_as_df("completed").createOrReplaceTempView("se_logs")
plu.get_log_items_as_df("completed").createOrReplaceTempView("pl_logs")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import lower, col, row_number
from pyspark.sql import Window, Row

# Identify the Synpase extracts pending Lakehouse loads.
def get_latest_table_meta_data():
    # Re-run your SQL + conversion logic
    loads = spark.sql(f"""
        SELECT DISTINCT 
            cpl.cfg_source_lakehouse_workspace_id,
            cpl.cfg_source_lakehouse_id,
            cpl.cfg_target_lakehouse_workspace_id,
            cpl.cfg_target_lakehouse_id,
            cpl.source_file_name,
            cpl.source_partition_column,
            cpl.business_key,
            cpl.target_schema_name,
            cpl.target_table_name,  
            cpl.target_partition_columns,
            cpl.target_sort_columns,
            cpl.target_load_type,
            cpl.execution_group,
            CASE WHEN lse.extract_mode = 'incremental' AND (lpl1.table_name IS NULL OR cpl.target_load_type = 'overwrite')
                THEN 'historic-data'
                ELSE lse.master_execution_id END AS master_execution_id, 
            CASE WHEN lse.extract_mode = 'incremental' AND (lpl1.table_name IS NULL OR cpl.target_load_type = 'overwrite')
                THEN ''
                ELSE lse.partition_clause END AS partition_clause,
            CASE WHEN lse.extract_mode = 'incremental' AND (lpl1.table_name IS NULL OR cpl.target_load_type = 'overwrite')
                THEN CONCAT('exports/incremental/',cpl.source_file_name,'/*/*/*')
                ELSE lse.output_path END AS output_path,
            CASE WHEN lse.extract_mode = 'incremental' AND (lpl1.table_name IS NULL OR cpl.target_load_type = 'overwrite')
                then 1
                ELSE lse.end_timestamp_int END as update_date
        FROM pl_config cpl
        INNER JOIN se_logs lse ON cpl.source_file_name = lse.extract_file_name
        LEFT JOIN pl_logs lpl1 ON lse.source_table_name = lpl1.table_name
        LEFT ANTI JOIN pl_logs lpl2 ON lse.master_execution_id = lpl2.master_execution_id
                        AND lse.source_table_name = lpl2.table_name
    """)


    # Convert the loads DF into a typed list for easy iteration and feed to thread pool 
    @dataclass 
    class ParquetLoadConfig: 
        cfg_source_lakehouse_workspace_id: str 
        cfg_source_lakehouse_id: str 
        cfg_target_lakehouse_workspace_id: str 
        cfg_target_lakehouse_id: str 
        source_file_name: str 
        source_partition_column: Optional[str] 
        business_key: Optional[str] 
        target_schema_name: str 
        target_table_name: str 
        target_partition_columns: Optional[str] 
        target_sort_columns: Optional[str] 
        target_load_type: str 
        master_execution_id: str 
        partition_clause: Optional[str] 
        execution_group: int 
        output_path: str 
        update_date: int

    logging.info(f"Pending records found: {loads.count()}")
    rows: List[Row] = loads.collect()
    table_meta_data: List[ParquetLoadConfig] = [ ParquetLoadConfig(**row.asDict()) for row in rows ]

    loads.createOrReplaceTempView("loads")
    
    spark.sql("""
        MERGE INTO config.synapse_extract_run_log AS t
        USING (SELECT DISTINCT source_file_name FROM loads WHERE master_execution_id = 'historic-data') l
        ON t.extract_file_name = l.source_file_name
        WHEN MATCHED THEN UPDATE SET t.master_execution_id = 'historic-data'
    """)
    
    return table_meta_data

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    lit,
    col,
    dayofmonth,
    year,
    month
)
from datetime import datetime
spark = SparkSession.builder.getOrCreate()
import logging
from concurrent.futures import ThreadPoolExecutor
from delta.tables import DeltaTable
from uuid import uuid4
from collections import defaultdict

spark.conf.set("spark.sql.parquet.int96RebaseModeInRead", "CORRECTED")
spark.conf.set("spark.sql.parquet.int96RebaseModeInWrite", "CORRECTED")
spark.conf.set("spark.sql.parquet.datetimeRebaseModeInRead", "CORRECTED")
spark.conf.set("spark.sql.parquet.datetimeRebaseModeInWrite", "CORRECTED")
spark.conf.set("spark.sql.files.maxPartitionBytes", 134217728)
spark.conf.set("spark.sql.shuffle.partitions", 200)
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", -1)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from delta.tables import DeltaTable
from pyspark.sql import functions as F

# helper function
def is_null_or_empty(val):
    # None, empty string (or whitespace-only), or empty list/tuple/set
    return (
        val is None
        or (isinstance(val, str)    and not val.strip())
        or (isinstance(val, (list, tuple, set)) and len(val) == 0)
    )

def delta_merge_upsert(
    spark,
    df_source,
    target_path,
    target_load_type,
    business_keys_str,
    partition_cols_str=None
):
    """
    Performs Delta Lake write operations with multiple modes.

    Parameters:
    - spark: SparkSession
    - df_source: Source DataFrame
    - target_path: Path to Delta table
    - target_load_type: "merge", "insert_overwrite", or "overwrite"
        - "merge": Upsert based on business keys
        - "insert_overwrite": Partition-level overwrite (dynamic partition overwrite)
        - "overwrite": Full table overwrite
    - business_keys_str: Comma-separated string of business key columns
    - partition_cols_str: Comma-separated string of partition columns (for both initial write
                            and, when merging, for partition pruning)
    """

    # ------------------------
    # Config/guardrails
    # ------------------------
    MAX_PRUNE_VALUES_PER_COL = 500   # avoid giant IN() lists
    ENABLE_BROADCAST_SOURCE  = True  # hint optimizer for DPP when source is small

    # ------------------------
    # Parse inputs
    # ------------------------
    business_keys = [c.strip() for c in business_keys_str.split(",") if c.strip()]
    partition_cols = []
    if partition_cols_str:
        partition_cols = [c.strip() for c in partition_cols_str.split(",") if c.strip()]

    # Build update expression (exclude keys)
    update_columns = [c for c in df_source.columns if c not in business_keys]
    update_expr = {c: f"source.{c}" for c in update_columns}

    # ------------------------
    # MERGE path with pruning
    # ------------------------
    if DeltaTable.isDeltaTable(spark, target_path) and str(target_load_type).lower() == "merge":
        delta_table = DeltaTable.forPath(spark, target_path)

        # 1) Collect distinct partition values from the incoming batch (per column)
        prune_vals_by_col = {}
        for pcol in partition_cols:
            if pcol in df_source.columns:
                # Distinct, bounded cardinality
                vals = (
                    df_source
                    .select(pcol)
                    .distinct()
                    .limit(MAX_PRUNE_VALUES_PER_COL + 1)   # detect overflow
                    .collect()
                )
                vals = [r[0] for r in vals]
                if len(vals) <= MAX_PRUNE_VALUES_PER_COL and len(vals) > 0:
                    prune_vals_by_col[pcol] = vals
                # else: too many distinct values for safe static pruning; skip static on this col

        # 2) Build the MERGE condition
        cond_parts = [f"target.{c} = source.{c}" for c in business_keys]

        # Add equality on partition columns (helps DPP when both sides have the column)
        for pcol in partition_cols:
            if pcol in df_source.columns:
                cond_parts.append(f"target.{pcol} = source.{pcol}")

        # Add explicit IN(...) static pruning on the target for each prunable column
        def _quote_sql(v):
            return str(v) if isinstance(v, (int, float)) or v is None else f"'{v}'"

        for pcol, vals in prune_vals_by_col.items():
            in_list = ",".join(_quote_sql(v) for v in vals)
            cond_parts.append(f"target.{pcol} IN ({in_list})")

        merge_condition = " AND ".join(cond_parts) if cond_parts else "1=1"

        # 3) Pre-filter the source on the same partition values (keeps it small & consistent)
        df_src_for_merge = df_source
        for pcol, vals in prune_vals_by_col.items():
            df_src_for_merge = df_src_for_merge.where(F.col(pcol).isin(vals))

        # 4) Optionally broadcast the source to encourage pruning
        if ENABLE_BROADCAST_SOURCE:
            df_src_for_merge = F.broadcast(df_src_for_merge)

        # 5) Execute the MERGE
        (
            delta_table.alias("target")
            .merge(df_src_for_merge.alias("source"), merge_condition)
            .whenMatchedUpdate(set=update_expr)
            .whenNotMatchedInsertAll()
            .execute()
        )

    # ------------------------
    # INSERT OVERWRITE path (partition-level overwrite)
    # ------------------------
    elif DeltaTable.isDeltaTable(spark, target_path) and str(target_load_type).lower() == "insert_overwrite":
        writer = (
            df_source
            .write
            .format("delta")
            .option("mergeSchema", "true")
            .option("partitionOverwriteMode", "dynamic")
        )

        if partition_cols:
            writer = writer.partitionBy(*partition_cols)

        writer.mode("overwrite").save(target_path)

    # ------------------------
    # Initial write / full overwrite path
    # ------------------------
    else:
        writer = (
            df_source
            .write
            .format("delta")
            .option("mergeSchema", "true")
        )

        if partition_cols:
            writer = writer.partitionBy(*partition_cols)

        writer.mode("overwrite").save(target_path)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Set up basic logging
logging.basicConfig(level=logging.INFO, format='[%(levelname)s] %(message)s')


def process_entry(entry, retries=1, delay=5):

    attempt = 0

    while attempt < retries:
        try:
            logging.info(f" Processing table: {entry.target_table_name}")

            # Setup the connection to source lakehouse
            lu_source = lakehouse_utils(
                configs["CDM_WORKSPACE_NAME"],
                configs["CDM_LAKEHOUSE_NAME"]
            )

            # Setup the connection to target lakehouse
            lu_target = lakehouse_utils(
                configs["CDM_WORKSPACE_NAME"],
                configs["CDM_LAKEHOUSE_NAME"]
            )

            # Create an instance of parquet_load_utils
            plu_target = parquet_load_utils(lu_target)
        
            # Create initial log record
            log = plu_target.ExecutionLog(
                master_execution_id=entry.master_execution_id,
                execution_id=str(uuid4()),
                cfg_target_lakehouse_workspace_id=entry.cfg_target_lakehouse_workspace_id,
                cfg_target_lakehouse_id=entry.cfg_target_lakehouse_id,
                schema_name=None,
                table_name=entry.target_table_name,
                partition_clause=entry.partition_clause,
                status="In Progress",
                error_message=None,
                start_timestamp=None,     # Will be auto-filled
                end_timestamp=None,
                duration_sec=None,
                record_count=None
            )

            # Insert initial log record
            plu_target.insert_log_record(log)

            # Source file path
            source_path = lu_source.filesdir + entry.output_path

            # Target table path
            target_path = lu_target.lakehouse_tables_uri() + entry.target_table_name

            spark.conf.set("spark.sql.legacy.parquet.nanosAsLong", "true")

            # Load source file to DF
            df_batch = spark.read.format("parquet").load(source_path)

            # Get Record Count
            record_count = df_batch.count()

            # Add Partition Columns
            if not is_null_or_empty(entry.target_partition_columns):
                if "P_YEAR" in entry.target_partition_columns:
                    df_batch = df_batch.withColumn("P_YEAR", year(col(entry.source_partition_column)))
                if "P_MONTH" in entry.target_partition_columns:
                    df_batch = df_batch.withColumn("P_MONTH", month(col(entry.source_partition_column)))
                if "P_DATE" in entry.target_partition_columns:
                    df_batch = df_batch.withColumn("P_DATE", dayofmonth(col(entry.source_partition_column)))
        
            # Load Data to LakeHouse
            delta_merge_upsert(
                spark = spark,
                df_source = df_batch,
                target_path = target_path,
                target_load_type = entry.target_load_type,
                business_keys_str = entry.business_key,
                partition_cols_str = entry.target_partition_columns
            )


            # Update log record for Completed
            log.status = "Completed"
            log.record_count = record_count
            plu_target.insert_log_record(log)
            logging.info(f" Successfully wrote table: {entry.target_table_name}")

            # Stop the loop
            attempt = retries

        except Exception as e:
            attempt += 1
            logging.warning(f"⚠️ Retry {attempt} failed for {entry.target_table_name}: {e}")
            if attempt >= retries:
                logging.error(f"❌ All retries failed for {entry.target_table_name}")
                log.status = "Failed"
                log.error_message = str(e)
                plu_target.insert_log_record(log)
                #plu_target.update_log_record(log)
            else:
                import time
                time.sleep(delay)
        


#######################################################################################################

table_meta_data = get_latest_table_meta_data()

# Step 1: Group metadata entries by execution_group
grouped_by_execution = defaultdict(list)
for entry in table_meta_data:
    grouped_by_execution[entry.execution_group].append(entry)

# Step 2: Process execution groups sequentially
for group_id in sorted(grouped_by_execution.keys()):

    entries = grouped_by_execution[group_id]

    # Group by source_file_name
    grouped_by_file = defaultdict(list)
    for entry in entries:
        grouped_by_file[entry.source_file_name].append(entry)

    # Sort each file group by update_date
    for file_entries in grouped_by_file.values():
        file_entries.sort(key=lambda x: x.update_date)

    # Define sequential runner for each file group
    def run_file_group(file_entries):
        for entry in file_entries:
            process_entry(entry)

    # Process file groups in parallel
    max_threads = 15
    with ThreadPoolExecutor(max_workers=max_threads) as executor:
        executor.map(run_file_group, grouped_by_file.values())

    logging.info(f" Completed execution group: {group_id}")



#### Final step - Cleanse Log Records ####

# Create a DataFrame of the Completed keys
completed_keys_df = spark.sql("""
SELECT DISTINCT master_execution_id, execution_id, table_name
FROM config.parquet_load_run_log
WHERE status <> 'In Progress'
""")

# Reference the Delta table
dt = DeltaTable.forName(spark, "config.parquet_load_run_log")

# Merge and delete when target status is 'In Progress'
(
  dt.alias("t")
    .merge(
      source=completed_keys_df.alias("c"),
      condition=(
        "t.master_execution_id = c.master_execution_id AND "
        "t.execution_id        = c.execution_id        AND "
        "t.table_name          = c.table_name"
      )
    )
    .whenMatchedDelete(condition="t.status = 'In Progress'")
    .execute()
)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Exit to prevent spark sql debug cell running 
mssparkutils.notebook.exit("success")
