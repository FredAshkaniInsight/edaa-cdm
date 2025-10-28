# Log table for parquet ingestion run log - Lakehouse version

# Define schema for the table
schema = StructType([
    StructField("master_execution_id", StringType(), True),
    StructField("execution_id", StringType(), True),
    StructField("cfg_target_lakehouse_workspace_id", StringType(), True),
    StructField("cfg_target_lakehouse_id", StringType(), True),
    StructField("schema_name", StringType(), True),
    StructField("table_name", StringType(), True),
    StructField("partition_clause", StringType(), True),
    StructField("status", StringType(), True),
    StructField("error_message", StringType(), True),
    StructField("start_timestamp", LongType(), True),
    StructField("end_timestamp", LongType(), True),
    StructField("duration_sec", LongType(), True),
    StructField("record_count", LongType(), True)
])

target_lakehouse.create_table(
    table_name="parquet_load_run_log",
    schema=schema,
    mode="overwrite",
    partition_by=["master_execution_id"],
    options={
        "parquet.vorder.default": "true",
        "overwriteSchema": "true"
    }
)