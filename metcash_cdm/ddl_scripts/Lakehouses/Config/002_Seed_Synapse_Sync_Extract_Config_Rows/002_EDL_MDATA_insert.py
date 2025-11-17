# Schema: EDL_MDATA

data = [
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
    },
    {
        "synapse_connection_name": "EIMUATG2LAKE",
        "source_schema_name": "EDL_MDATA",
        "source_table_name": "RS_Site",
        "export_base_dir": "exports",
        "extract_mode": "snapshot",
        "single_date_filter": "",
        "date_range_filter": "",
        "custom_select_sql": None,
        "execution_group": 1,
        "active_yn": "Y",
        "synapse_sync_fabric_pipeline_id": None,
        "synapse_datasource_name": None,
        "synapse_datasource_location": None,
    },
    {
        "synapse_connection_name": "EIMUATG2LAKE",
        "source_schema_name": "EDL_MDATA",
        "source_table_name": "RS_Tender",
        "export_base_dir": "exports",
        "extract_mode": "incremental",
        "single_date_filter": "WHERE DataLakeModified_DateTime >= '@date' AND DataLakeModified_DateTime < DATEADD(DAY, 1, '@date')",
        "date_range_filter": "WHERE DataLakeModified_DateTime >= '@start_date' AND DataLakeModified_DateTime < DATEADD(DAY, 1, '@end_date')",
        # Only taking active recent records from synapse
        "custom_select_sql": "CreatedDate >= '2025-01-01' AND Is_Current_Flag = 1",
        "execution_group": 2,
        "active_yn": "Y",
        "synapse_sync_fabric_pipeline_id": None,
        "synapse_datasource_name": None,
        "synapse_datasource_location": None,
    },
    {
        "synapse_connection_name": "EIMUATG2LAKE",
        "source_schema_name": "EDL_MDATA",
        "source_table_name": "RS_Product",
        "export_base_dir": "exports",
        "extract_mode": "incremental",
        "single_date_filter": "WHERE DataLakeModified_DateTime >= '@date' AND DataLakeModified_DateTime < DATEADD(DAY, 1, '@date')",
        "date_range_filter": "WHERE DataLakeModified_DateTime >= '@start_date' AND DataLakeModified_DateTime < DATEADD(DAY, 1, '@end_date')",
        # Only taking active records from synapse (1 month)
        "custom_select_sql": "CreatedDate >= '2025-04-01' and CreatedDate < '2025-05-01' and Is_Current_Flag = 1",
        "execution_group": 2,
        "active_yn": "Y",
        "synapse_sync_fabric_pipeline_id": None,
        "synapse_datasource_name": None,
        "synapse_datasource_location": None,
    },
    {
        "synapse_connection_name": "EIMUATG2LAKE",
        "source_schema_name": "EDL_MDATA",
        "source_table_name": "SF_LoyaltyProgramMember",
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