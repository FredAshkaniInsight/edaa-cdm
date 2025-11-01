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
        "active_yn": "Y",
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
        "active_yn": "Y",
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