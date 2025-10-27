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
        "active_yn": "N"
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
        "active_yn": "N"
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
        "active_yn": "N"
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
        "active_yn": "N"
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
        "active_yn": "N"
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
        "active_yn": "N"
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
        "active_yn": "N"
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
        "active_yn": "N"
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