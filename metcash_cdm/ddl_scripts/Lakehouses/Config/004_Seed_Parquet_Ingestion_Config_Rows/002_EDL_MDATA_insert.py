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

