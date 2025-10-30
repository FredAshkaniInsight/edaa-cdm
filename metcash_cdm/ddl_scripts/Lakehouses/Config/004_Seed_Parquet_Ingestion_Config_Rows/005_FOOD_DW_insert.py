# Schema: FOOD_DW

data = [
    {
        "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
        "cfg_source_lakehouse_id": "edw_lakehouse_id",
        "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
        "cfg_target_lakehouse_id": "cdm_lakehouse_id",
        "source_file_name": "FOOD_DW_FCT_AGG_REBATES_BXFR_MV",
        "source_partition_column": "",
        "business_key": "",
        "target_schema_name": "",
        "target_table_name": "FCT_AGG_REBATES_BXFR_MV",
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
        "source_file_name": "FOOD_DW_FCT_AGG_MIPS_WKLY",
        "source_partition_column": "",
        "business_key": "",
        "target_schema_name": "",
        "target_table_name": "FCT_AGG_MIPS_WKLY",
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
        "source_file_name": "FOOD_DW_FCT_AGG_PM_REBATE_WKLY_MV",
        "source_partition_column": "",
        "business_key": "",
        "target_schema_name": "",
        "target_table_name": "FCT_AGG_PM_REBATE_WKLY_MV",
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
        "source_file_name": "FOOD_DW_DIM_PRODUCT_CATEGORY",
        "source_partition_column": "",
        "business_key": "",
        "target_schema_name": "",
        "target_table_name": "DIM_PRODUCT_CATEGORY",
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
        "source_file_name": "FOOD_DW_SPL_MISSING_PRICING_COND",
        "source_partition_column": "",
        "business_key": "",
        "target_schema_name": "",
        "target_table_name": "SPL_MISSING_PRICING_COND",
        "target_partition_columns": "",
        "target_sort_columns": "",
        "target_load_type": "overwrite",
        "execution_group": 1,
        "active_yn": "Y"
    } ,
    {
        "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
        "cfg_source_lakehouse_id": "edw_lakehouse_id",
        "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
        "cfg_target_lakehouse_id": "cdm_lakehouse_id",
        "source_file_name": "FOOD_DW_FCT_AGG_PCOND_FIN_MTHLY",
        "source_partition_column": "DATE_SK",
        "business_key": "",
        "target_schema_name": "",
        "target_table_name": "DW_FCT_AGG_PCOND_FIN_MTHLY",
        "target_partition_columns": "DATE_SK",
        "target_sort_columns": "",
        "target_load_type": "merge",
        "execution_group": 2,
        "active_yn": "Y"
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

