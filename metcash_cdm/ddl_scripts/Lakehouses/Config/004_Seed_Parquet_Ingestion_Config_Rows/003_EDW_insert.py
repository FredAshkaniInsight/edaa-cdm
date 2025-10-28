# Schema: EDW

data = [
    {
        "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
        "cfg_source_lakehouse_id": "edw_lakehouse_id",
        "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
        "cfg_target_lakehouse_id": "cdm_lakehouse_id",
        "source_file_name": "EDW_HANA_FCT_INVENTORYOPN_CODEDATE_INT",
        "source_partition_column": "CODE_DATE",
        "business_key": "PK_HASH_SK",
        "target_schema_name": "",
        "target_table_name": "HANA_FCT_INVENTORYOPN_CODEDATE_INT",
        "target_partition_columns": "P_YEAR,P_MONTH",
        "target_sort_columns": "",
        "target_load_type": "merge",
        "execution_group": 2,
        "active_yn": "N"
    },
    {
        "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
        "cfg_source_lakehouse_id": "edw_lakehouse_id",
        "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
        "cfg_target_lakehouse_id": "cdm_lakehouse_id",
        "source_file_name": "EDW_FCT_MAN_POA_SALES",
        "source_partition_column": "",
        "business_key": "",
        "target_schema_name": "",
        "target_table_name": "FCT_MAN_POA_SALES",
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
        "source_file_name": "EDW_ALM_DW_FCT_DAILY_FORECAST_ALLOC",
        "source_partition_column": "CREATED_DT",
        "business_key": "BRANCH_CODE,CUSTOMER_GRP_CD,VALUETYPE,CAL_DT",
        "target_schema_name": "",
        "target_table_name": "ALM_DW_FCT_DAILY_FORECAST_ALLOC",
        "target_partition_columns": "P_YEAR,P_MONTH",
        "target_sort_columns": "",
        "target_load_type": "merge",
        "execution_group": 2,
        "active_yn": "Y"
    },
    {
        "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
        "cfg_source_lakehouse_id": "edw_lakehouse_id",
        "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
        "cfg_target_lakehouse_id": "cdm_lakehouse_id",
        "source_file_name": "EDW_ALM_DW_FCT_DAILY_BUDGET_ALLOC",
        "source_partition_column": "CREATED_DT",
        "business_key": "BRANCH_CODE,CAL_DT,CUSTOMER_GRP_CD,VALUETYPE",
        "target_schema_name": "",
        "target_table_name": "ALM_DW_FCT_DAILY_BUDGET_ALLOC",
        "target_partition_columns": "P_YEAR,P_MONTH",
        "target_sort_columns": "",
        "target_load_type": "merge",
        "execution_group": 2,
        "active_yn": "Y"
    },
    {
        "cfg_source_lakehouse_workspace_id": "edw_workspace_id",
        "cfg_source_lakehouse_id": "edw_lakehouse_id",
        "cfg_target_lakehouse_workspace_id": "cdm_workspace_id",
        "cfg_target_lakehouse_id": "cdm_lakehouse_id",
        "source_file_name": "EDW_FCT_AGG_BUDGET_FOOD",
        "source_partition_column": "",
        "business_key": "",
        "target_schema_name": "",
        "target_table_name": "FCT_AGG_BUDGET_FOOD",
        "target_partition_columns": "",
        "target_sort_columns": "",
        "target_load_type": "overwrite",
        "execution_group": 1,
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

