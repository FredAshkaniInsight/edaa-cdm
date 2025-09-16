# Schema: EDL_MDATA

data = [
    {
        "synapse_connection_name": "EIMUATG2LAKE",
        "source_schema_name": "EDL_MDATA",
        "source_table_name": "RS_SITE",
        "export_base_dir": "exports",
        "extract_mode": "incremental",
        "single_date_filter": "WHERE CreatedTimestamp >= '@date' AND CreatedTimestamp < DATEADD(DAY, 1, '@date')",
        "date_range_filter": "WHERE CreatedTimestamp >= '@start_date' AND CreatedTimestamp < DATEADD(DAY, 1, '@end_date')",
        "custom_select_sql": None,
        "execution_group": 2,
        "active_yn": "Y",
        "synapse_sync_fabric_pipeline_id": None,
        "synapse_datasource_name": None,
        "synapse_datasource_location": None,
    },
    {
        "synapse_connection_name": "EIMUATG2LAKE",
        "source_schema_name": "EDL_MDATA",
        "source_table_name": "RS_TENDER",
        "export_base_dir": "exports",
        "extract_mode": "incremental",
        "single_date_filter": "WHERE CreatedDate >= '@date' AND CreatedDate < DATEADD(DAY, 1, '@date')",
        "date_range_filter": "WHERE CreatedDate >= '@start_date' AND CreatedDate < DATEADD(DAY, 1, '@end_date')",
        "custom_select_sql": None,
        "execution_group": 2,
        "active_yn": "Y",
        "synapse_sync_fabric_pipeline_id": None,
        "synapse_datasource_name": None,
        "synapse_datasource_location": None,
    },
]
