# Synapse extract objects split by schema
# Schema: LOGISTICS
# Auto-generated from 002_Seed_Synapse_Sync_Extract_Config_Rows; dicts unchanged.

data = [
    {'synapse_connection_name': 'EIMUATG2LAKE',
 'source_schema_name': 'LOGISTICS',
 'source_table_name': 'FCT_CONSOLIDATED_EVENTS_COMPLIANCE',
 'extract_mode': 'incremental',
 'single_date_filter': "WHERE UPDATED_DT >= '@date' AND UPDATED_DT < DATEADD(DAY, 1, '@date')",
 'date_range_filter': "WHERE UPDATED_DT >= '@start_date' AND UPDATED_DT < DATEADD(DAY, 1, '@end_date')",
 'custom_select_sql': None,
 'execution_group': 1,
 'active_yn': 'Y',
 'export_base_dir': 'exports',
 'synapse_sync_fabric_pipeline_id': None,
 'synapse_datasource_name': None,
 'synapse_datasource_location': None},
]
