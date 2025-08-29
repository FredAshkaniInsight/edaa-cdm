# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "cb74cf9e-279a-42e1-bd9b-997190e3220f",
# META       "default_lakehouse_name": "LH_CDM_CMN",
# META       "default_lakehouse_workspace_id": "ee3448d8-18db-4dbe-a72e-8ffdd761bfd2",
# META       "known_lakehouses": [
# META         {
# META           "id": "cb74cf9e-279a-42e1-bd9b-997190e3220f"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC CREATE TABLE IF NOT EXISTS dim_location_base (
# MAGIC           LOCATION_SK LONG, 
# MAGIC           DATAAREA_ID STRING, 
# MAGIC           BUS_PILLAR_CD STRING, 
# MAGIC           PILLAR_STATE_CD STRING, 
# MAGIC           BRANCH_NUM STRING, 
# MAGIC           BRANCH_SHORT_NM STRING, 
# MAGIC           WAREHOUSE_BRANCH_CD STRING, 
# MAGIC           DIVISION_CD STRING, 
# MAGIC           DISTRIBUTION_CENTRE_CD STRING, 
# MAGIC           WAREHOUSE_CD STRING, 
# MAGIC           CHAMBER_NM STRING, 
# MAGIC           PRIM_ST_LINE STRING, 
# MAGIC           PRIM_LOCY_NM STRING, 
# MAGIC           PRIM_POST_CD STRING, 
# MAGIC           PRIM_PHONE_NUM STRING, 
# MAGIC           PRIM_FAX_NUM STRING, 
# MAGIC           ACTIVE_FLAG STRING, 
# MAGIC           LIQ_LIC_NUM STRING, 
# MAGIC           SOURCE_SYSTEM_CD STRING, 
# MAGIC           EFF_START_DT TIMESTAMP, 
# MAGIC           EFF_END_DT TIMESTAMP, 
# MAGIC           IS_CURRENT BOOLEAN, 
# MAGIC           IS_DELETED BOOLEAN, 
# MAGIC           CREATED_DT TIMESTAMP, 
# MAGIC           UPDATED_DT TIMESTAMP, 
# MAGIC           CREATED_BY STRING, 
# MAGIC           UPDATED_BY STRING, 
# MAGIC           LOCATION_HASH_KEY STRING, 
# MAGIC           CHANGE_HASH_KEY STRING, 
# MAGIC           rn INT 
# MAGIC         )


# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }
