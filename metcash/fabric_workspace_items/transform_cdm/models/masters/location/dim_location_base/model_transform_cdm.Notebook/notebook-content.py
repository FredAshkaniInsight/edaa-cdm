# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   }
# META }

# MARKDOWN ********************

# [comment]: # (Attach Default Lakehouse Markdown Cell)
# # 📌 Attach Default Lakehouse
# ❗**Note the code in the cell that follows is required to programatically attach the lakehouse and enable the running of spark.sql(). If this cell fails simply restart your session as this cell MUST be the first command executed on session start.**

# CELL ********************

# MAGIC %%configure
# MAGIC {
# MAGIC     "defaultLakehouse": {  
# MAGIC         "name": "LH_CDM_CMN",
# MAGIC     }
# MAGIC }

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# # 📦 Pip
# Pip installs reqired specifically for this template should occur here

# CELL ********************

# No pip installs needed for this notebook

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# # 🔗 Imports

# CELL ********************

from notebookutils import mssparkutils # type: ignore

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# # #️⃣ Functions

# CELL ********************

def pre_execute_notebook(notebook_file):

    try:
        mssparkutils.notebook.run(notebook_file, {{ notebook_timeout }})
        status = 'PreExecute Notebook Executed'
        error = None
    except Exception as e:
        status = 'No PreExecute Notebook Found'
        error = str(e)

    return status

def post_execute_notebook(notebook_file):

    try:
        mssparkutils.notebook.run(notebook_file, {{ notebook_timeout }})
        status = 'PostExecute Notebook Executed'
        error = None
    except Exception as e:
        status = 'No PostExecute Notebook Found'
        error = str(e)

    return status

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# # Pre-Execution Python Script

# MARKDOWN ********************

# # Declare and Execute Pre-Execution Notebook

# CELL ********************

#Read the context of the notebook
notebook_info = mssparkutils.runtime.context

# Extract the currentNotebookName from the dictionary
current_notebook_name = notebook_info.get("currentNotebookName")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Execute Pre-Execute Notebook
preexecute_notebook_name  = current_notebook_name+ ".preexecute"
pre_execute_notebook(preexecute_notebook_name)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# # Declare and Execute SQL Statements

# CELL ********************


sql = '''
        CREATE TABLE IF NOT EXISTS dim_location_base (
  LOCATION_SK LONG, 
  DATAAREA_ID STRING, 
  BUS_PILLAR_CD STRING, 
  PILLAR_STATE_CD STRING, 
  BRANCH_NUM STRING, 
  BRANCH_SHORT_NM STRING, 
  WAREHOUSE_BRANCH_CD STRING, 
  DIVISION_CD STRING, 
  DISTRIBUTION_CENTRE_CD STRING, 
  WAREHOUSE_CD STRING, 
  CHAMBER_NM STRING, 
  PRIM_ST_LINE STRING, 
  PRIM_LOCY_NM STRING, 
  PRIM_POST_CD STRING, 
  PRIM_PHONE_NUM STRING, 
  PRIM_FAX_NUM STRING, 
  ACTIVE_FLAG STRING, 
  LIQ_LIC_NUM STRING, 
  SOURCE_SYSTEM_CD STRING, 
  EFF_START_DT TIMESTAMP, 
  EFF_END_DT TIMESTAMP, 
  IS_CURRENT BOOLEAN, 
  IS_DELETED BOOLEAN, 
  CREATED_DT TIMESTAMP, 
  UPDATED_DT TIMESTAMP, 
  CREATED_BY STRING, 
  UPDATED_BY STRING, 
  LOCATION_HASH_KEY STRING, 
  CHANGE_HASH_KEY STRING, 
  rn INT 
)'''

for s in sql.split(';\n'):
    spark.sql(s)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


sql = '''
        create or replace table LH_CDM_CMN.dim_location_base
      as
WITH fabric_seq_start AS ( 
    SELECT 2000000000 AS FABRICSEQSTART 
),
current_max_id AS ( 
    SELECT COALESCE(MAX(LOCATION_SK), 0) AS CurrentMaxId
    FROM LH_CDM_CMN.dim_location_base 
),
new_max_id AS ( 
    SELECT
        CASE
            WHEN c.CurrentMaxId < f.FABRICSEQSTART THEN f.FABRICSEQSTART
            ELSE c.CurrentMaxId
        END AS NewMaxId
    FROM current_max_id c
    CROSS JOIN fabric_seq_start f 
),
CTE_D365 AS ( 
    SELECT
        NULL AS LOCATION_SK, 
        il.dataareaid AS DATAAREA_ID, 
        il.inventlocationid AS BRANCH_NUM, 
        NULL AS BRANCH_LONG_NM, 
        il.name AS BRANCH_SHORT_NM, 
        NULL AS MN_COMPANY_CD, 
        NULL AS COUNTRY_CD, 
        NULL AS COMPANY_CD, 
        mik.met_businesspillar AS BUS_PILLAR_CD, 
        lpa.state AS PILLAR_STATE_CD, 
        NULL AS MN_COMP_NM, 
        NULL AS COUNTRY_NM, 
        NULL AS COUNTRY_FORMAL_NM, 
        NULL AS COMP_NM, 
        NULL AS BUS_PILLAR_NM, 
        NULL AS PILLAR_STATE_NUM, 
        NULL AS PILLAR_STATE_NM,         
        NULL AS DIVISION_CD, -- Getting from HANA 
        NULL AS DIVISION_NM, 
        lpa.street AS PRIM_ST_LINE, 
        lpa.city AS PRIM_LOCY_NM, 
        lpa.zipcode AS PRIM_POST_CD,         
        NULL AS PRIM_PHONE_NUM, 
        NULL AS PRIM_FAX_NUM, 
        NULL AS SECOND_ST_LINE, 
        NULL AS SECOND_LOCY_NM, 
        NULL AS SECOND_POST_CD, 
        NULL AS SECOND_PHONE_NUM, 
        NULL AS BOND_REGO_NUM,         
        NULL AS LIQ_LIC_NUM, --  
        NULL AS TRADE_STAT_CD, 
        NULL AS GROCERY_GOODS_IND, 
        NULL AS PERISH_GOODS_IND, 
        NULL AS LIQ_GOODS_IND, 
        NULL AS TBCO_GOODS_IND, 
        NULL AS FRESH_GOODS_IND, 
        NULL AS GEN_MRCH_GOODS_IND, 
        NULL AS ON_LINE_POS_IND, 
        NULL AS TBCO_LIC_NUM, 
        NULL AS CCC_REG_ZONE_CD, 
        NULL AS CCC_WS_DISC_IND, 
        NULL AS CCC_PRICE_ZONE_CD, 
        NULL AS INV_BRCH_NUM,         
        NULL AS WAREHOUSE_BRANCH_CD, 
        NULL AS DISTRIBUTION_CENTRE_CD,         
        NULL AS WAREHOUSE_CD, --WAREHOUSE_CD from PE - ffadwhs ( Warehouse number in dallas) 
        NULL AS MAIN_ADDRESS_COUNTRY_TXT, 
        NULL AS SECOND_ADDRESS_COUNTRY_TXT, 
        NULL AS MAIN_ADDRESS_STATE_TXT, 
        NULL AS SECOND_ADDRESS_STATE_TXT, 
        NULL AS BUSINESS_UNIT_NUM, 
        NULL AS CONV_BRANCH_NUM, 
        NULL AS CHAMBER_NM, -- Manual file - no mapping for this in ERP 
        il.whsenabled AS WAREHOUSE_ENABLED_FLAG, 
        il.metndcwarehouse AS IS_NDC_WAREHOUSE, 
        il.metcsdwarehouse AS IS_CSD_WAREHOUSE, 
        il.inventsiteid AS INVENT_SITE_ID, 
        NULL AS EFF_START_DT, 
        NULL AS EFF_END_DT, 
        'Y' AS ACTIVE_FLAG, 
        CAST(NULL AS BOOLEAN) AS IS_CURRENT, 
        CAST(il.IsDelete AS BOOLEAN) AS IS_DELETED, 
        NULL AS CREATED_BATCH_NO, 
        NULL AS UPDATED_BATCH_NO, 
        CURRENT_TIMESTAMP() AS CREATED_DT, 
        CURRENT_TIMESTAMP() AS UPDATED_DT,         
        'MANUAL' AS CREATED_BY, 
        'MANUAL' AS UPDATED_BY, 
        NULL AS SOURCE_SYSTEM_CD, 
        NULL AS UPSERT_FLAG 
    FROM LH_D365_SC.inventlocation il 
    LEFT JOIN LH_D365_SC.met_industrykeysetup mik
        ON il.metwhsubentity = mik.met_industrykey 
    LEFT JOIN LH_D365_SC.inventlocationlogisticslocation illl
        ON il.recid = illl.inventlocation
        AND il.partition = illl.partition        
    LEFT JOIN LH_D365_SC.logisticslocation ll
        ON illl.location = ll.recid
        AND il.partition = ll.partition        
    LEFT JOIN LH_D365_SC.logisticspostaladdress lpa
        ON ll.recid = lpa.location
        AND il.partition = lpa.partition        
    WHERE il.dataareaid IN (1000, 2000) -- Check if we need to add 8000 (Corporate) 
    AND il.IsDelete IS NULL -- Current record will have NULL value. Hard delete from source will have IsDelete = 1 
    AND ll.ispostaladdress = '1' 
    AND illl.isprimary = '1' 
    AND il.inventlocationtype = '0'     
    AND lpa.validfrom <= current_date() 
    AND lpa.validto >= current_date() 
),
CTE_HANA AS ( 
    SELECT
        BRANCH_SK AS LOCATION_SK, 
        NULL AS DATAAREA_ID, 
        BRANCH_NUM, 
        BRANCH_LONG_NM, 
        BRANCH_SHORT_NM, 
        MN_COMPANY_CD, 
        COUNTRY_CD, 
        COMPANY_CD, 
        BUS_PILLAR_CD, 
        PILLAR_STATE_CD, 
        MN_COMP_NM, 
        COUNTRY_NM, 
        COUNTRY_FORMAL_NM, 
        COMP_NM, 
        BUS_PILLAR_NM, 
        PILLAR_STATE_NUM, 
        PILLAR_STATE_NM, 
        DIVISION_CD, 
        DIVISION_NM, 
        PRIM_ST_LINE, 
        PRIM_LOCY_NM, 
        PRIM_POST_CD, 
        TRY_CAST(PRIM_PHONE_NUM AS bigint) AS PRIM_PHONE_NUM, 
        TRY_CAST(PRIM_FAX_NUM AS bigint) AS PRIM_FAX_NUM, 
        SECOND_ST_LINE, 
        SECOND_LOCY_NM, 
        SECOND_POST_CD, 
        SECOND_PHONE_NUM, 
        BOND_REGO_NUM, 
        LIQ_LIC_NUM, 
        TRADE_STAT_CD, 
        GROCERY_GOODS_IND, 
        PERISH_GOODS_IND, 
        LIQ_GOODS_IND, 
        TBCO_GOODS_IND, 
        FRESH_GOODS_IND, 
        GEN_MRCH_GOODS_IND, 
        ON_LINE_POS_IND, 
        TBCO_LIC_NUM, 
        CCC_REG_ZONE_CD, 
        CCC_WS_DISC_IND, 
        CCC_PRICE_ZONE_CD, 
        INV_BRCH_NUM, 
        WAREHOUSE_BRANCH_CD, 
        DISTRIBUTION_CENTRE_CD, 
        WAREHOUSE_CD, 
        MAIN_ADDRESS_COUNTRY_TXT, 
        SECOND_ADDRESS_COUNTRY_TXT, 
        MAIN_ADDRESS_STATE_TXT, 
        SECOND_ADDRESS_STATE_TXT, 
        BUSINESS_UNIT_NUM, 
        CONV_BRANCH_NUM, 
        CHAMBER_NM, 
        NULL AS WAREHOUSE_ENABLED_FLAG, 
        NULL AS IS_NDC_WAREHOUSE, 
        NULL AS IS_CSD_WAREHOUSE, 
        NULL AS INVENT_SITE_ID, 
        EFF_START_DT, 
        EFF_END_DT, 
        CAST(ACTIVE_FLAG AS VARCHAR(1)) AS ACTIVE_FLAG, 
        CAST(CASE WHEN ACTIVE_FLAG = 'Y' THEN 1 ELSE 0 END AS BOOLEAN) AS IS_CURRENT, 
        CAST(NULL AS BOOLEAN) AS IS_DELETED, 
        CREATED_BATCH_NO, 
        UPDATED_BATCH_NO,         
        CREATED_DT, 
        UPDATED_DT, 
        CREATED_BY, 
        UPDATED_BY, 
        SOURCE_SYSTEM_CD, 
        UPSERT_FLAG 
    FROM LH_CDM_STG.HANA_DIM_BRANCH
),
CTE_FINAL AS (     
    SELECT
        ROW_NUMBER() OVER ( ORDER BY (SELECT NULL)) + (SELECT NewMaxId FROM new_max_id) AS LOCATION_SK, 
        d.DATAAREA_ID, 
        d.BRANCH_NUM, 
        d.BRANCH_LONG_NM, 
        d.BRANCH_SHORT_NM, 
        d.MN_COMPANY_CD, 
        d.COUNTRY_CD, 
        d.COMPANY_CD, 
        d.BUS_PILLAR_CD, 
        d.PILLAR_STATE_CD, 
        d.MN_COMP_NM, 
        d.COUNTRY_NM, 
        d.COUNTRY_FORMAL_NM, 
        d.COMP_NM, 
        d.BUS_PILLAR_NM, 
        d.PILLAR_STATE_NUM, 
        d.PILLAR_STATE_NM, 
        d.DIVISION_CD, 
        d.DIVISION_NM, 
        d.PRIM_ST_LINE, 
        d.PRIM_LOCY_NM, 
        d.PRIM_POST_CD, 
        d.PRIM_PHONE_NUM, 
        d.PRIM_FAX_NUM, 
        d.SECOND_ST_LINE, 
        d.SECOND_LOCY_NM, 
        d.SECOND_POST_CD, 
        d.SECOND_PHONE_NUM, 
        d.BOND_REGO_NUM, 
        d.LIQ_LIC_NUM, 
        d.TRADE_STAT_CD, 
        d.GROCERY_GOODS_IND, 
        d.PERISH_GOODS_IND, 
        d.LIQ_GOODS_IND, 
        d.TBCO_GOODS_IND, 
        d.FRESH_GOODS_IND, 
        d.GEN_MRCH_GOODS_IND, 
        d.ON_LINE_POS_IND, 
        d.TBCO_LIC_NUM, 
        d.CCC_REG_ZONE_CD, 
        d.CCC_WS_DISC_IND, 
        d.CCC_PRICE_ZONE_CD, 
        d.INV_BRCH_NUM, 
        d.WAREHOUSE_BRANCH_CD, 
        d.DISTRIBUTION_CENTRE_CD, 
        d.WAREHOUSE_CD, 
        d.MAIN_ADDRESS_COUNTRY_TXT, 
        d.SECOND_ADDRESS_COUNTRY_TXT, 
        d.MAIN_ADDRESS_STATE_TXT, 
        d.SECOND_ADDRESS_STATE_TXT, 
        d.BUSINESS_UNIT_NUM, 
        d.CONV_BRANCH_NUM, 
        d.CHAMBER_NM, 
        d.WAREHOUSE_ENABLED_FLAG, 
        d.IS_NDC_WAREHOUSE, 
        d.IS_CSD_WAREHOUSE, 
        d.INVENT_SITE_ID, 
        d.EFF_START_DT, 
        d.EFF_END_DT, 
        d.ACTIVE_FLAG, 
        d.IS_CURRENT, 
        d.IS_DELETED, 
        d.CREATED_BATCH_NO, 
        d.UPDATED_BATCH_NO, 
        d.CREATED_DT, 
        d.UPDATED_DT, 
        d.CREATED_BY, 
        d.UPDATED_BY, 
        20 AS SOURCE_SYSTEM_CD, 
        d.UPSERT_FLAG 
    FROM CTE_D365 d 
    LEFT JOIN CTE_HANA h
        ON d.BRANCH_NUM = h.BRANCH_NUM 
    LEFT JOIN LH_CDM_CMN.dim_location_base dl
        ON d.BRANCH_NUM = dl.BRANCH_NUM 
    WHERE h.BRANCH_NUM IS NULL 
    AND dl.BRANCH_NUM IS NULL 
    UNION
    SELECT
        h1.LOCATION_SK AS LOCATION_SK, 
        COALESCE(d1.DATAAREA_ID, h1.DATAAREA_ID) AS DATAAREA_ID, 
        COALESCE(d1.BRANCH_NUM, h1.BRANCH_NUM) AS BRANCH_NUM, 
        COALESCE(d1.BRANCH_LONG_NM, h1.BRANCH_LONG_NM) AS BRANCH_LONG_NM, 
        COALESCE(d1.BRANCH_SHORT_NM, h1.BRANCH_SHORT_NM) AS BRANCH_SHORT_NM, 
        COALESCE(d1.MN_COMPANY_CD, h1.MN_COMPANY_CD) AS MN_COMPANY_CD, 
        COALESCE(d1.COUNTRY_CD, h1.COUNTRY_CD) AS COUNTRY_CD, 
        COALESCE(d1.COMPANY_CD, h1.COMPANY_CD) AS COMPANY_CD, 
        COALESCE(d1.BUS_PILLAR_CD, h1.BUS_PILLAR_CD) AS BUS_PILLAR_CD, 
        COALESCE(d1.PILLAR_STATE_CD, h1.PILLAR_STATE_CD) AS PILLAR_STATE_CD, 
        COALESCE(d1.MN_COMP_NM, h1.MN_COMP_NM) AS MN_COMP_NM, 
        COALESCE(d1.COUNTRY_NM, h1.COUNTRY_NM) AS COUNTRY_NM, 
        COALESCE(d1.COUNTRY_FORMAL_NM, h1.COUNTRY_FORMAL_NM) AS COUNTRY_FORMAL_NM, 
        COALESCE(d1.COMP_NM, h1.COMP_NM) AS COMP_NM, 
        COALESCE(d1.BUS_PILLAR_NM, h1.BUS_PILLAR_NM) AS BUS_PILLAR_NM, 
        COALESCE(d1.PILLAR_STATE_NUM, h1.PILLAR_STATE_NUM) AS PILLAR_STATE_NUM, 
        COALESCE(d1.PILLAR_STATE_NM, h1.PILLAR_STATE_NM) AS PILLAR_STATE_NM, 
        COALESCE(d1.DIVISION_CD, h1.DIVISION_CD) AS DIVISION_CD, 
        COALESCE(d1.DIVISION_NM, h1.DIVISION_NM) AS DIVISION_NM, 
        COALESCE(d1.PRIM_ST_LINE, h1.PRIM_ST_LINE) AS PRIM_ST_LINE, 
        COALESCE(d1.PRIM_LOCY_NM, h1.PRIM_LOCY_NM) AS PRIM_LOCY_NM, 
        COALESCE(d1.PRIM_POST_CD, h1.PRIM_POST_CD) AS PRIM_POST_CD, 
        COALESCE(d1.PRIM_PHONE_NUM, h1.PRIM_PHONE_NUM) AS PRIM_PHONE_NUM, 
        COALESCE(d1.PRIM_FAX_NUM, h1.PRIM_FAX_NUM) AS PRIM_FAX_NUM, 
        COALESCE(d1.SECOND_ST_LINE, h1.SECOND_ST_LINE) AS SECOND_ST_LINE, 
        COALESCE(d1.SECOND_LOCY_NM, h1.SECOND_LOCY_NM) AS SECOND_LOCY_NM, 
        COALESCE(d1.SECOND_POST_CD, h1.SECOND_POST_CD) AS SECOND_POST_CD, 
        COALESCE(d1.SECOND_PHONE_NUM, h1.SECOND_PHONE_NUM) AS SECOND_PHONE_NUM, 
        COALESCE(d1.BOND_REGO_NUM, h1.BOND_REGO_NUM) AS BOND_REGO_NUM, 
        COALESCE(d1.LIQ_LIC_NUM, h1.LIQ_LIC_NUM) AS LIQ_LIC_NUM, 
        COALESCE(d1.TRADE_STAT_CD, h1.TRADE_STAT_CD) AS TRADE_STAT_CD, 
        COALESCE(d1.GROCERY_GOODS_IND, h1.GROCERY_GOODS_IND) AS GROCERY_GOODS_IND, 
        COALESCE(d1.PERISH_GOODS_IND, h1.PERISH_GOODS_IND) AS PERISH_GOODS_IND, 
        COALESCE(d1.LIQ_GOODS_IND, h1.LIQ_GOODS_IND) AS LIQ_GOODS_IND, 
        COALESCE(d1.TBCO_GOODS_IND, h1.TBCO_GOODS_IND) AS TBCO_GOODS_IND, 
        COALESCE(d1.FRESH_GOODS_IND, h1.FRESH_GOODS_IND) AS FRESH_GOODS_IND, 
        COALESCE(d1.GEN_MRCH_GOODS_IND, h1.GEN_MRCH_GOODS_IND) AS GEN_MRCH_GOODS_IND, 
        COALESCE(d1.ON_LINE_POS_IND, h1.ON_LINE_POS_IND) AS ON_LINE_POS_IND, 
        COALESCE(d1.TBCO_LIC_NUM, h1.TBCO_LIC_NUM) AS TBCO_LIC_NUM, 
        COALESCE(d1.CCC_REG_ZONE_CD, h1.CCC_REG_ZONE_CD) AS CCC_REG_ZONE_CD, 
        COALESCE(d1.CCC_WS_DISC_IND, h1.CCC_WS_DISC_IND) AS CCC_WS_DISC_IND, 
        COALESCE(d1.CCC_PRICE_ZONE_CD, h1.CCC_PRICE_ZONE_CD) AS CCC_PRICE_ZONE_CD, 
        COALESCE(d1.INV_BRCH_NUM, h1.INV_BRCH_NUM) AS INV_BRCH_NUM, 
        COALESCE(d1.WAREHOUSE_BRANCH_CD, h1.WAREHOUSE_BRANCH_CD) AS WAREHOUSE_BRANCH_CD, 
        COALESCE(d1.DISTRIBUTION_CENTRE_CD, h1.DISTRIBUTION_CENTRE_CD) AS DISTRIBUTION_CENTRE_CD, 
        COALESCE(d1.WAREHOUSE_CD, h1.WAREHOUSE_CD) AS WAREHOUSE_CD, 
        COALESCE(d1.MAIN_ADDRESS_COUNTRY_TXT, h1.MAIN_ADDRESS_COUNTRY_TXT) AS MAIN_ADDRESS_COUNTRY_TXT, 
        COALESCE(d1.SECOND_ADDRESS_COUNTRY_TXT, h1.SECOND_ADDRESS_COUNTRY_TXT) AS SECOND_ADDRESS_COUNTRY_TXT, 
        COALESCE(d1.MAIN_ADDRESS_STATE_TXT, h1.MAIN_ADDRESS_STATE_TXT) AS MAIN_ADDRESS_STATE_TXT, 
        COALESCE(d1.SECOND_ADDRESS_STATE_TXT, h1.SECOND_ADDRESS_STATE_TXT) AS SECOND_ADDRESS_STATE_TXT, 
        COALESCE(d1.BUSINESS_UNIT_NUM, h1.BUSINESS_UNIT_NUM) AS BUSINESS_UNIT_NUM, 
        COALESCE(d1.CONV_BRANCH_NUM, h1.CONV_BRANCH_NUM) AS CONV_BRANCH_NUM, 
        COALESCE(d1.CHAMBER_NM, h1.CHAMBER_NM) AS CHAMBER_NM, 
        COALESCE(d1.WAREHOUSE_ENABLED_FLAG, h1.WAREHOUSE_ENABLED_FLAG) AS WAREHOUSE_ENABLED_FLAG, 
        COALESCE(d1.IS_NDC_WAREHOUSE, h1.IS_NDC_WAREHOUSE) AS IS_NDC_WAREHOUSE, 
        COALESCE(d1.IS_CSD_WAREHOUSE, h1.IS_CSD_WAREHOUSE) AS IS_CSD_WAREHOUSE, 
        COALESCE(d1.INVENT_SITE_ID, h1.INVENT_SITE_ID) AS INVENT_SITE_ID, 
        COALESCE(d1.EFF_START_DT, h1.EFF_START_DT) AS EFF_START_DT, 
        COALESCE(d1.EFF_END_DT, h1.EFF_END_DT) AS EFF_END_DT, 
        COALESCE(d1.ACTIVE_FLAG, h1.ACTIVE_FLAG) AS ACTIVE_FLAG, 
        COALESCE(d1.IS_CURRENT, h1.IS_CURRENT) AS IS_CURRENT, 
        COALESCE(d1.IS_DELETED, h1.IS_DELETED) AS IS_DELETED, 
        COALESCE(d1.CREATED_BATCH_NO, h1.CREATED_BATCH_NO) AS CREATED_BATCH_NO, 
        COALESCE(d1.UPDATED_BATCH_NO, h1.UPDATED_BATCH_NO) AS UPDATED_BATCH_NO, 
        COALESCE(d1.CREATED_DT, h1.CREATED_DT) AS CREATED_DT, 
        COALESCE(d1.UPDATED_DT, h1.UPDATED_DT) AS UPDATED_DT, 
        COALESCE(d1.CREATED_BY, h1.CREATED_BY) AS CREATED_BY, 
        COALESCE(d1.UPDATED_BY, h1.UPDATED_BY) AS UPDATED_BY, 
        h1.SOURCE_SYSTEM_CD AS SOURCE_SYSTEM_CD, 
        COALESCE(d1.UPSERT_FLAG, h1.UPSERT_FLAG) AS UPSERT_FLAG 
    FROM CTE_D365 d1 
    INNER JOIN (SELECT * FROM CTE_HANA WHERE ACTIVE_FLAG = 'Y') h1
        ON d1.BRANCH_NUM = h1.BRANCH_NUM 
    UNION
    SELECT 
        h2.LOCATION_SK, 
        NULL AS DATAAREA_ID, 
        h2.BRANCH_NUM, 
        h2.BRANCH_LONG_NM, 
        h2.BRANCH_SHORT_NM, 
        h2.MN_COMPANY_CD, 
        h2.COUNTRY_CD, 
        h2.COMPANY_CD, 
        h2.BUS_PILLAR_CD, 
        h2.PILLAR_STATE_CD, 
        h2.MN_COMP_NM, 
        h2.COUNTRY_NM, 
        h2.COUNTRY_FORMAL_NM, 
        h2.COMP_NM, 
        h2.BUS_PILLAR_NM, 
        h2.PILLAR_STATE_NUM, 
        h2.PILLAR_STATE_NM, 
        h2.DIVISION_CD, 
        h2.DIVISION_NM, 
        h2.PRIM_ST_LINE, 
        h2.PRIM_LOCY_NM, 
        h2.PRIM_POST_CD, 
        h2.PRIM_PHONE_NUM, 
        h2.PRIM_FAX_NUM, 
        h2.SECOND_ST_LINE, 
        h2.SECOND_LOCY_NM, 
        h2.SECOND_POST_CD, 
        h2.SECOND_PHONE_NUM, 
        h2.BOND_REGO_NUM, 
        h2.LIQ_LIC_NUM, 
        h2.TRADE_STAT_CD, 
        h2.GROCERY_GOODS_IND, 
        h2.PERISH_GOODS_IND, 
        h2.LIQ_GOODS_IND, 
        h2.TBCO_GOODS_IND, 
        h2.FRESH_GOODS_IND, 
        h2.GEN_MRCH_GOODS_IND, 
        h2.ON_LINE_POS_IND, 
        h2.TBCO_LIC_NUM, 
        h2.CCC_REG_ZONE_CD, 
        h2.CCC_WS_DISC_IND, 
        h2.CCC_PRICE_ZONE_CD, 
        h2.INV_BRCH_NUM, 
        h2.WAREHOUSE_BRANCH_CD, 
        h2.DISTRIBUTION_CENTRE_CD, 
        h2.WAREHOUSE_CD, 
        h2.MAIN_ADDRESS_COUNTRY_TXT, 
        h2.SECOND_ADDRESS_COUNTRY_TXT, 
        h2.MAIN_ADDRESS_STATE_TXT, 
        h2.SECOND_ADDRESS_STATE_TXT, 
        h2.BUSINESS_UNIT_NUM, 
        h2.CONV_BRANCH_NUM, 
        h2.CHAMBER_NM, 
        h2.WAREHOUSE_ENABLED_FLAG, 
        h2.IS_NDC_WAREHOUSE, 
        h2.IS_CSD_WAREHOUSE, 
        h2.INVENT_SITE_ID, 
        h2.EFF_START_DT, 
        h2.EFF_END_DT, 
        h2.ACTIVE_FLAG, 
        h2.IS_CURRENT, 
        h2.IS_DELETED, 
        h2.CREATED_BATCH_NO, 
        h2.UPDATED_BATCH_NO, 
        h2.CREATED_DT, 
        h2.UPDATED_DT, 
        h2.CREATED_BY, 
        h2.UPDATED_BY, 
        h2.SOURCE_SYSTEM_CD, 
        h2.UPSERT_FLAG 
    FROM CTE_D365 d2 
    JOIN (SELECT * FROM CTE_HANA WHERE ACTIVE_FLAG = 'N' ) h2
        ON d2.BRANCH_NUM = h2.BRANCH_NUM 
    UNION
    SELECT 
        h3.LOCATION_SK, 
        NULL AS DATAAREA_ID, 
        h3.BRANCH_NUM, 
        h3.BRANCH_LONG_NM, 
        h3.BRANCH_SHORT_NM, 
        h3.MN_COMPANY_CD, 
        h3.COUNTRY_CD, 
        h3.COMPANY_CD, 
        h3.BUS_PILLAR_CD, 
        h3.PILLAR_STATE_CD, 
        h3.MN_COMP_NM, 
        h3.COUNTRY_NM, 
        h3.COUNTRY_FORMAL_NM, 
        h3.COMP_NM, 
        h3.BUS_PILLAR_NM, 
        h3.PILLAR_STATE_NUM, 
        h3.PILLAR_STATE_NM, 
        h3.DIVISION_CD, 
        h3.DIVISION_NM, 
        h3.PRIM_ST_LINE, 
        h3.PRIM_LOCY_NM, 
        h3.PRIM_POST_CD, 
        h3.PRIM_PHONE_NUM, 
        h3.PRIM_FAX_NUM, 
        h3.SECOND_ST_LINE, 
        h3.SECOND_LOCY_NM, 
        h3.SECOND_POST_CD, 
        h3.SECOND_PHONE_NUM, 
        h3.BOND_REGO_NUM, 
        h3.LIQ_LIC_NUM, 
        h3.TRADE_STAT_CD, 
        h3.GROCERY_GOODS_IND, 
        h3.PERISH_GOODS_IND, 
        h3.LIQ_GOODS_IND, 
        h3.TBCO_GOODS_IND, 
        h3.FRESH_GOODS_IND, 
        h3.GEN_MRCH_GOODS_IND, 
        h3.ON_LINE_POS_IND, 
        h3.TBCO_LIC_NUM, 
        h3.CCC_REG_ZONE_CD, 
        h3.CCC_WS_DISC_IND, 
        h3.CCC_PRICE_ZONE_CD, 
        h3.INV_BRCH_NUM, 
        h3.WAREHOUSE_BRANCH_CD, 
        h3.DISTRIBUTION_CENTRE_CD, 
        h3.WAREHOUSE_CD, 
        h3.MAIN_ADDRESS_COUNTRY_TXT, 
        h3.SECOND_ADDRESS_COUNTRY_TXT, 
        h3.MAIN_ADDRESS_STATE_TXT, 
        h3.SECOND_ADDRESS_STATE_TXT, 
        h3.BUSINESS_UNIT_NUM, 
        h3.CONV_BRANCH_NUM, 
        h3.CHAMBER_NM, 
        h3.WAREHOUSE_ENABLED_FLAG, 
        h3.IS_NDC_WAREHOUSE, 
        h3.IS_CSD_WAREHOUSE, 
        h3.INVENT_SITE_ID, 
        h3.EFF_START_DT, 
        h3.EFF_END_DT, 
        h3.ACTIVE_FLAG, 
        h3.IS_CURRENT, 
        h3.IS_DELETED, 
        h3.CREATED_BATCH_NO, 
        h3.UPDATED_BATCH_NO, 
        h3.CREATED_DT, 
        h3.UPDATED_DT, 
        h3.CREATED_BY, 
        h3.UPDATED_BY, 
        h3.SOURCE_SYSTEM_CD, 
        h3.UPSERT_FLAG 
    FROM CTE_HANA h3 
    LEFT JOIN CTE_D365 d3
        ON d3.BRANCH_NUM = h3.BRANCH_NUM 
    WHERE d3.BRANCH_NUM IS NULL 
),
CTE_Deduped_SRC AS ( 
    SELECT
        LOCATION_SK, 
        DATAAREA_ID, 
        BRANCH_NUM, 
        BRANCH_LONG_NM, 
        BRANCH_SHORT_NM, 
        MN_COMPANY_CD, 
        COUNTRY_CD, 
        COMPANY_CD, 
        BUS_PILLAR_CD, 
        PILLAR_STATE_CD, 
        MN_COMP_NM, 
        COUNTRY_NM, 
        COUNTRY_FORMAL_NM, 
        COMP_NM, 
        BUS_PILLAR_NM, 
        PILLAR_STATE_NUM, 
        PILLAR_STATE_NM, 
        DIVISION_CD, 
        DIVISION_NM, 
        PRIM_ST_LINE, 
        PRIM_LOCY_NM, 
        PRIM_POST_CD, 
        PRIM_PHONE_NUM, 
        PRIM_FAX_NUM, 
        SECOND_ST_LINE, 
        SECOND_LOCY_NM, 
        SECOND_POST_CD, 
        SECOND_PHONE_NUM, 
        BOND_REGO_NUM, 
        LIQ_LIC_NUM, 
        TRADE_STAT_CD, 
        GROCERY_GOODS_IND, 
        PERISH_GOODS_IND, 
        LIQ_GOODS_IND, 
        TBCO_GOODS_IND, 
        FRESH_GOODS_IND, 
        GEN_MRCH_GOODS_IND, 
        ON_LINE_POS_IND, 
        TBCO_LIC_NUM, 
        CCC_REG_ZONE_CD, 
        CCC_WS_DISC_IND, 
        CCC_PRICE_ZONE_CD, 
        INV_BRCH_NUM, 
        WAREHOUSE_BRANCH_CD, 
        DISTRIBUTION_CENTRE_CD, 
        WAREHOUSE_CD, 
        MAIN_ADDRESS_COUNTRY_TXT, 
        SECOND_ADDRESS_COUNTRY_TXT, 
        MAIN_ADDRESS_STATE_TXT, 
        SECOND_ADDRESS_STATE_TXT, 
        BUSINESS_UNIT_NUM, 
        CONV_BRANCH_NUM, 
        CHAMBER_NM, 
        INVENT_SITE_ID, 
        WAREHOUSE_ENABLED_FLAG, 
        IS_NDC_WAREHOUSE, 
        IS_CSD_WAREHOUSE, 
        EFF_START_DT, 
        EFF_END_DT, 
        ACTIVE_FLAG, 
        IS_CURRENT, 
        IS_DELETED, 
        CREATED_BATCH_NO, 
        UPDATED_BATCH_NO, 
        CREATED_DT, 
        UPDATED_DT, 
        CREATED_BY, 
        UPDATED_BY, 
        SOURCE_SYSTEM_CD, 
        UPSERT_FLAG, 
        sha2(
            concat_ws('||',
                BUS_PILLAR_CD, 
                PILLAR_STATE_CD, 
                BRANCH_NUM, 
                BRANCH_SHORT_NM, 
                WAREHOUSE_BRANCH_CD, 
                DIVISION_CD, 
                DISTRIBUTION_CENTRE_CD, 
                WAREHOUSE_CD, 
                CHAMBER_NM, 
                PRIM_ST_LINE, 
                PRIM_LOCY_NM, 
                PRIM_POST_CD, 
                PRIM_PHONE_NUM, 
                PRIM_FAX_NUM, 
                WAREHOUSE_ENABLED_FLAG, 
                LIQ_LIC_NUM, 
                IS_NDC_WAREHOUSE, 
                IS_CSD_WAREHOUSE, 
                INVENT_SITE_ID 
            ),
            256
        ) AS LOCATION_HASH_KEY, 
        sha2(
            concat_ws('||',
                DATAAREA_ID, 
                SOURCE_SYSTEM_CD, 
                EFF_START_DT, 
                EFF_END_DT 
            ),
            256
        ) AS CHANGE_HASH_KEY, 
        ROW_NUMBER() OVER (
            PARTITION BY BRANCH_NUM, ACTIVE_FLAG -- To get latest record for each active_flag
            ORDER BY UPDATED_DT DESC
        ) AS rn 
    FROM CTE_FINAL 
)
SELECT
    LOCATION_SK, 
    DATAAREA_ID, 
    BUS_PILLAR_CD, 
    PILLAR_STATE_CD, 
    BRANCH_NUM, 
    BRANCH_SHORT_NM, 
    WAREHOUSE_BRANCH_CD, 
    DIVISION_CD, 
    DISTRIBUTION_CENTRE_CD, 
    WAREHOUSE_CD, 
    CHAMBER_NM, 
    PRIM_ST_LINE, 
    PRIM_LOCY_NM, 
    PRIM_POST_CD, 
    PRIM_PHONE_NUM, 
    PRIM_FAX_NUM, 
    ACTIVE_FLAG, 
    LIQ_LIC_NUM, 
    SOURCE_SYSTEM_CD, 
    EFF_START_DT, 
    EFF_END_DT, 
    IS_CURRENT, 
    IS_DELETED, 
    CREATED_DT, 
    UPDATED_DT, 
    CREATED_BY, 
    UPDATED_BY, 
    LOCATION_HASH_KEY, 
    CHANGE_HASH_KEY, 
    rn 
FROM CTE_Deduped_SRC'''

for s in sql.split(';\n'):
    spark.sql(s)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


sql = '''
        CREATE TABLE IF NOT EXISTS dim_location_base (
  LOCATION_SK LONG, 
  DATAAREA_ID STRING, 
  BUS_PILLAR_CD STRING, 
  PILLAR_STATE_CD STRING, 
  BRANCH_NUM STRING, 
  BRANCH_SHORT_NM STRING, 
  WAREHOUSE_BRANCH_CD STRING, 
  DIVISION_CD STRING, 
  DISTRIBUTION_CENTRE_CD STRING, 
  WAREHOUSE_CD STRING, 
  CHAMBER_NM STRING, 
  PRIM_ST_LINE STRING, 
  PRIM_LOCY_NM STRING, 
  PRIM_POST_CD STRING, 
  PRIM_PHONE_NUM STRING, 
  PRIM_FAX_NUM STRING, 
  ACTIVE_FLAG STRING, 
  LIQ_LIC_NUM STRING, 
  SOURCE_SYSTEM_CD STRING, 
  EFF_START_DT TIMESTAMP, 
  EFF_END_DT TIMESTAMP, 
  IS_CURRENT BOOLEAN, 
  IS_DELETED BOOLEAN, 
  CREATED_DT TIMESTAMP, 
  UPDATED_DT TIMESTAMP, 
  CREATED_BY STRING, 
  UPDATED_BY STRING, 
  LOCATION_HASH_KEY STRING, 
  CHANGE_HASH_KEY STRING, 
  rn INT 
)'''

for s in sql.split(';\n'):
    spark.sql(s)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


sql = '''
        create or replace table LH_CDM_CMN.dim_location_base
      as
WITH fabric_seq_start AS ( 
    SELECT 2000000000 AS FABRICSEQSTART 
),
current_max_id AS ( 
    SELECT COALESCE(MAX(LOCATION_SK), 0) AS CurrentMaxId
    FROM LH_CDM_CMN.dim_location_base 
),
new_max_id AS ( 
    SELECT
        CASE
            WHEN c.CurrentMaxId < f.FABRICSEQSTART THEN f.FABRICSEQSTART
            ELSE c.CurrentMaxId
        END AS NewMaxId
    FROM current_max_id c
    CROSS JOIN fabric_seq_start f 
),
CTE_D365 AS ( 
    SELECT
        NULL AS LOCATION_SK, 
        il.dataareaid AS DATAAREA_ID, 
        il.inventlocationid AS BRANCH_NUM, 
        NULL AS BRANCH_LONG_NM, 
        il.name AS BRANCH_SHORT_NM, 
        NULL AS MN_COMPANY_CD, 
        NULL AS COUNTRY_CD, 
        NULL AS COMPANY_CD, 
        mik.met_businesspillar AS BUS_PILLAR_CD, 
        lpa.state AS PILLAR_STATE_CD, 
        NULL AS MN_COMP_NM, 
        NULL AS COUNTRY_NM, 
        NULL AS COUNTRY_FORMAL_NM, 
        NULL AS COMP_NM, 
        NULL AS BUS_PILLAR_NM, 
        NULL AS PILLAR_STATE_NUM, 
        NULL AS PILLAR_STATE_NM,         
        NULL AS DIVISION_CD, -- Getting from HANA 
        NULL AS DIVISION_NM, 
        lpa.street AS PRIM_ST_LINE, 
        lpa.city AS PRIM_LOCY_NM, 
        lpa.zipcode AS PRIM_POST_CD,         
        NULL AS PRIM_PHONE_NUM, 
        NULL AS PRIM_FAX_NUM, 
        NULL AS SECOND_ST_LINE, 
        NULL AS SECOND_LOCY_NM, 
        NULL AS SECOND_POST_CD, 
        NULL AS SECOND_PHONE_NUM, 
        NULL AS BOND_REGO_NUM,         
        NULL AS LIQ_LIC_NUM, --  
        NULL AS TRADE_STAT_CD, 
        NULL AS GROCERY_GOODS_IND, 
        NULL AS PERISH_GOODS_IND, 
        NULL AS LIQ_GOODS_IND, 
        NULL AS TBCO_GOODS_IND, 
        NULL AS FRESH_GOODS_IND, 
        NULL AS GEN_MRCH_GOODS_IND, 
        NULL AS ON_LINE_POS_IND, 
        NULL AS TBCO_LIC_NUM, 
        NULL AS CCC_REG_ZONE_CD, 
        NULL AS CCC_WS_DISC_IND, 
        NULL AS CCC_PRICE_ZONE_CD, 
        NULL AS INV_BRCH_NUM,         
        NULL AS WAREHOUSE_BRANCH_CD, 
        NULL AS DISTRIBUTION_CENTRE_CD,         
        NULL AS WAREHOUSE_CD, --WAREHOUSE_CD from PE - ffadwhs ( Warehouse number in dallas) 
        NULL AS MAIN_ADDRESS_COUNTRY_TXT, 
        NULL AS SECOND_ADDRESS_COUNTRY_TXT, 
        NULL AS MAIN_ADDRESS_STATE_TXT, 
        NULL AS SECOND_ADDRESS_STATE_TXT, 
        NULL AS BUSINESS_UNIT_NUM, 
        NULL AS CONV_BRANCH_NUM, 
        NULL AS CHAMBER_NM, -- Manual file - no mapping for this in ERP 
        il.whsenabled AS WAREHOUSE_ENABLED_FLAG, 
        il.metndcwarehouse AS IS_NDC_WAREHOUSE, 
        il.metcsdwarehouse AS IS_CSD_WAREHOUSE, 
        il.inventsiteid AS INVENT_SITE_ID, 
        NULL AS EFF_START_DT, 
        NULL AS EFF_END_DT, 
        'Y' AS ACTIVE_FLAG, 
        CAST(NULL AS BOOLEAN) AS IS_CURRENT, 
        CAST(il.IsDelete AS BOOLEAN) AS IS_DELETED, 
        NULL AS CREATED_BATCH_NO, 
        NULL AS UPDATED_BATCH_NO, 
        CURRENT_TIMESTAMP() AS CREATED_DT, 
        CURRENT_TIMESTAMP() AS UPDATED_DT,         
        'MANUAL' AS CREATED_BY, 
        'MANUAL' AS UPDATED_BY, 
        NULL AS SOURCE_SYSTEM_CD, 
        NULL AS UPSERT_FLAG 
    FROM LH_D365_SC.inventlocation il 
    LEFT JOIN LH_D365_SC.met_industrykeysetup mik
        ON il.metwhsubentity = mik.met_industrykey 
    LEFT JOIN LH_D365_SC.inventlocationlogisticslocation illl
        ON il.recid = illl.inventlocation
        AND il.partition = illl.partition        
    LEFT JOIN LH_D365_SC.logisticslocation ll
        ON illl.location = ll.recid
        AND il.partition = ll.partition        
    LEFT JOIN LH_D365_SC.logisticspostaladdress lpa
        ON ll.recid = lpa.location
        AND il.partition = lpa.partition        
    WHERE il.dataareaid IN (1000, 2000) -- Check if we need to add 8000 (Corporate) 
    AND il.IsDelete IS NULL -- Current record will have NULL value. Hard delete from source will have IsDelete = 1 
    AND ll.ispostaladdress = '1' 
    AND illl.isprimary = '1' 
    AND il.inventlocationtype = '0'     
    AND lpa.validfrom <= current_date() 
    AND lpa.validto >= current_date() 
),
CTE_HANA AS ( 
    SELECT
        BRANCH_SK AS LOCATION_SK, 
        NULL AS DATAAREA_ID, 
        BRANCH_NUM, 
        BRANCH_LONG_NM, 
        BRANCH_SHORT_NM, 
        MN_COMPANY_CD, 
        COUNTRY_CD, 
        COMPANY_CD, 
        BUS_PILLAR_CD, 
        PILLAR_STATE_CD, 
        MN_COMP_NM, 
        COUNTRY_NM, 
        COUNTRY_FORMAL_NM, 
        COMP_NM, 
        BUS_PILLAR_NM, 
        PILLAR_STATE_NUM, 
        PILLAR_STATE_NM, 
        DIVISION_CD, 
        DIVISION_NM, 
        PRIM_ST_LINE, 
        PRIM_LOCY_NM, 
        PRIM_POST_CD, 
        TRY_CAST(PRIM_PHONE_NUM AS bigint) AS PRIM_PHONE_NUM, 
        TRY_CAST(PRIM_FAX_NUM AS bigint) AS PRIM_FAX_NUM, 
        SECOND_ST_LINE, 
        SECOND_LOCY_NM, 
        SECOND_POST_CD, 
        SECOND_PHONE_NUM, 
        BOND_REGO_NUM, 
        LIQ_LIC_NUM, 
        TRADE_STAT_CD, 
        GROCERY_GOODS_IND, 
        PERISH_GOODS_IND, 
        LIQ_GOODS_IND, 
        TBCO_GOODS_IND, 
        FRESH_GOODS_IND, 
        GEN_MRCH_GOODS_IND, 
        ON_LINE_POS_IND, 
        TBCO_LIC_NUM, 
        CCC_REG_ZONE_CD, 
        CCC_WS_DISC_IND, 
        CCC_PRICE_ZONE_CD, 
        INV_BRCH_NUM, 
        WAREHOUSE_BRANCH_CD, 
        DISTRIBUTION_CENTRE_CD, 
        WAREHOUSE_CD, 
        MAIN_ADDRESS_COUNTRY_TXT, 
        SECOND_ADDRESS_COUNTRY_TXT, 
        MAIN_ADDRESS_STATE_TXT, 
        SECOND_ADDRESS_STATE_TXT, 
        BUSINESS_UNIT_NUM, 
        CONV_BRANCH_NUM, 
        CHAMBER_NM, 
        NULL AS WAREHOUSE_ENABLED_FLAG, 
        NULL AS IS_NDC_WAREHOUSE, 
        NULL AS IS_CSD_WAREHOUSE, 
        NULL AS INVENT_SITE_ID, 
        EFF_START_DT, 
        EFF_END_DT, 
        CAST(ACTIVE_FLAG AS VARCHAR(1)) AS ACTIVE_FLAG, 
        CAST(CASE WHEN ACTIVE_FLAG = 'Y' THEN 1 ELSE 0 END AS BOOLEAN) AS IS_CURRENT, 
        CAST(NULL AS BOOLEAN) AS IS_DELETED, 
        CREATED_BATCH_NO, 
        UPDATED_BATCH_NO,         
        CREATED_DT, 
        UPDATED_DT, 
        CREATED_BY, 
        UPDATED_BY, 
        SOURCE_SYSTEM_CD, 
        UPSERT_FLAG 
    FROM LH_CDM_STG.HANA_DIM_BRANCH
),
CTE_FINAL AS (     
    SELECT
        ROW_NUMBER() OVER ( ORDER BY (SELECT NULL)) + (SELECT NewMaxId FROM new_max_id) AS LOCATION_SK, 
        d.DATAAREA_ID, 
        d.BRANCH_NUM, 
        d.BRANCH_LONG_NM, 
        d.BRANCH_SHORT_NM, 
        d.MN_COMPANY_CD, 
        d.COUNTRY_CD, 
        d.COMPANY_CD, 
        d.BUS_PILLAR_CD, 
        d.PILLAR_STATE_CD, 
        d.MN_COMP_NM, 
        d.COUNTRY_NM, 
        d.COUNTRY_FORMAL_NM, 
        d.COMP_NM, 
        d.BUS_PILLAR_NM, 
        d.PILLAR_STATE_NUM, 
        d.PILLAR_STATE_NM, 
        d.DIVISION_CD, 
        d.DIVISION_NM, 
        d.PRIM_ST_LINE, 
        d.PRIM_LOCY_NM, 
        d.PRIM_POST_CD, 
        d.PRIM_PHONE_NUM, 
        d.PRIM_FAX_NUM, 
        d.SECOND_ST_LINE, 
        d.SECOND_LOCY_NM, 
        d.SECOND_POST_CD, 
        d.SECOND_PHONE_NUM, 
        d.BOND_REGO_NUM, 
        d.LIQ_LIC_NUM, 
        d.TRADE_STAT_CD, 
        d.GROCERY_GOODS_IND, 
        d.PERISH_GOODS_IND, 
        d.LIQ_GOODS_IND, 
        d.TBCO_GOODS_IND, 
        d.FRESH_GOODS_IND, 
        d.GEN_MRCH_GOODS_IND, 
        d.ON_LINE_POS_IND, 
        d.TBCO_LIC_NUM, 
        d.CCC_REG_ZONE_CD, 
        d.CCC_WS_DISC_IND, 
        d.CCC_PRICE_ZONE_CD, 
        d.INV_BRCH_NUM, 
        d.WAREHOUSE_BRANCH_CD, 
        d.DISTRIBUTION_CENTRE_CD, 
        d.WAREHOUSE_CD, 
        d.MAIN_ADDRESS_COUNTRY_TXT, 
        d.SECOND_ADDRESS_COUNTRY_TXT, 
        d.MAIN_ADDRESS_STATE_TXT, 
        d.SECOND_ADDRESS_STATE_TXT, 
        d.BUSINESS_UNIT_NUM, 
        d.CONV_BRANCH_NUM, 
        d.CHAMBER_NM, 
        d.WAREHOUSE_ENABLED_FLAG, 
        d.IS_NDC_WAREHOUSE, 
        d.IS_CSD_WAREHOUSE, 
        d.INVENT_SITE_ID, 
        d.EFF_START_DT, 
        d.EFF_END_DT, 
        d.ACTIVE_FLAG, 
        d.IS_CURRENT, 
        d.IS_DELETED, 
        d.CREATED_BATCH_NO, 
        d.UPDATED_BATCH_NO, 
        d.CREATED_DT, 
        d.UPDATED_DT, 
        d.CREATED_BY, 
        d.UPDATED_BY, 
        20 AS SOURCE_SYSTEM_CD, 
        d.UPSERT_FLAG 
    FROM CTE_D365 d 
    LEFT JOIN CTE_HANA h
        ON d.BRANCH_NUM = h.BRANCH_NUM 
    LEFT JOIN LH_CDM_CMN.dim_location_base dl
        ON d.BRANCH_NUM = dl.BRANCH_NUM 
    WHERE h.BRANCH_NUM IS NULL 
    AND dl.BRANCH_NUM IS NULL 
    UNION
    SELECT
        h1.LOCATION_SK AS LOCATION_SK, 
        COALESCE(d1.DATAAREA_ID, h1.DATAAREA_ID) AS DATAAREA_ID, 
        COALESCE(d1.BRANCH_NUM, h1.BRANCH_NUM) AS BRANCH_NUM, 
        COALESCE(d1.BRANCH_LONG_NM, h1.BRANCH_LONG_NM) AS BRANCH_LONG_NM, 
        COALESCE(d1.BRANCH_SHORT_NM, h1.BRANCH_SHORT_NM) AS BRANCH_SHORT_NM, 
        COALESCE(d1.MN_COMPANY_CD, h1.MN_COMPANY_CD) AS MN_COMPANY_CD, 
        COALESCE(d1.COUNTRY_CD, h1.COUNTRY_CD) AS COUNTRY_CD, 
        COALESCE(d1.COMPANY_CD, h1.COMPANY_CD) AS COMPANY_CD, 
        COALESCE(d1.BUS_PILLAR_CD, h1.BUS_PILLAR_CD) AS BUS_PILLAR_CD, 
        COALESCE(d1.PILLAR_STATE_CD, h1.PILLAR_STATE_CD) AS PILLAR_STATE_CD, 
        COALESCE(d1.MN_COMP_NM, h1.MN_COMP_NM) AS MN_COMP_NM, 
        COALESCE(d1.COUNTRY_NM, h1.COUNTRY_NM) AS COUNTRY_NM, 
        COALESCE(d1.COUNTRY_FORMAL_NM, h1.COUNTRY_FORMAL_NM) AS COUNTRY_FORMAL_NM, 
        COALESCE(d1.COMP_NM, h1.COMP_NM) AS COMP_NM, 
        COALESCE(d1.BUS_PILLAR_NM, h1.BUS_PILLAR_NM) AS BUS_PILLAR_NM, 
        COALESCE(d1.PILLAR_STATE_NUM, h1.PILLAR_STATE_NUM) AS PILLAR_STATE_NUM, 
        COALESCE(d1.PILLAR_STATE_NM, h1.PILLAR_STATE_NM) AS PILLAR_STATE_NM, 
        COALESCE(d1.DIVISION_CD, h1.DIVISION_CD) AS DIVISION_CD, 
        COALESCE(d1.DIVISION_NM, h1.DIVISION_NM) AS DIVISION_NM, 
        COALESCE(d1.PRIM_ST_LINE, h1.PRIM_ST_LINE) AS PRIM_ST_LINE, 
        COALESCE(d1.PRIM_LOCY_NM, h1.PRIM_LOCY_NM) AS PRIM_LOCY_NM, 
        COALESCE(d1.PRIM_POST_CD, h1.PRIM_POST_CD) AS PRIM_POST_CD, 
        COALESCE(d1.PRIM_PHONE_NUM, h1.PRIM_PHONE_NUM) AS PRIM_PHONE_NUM, 
        COALESCE(d1.PRIM_FAX_NUM, h1.PRIM_FAX_NUM) AS PRIM_FAX_NUM, 
        COALESCE(d1.SECOND_ST_LINE, h1.SECOND_ST_LINE) AS SECOND_ST_LINE, 
        COALESCE(d1.SECOND_LOCY_NM, h1.SECOND_LOCY_NM) AS SECOND_LOCY_NM, 
        COALESCE(d1.SECOND_POST_CD, h1.SECOND_POST_CD) AS SECOND_POST_CD, 
        COALESCE(d1.SECOND_PHONE_NUM, h1.SECOND_PHONE_NUM) AS SECOND_PHONE_NUM, 
        COALESCE(d1.BOND_REGO_NUM, h1.BOND_REGO_NUM) AS BOND_REGO_NUM, 
        COALESCE(d1.LIQ_LIC_NUM, h1.LIQ_LIC_NUM) AS LIQ_LIC_NUM, 
        COALESCE(d1.TRADE_STAT_CD, h1.TRADE_STAT_CD) AS TRADE_STAT_CD, 
        COALESCE(d1.GROCERY_GOODS_IND, h1.GROCERY_GOODS_IND) AS GROCERY_GOODS_IND, 
        COALESCE(d1.PERISH_GOODS_IND, h1.PERISH_GOODS_IND) AS PERISH_GOODS_IND, 
        COALESCE(d1.LIQ_GOODS_IND, h1.LIQ_GOODS_IND) AS LIQ_GOODS_IND, 
        COALESCE(d1.TBCO_GOODS_IND, h1.TBCO_GOODS_IND) AS TBCO_GOODS_IND, 
        COALESCE(d1.FRESH_GOODS_IND, h1.FRESH_GOODS_IND) AS FRESH_GOODS_IND, 
        COALESCE(d1.GEN_MRCH_GOODS_IND, h1.GEN_MRCH_GOODS_IND) AS GEN_MRCH_GOODS_IND, 
        COALESCE(d1.ON_LINE_POS_IND, h1.ON_LINE_POS_IND) AS ON_LINE_POS_IND, 
        COALESCE(d1.TBCO_LIC_NUM, h1.TBCO_LIC_NUM) AS TBCO_LIC_NUM, 
        COALESCE(d1.CCC_REG_ZONE_CD, h1.CCC_REG_ZONE_CD) AS CCC_REG_ZONE_CD, 
        COALESCE(d1.CCC_WS_DISC_IND, h1.CCC_WS_DISC_IND) AS CCC_WS_DISC_IND, 
        COALESCE(d1.CCC_PRICE_ZONE_CD, h1.CCC_PRICE_ZONE_CD) AS CCC_PRICE_ZONE_CD, 
        COALESCE(d1.INV_BRCH_NUM, h1.INV_BRCH_NUM) AS INV_BRCH_NUM, 
        COALESCE(d1.WAREHOUSE_BRANCH_CD, h1.WAREHOUSE_BRANCH_CD) AS WAREHOUSE_BRANCH_CD, 
        COALESCE(d1.DISTRIBUTION_CENTRE_CD, h1.DISTRIBUTION_CENTRE_CD) AS DISTRIBUTION_CENTRE_CD, 
        COALESCE(d1.WAREHOUSE_CD, h1.WAREHOUSE_CD) AS WAREHOUSE_CD, 
        COALESCE(d1.MAIN_ADDRESS_COUNTRY_TXT, h1.MAIN_ADDRESS_COUNTRY_TXT) AS MAIN_ADDRESS_COUNTRY_TXT, 
        COALESCE(d1.SECOND_ADDRESS_COUNTRY_TXT, h1.SECOND_ADDRESS_COUNTRY_TXT) AS SECOND_ADDRESS_COUNTRY_TXT, 
        COALESCE(d1.MAIN_ADDRESS_STATE_TXT, h1.MAIN_ADDRESS_STATE_TXT) AS MAIN_ADDRESS_STATE_TXT, 
        COALESCE(d1.SECOND_ADDRESS_STATE_TXT, h1.SECOND_ADDRESS_STATE_TXT) AS SECOND_ADDRESS_STATE_TXT, 
        COALESCE(d1.BUSINESS_UNIT_NUM, h1.BUSINESS_UNIT_NUM) AS BUSINESS_UNIT_NUM, 
        COALESCE(d1.CONV_BRANCH_NUM, h1.CONV_BRANCH_NUM) AS CONV_BRANCH_NUM, 
        COALESCE(d1.CHAMBER_NM, h1.CHAMBER_NM) AS CHAMBER_NM, 
        COALESCE(d1.WAREHOUSE_ENABLED_FLAG, h1.WAREHOUSE_ENABLED_FLAG) AS WAREHOUSE_ENABLED_FLAG, 
        COALESCE(d1.IS_NDC_WAREHOUSE, h1.IS_NDC_WAREHOUSE) AS IS_NDC_WAREHOUSE, 
        COALESCE(d1.IS_CSD_WAREHOUSE, h1.IS_CSD_WAREHOUSE) AS IS_CSD_WAREHOUSE, 
        COALESCE(d1.INVENT_SITE_ID, h1.INVENT_SITE_ID) AS INVENT_SITE_ID, 
        COALESCE(d1.EFF_START_DT, h1.EFF_START_DT) AS EFF_START_DT, 
        COALESCE(d1.EFF_END_DT, h1.EFF_END_DT) AS EFF_END_DT, 
        COALESCE(d1.ACTIVE_FLAG, h1.ACTIVE_FLAG) AS ACTIVE_FLAG, 
        COALESCE(d1.IS_CURRENT, h1.IS_CURRENT) AS IS_CURRENT, 
        COALESCE(d1.IS_DELETED, h1.IS_DELETED) AS IS_DELETED, 
        COALESCE(d1.CREATED_BATCH_NO, h1.CREATED_BATCH_NO) AS CREATED_BATCH_NO, 
        COALESCE(d1.UPDATED_BATCH_NO, h1.UPDATED_BATCH_NO) AS UPDATED_BATCH_NO, 
        COALESCE(d1.CREATED_DT, h1.CREATED_DT) AS CREATED_DT, 
        COALESCE(d1.UPDATED_DT, h1.UPDATED_DT) AS UPDATED_DT, 
        COALESCE(d1.CREATED_BY, h1.CREATED_BY) AS CREATED_BY, 
        COALESCE(d1.UPDATED_BY, h1.UPDATED_BY) AS UPDATED_BY, 
        h1.SOURCE_SYSTEM_CD AS SOURCE_SYSTEM_CD, 
        COALESCE(d1.UPSERT_FLAG, h1.UPSERT_FLAG) AS UPSERT_FLAG 
    FROM CTE_D365 d1 
    INNER JOIN (SELECT * FROM CTE_HANA WHERE ACTIVE_FLAG = 'Y') h1
        ON d1.BRANCH_NUM = h1.BRANCH_NUM 
    UNION
    SELECT 
        h2.LOCATION_SK, 
        NULL AS DATAAREA_ID, 
        h2.BRANCH_NUM, 
        h2.BRANCH_LONG_NM, 
        h2.BRANCH_SHORT_NM, 
        h2.MN_COMPANY_CD, 
        h2.COUNTRY_CD, 
        h2.COMPANY_CD, 
        h2.BUS_PILLAR_CD, 
        h2.PILLAR_STATE_CD, 
        h2.MN_COMP_NM, 
        h2.COUNTRY_NM, 
        h2.COUNTRY_FORMAL_NM, 
        h2.COMP_NM, 
        h2.BUS_PILLAR_NM, 
        h2.PILLAR_STATE_NUM, 
        h2.PILLAR_STATE_NM, 
        h2.DIVISION_CD, 
        h2.DIVISION_NM, 
        h2.PRIM_ST_LINE, 
        h2.PRIM_LOCY_NM, 
        h2.PRIM_POST_CD, 
        h2.PRIM_PHONE_NUM, 
        h2.PRIM_FAX_NUM, 
        h2.SECOND_ST_LINE, 
        h2.SECOND_LOCY_NM, 
        h2.SECOND_POST_CD, 
        h2.SECOND_PHONE_NUM, 
        h2.BOND_REGO_NUM, 
        h2.LIQ_LIC_NUM, 
        h2.TRADE_STAT_CD, 
        h2.GROCERY_GOODS_IND, 
        h2.PERISH_GOODS_IND, 
        h2.LIQ_GOODS_IND, 
        h2.TBCO_GOODS_IND, 
        h2.FRESH_GOODS_IND, 
        h2.GEN_MRCH_GOODS_IND, 
        h2.ON_LINE_POS_IND, 
        h2.TBCO_LIC_NUM, 
        h2.CCC_REG_ZONE_CD, 
        h2.CCC_WS_DISC_IND, 
        h2.CCC_PRICE_ZONE_CD, 
        h2.INV_BRCH_NUM, 
        h2.WAREHOUSE_BRANCH_CD, 
        h2.DISTRIBUTION_CENTRE_CD, 
        h2.WAREHOUSE_CD, 
        h2.MAIN_ADDRESS_COUNTRY_TXT, 
        h2.SECOND_ADDRESS_COUNTRY_TXT, 
        h2.MAIN_ADDRESS_STATE_TXT, 
        h2.SECOND_ADDRESS_STATE_TXT, 
        h2.BUSINESS_UNIT_NUM, 
        h2.CONV_BRANCH_NUM, 
        h2.CHAMBER_NM, 
        h2.WAREHOUSE_ENABLED_FLAG, 
        h2.IS_NDC_WAREHOUSE, 
        h2.IS_CSD_WAREHOUSE, 
        h2.INVENT_SITE_ID, 
        h2.EFF_START_DT, 
        h2.EFF_END_DT, 
        h2.ACTIVE_FLAG, 
        h2.IS_CURRENT, 
        h2.IS_DELETED, 
        h2.CREATED_BATCH_NO, 
        h2.UPDATED_BATCH_NO, 
        h2.CREATED_DT, 
        h2.UPDATED_DT, 
        h2.CREATED_BY, 
        h2.UPDATED_BY, 
        h2.SOURCE_SYSTEM_CD, 
        h2.UPSERT_FLAG 
    FROM CTE_D365 d2 
    JOIN (SELECT * FROM CTE_HANA WHERE ACTIVE_FLAG = 'N' ) h2
        ON d2.BRANCH_NUM = h2.BRANCH_NUM 
    UNION
    SELECT 
        h3.LOCATION_SK, 
        NULL AS DATAAREA_ID, 
        h3.BRANCH_NUM, 
        h3.BRANCH_LONG_NM, 
        h3.BRANCH_SHORT_NM, 
        h3.MN_COMPANY_CD, 
        h3.COUNTRY_CD, 
        h3.COMPANY_CD, 
        h3.BUS_PILLAR_CD, 
        h3.PILLAR_STATE_CD, 
        h3.MN_COMP_NM, 
        h3.COUNTRY_NM, 
        h3.COUNTRY_FORMAL_NM, 
        h3.COMP_NM, 
        h3.BUS_PILLAR_NM, 
        h3.PILLAR_STATE_NUM, 
        h3.PILLAR_STATE_NM, 
        h3.DIVISION_CD, 
        h3.DIVISION_NM, 
        h3.PRIM_ST_LINE, 
        h3.PRIM_LOCY_NM, 
        h3.PRIM_POST_CD, 
        h3.PRIM_PHONE_NUM, 
        h3.PRIM_FAX_NUM, 
        h3.SECOND_ST_LINE, 
        h3.SECOND_LOCY_NM, 
        h3.SECOND_POST_CD, 
        h3.SECOND_PHONE_NUM, 
        h3.BOND_REGO_NUM, 
        h3.LIQ_LIC_NUM, 
        h3.TRADE_STAT_CD, 
        h3.GROCERY_GOODS_IND, 
        h3.PERISH_GOODS_IND, 
        h3.LIQ_GOODS_IND, 
        h3.TBCO_GOODS_IND, 
        h3.FRESH_GOODS_IND, 
        h3.GEN_MRCH_GOODS_IND, 
        h3.ON_LINE_POS_IND, 
        h3.TBCO_LIC_NUM, 
        h3.CCC_REG_ZONE_CD, 
        h3.CCC_WS_DISC_IND, 
        h3.CCC_PRICE_ZONE_CD, 
        h3.INV_BRCH_NUM, 
        h3.WAREHOUSE_BRANCH_CD, 
        h3.DISTRIBUTION_CENTRE_CD, 
        h3.WAREHOUSE_CD, 
        h3.MAIN_ADDRESS_COUNTRY_TXT, 
        h3.SECOND_ADDRESS_COUNTRY_TXT, 
        h3.MAIN_ADDRESS_STATE_TXT, 
        h3.SECOND_ADDRESS_STATE_TXT, 
        h3.BUSINESS_UNIT_NUM, 
        h3.CONV_BRANCH_NUM, 
        h3.CHAMBER_NM, 
        h3.WAREHOUSE_ENABLED_FLAG, 
        h3.IS_NDC_WAREHOUSE, 
        h3.IS_CSD_WAREHOUSE, 
        h3.INVENT_SITE_ID, 
        h3.EFF_START_DT, 
        h3.EFF_END_DT, 
        h3.ACTIVE_FLAG, 
        h3.IS_CURRENT, 
        h3.IS_DELETED, 
        h3.CREATED_BATCH_NO, 
        h3.UPDATED_BATCH_NO, 
        h3.CREATED_DT, 
        h3.UPDATED_DT, 
        h3.CREATED_BY, 
        h3.UPDATED_BY, 
        h3.SOURCE_SYSTEM_CD, 
        h3.UPSERT_FLAG 
    FROM CTE_HANA h3 
    LEFT JOIN CTE_D365 d3
        ON d3.BRANCH_NUM = h3.BRANCH_NUM 
    WHERE d3.BRANCH_NUM IS NULL 
),
CTE_Deduped_SRC AS ( 
    SELECT
        LOCATION_SK, 
        DATAAREA_ID, 
        BRANCH_NUM, 
        BRANCH_LONG_NM, 
        BRANCH_SHORT_NM, 
        MN_COMPANY_CD, 
        COUNTRY_CD, 
        COMPANY_CD, 
        BUS_PILLAR_CD, 
        PILLAR_STATE_CD, 
        MN_COMP_NM, 
        COUNTRY_NM, 
        COUNTRY_FORMAL_NM, 
        COMP_NM, 
        BUS_PILLAR_NM, 
        PILLAR_STATE_NUM, 
        PILLAR_STATE_NM, 
        DIVISION_CD, 
        DIVISION_NM, 
        PRIM_ST_LINE, 
        PRIM_LOCY_NM, 
        PRIM_POST_CD, 
        PRIM_PHONE_NUM, 
        PRIM_FAX_NUM, 
        SECOND_ST_LINE, 
        SECOND_LOCY_NM, 
        SECOND_POST_CD, 
        SECOND_PHONE_NUM, 
        BOND_REGO_NUM, 
        LIQ_LIC_NUM, 
        TRADE_STAT_CD, 
        GROCERY_GOODS_IND, 
        PERISH_GOODS_IND, 
        LIQ_GOODS_IND, 
        TBCO_GOODS_IND, 
        FRESH_GOODS_IND, 
        GEN_MRCH_GOODS_IND, 
        ON_LINE_POS_IND, 
        TBCO_LIC_NUM, 
        CCC_REG_ZONE_CD, 
        CCC_WS_DISC_IND, 
        CCC_PRICE_ZONE_CD, 
        INV_BRCH_NUM, 
        WAREHOUSE_BRANCH_CD, 
        DISTRIBUTION_CENTRE_CD, 
        WAREHOUSE_CD, 
        MAIN_ADDRESS_COUNTRY_TXT, 
        SECOND_ADDRESS_COUNTRY_TXT, 
        MAIN_ADDRESS_STATE_TXT, 
        SECOND_ADDRESS_STATE_TXT, 
        BUSINESS_UNIT_NUM, 
        CONV_BRANCH_NUM, 
        CHAMBER_NM, 
        INVENT_SITE_ID, 
        WAREHOUSE_ENABLED_FLAG, 
        IS_NDC_WAREHOUSE, 
        IS_CSD_WAREHOUSE, 
        EFF_START_DT, 
        EFF_END_DT, 
        ACTIVE_FLAG, 
        IS_CURRENT, 
        IS_DELETED, 
        CREATED_BATCH_NO, 
        UPDATED_BATCH_NO, 
        CREATED_DT, 
        UPDATED_DT, 
        CREATED_BY, 
        UPDATED_BY, 
        SOURCE_SYSTEM_CD, 
        UPSERT_FLAG, 
        sha2(
            concat_ws('||',
                BUS_PILLAR_CD, 
                PILLAR_STATE_CD, 
                BRANCH_NUM, 
                BRANCH_SHORT_NM, 
                WAREHOUSE_BRANCH_CD, 
                DIVISION_CD, 
                DISTRIBUTION_CENTRE_CD, 
                WAREHOUSE_CD, 
                CHAMBER_NM, 
                PRIM_ST_LINE, 
                PRIM_LOCY_NM, 
                PRIM_POST_CD, 
                PRIM_PHONE_NUM, 
                PRIM_FAX_NUM, 
                WAREHOUSE_ENABLED_FLAG, 
                LIQ_LIC_NUM, 
                IS_NDC_WAREHOUSE, 
                IS_CSD_WAREHOUSE, 
                INVENT_SITE_ID 
            ),
            256
        ) AS LOCATION_HASH_KEY, 
        sha2(
            concat_ws('||',
                DATAAREA_ID, 
                SOURCE_SYSTEM_CD, 
                EFF_START_DT, 
                EFF_END_DT 
            ),
            256
        ) AS CHANGE_HASH_KEY, 
        ROW_NUMBER() OVER (
            PARTITION BY BRANCH_NUM, ACTIVE_FLAG -- To get latest record for each active_flag
            ORDER BY UPDATED_DT DESC
        ) AS rn 
    FROM CTE_FINAL 
)
SELECT
    LOCATION_SK, 
    DATAAREA_ID, 
    BUS_PILLAR_CD, 
    PILLAR_STATE_CD, 
    BRANCH_NUM, 
    BRANCH_SHORT_NM, 
    WAREHOUSE_BRANCH_CD, 
    DIVISION_CD, 
    DISTRIBUTION_CENTRE_CD, 
    WAREHOUSE_CD, 
    CHAMBER_NM, 
    PRIM_ST_LINE, 
    PRIM_LOCY_NM, 
    PRIM_POST_CD, 
    PRIM_PHONE_NUM, 
    PRIM_FAX_NUM, 
    ACTIVE_FLAG, 
    LIQ_LIC_NUM, 
    SOURCE_SYSTEM_CD, 
    EFF_START_DT, 
    EFF_END_DT, 
    IS_CURRENT, 
    IS_DELETED, 
    CREATED_DT, 
    UPDATED_DT, 
    CREATED_BY, 
    UPDATED_BY, 
    LOCATION_HASH_KEY, 
    CHANGE_HASH_KEY, 
    rn 
FROM CTE_Deduped_SRC'''

for s in sql.split(';\n'):
    spark.sql(s)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# # 🛑 Execution Stop

# CELL ********************

# Execute Post-Execute Notebook
postexecute_notebook_name  = current_notebook_name + ".postexecute"
post_execute_notebook(postexecute_notebook_name)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

#Exit to prevent spark sql debug cell running 
mssparkutils.notebook.exit("value string")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# # SPARK SQL Cells for Debugging

# CELL ********************

# MAGIC %%sql
# MAGIC         CREATE TABLE IF NOT EXISTS dim_location_base (
# MAGIC   LOCATION_SK LONG, 
# MAGIC   DATAAREA_ID STRING, 
# MAGIC   BUS_PILLAR_CD STRING, 
# MAGIC   PILLAR_STATE_CD STRING, 
# MAGIC   BRANCH_NUM STRING, 
# MAGIC   BRANCH_SHORT_NM STRING, 
# MAGIC   WAREHOUSE_BRANCH_CD STRING, 
# MAGIC   DIVISION_CD STRING, 
# MAGIC   DISTRIBUTION_CENTRE_CD STRING, 
# MAGIC   WAREHOUSE_CD STRING, 
# MAGIC   CHAMBER_NM STRING, 
# MAGIC   PRIM_ST_LINE STRING, 
# MAGIC   PRIM_LOCY_NM STRING, 
# MAGIC   PRIM_POST_CD STRING, 
# MAGIC   PRIM_PHONE_NUM STRING, 
# MAGIC   PRIM_FAX_NUM STRING, 
# MAGIC   ACTIVE_FLAG STRING, 
# MAGIC   LIQ_LIC_NUM STRING, 
# MAGIC   SOURCE_SYSTEM_CD STRING, 
# MAGIC   EFF_START_DT TIMESTAMP, 
# MAGIC   EFF_END_DT TIMESTAMP, 
# MAGIC   IS_CURRENT BOOLEAN, 
# MAGIC   IS_DELETED BOOLEAN, 
# MAGIC   CREATED_DT TIMESTAMP, 
# MAGIC   UPDATED_DT TIMESTAMP, 
# MAGIC   CREATED_BY STRING, 
# MAGIC   UPDATED_BY STRING, 
# MAGIC   LOCATION_HASH_KEY STRING, 
# MAGIC   CHANGE_HASH_KEY STRING, 
# MAGIC   rn INT 
# MAGIC )

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC         create or replace table LH_CDM_CMN.dim_location_base
# MAGIC       as
# MAGIC WITH fabric_seq_start AS ( 
# MAGIC     SELECT 2000000000 AS FABRICSEQSTART 
# MAGIC ),
# MAGIC current_max_id AS ( 
# MAGIC     SELECT COALESCE(MAX(LOCATION_SK), 0) AS CurrentMaxId
# MAGIC     FROM LH_CDM_CMN.dim_location_base 
# MAGIC ),
# MAGIC new_max_id AS ( 
# MAGIC     SELECT
# MAGIC         CASE
# MAGIC             WHEN c.CurrentMaxId < f.FABRICSEQSTART THEN f.FABRICSEQSTART
# MAGIC             ELSE c.CurrentMaxId
# MAGIC         END AS NewMaxId
# MAGIC     FROM current_max_id c
# MAGIC     CROSS JOIN fabric_seq_start f 
# MAGIC ),
# MAGIC CTE_D365 AS ( 
# MAGIC     SELECT
# MAGIC         NULL AS LOCATION_SK, 
# MAGIC         il.dataareaid AS DATAAREA_ID, 
# MAGIC         il.inventlocationid AS BRANCH_NUM, 
# MAGIC         NULL AS BRANCH_LONG_NM, 
# MAGIC         il.name AS BRANCH_SHORT_NM, 
# MAGIC         NULL AS MN_COMPANY_CD, 
# MAGIC         NULL AS COUNTRY_CD, 
# MAGIC         NULL AS COMPANY_CD, 
# MAGIC         mik.met_businesspillar AS BUS_PILLAR_CD, 
# MAGIC         lpa.state AS PILLAR_STATE_CD, 
# MAGIC         NULL AS MN_COMP_NM, 
# MAGIC         NULL AS COUNTRY_NM, 
# MAGIC         NULL AS COUNTRY_FORMAL_NM, 
# MAGIC         NULL AS COMP_NM, 
# MAGIC         NULL AS BUS_PILLAR_NM, 
# MAGIC         NULL AS PILLAR_STATE_NUM, 
# MAGIC         NULL AS PILLAR_STATE_NM,         
# MAGIC         NULL AS DIVISION_CD, -- Getting from HANA 
# MAGIC         NULL AS DIVISION_NM, 
# MAGIC         lpa.street AS PRIM_ST_LINE, 
# MAGIC         lpa.city AS PRIM_LOCY_NM, 
# MAGIC         lpa.zipcode AS PRIM_POST_CD,         
# MAGIC         NULL AS PRIM_PHONE_NUM, 
# MAGIC         NULL AS PRIM_FAX_NUM, 
# MAGIC         NULL AS SECOND_ST_LINE, 
# MAGIC         NULL AS SECOND_LOCY_NM, 
# MAGIC         NULL AS SECOND_POST_CD, 
# MAGIC         NULL AS SECOND_PHONE_NUM, 
# MAGIC         NULL AS BOND_REGO_NUM,         
# MAGIC         NULL AS LIQ_LIC_NUM, --  
# MAGIC         NULL AS TRADE_STAT_CD, 
# MAGIC         NULL AS GROCERY_GOODS_IND, 
# MAGIC         NULL AS PERISH_GOODS_IND, 
# MAGIC         NULL AS LIQ_GOODS_IND, 
# MAGIC         NULL AS TBCO_GOODS_IND, 
# MAGIC         NULL AS FRESH_GOODS_IND, 
# MAGIC         NULL AS GEN_MRCH_GOODS_IND, 
# MAGIC         NULL AS ON_LINE_POS_IND, 
# MAGIC         NULL AS TBCO_LIC_NUM, 
# MAGIC         NULL AS CCC_REG_ZONE_CD, 
# MAGIC         NULL AS CCC_WS_DISC_IND, 
# MAGIC         NULL AS CCC_PRICE_ZONE_CD, 
# MAGIC         NULL AS INV_BRCH_NUM,         
# MAGIC         NULL AS WAREHOUSE_BRANCH_CD, 
# MAGIC         NULL AS DISTRIBUTION_CENTRE_CD,         
# MAGIC         NULL AS WAREHOUSE_CD, --WAREHOUSE_CD from PE - ffadwhs ( Warehouse number in dallas) 
# MAGIC         NULL AS MAIN_ADDRESS_COUNTRY_TXT, 
# MAGIC         NULL AS SECOND_ADDRESS_COUNTRY_TXT, 
# MAGIC         NULL AS MAIN_ADDRESS_STATE_TXT, 
# MAGIC         NULL AS SECOND_ADDRESS_STATE_TXT, 
# MAGIC         NULL AS BUSINESS_UNIT_NUM, 
# MAGIC         NULL AS CONV_BRANCH_NUM, 
# MAGIC         NULL AS CHAMBER_NM, -- Manual file - no mapping for this in ERP 
# MAGIC         il.whsenabled AS WAREHOUSE_ENABLED_FLAG, 
# MAGIC         il.metndcwarehouse AS IS_NDC_WAREHOUSE, 
# MAGIC         il.metcsdwarehouse AS IS_CSD_WAREHOUSE, 
# MAGIC         il.inventsiteid AS INVENT_SITE_ID, 
# MAGIC         NULL AS EFF_START_DT, 
# MAGIC         NULL AS EFF_END_DT, 
# MAGIC         'Y' AS ACTIVE_FLAG, 
# MAGIC         CAST(NULL AS BOOLEAN) AS IS_CURRENT, 
# MAGIC         CAST(il.IsDelete AS BOOLEAN) AS IS_DELETED, 
# MAGIC         NULL AS CREATED_BATCH_NO, 
# MAGIC         NULL AS UPDATED_BATCH_NO, 
# MAGIC         CURRENT_TIMESTAMP() AS CREATED_DT, 
# MAGIC         CURRENT_TIMESTAMP() AS UPDATED_DT,         
# MAGIC         'MANUAL' AS CREATED_BY, 
# MAGIC         'MANUAL' AS UPDATED_BY, 
# MAGIC         NULL AS SOURCE_SYSTEM_CD, 
# MAGIC         NULL AS UPSERT_FLAG 
# MAGIC     FROM LH_D365_SC.inventlocation il 
# MAGIC     LEFT JOIN LH_D365_SC.met_industrykeysetup mik
# MAGIC         ON il.metwhsubentity = mik.met_industrykey 
# MAGIC     LEFT JOIN LH_D365_SC.inventlocationlogisticslocation illl
# MAGIC         ON il.recid = illl.inventlocation
# MAGIC         AND il.partition = illl.partition        
# MAGIC     LEFT JOIN LH_D365_SC.logisticslocation ll
# MAGIC         ON illl.location = ll.recid
# MAGIC         AND il.partition = ll.partition        
# MAGIC     LEFT JOIN LH_D365_SC.logisticspostaladdress lpa
# MAGIC         ON ll.recid = lpa.location
# MAGIC         AND il.partition = lpa.partition        
# MAGIC     WHERE il.dataareaid IN (1000, 2000) -- Check if we need to add 8000 (Corporate) 
# MAGIC     AND il.IsDelete IS NULL -- Current record will have NULL value. Hard delete from source will have IsDelete = 1 
# MAGIC     AND ll.ispostaladdress = '1' 
# MAGIC     AND illl.isprimary = '1' 
# MAGIC     AND il.inventlocationtype = '0'     
# MAGIC     AND lpa.validfrom <= current_date() 
# MAGIC     AND lpa.validto >= current_date() 
# MAGIC ),
# MAGIC CTE_HANA AS ( 
# MAGIC     SELECT
# MAGIC         BRANCH_SK AS LOCATION_SK, 
# MAGIC         NULL AS DATAAREA_ID, 
# MAGIC         BRANCH_NUM, 
# MAGIC         BRANCH_LONG_NM, 
# MAGIC         BRANCH_SHORT_NM, 
# MAGIC         MN_COMPANY_CD, 
# MAGIC         COUNTRY_CD, 
# MAGIC         COMPANY_CD, 
# MAGIC         BUS_PILLAR_CD, 
# MAGIC         PILLAR_STATE_CD, 
# MAGIC         MN_COMP_NM, 
# MAGIC         COUNTRY_NM, 
# MAGIC         COUNTRY_FORMAL_NM, 
# MAGIC         COMP_NM, 
# MAGIC         BUS_PILLAR_NM, 
# MAGIC         PILLAR_STATE_NUM, 
# MAGIC         PILLAR_STATE_NM, 
# MAGIC         DIVISION_CD, 
# MAGIC         DIVISION_NM, 
# MAGIC         PRIM_ST_LINE, 
# MAGIC         PRIM_LOCY_NM, 
# MAGIC         PRIM_POST_CD, 
# MAGIC         TRY_CAST(PRIM_PHONE_NUM AS bigint) AS PRIM_PHONE_NUM, 
# MAGIC         TRY_CAST(PRIM_FAX_NUM AS bigint) AS PRIM_FAX_NUM, 
# MAGIC         SECOND_ST_LINE, 
# MAGIC         SECOND_LOCY_NM, 
# MAGIC         SECOND_POST_CD, 
# MAGIC         SECOND_PHONE_NUM, 
# MAGIC         BOND_REGO_NUM, 
# MAGIC         LIQ_LIC_NUM, 
# MAGIC         TRADE_STAT_CD, 
# MAGIC         GROCERY_GOODS_IND, 
# MAGIC         PERISH_GOODS_IND, 
# MAGIC         LIQ_GOODS_IND, 
# MAGIC         TBCO_GOODS_IND, 
# MAGIC         FRESH_GOODS_IND, 
# MAGIC         GEN_MRCH_GOODS_IND, 
# MAGIC         ON_LINE_POS_IND, 
# MAGIC         TBCO_LIC_NUM, 
# MAGIC         CCC_REG_ZONE_CD, 
# MAGIC         CCC_WS_DISC_IND, 
# MAGIC         CCC_PRICE_ZONE_CD, 
# MAGIC         INV_BRCH_NUM, 
# MAGIC         WAREHOUSE_BRANCH_CD, 
# MAGIC         DISTRIBUTION_CENTRE_CD, 
# MAGIC         WAREHOUSE_CD, 
# MAGIC         MAIN_ADDRESS_COUNTRY_TXT, 
# MAGIC         SECOND_ADDRESS_COUNTRY_TXT, 
# MAGIC         MAIN_ADDRESS_STATE_TXT, 
# MAGIC         SECOND_ADDRESS_STATE_TXT, 
# MAGIC         BUSINESS_UNIT_NUM, 
# MAGIC         CONV_BRANCH_NUM, 
# MAGIC         CHAMBER_NM, 
# MAGIC         NULL AS WAREHOUSE_ENABLED_FLAG, 
# MAGIC         NULL AS IS_NDC_WAREHOUSE, 
# MAGIC         NULL AS IS_CSD_WAREHOUSE, 
# MAGIC         NULL AS INVENT_SITE_ID, 
# MAGIC         EFF_START_DT, 
# MAGIC         EFF_END_DT, 
# MAGIC         CAST(ACTIVE_FLAG AS VARCHAR(1)) AS ACTIVE_FLAG, 
# MAGIC         CAST(CASE WHEN ACTIVE_FLAG = 'Y' THEN 1 ELSE 0 END AS BOOLEAN) AS IS_CURRENT, 
# MAGIC         CAST(NULL AS BOOLEAN) AS IS_DELETED, 
# MAGIC         CREATED_BATCH_NO, 
# MAGIC         UPDATED_BATCH_NO,         
# MAGIC         CREATED_DT, 
# MAGIC         UPDATED_DT, 
# MAGIC         CREATED_BY, 
# MAGIC         UPDATED_BY, 
# MAGIC         SOURCE_SYSTEM_CD, 
# MAGIC         UPSERT_FLAG 
# MAGIC     FROM LH_CDM_STG.HANA_DIM_BRANCH
# MAGIC ),
# MAGIC CTE_FINAL AS (     
# MAGIC     SELECT
# MAGIC         ROW_NUMBER() OVER ( ORDER BY (SELECT NULL)) + (SELECT NewMaxId FROM new_max_id) AS LOCATION_SK, 
# MAGIC         d.DATAAREA_ID, 
# MAGIC         d.BRANCH_NUM, 
# MAGIC         d.BRANCH_LONG_NM, 
# MAGIC         d.BRANCH_SHORT_NM, 
# MAGIC         d.MN_COMPANY_CD, 
# MAGIC         d.COUNTRY_CD, 
# MAGIC         d.COMPANY_CD, 
# MAGIC         d.BUS_PILLAR_CD, 
# MAGIC         d.PILLAR_STATE_CD, 
# MAGIC         d.MN_COMP_NM, 
# MAGIC         d.COUNTRY_NM, 
# MAGIC         d.COUNTRY_FORMAL_NM, 
# MAGIC         d.COMP_NM, 
# MAGIC         d.BUS_PILLAR_NM, 
# MAGIC         d.PILLAR_STATE_NUM, 
# MAGIC         d.PILLAR_STATE_NM, 
# MAGIC         d.DIVISION_CD, 
# MAGIC         d.DIVISION_NM, 
# MAGIC         d.PRIM_ST_LINE, 
# MAGIC         d.PRIM_LOCY_NM, 
# MAGIC         d.PRIM_POST_CD, 
# MAGIC         d.PRIM_PHONE_NUM, 
# MAGIC         d.PRIM_FAX_NUM, 
# MAGIC         d.SECOND_ST_LINE, 
# MAGIC         d.SECOND_LOCY_NM, 
# MAGIC         d.SECOND_POST_CD, 
# MAGIC         d.SECOND_PHONE_NUM, 
# MAGIC         d.BOND_REGO_NUM, 
# MAGIC         d.LIQ_LIC_NUM, 
# MAGIC         d.TRADE_STAT_CD, 
# MAGIC         d.GROCERY_GOODS_IND, 
# MAGIC         d.PERISH_GOODS_IND, 
# MAGIC         d.LIQ_GOODS_IND, 
# MAGIC         d.TBCO_GOODS_IND, 
# MAGIC         d.FRESH_GOODS_IND, 
# MAGIC         d.GEN_MRCH_GOODS_IND, 
# MAGIC         d.ON_LINE_POS_IND, 
# MAGIC         d.TBCO_LIC_NUM, 
# MAGIC         d.CCC_REG_ZONE_CD, 
# MAGIC         d.CCC_WS_DISC_IND, 
# MAGIC         d.CCC_PRICE_ZONE_CD, 
# MAGIC         d.INV_BRCH_NUM, 
# MAGIC         d.WAREHOUSE_BRANCH_CD, 
# MAGIC         d.DISTRIBUTION_CENTRE_CD, 
# MAGIC         d.WAREHOUSE_CD, 
# MAGIC         d.MAIN_ADDRESS_COUNTRY_TXT, 
# MAGIC         d.SECOND_ADDRESS_COUNTRY_TXT, 
# MAGIC         d.MAIN_ADDRESS_STATE_TXT, 
# MAGIC         d.SECOND_ADDRESS_STATE_TXT, 
# MAGIC         d.BUSINESS_UNIT_NUM, 
# MAGIC         d.CONV_BRANCH_NUM, 
# MAGIC         d.CHAMBER_NM, 
# MAGIC         d.WAREHOUSE_ENABLED_FLAG, 
# MAGIC         d.IS_NDC_WAREHOUSE, 
# MAGIC         d.IS_CSD_WAREHOUSE, 
# MAGIC         d.INVENT_SITE_ID, 
# MAGIC         d.EFF_START_DT, 
# MAGIC         d.EFF_END_DT, 
# MAGIC         d.ACTIVE_FLAG, 
# MAGIC         d.IS_CURRENT, 
# MAGIC         d.IS_DELETED, 
# MAGIC         d.CREATED_BATCH_NO, 
# MAGIC         d.UPDATED_BATCH_NO, 
# MAGIC         d.CREATED_DT, 
# MAGIC         d.UPDATED_DT, 
# MAGIC         d.CREATED_BY, 
# MAGIC         d.UPDATED_BY, 
# MAGIC         20 AS SOURCE_SYSTEM_CD, 
# MAGIC         d.UPSERT_FLAG 
# MAGIC     FROM CTE_D365 d 
# MAGIC     LEFT JOIN CTE_HANA h
# MAGIC         ON d.BRANCH_NUM = h.BRANCH_NUM 
# MAGIC     LEFT JOIN LH_CDM_CMN.dim_location_base dl
# MAGIC         ON d.BRANCH_NUM = dl.BRANCH_NUM 
# MAGIC     WHERE h.BRANCH_NUM IS NULL 
# MAGIC     AND dl.BRANCH_NUM IS NULL 
# MAGIC     UNION
# MAGIC     SELECT
# MAGIC         h1.LOCATION_SK AS LOCATION_SK, 
# MAGIC         COALESCE(d1.DATAAREA_ID, h1.DATAAREA_ID) AS DATAAREA_ID, 
# MAGIC         COALESCE(d1.BRANCH_NUM, h1.BRANCH_NUM) AS BRANCH_NUM, 
# MAGIC         COALESCE(d1.BRANCH_LONG_NM, h1.BRANCH_LONG_NM) AS BRANCH_LONG_NM, 
# MAGIC         COALESCE(d1.BRANCH_SHORT_NM, h1.BRANCH_SHORT_NM) AS BRANCH_SHORT_NM, 
# MAGIC         COALESCE(d1.MN_COMPANY_CD, h1.MN_COMPANY_CD) AS MN_COMPANY_CD, 
# MAGIC         COALESCE(d1.COUNTRY_CD, h1.COUNTRY_CD) AS COUNTRY_CD, 
# MAGIC         COALESCE(d1.COMPANY_CD, h1.COMPANY_CD) AS COMPANY_CD, 
# MAGIC         COALESCE(d1.BUS_PILLAR_CD, h1.BUS_PILLAR_CD) AS BUS_PILLAR_CD, 
# MAGIC         COALESCE(d1.PILLAR_STATE_CD, h1.PILLAR_STATE_CD) AS PILLAR_STATE_CD, 
# MAGIC         COALESCE(d1.MN_COMP_NM, h1.MN_COMP_NM) AS MN_COMP_NM, 
# MAGIC         COALESCE(d1.COUNTRY_NM, h1.COUNTRY_NM) AS COUNTRY_NM, 
# MAGIC         COALESCE(d1.COUNTRY_FORMAL_NM, h1.COUNTRY_FORMAL_NM) AS COUNTRY_FORMAL_NM, 
# MAGIC         COALESCE(d1.COMP_NM, h1.COMP_NM) AS COMP_NM, 
# MAGIC         COALESCE(d1.BUS_PILLAR_NM, h1.BUS_PILLAR_NM) AS BUS_PILLAR_NM, 
# MAGIC         COALESCE(d1.PILLAR_STATE_NUM, h1.PILLAR_STATE_NUM) AS PILLAR_STATE_NUM, 
# MAGIC         COALESCE(d1.PILLAR_STATE_NM, h1.PILLAR_STATE_NM) AS PILLAR_STATE_NM, 
# MAGIC         COALESCE(d1.DIVISION_CD, h1.DIVISION_CD) AS DIVISION_CD, 
# MAGIC         COALESCE(d1.DIVISION_NM, h1.DIVISION_NM) AS DIVISION_NM, 
# MAGIC         COALESCE(d1.PRIM_ST_LINE, h1.PRIM_ST_LINE) AS PRIM_ST_LINE, 
# MAGIC         COALESCE(d1.PRIM_LOCY_NM, h1.PRIM_LOCY_NM) AS PRIM_LOCY_NM, 
# MAGIC         COALESCE(d1.PRIM_POST_CD, h1.PRIM_POST_CD) AS PRIM_POST_CD, 
# MAGIC         COALESCE(d1.PRIM_PHONE_NUM, h1.PRIM_PHONE_NUM) AS PRIM_PHONE_NUM, 
# MAGIC         COALESCE(d1.PRIM_FAX_NUM, h1.PRIM_FAX_NUM) AS PRIM_FAX_NUM, 
# MAGIC         COALESCE(d1.SECOND_ST_LINE, h1.SECOND_ST_LINE) AS SECOND_ST_LINE, 
# MAGIC         COALESCE(d1.SECOND_LOCY_NM, h1.SECOND_LOCY_NM) AS SECOND_LOCY_NM, 
# MAGIC         COALESCE(d1.SECOND_POST_CD, h1.SECOND_POST_CD) AS SECOND_POST_CD, 
# MAGIC         COALESCE(d1.SECOND_PHONE_NUM, h1.SECOND_PHONE_NUM) AS SECOND_PHONE_NUM, 
# MAGIC         COALESCE(d1.BOND_REGO_NUM, h1.BOND_REGO_NUM) AS BOND_REGO_NUM, 
# MAGIC         COALESCE(d1.LIQ_LIC_NUM, h1.LIQ_LIC_NUM) AS LIQ_LIC_NUM, 
# MAGIC         COALESCE(d1.TRADE_STAT_CD, h1.TRADE_STAT_CD) AS TRADE_STAT_CD, 
# MAGIC         COALESCE(d1.GROCERY_GOODS_IND, h1.GROCERY_GOODS_IND) AS GROCERY_GOODS_IND, 
# MAGIC         COALESCE(d1.PERISH_GOODS_IND, h1.PERISH_GOODS_IND) AS PERISH_GOODS_IND, 
# MAGIC         COALESCE(d1.LIQ_GOODS_IND, h1.LIQ_GOODS_IND) AS LIQ_GOODS_IND, 
# MAGIC         COALESCE(d1.TBCO_GOODS_IND, h1.TBCO_GOODS_IND) AS TBCO_GOODS_IND, 
# MAGIC         COALESCE(d1.FRESH_GOODS_IND, h1.FRESH_GOODS_IND) AS FRESH_GOODS_IND, 
# MAGIC         COALESCE(d1.GEN_MRCH_GOODS_IND, h1.GEN_MRCH_GOODS_IND) AS GEN_MRCH_GOODS_IND, 
# MAGIC         COALESCE(d1.ON_LINE_POS_IND, h1.ON_LINE_POS_IND) AS ON_LINE_POS_IND, 
# MAGIC         COALESCE(d1.TBCO_LIC_NUM, h1.TBCO_LIC_NUM) AS TBCO_LIC_NUM, 
# MAGIC         COALESCE(d1.CCC_REG_ZONE_CD, h1.CCC_REG_ZONE_CD) AS CCC_REG_ZONE_CD, 
# MAGIC         COALESCE(d1.CCC_WS_DISC_IND, h1.CCC_WS_DISC_IND) AS CCC_WS_DISC_IND, 
# MAGIC         COALESCE(d1.CCC_PRICE_ZONE_CD, h1.CCC_PRICE_ZONE_CD) AS CCC_PRICE_ZONE_CD, 
# MAGIC         COALESCE(d1.INV_BRCH_NUM, h1.INV_BRCH_NUM) AS INV_BRCH_NUM, 
# MAGIC         COALESCE(d1.WAREHOUSE_BRANCH_CD, h1.WAREHOUSE_BRANCH_CD) AS WAREHOUSE_BRANCH_CD, 
# MAGIC         COALESCE(d1.DISTRIBUTION_CENTRE_CD, h1.DISTRIBUTION_CENTRE_CD) AS DISTRIBUTION_CENTRE_CD, 
# MAGIC         COALESCE(d1.WAREHOUSE_CD, h1.WAREHOUSE_CD) AS WAREHOUSE_CD, 
# MAGIC         COALESCE(d1.MAIN_ADDRESS_COUNTRY_TXT, h1.MAIN_ADDRESS_COUNTRY_TXT) AS MAIN_ADDRESS_COUNTRY_TXT, 
# MAGIC         COALESCE(d1.SECOND_ADDRESS_COUNTRY_TXT, h1.SECOND_ADDRESS_COUNTRY_TXT) AS SECOND_ADDRESS_COUNTRY_TXT, 
# MAGIC         COALESCE(d1.MAIN_ADDRESS_STATE_TXT, h1.MAIN_ADDRESS_STATE_TXT) AS MAIN_ADDRESS_STATE_TXT, 
# MAGIC         COALESCE(d1.SECOND_ADDRESS_STATE_TXT, h1.SECOND_ADDRESS_STATE_TXT) AS SECOND_ADDRESS_STATE_TXT, 
# MAGIC         COALESCE(d1.BUSINESS_UNIT_NUM, h1.BUSINESS_UNIT_NUM) AS BUSINESS_UNIT_NUM, 
# MAGIC         COALESCE(d1.CONV_BRANCH_NUM, h1.CONV_BRANCH_NUM) AS CONV_BRANCH_NUM, 
# MAGIC         COALESCE(d1.CHAMBER_NM, h1.CHAMBER_NM) AS CHAMBER_NM, 
# MAGIC         COALESCE(d1.WAREHOUSE_ENABLED_FLAG, h1.WAREHOUSE_ENABLED_FLAG) AS WAREHOUSE_ENABLED_FLAG, 
# MAGIC         COALESCE(d1.IS_NDC_WAREHOUSE, h1.IS_NDC_WAREHOUSE) AS IS_NDC_WAREHOUSE, 
# MAGIC         COALESCE(d1.IS_CSD_WAREHOUSE, h1.IS_CSD_WAREHOUSE) AS IS_CSD_WAREHOUSE, 
# MAGIC         COALESCE(d1.INVENT_SITE_ID, h1.INVENT_SITE_ID) AS INVENT_SITE_ID, 
# MAGIC         COALESCE(d1.EFF_START_DT, h1.EFF_START_DT) AS EFF_START_DT, 
# MAGIC         COALESCE(d1.EFF_END_DT, h1.EFF_END_DT) AS EFF_END_DT, 
# MAGIC         COALESCE(d1.ACTIVE_FLAG, h1.ACTIVE_FLAG) AS ACTIVE_FLAG, 
# MAGIC         COALESCE(d1.IS_CURRENT, h1.IS_CURRENT) AS IS_CURRENT, 
# MAGIC         COALESCE(d1.IS_DELETED, h1.IS_DELETED) AS IS_DELETED, 
# MAGIC         COALESCE(d1.CREATED_BATCH_NO, h1.CREATED_BATCH_NO) AS CREATED_BATCH_NO, 
# MAGIC         COALESCE(d1.UPDATED_BATCH_NO, h1.UPDATED_BATCH_NO) AS UPDATED_BATCH_NO, 
# MAGIC         COALESCE(d1.CREATED_DT, h1.CREATED_DT) AS CREATED_DT, 
# MAGIC         COALESCE(d1.UPDATED_DT, h1.UPDATED_DT) AS UPDATED_DT, 
# MAGIC         COALESCE(d1.CREATED_BY, h1.CREATED_BY) AS CREATED_BY, 
# MAGIC         COALESCE(d1.UPDATED_BY, h1.UPDATED_BY) AS UPDATED_BY, 
# MAGIC         h1.SOURCE_SYSTEM_CD AS SOURCE_SYSTEM_CD, 
# MAGIC         COALESCE(d1.UPSERT_FLAG, h1.UPSERT_FLAG) AS UPSERT_FLAG 
# MAGIC     FROM CTE_D365 d1 
# MAGIC     INNER JOIN (SELECT * FROM CTE_HANA WHERE ACTIVE_FLAG = 'Y') h1
# MAGIC         ON d1.BRANCH_NUM = h1.BRANCH_NUM 
# MAGIC     UNION
# MAGIC     SELECT 
# MAGIC         h2.LOCATION_SK, 
# MAGIC         NULL AS DATAAREA_ID, 
# MAGIC         h2.BRANCH_NUM, 
# MAGIC         h2.BRANCH_LONG_NM, 
# MAGIC         h2.BRANCH_SHORT_NM, 
# MAGIC         h2.MN_COMPANY_CD, 
# MAGIC         h2.COUNTRY_CD, 
# MAGIC         h2.COMPANY_CD, 
# MAGIC         h2.BUS_PILLAR_CD, 
# MAGIC         h2.PILLAR_STATE_CD, 
# MAGIC         h2.MN_COMP_NM, 
# MAGIC         h2.COUNTRY_NM, 
# MAGIC         h2.COUNTRY_FORMAL_NM, 
# MAGIC         h2.COMP_NM, 
# MAGIC         h2.BUS_PILLAR_NM, 
# MAGIC         h2.PILLAR_STATE_NUM, 
# MAGIC         h2.PILLAR_STATE_NM, 
# MAGIC         h2.DIVISION_CD, 
# MAGIC         h2.DIVISION_NM, 
# MAGIC         h2.PRIM_ST_LINE, 
# MAGIC         h2.PRIM_LOCY_NM, 
# MAGIC         h2.PRIM_POST_CD, 
# MAGIC         h2.PRIM_PHONE_NUM, 
# MAGIC         h2.PRIM_FAX_NUM, 
# MAGIC         h2.SECOND_ST_LINE, 
# MAGIC         h2.SECOND_LOCY_NM, 
# MAGIC         h2.SECOND_POST_CD, 
# MAGIC         h2.SECOND_PHONE_NUM, 
# MAGIC         h2.BOND_REGO_NUM, 
# MAGIC         h2.LIQ_LIC_NUM, 
# MAGIC         h2.TRADE_STAT_CD, 
# MAGIC         h2.GROCERY_GOODS_IND, 
# MAGIC         h2.PERISH_GOODS_IND, 
# MAGIC         h2.LIQ_GOODS_IND, 
# MAGIC         h2.TBCO_GOODS_IND, 
# MAGIC         h2.FRESH_GOODS_IND, 
# MAGIC         h2.GEN_MRCH_GOODS_IND, 
# MAGIC         h2.ON_LINE_POS_IND, 
# MAGIC         h2.TBCO_LIC_NUM, 
# MAGIC         h2.CCC_REG_ZONE_CD, 
# MAGIC         h2.CCC_WS_DISC_IND, 
# MAGIC         h2.CCC_PRICE_ZONE_CD, 
# MAGIC         h2.INV_BRCH_NUM, 
# MAGIC         h2.WAREHOUSE_BRANCH_CD, 
# MAGIC         h2.DISTRIBUTION_CENTRE_CD, 
# MAGIC         h2.WAREHOUSE_CD, 
# MAGIC         h2.MAIN_ADDRESS_COUNTRY_TXT, 
# MAGIC         h2.SECOND_ADDRESS_COUNTRY_TXT, 
# MAGIC         h2.MAIN_ADDRESS_STATE_TXT, 
# MAGIC         h2.SECOND_ADDRESS_STATE_TXT, 
# MAGIC         h2.BUSINESS_UNIT_NUM, 
# MAGIC         h2.CONV_BRANCH_NUM, 
# MAGIC         h2.CHAMBER_NM, 
# MAGIC         h2.WAREHOUSE_ENABLED_FLAG, 
# MAGIC         h2.IS_NDC_WAREHOUSE, 
# MAGIC         h2.IS_CSD_WAREHOUSE, 
# MAGIC         h2.INVENT_SITE_ID, 
# MAGIC         h2.EFF_START_DT, 
# MAGIC         h2.EFF_END_DT, 
# MAGIC         h2.ACTIVE_FLAG, 
# MAGIC         h2.IS_CURRENT, 
# MAGIC         h2.IS_DELETED, 
# MAGIC         h2.CREATED_BATCH_NO, 
# MAGIC         h2.UPDATED_BATCH_NO, 
# MAGIC         h2.CREATED_DT, 
# MAGIC         h2.UPDATED_DT, 
# MAGIC         h2.CREATED_BY, 
# MAGIC         h2.UPDATED_BY, 
# MAGIC         h2.SOURCE_SYSTEM_CD, 
# MAGIC         h2.UPSERT_FLAG 
# MAGIC     FROM CTE_D365 d2 
# MAGIC     JOIN (SELECT * FROM CTE_HANA WHERE ACTIVE_FLAG = 'N' ) h2
# MAGIC         ON d2.BRANCH_NUM = h2.BRANCH_NUM 
# MAGIC     UNION
# MAGIC     SELECT 
# MAGIC         h3.LOCATION_SK, 
# MAGIC         NULL AS DATAAREA_ID, 
# MAGIC         h3.BRANCH_NUM, 
# MAGIC         h3.BRANCH_LONG_NM, 
# MAGIC         h3.BRANCH_SHORT_NM, 
# MAGIC         h3.MN_COMPANY_CD, 
# MAGIC         h3.COUNTRY_CD, 
# MAGIC         h3.COMPANY_CD, 
# MAGIC         h3.BUS_PILLAR_CD, 
# MAGIC         h3.PILLAR_STATE_CD, 
# MAGIC         h3.MN_COMP_NM, 
# MAGIC         h3.COUNTRY_NM, 
# MAGIC         h3.COUNTRY_FORMAL_NM, 
# MAGIC         h3.COMP_NM, 
# MAGIC         h3.BUS_PILLAR_NM, 
# MAGIC         h3.PILLAR_STATE_NUM, 
# MAGIC         h3.PILLAR_STATE_NM, 
# MAGIC         h3.DIVISION_CD, 
# MAGIC         h3.DIVISION_NM, 
# MAGIC         h3.PRIM_ST_LINE, 
# MAGIC         h3.PRIM_LOCY_NM, 
# MAGIC         h3.PRIM_POST_CD, 
# MAGIC         h3.PRIM_PHONE_NUM, 
# MAGIC         h3.PRIM_FAX_NUM, 
# MAGIC         h3.SECOND_ST_LINE, 
# MAGIC         h3.SECOND_LOCY_NM, 
# MAGIC         h3.SECOND_POST_CD, 
# MAGIC         h3.SECOND_PHONE_NUM, 
# MAGIC         h3.BOND_REGO_NUM, 
# MAGIC         h3.LIQ_LIC_NUM, 
# MAGIC         h3.TRADE_STAT_CD, 
# MAGIC         h3.GROCERY_GOODS_IND, 
# MAGIC         h3.PERISH_GOODS_IND, 
# MAGIC         h3.LIQ_GOODS_IND, 
# MAGIC         h3.TBCO_GOODS_IND, 
# MAGIC         h3.FRESH_GOODS_IND, 
# MAGIC         h3.GEN_MRCH_GOODS_IND, 
# MAGIC         h3.ON_LINE_POS_IND, 
# MAGIC         h3.TBCO_LIC_NUM, 
# MAGIC         h3.CCC_REG_ZONE_CD, 
# MAGIC         h3.CCC_WS_DISC_IND, 
# MAGIC         h3.CCC_PRICE_ZONE_CD, 
# MAGIC         h3.INV_BRCH_NUM, 
# MAGIC         h3.WAREHOUSE_BRANCH_CD, 
# MAGIC         h3.DISTRIBUTION_CENTRE_CD, 
# MAGIC         h3.WAREHOUSE_CD, 
# MAGIC         h3.MAIN_ADDRESS_COUNTRY_TXT, 
# MAGIC         h3.SECOND_ADDRESS_COUNTRY_TXT, 
# MAGIC         h3.MAIN_ADDRESS_STATE_TXT, 
# MAGIC         h3.SECOND_ADDRESS_STATE_TXT, 
# MAGIC         h3.BUSINESS_UNIT_NUM, 
# MAGIC         h3.CONV_BRANCH_NUM, 
# MAGIC         h3.CHAMBER_NM, 
# MAGIC         h3.WAREHOUSE_ENABLED_FLAG, 
# MAGIC         h3.IS_NDC_WAREHOUSE, 
# MAGIC         h3.IS_CSD_WAREHOUSE, 
# MAGIC         h3.INVENT_SITE_ID, 
# MAGIC         h3.EFF_START_DT, 
# MAGIC         h3.EFF_END_DT, 
# MAGIC         h3.ACTIVE_FLAG, 
# MAGIC         h3.IS_CURRENT, 
# MAGIC         h3.IS_DELETED, 
# MAGIC         h3.CREATED_BATCH_NO, 
# MAGIC         h3.UPDATED_BATCH_NO, 
# MAGIC         h3.CREATED_DT, 
# MAGIC         h3.UPDATED_DT, 
# MAGIC         h3.CREATED_BY, 
# MAGIC         h3.UPDATED_BY, 
# MAGIC         h3.SOURCE_SYSTEM_CD, 
# MAGIC         h3.UPSERT_FLAG 
# MAGIC     FROM CTE_HANA h3 
# MAGIC     LEFT JOIN CTE_D365 d3
# MAGIC         ON d3.BRANCH_NUM = h3.BRANCH_NUM 
# MAGIC     WHERE d3.BRANCH_NUM IS NULL 
# MAGIC ),
# MAGIC CTE_Deduped_SRC AS ( 
# MAGIC     SELECT
# MAGIC         LOCATION_SK, 
# MAGIC         DATAAREA_ID, 
# MAGIC         BRANCH_NUM, 
# MAGIC         BRANCH_LONG_NM, 
# MAGIC         BRANCH_SHORT_NM, 
# MAGIC         MN_COMPANY_CD, 
# MAGIC         COUNTRY_CD, 
# MAGIC         COMPANY_CD, 
# MAGIC         BUS_PILLAR_CD, 
# MAGIC         PILLAR_STATE_CD, 
# MAGIC         MN_COMP_NM, 
# MAGIC         COUNTRY_NM, 
# MAGIC         COUNTRY_FORMAL_NM, 
# MAGIC         COMP_NM, 
# MAGIC         BUS_PILLAR_NM, 
# MAGIC         PILLAR_STATE_NUM, 
# MAGIC         PILLAR_STATE_NM, 
# MAGIC         DIVISION_CD, 
# MAGIC         DIVISION_NM, 
# MAGIC         PRIM_ST_LINE, 
# MAGIC         PRIM_LOCY_NM, 
# MAGIC         PRIM_POST_CD, 
# MAGIC         PRIM_PHONE_NUM, 
# MAGIC         PRIM_FAX_NUM, 
# MAGIC         SECOND_ST_LINE, 
# MAGIC         SECOND_LOCY_NM, 
# MAGIC         SECOND_POST_CD, 
# MAGIC         SECOND_PHONE_NUM, 
# MAGIC         BOND_REGO_NUM, 
# MAGIC         LIQ_LIC_NUM, 
# MAGIC         TRADE_STAT_CD, 
# MAGIC         GROCERY_GOODS_IND, 
# MAGIC         PERISH_GOODS_IND, 
# MAGIC         LIQ_GOODS_IND, 
# MAGIC         TBCO_GOODS_IND, 
# MAGIC         FRESH_GOODS_IND, 
# MAGIC         GEN_MRCH_GOODS_IND, 
# MAGIC         ON_LINE_POS_IND, 
# MAGIC         TBCO_LIC_NUM, 
# MAGIC         CCC_REG_ZONE_CD, 
# MAGIC         CCC_WS_DISC_IND, 
# MAGIC         CCC_PRICE_ZONE_CD, 
# MAGIC         INV_BRCH_NUM, 
# MAGIC         WAREHOUSE_BRANCH_CD, 
# MAGIC         DISTRIBUTION_CENTRE_CD, 
# MAGIC         WAREHOUSE_CD, 
# MAGIC         MAIN_ADDRESS_COUNTRY_TXT, 
# MAGIC         SECOND_ADDRESS_COUNTRY_TXT, 
# MAGIC         MAIN_ADDRESS_STATE_TXT, 
# MAGIC         SECOND_ADDRESS_STATE_TXT, 
# MAGIC         BUSINESS_UNIT_NUM, 
# MAGIC         CONV_BRANCH_NUM, 
# MAGIC         CHAMBER_NM, 
# MAGIC         INVENT_SITE_ID, 
# MAGIC         WAREHOUSE_ENABLED_FLAG, 
# MAGIC         IS_NDC_WAREHOUSE, 
# MAGIC         IS_CSD_WAREHOUSE, 
# MAGIC         EFF_START_DT, 
# MAGIC         EFF_END_DT, 
# MAGIC         ACTIVE_FLAG, 
# MAGIC         IS_CURRENT, 
# MAGIC         IS_DELETED, 
# MAGIC         CREATED_BATCH_NO, 
# MAGIC         UPDATED_BATCH_NO, 
# MAGIC         CREATED_DT, 
# MAGIC         UPDATED_DT, 
# MAGIC         CREATED_BY, 
# MAGIC         UPDATED_BY, 
# MAGIC         SOURCE_SYSTEM_CD, 
# MAGIC         UPSERT_FLAG, 
# MAGIC         sha2(
# MAGIC             concat_ws('||',
# MAGIC                 BUS_PILLAR_CD, 
# MAGIC                 PILLAR_STATE_CD, 
# MAGIC                 BRANCH_NUM, 
# MAGIC                 BRANCH_SHORT_NM, 
# MAGIC                 WAREHOUSE_BRANCH_CD, 
# MAGIC                 DIVISION_CD, 
# MAGIC                 DISTRIBUTION_CENTRE_CD, 
# MAGIC                 WAREHOUSE_CD, 
# MAGIC                 CHAMBER_NM, 
# MAGIC                 PRIM_ST_LINE, 
# MAGIC                 PRIM_LOCY_NM, 
# MAGIC                 PRIM_POST_CD, 
# MAGIC                 PRIM_PHONE_NUM, 
# MAGIC                 PRIM_FAX_NUM, 
# MAGIC                 WAREHOUSE_ENABLED_FLAG, 
# MAGIC                 LIQ_LIC_NUM, 
# MAGIC                 IS_NDC_WAREHOUSE, 
# MAGIC                 IS_CSD_WAREHOUSE, 
# MAGIC                 INVENT_SITE_ID 
# MAGIC             ),
# MAGIC             256
# MAGIC         ) AS LOCATION_HASH_KEY, 
# MAGIC         sha2(
# MAGIC             concat_ws('||',
# MAGIC                 DATAAREA_ID, 
# MAGIC                 SOURCE_SYSTEM_CD, 
# MAGIC                 EFF_START_DT, 
# MAGIC                 EFF_END_DT 
# MAGIC             ),
# MAGIC             256
# MAGIC         ) AS CHANGE_HASH_KEY, 
# MAGIC         ROW_NUMBER() OVER (
# MAGIC             PARTITION BY BRANCH_NUM, ACTIVE_FLAG -- To get latest record for each active_flag
# MAGIC             ORDER BY UPDATED_DT DESC
# MAGIC         ) AS rn 
# MAGIC     FROM CTE_FINAL 
# MAGIC )
# MAGIC SELECT
# MAGIC     LOCATION_SK, 
# MAGIC     DATAAREA_ID, 
# MAGIC     BUS_PILLAR_CD, 
# MAGIC     PILLAR_STATE_CD, 
# MAGIC     BRANCH_NUM, 
# MAGIC     BRANCH_SHORT_NM, 
# MAGIC     WAREHOUSE_BRANCH_CD, 
# MAGIC     DIVISION_CD, 
# MAGIC     DISTRIBUTION_CENTRE_CD, 
# MAGIC     WAREHOUSE_CD, 
# MAGIC     CHAMBER_NM, 
# MAGIC     PRIM_ST_LINE, 
# MAGIC     PRIM_LOCY_NM, 
# MAGIC     PRIM_POST_CD, 
# MAGIC     PRIM_PHONE_NUM, 
# MAGIC     PRIM_FAX_NUM, 
# MAGIC     ACTIVE_FLAG, 
# MAGIC     LIQ_LIC_NUM, 
# MAGIC     SOURCE_SYSTEM_CD, 
# MAGIC     EFF_START_DT, 
# MAGIC     EFF_END_DT, 
# MAGIC     IS_CURRENT, 
# MAGIC     IS_DELETED, 
# MAGIC     CREATED_DT, 
# MAGIC     UPDATED_DT, 
# MAGIC     CREATED_BY, 
# MAGIC     UPDATED_BY, 
# MAGIC     LOCATION_HASH_KEY, 
# MAGIC     CHANGE_HASH_KEY, 
# MAGIC     rn 
# MAGIC FROM CTE_Deduped_SRC

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }
