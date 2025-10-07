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
# MAGIC         "name": "lh_cdm_cmn",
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
CREATE TABLE IF NOT EXISTS lh_cdm_int.dim_location_base (
          location_sk BIGINT,
          dataarea_id STRING,
          branch_num STRING,
          branch_long_nm STRING,
          branch_short_nm STRING,
          mn_company_cd STRING,
          country_cd STRING,
          company_cd STRING,
          bus_pillar_cd STRING,
          pillar_state_cd STRING,
          mn_comp_nm STRING,
          country_nm STRING,
          country_formal_nm STRING,
          comp_nm STRING,
          bus_pillar_nm STRING,
          pillar_state_num STRING,
          pillar_state_nm STRING,
          division_cd STRING,
          division_nm STRING,
          prim_st_line STRING,
          prim_locy_nm STRING,
          prim_post_cd STRING,
          prim_phone_num STRING,
          prim_fax_num STRING,
          second_st_line STRING,
          second_locy_nm STRING,
          second_post_cd STRING,
          second_phone_num STRING,
          bond_rego_num STRING,
          liq_lic_num STRING,
          trade_stat_cd STRING,
          grocery_goods_ind STRING,
          perish_goods_ind STRING,
          liq_goods_ind STRING,
          tbco_goods_ind STRING,
          fresh_goods_ind STRING,
          gen_mrch_goods_ind STRING,
          on_line_pos_ind STRING,
          tbco_lic_num STRING,
          ccc_reg_zone_cd STRING,
          ccc_ws_disc_ind STRING,
          ccc_price_zone_cd STRING,
          inv_brch_num STRING,
          warehouse_branch_cd STRING,
          distribution_centre_cd STRING,
          warehouse_cd STRING,
          main_address_country_txt STRING,
          second_address_country_txt STRING,
          main_address_state_txt STRING,
          second_address_state_txt STRING,
          business_unit_num STRING,
          conv_branch_num STRING,
          chamber_nm STRING,
          invent_site_id STRING,
          warehouse_enabled_flag STRING,
          is_ndc_warehouse INT,
          is_csd_warehouse INT,
          location_hash_key STRING,
          eff_start_dt TIMESTAMP,
          eff_end_dt TIMESTAMP,
          active_flag STRING,
          created_batch_no BIGINT,
          updated_batch_no BIGINT,
          created_dt TIMESTAMP,
          updated_dt TIMESTAMP,
          created_by STRING,
          updated_by STRING,
          source_system_cd STRING,
          upsert_flag STRING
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
    create or replace temporary view dim_location_base__dbt_tmp as
WITH fabric_seq_start AS ( 
    SELECT 2000000000 AS FABRICSEQSTART 
),
current_max_id AS ( 
    SELECT COALESCE(MAX(LOCATION_SK), 0) AS CurrentMaxId
    FROM lh_cdm_int.dim_location_base 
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
        20 AS SOURCE_SYSTEM_CD,
        NULL AS UPSERT_FLAG
    FROM lh_sc_d365.inventlocation il 
    LEFT JOIN lh_sc_d365.met_industrykeysetup mik
        ON il.metwhsubentity = mik.met_industrykey 
    LEFT JOIN lh_sc_d365.inventlocationlogisticslocation illl
        ON il.recid = illl.inventlocation
        AND il.partition = illl.partition        
    LEFT JOIN lh_sc_d365.logisticslocation ll
        ON illl.location = ll.recid
        AND il.partition = ll.partition        
    LEFT JOIN lh_sc_d365.logisticspostaladdress lpa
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
    FROM lh_cdm_stg.HANA_DIM_BRANCH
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
        CURRENT_TIMESTAMP() AS EFF_START_DT, 
        '9999-12-31' AS EFF_END_DT, 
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
    LEFT JOIN lh_cdm_int.dim_location_base dl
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
    INNER JOIN (SELECT * FROM CTE_HANA WHERE ACTIVE_FLAG = 'Y' AND SOURCE_SYSTEM_CD = 1) h1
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
    JOIN (SELECT * FROM CTE_HANA WHERE ACTIVE_FLAG = 'N' AND SOURCE_SYSTEM_CD = 1) h2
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
        sha2(
            concat_ws('||',
                COALESCE(trim(DATAAREA_ID),'<NULL>'),
                COALESCE(trim(BRANCH_LONG_NM),'<NULL>'),
                COALESCE(trim(BRANCH_SHORT_NM),'<NULL>'),
                COALESCE(trim(MN_COMPANY_CD),'<NULL>'),
                COALESCE(trim(COUNTRY_CD),'<NULL>'),
                COALESCE(trim(COMPANY_CD),'<NULL>'),
                COALESCE(trim(BUS_PILLAR_CD),'<NULL>'),
                COALESCE(trim(PILLAR_STATE_CD),'<NULL>'),
                COALESCE(trim(MN_COMP_NM),'<NULL>'),
                COALESCE(trim(COUNTRY_NM),'<NULL>'),
                COALESCE(trim(COUNTRY_FORMAL_NM),'<NULL>'),
                COALESCE(trim(COMP_NM),'<NULL>'),
                COALESCE(trim(BUS_PILLAR_NM),'<NULL>'),
                COALESCE(trim(PILLAR_STATE_NUM),'<NULL>'),
                COALESCE(trim(PILLAR_STATE_NM),'<NULL>'),
                COALESCE(trim(DIVISION_CD),'<NULL>'),
                COALESCE(trim(DIVISION_NM),'<NULL>'),
                COALESCE(trim(PRIM_ST_LINE),'<NULL>'),
                COALESCE(trim(PRIM_LOCY_NM),'<NULL>'),
                COALESCE(trim(PRIM_POST_CD),'<NULL>'),
                COALESCE(trim(PRIM_PHONE_NUM),'<NULL>'),
                COALESCE(trim(PRIM_FAX_NUM),'<NULL>'),
                COALESCE(trim(SECOND_ST_LINE),'<NULL>'),
                COALESCE(trim(SECOND_LOCY_NM),'<NULL>'),
                COALESCE(trim(SECOND_POST_CD),'<NULL>'),
                COALESCE(trim(SECOND_PHONE_NUM),'<NULL>'),
                COALESCE(trim(BOND_REGO_NUM),'<NULL>'),
                COALESCE(trim(LIQ_LIC_NUM),'<NULL>'),
                COALESCE(trim(TRADE_STAT_CD),'<NULL>'),
                COALESCE(trim(GROCERY_GOODS_IND),'<NULL>'),
                COALESCE(trim(PERISH_GOODS_IND),'<NULL>'),
                COALESCE(trim(LIQ_GOODS_IND),'<NULL>'),
                COALESCE(trim(TBCO_GOODS_IND),'<NULL>'),
                COALESCE(trim(FRESH_GOODS_IND),'<NULL>'),
                COALESCE(trim(GEN_MRCH_GOODS_IND),'<NULL>'),
                COALESCE(trim(ON_LINE_POS_IND),'<NULL>'),
                COALESCE(trim(TBCO_LIC_NUM),'<NULL>'),
                COALESCE(trim(CCC_REG_ZONE_CD),'<NULL>'),
                COALESCE(trim(CCC_WS_DISC_IND),'<NULL>'),
                COALESCE(trim(CCC_PRICE_ZONE_CD),'<NULL>'),
                COALESCE(trim(INV_BRCH_NUM),'<NULL>'),
                COALESCE(trim(WAREHOUSE_BRANCH_CD),'<NULL>'),
                COALESCE(trim(DISTRIBUTION_CENTRE_CD),'<NULL>'),
                COALESCE(trim(WAREHOUSE_CD),'<NULL>'),
                COALESCE(trim(MAIN_ADDRESS_COUNTRY_TXT),'<NULL>'),
                COALESCE(trim(SECOND_ADDRESS_COUNTRY_TXT),'<NULL>'),
                COALESCE(trim(MAIN_ADDRESS_STATE_TXT),'<NULL>'),
                COALESCE(trim(SECOND_ADDRESS_STATE_TXT),'<NULL>'),
                COALESCE(trim(BUSINESS_UNIT_NUM),'<NULL>'),
                COALESCE(trim(CONV_BRANCH_NUM),'<NULL>'),
                COALESCE(trim(CHAMBER_NM),'<NULL>'),
                COALESCE(trim(INVENT_SITE_ID),'<NULL>'),
                COALESCE(trim(WAREHOUSE_ENABLED_FLAG),'<NULL>'),
                COALESCE(trim(IS_NDC_WAREHOUSE),'<NULL>'),
                COALESCE(trim(IS_CSD_WAREHOUSE),'<NULL>'),
                COALESCE(trim(SOURCE_SYSTEM_CD),'<NULL>'),
                COALESCE(trim(EFF_START_DT),'<NULL>'),
                COALESCE(trim(EFF_END_DT),'<NULL>')
            ), 256) AS LOCATION_HASH_KEY,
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
        UPSERT_FLAG
    FROM CTE_FINAL
)
SELECT
    LOCATION_SK             AS location_sk, 
    DATAAREA_ID             AS dataarea_id, 
    BRANCH_NUM              AS branch_num, 
    BRANCH_LONG_NM          AS branch_long_nm, 
    BRANCH_SHORT_NM         AS branch_short_nm, 
    MN_COMPANY_CD           AS mn_company_cd, 
    COUNTRY_CD              AS country_cd, 
    COMPANY_CD              AS company_cd, 
    BUS_PILLAR_CD           AS bus_pillar_cd, 
    PILLAR_STATE_CD         AS pillar_state_cd, 
    MN_COMP_NM              AS mn_comp_nm, 
    COUNTRY_NM              AS country_nm, 
    COUNTRY_FORMAL_NM       AS country_formal_nm, 
    COMP_NM                 AS comp_nm, 
    BUS_PILLAR_NM           AS bus_pillar_nm, 
    PILLAR_STATE_NUM        AS pillar_state_num, 
    PILLAR_STATE_NM         AS pillar_state_nm, 
    DIVISION_CD             AS division_cd, 
    DIVISION_NM             AS division_nm, 
    PRIM_ST_LINE            AS prim_st_line, 
    PRIM_LOCY_NM            AS prim_locy_nm, 
    PRIM_POST_CD            AS prim_post_cd, 
    PRIM_PHONE_NUM          AS prim_phone_num, 
    PRIM_FAX_NUM            AS prim_fax_num, 
    SECOND_ST_LINE          AS second_st_line, 
    SECOND_LOCY_NM          AS second_locy_nm, 
    SECOND_POST_CD          AS second_post_cd, 
    SECOND_PHONE_NUM        AS second_phone_num, 
    BOND_REGO_NUM           AS bond_rego_num, 
    LIQ_LIC_NUM             AS liq_lic_num, 
    TRADE_STAT_CD           AS trade_stat_cd, 
    GROCERY_GOODS_IND       AS grocery_goods_ind, 
    PERISH_GOODS_IND        AS perish_goods_ind, 
    LIQ_GOODS_IND           AS liq_goods_ind, 
    TBCO_GOODS_IND          AS tbco_goods_ind, 
    FRESH_GOODS_IND         AS fresh_goods_ind, 
    GEN_MRCH_GOODS_IND      AS gen_mrch_goods_ind, 
    ON_LINE_POS_IND         AS on_line_pos_ind, 
    TBCO_LIC_NUM            AS tbco_lic_num, 
    CCC_REG_ZONE_CD         AS ccc_reg_zone_cd, 
    CCC_WS_DISC_IND         AS ccc_ws_disc_ind, 
    CCC_PRICE_ZONE_CD       AS ccc_price_zone_cd, 
    INV_BRCH_NUM            AS inv_brch_num, 
    WAREHOUSE_BRANCH_CD     AS warehouse_branch_cd, 
    DISTRIBUTION_CENTRE_CD  AS distribution_centre_cd, 
    WAREHOUSE_CD            AS warehouse_cd, 
    MAIN_ADDRESS_COUNTRY_TXT AS main_address_country_txt, 
    SECOND_ADDRESS_COUNTRY_TXT AS second_address_country_txt, 
    MAIN_ADDRESS_STATE_TXT  AS main_address_state_txt, 
    SECOND_ADDRESS_STATE_TXT AS second_address_state_txt, 
    BUSINESS_UNIT_NUM       AS business_unit_num, 
    CONV_BRANCH_NUM         AS conv_branch_num, 
    CHAMBER_NM              AS chamber_nm, 
    INVENT_SITE_ID          AS invent_site_id, 
    WAREHOUSE_ENABLED_FLAG  AS warehouse_enabled_flag, 
    IS_NDC_WAREHOUSE        AS is_ndc_warehouse, 
    IS_CSD_WAREHOUSE        AS is_csd_warehouse, 
    LOCATION_HASH_KEY       AS location_hash_key, 
    EFF_START_DT            AS eff_start_dt, 
    EFF_END_DT              AS eff_end_dt, 
    ACTIVE_FLAG             AS active_flag, 
    CREATED_BATCH_NO        AS created_batch_no, 
    UPDATED_BATCH_NO        AS updated_batch_no, 
    CREATED_DT              AS created_dt, 
    UPDATED_DT              AS updated_dt, 
    CREATED_BY              AS created_by, 
    UPDATED_BY              AS updated_by, 
    SOURCE_SYSTEM_CD        AS source_system_cd, 
    UPSERT_FLAG             AS upsert_flag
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
  merge into lh_cdm_int.dim_location_base as DBT_INTERNAL_DEST
      using dim_location_base__dbt_tmp as DBT_INTERNAL_SOURCE
      on 
                  DBT_INTERNAL_SOURCE.branch_num = DBT_INTERNAL_DEST.branch_num
               and 
                  DBT_INTERNAL_SOURCE.location_hash_key = DBT_INTERNAL_DEST.location_hash_key
      when matched then update set
            location_sk = DBT_INTERNAL_SOURCE.location_sk,
            dataarea_id = DBT_INTERNAL_SOURCE.dataarea_id,
            branch_num = DBT_INTERNAL_SOURCE.branch_num,
            branch_long_nm = DBT_INTERNAL_SOURCE.branch_long_nm,
            branch_short_nm = DBT_INTERNAL_SOURCE.branch_short_nm,
            mn_company_cd = DBT_INTERNAL_SOURCE.mn_company_cd,
            country_cd = DBT_INTERNAL_SOURCE.country_cd,
            company_cd = DBT_INTERNAL_SOURCE.company_cd,
            bus_pillar_cd = DBT_INTERNAL_SOURCE.bus_pillar_cd,
            pillar_state_cd = DBT_INTERNAL_SOURCE.pillar_state_cd,
            mn_comp_nm = DBT_INTERNAL_SOURCE.mn_comp_nm,
            country_nm = DBT_INTERNAL_SOURCE.country_nm,
            country_formal_nm = DBT_INTERNAL_SOURCE.country_formal_nm,
            comp_nm = DBT_INTERNAL_SOURCE.comp_nm,
            bus_pillar_nm = DBT_INTERNAL_SOURCE.bus_pillar_nm,
            pillar_state_num = DBT_INTERNAL_SOURCE.pillar_state_num,
            pillar_state_nm = DBT_INTERNAL_SOURCE.pillar_state_nm,
            division_cd = DBT_INTERNAL_SOURCE.division_cd,
            division_nm = DBT_INTERNAL_SOURCE.division_nm,
            prim_st_line = DBT_INTERNAL_SOURCE.prim_st_line,
            prim_locy_nm = DBT_INTERNAL_SOURCE.prim_locy_nm,
            prim_post_cd = DBT_INTERNAL_SOURCE.prim_post_cd,
            prim_phone_num = DBT_INTERNAL_SOURCE.prim_phone_num,
            prim_fax_num = DBT_INTERNAL_SOURCE.prim_fax_num,
            second_st_line = DBT_INTERNAL_SOURCE.second_st_line,
            second_locy_nm = DBT_INTERNAL_SOURCE.second_locy_nm,
            second_post_cd = DBT_INTERNAL_SOURCE.second_post_cd,
            second_phone_num = DBT_INTERNAL_SOURCE.second_phone_num,
            bond_rego_num = DBT_INTERNAL_SOURCE.bond_rego_num,
            liq_lic_num = DBT_INTERNAL_SOURCE.liq_lic_num,
            trade_stat_cd = DBT_INTERNAL_SOURCE.trade_stat_cd,
            grocery_goods_ind = DBT_INTERNAL_SOURCE.grocery_goods_ind,
            perish_goods_ind = DBT_INTERNAL_SOURCE.perish_goods_ind,
            liq_goods_ind = DBT_INTERNAL_SOURCE.liq_goods_ind,
            tbco_goods_ind = DBT_INTERNAL_SOURCE.tbco_goods_ind,
            fresh_goods_ind = DBT_INTERNAL_SOURCE.fresh_goods_ind,
            gen_mrch_goods_ind = DBT_INTERNAL_SOURCE.gen_mrch_goods_ind,
            on_line_pos_ind = DBT_INTERNAL_SOURCE.on_line_pos_ind,
            tbco_lic_num = DBT_INTERNAL_SOURCE.tbco_lic_num,
            ccc_reg_zone_cd = DBT_INTERNAL_SOURCE.ccc_reg_zone_cd,
            ccc_ws_disc_ind = DBT_INTERNAL_SOURCE.ccc_ws_disc_ind,
            ccc_price_zone_cd = DBT_INTERNAL_SOURCE.ccc_price_zone_cd,
            inv_brch_num = DBT_INTERNAL_SOURCE.inv_brch_num,
            warehouse_branch_cd = DBT_INTERNAL_SOURCE.warehouse_branch_cd,
            distribution_centre_cd = DBT_INTERNAL_SOURCE.distribution_centre_cd,
            warehouse_cd = DBT_INTERNAL_SOURCE.warehouse_cd,
            main_address_country_txt = DBT_INTERNAL_SOURCE.main_address_country_txt,
            second_address_country_txt = DBT_INTERNAL_SOURCE.second_address_country_txt,
            main_address_state_txt = DBT_INTERNAL_SOURCE.main_address_state_txt,
            second_address_state_txt = DBT_INTERNAL_SOURCE.second_address_state_txt,
            business_unit_num = DBT_INTERNAL_SOURCE.business_unit_num,
            conv_branch_num = DBT_INTERNAL_SOURCE.conv_branch_num,
            chamber_nm = DBT_INTERNAL_SOURCE.chamber_nm,
            invent_site_id = DBT_INTERNAL_SOURCE.invent_site_id,
            warehouse_enabled_flag = DBT_INTERNAL_SOURCE.warehouse_enabled_flag,
            is_ndc_warehouse = DBT_INTERNAL_SOURCE.is_ndc_warehouse,
            is_csd_warehouse = DBT_INTERNAL_SOURCE.is_csd_warehouse,
            location_hash_key = DBT_INTERNAL_SOURCE.location_hash_key,
            eff_start_dt = DBT_INTERNAL_SOURCE.eff_start_dt,
            eff_end_dt = DBT_INTERNAL_SOURCE.eff_end_dt,
            active_flag = DBT_INTERNAL_SOURCE.active_flag,
            created_batch_no = DBT_INTERNAL_SOURCE.created_batch_no,
            updated_batch_no = DBT_INTERNAL_SOURCE.updated_batch_no,
            created_dt = DBT_INTERNAL_SOURCE.created_dt,
            updated_dt = DBT_INTERNAL_SOURCE.updated_dt,
            created_by = DBT_INTERNAL_SOURCE.created_by,
            updated_by = DBT_INTERNAL_SOURCE.updated_by,
            source_system_cd = DBT_INTERNAL_SOURCE.source_system_cd,
            upsert_flag = DBT_INTERNAL_SOURCE.upsert_flag
      when not matched then insert (location_sk, dataarea_id, branch_num, branch_long_nm, branch_short_nm, mn_company_cd, country_cd, company_cd, bus_pillar_cd, pillar_state_cd, mn_comp_nm, country_nm, country_formal_nm, comp_nm, bus_pillar_nm, pillar_state_num, pillar_state_nm, division_cd, division_nm, prim_st_line, prim_locy_nm, prim_post_cd, prim_phone_num, prim_fax_num, second_st_line, second_locy_nm, second_post_cd, second_phone_num, bond_rego_num, liq_lic_num, trade_stat_cd, grocery_goods_ind, perish_goods_ind, liq_goods_ind, tbco_goods_ind, fresh_goods_ind, gen_mrch_goods_ind, on_line_pos_ind, tbco_lic_num, ccc_reg_zone_cd, ccc_ws_disc_ind, ccc_price_zone_cd, inv_brch_num, warehouse_branch_cd, distribution_centre_cd, warehouse_cd, main_address_country_txt, second_address_country_txt, main_address_state_txt, second_address_state_txt, business_unit_num, conv_branch_num, chamber_nm, invent_site_id, warehouse_enabled_flag, is_ndc_warehouse, is_csd_warehouse, location_hash_key, eff_start_dt, eff_end_dt, active_flag, created_batch_no, updated_batch_no, created_dt, updated_dt, created_by, updated_by, source_system_cd, upsert_flag)
      values (DBT_INTERNAL_SOURCE.location_sk, DBT_INTERNAL_SOURCE.dataarea_id, DBT_INTERNAL_SOURCE.branch_num, DBT_INTERNAL_SOURCE.branch_long_nm, DBT_INTERNAL_SOURCE.branch_short_nm, DBT_INTERNAL_SOURCE.mn_company_cd, DBT_INTERNAL_SOURCE.country_cd, DBT_INTERNAL_SOURCE.company_cd, DBT_INTERNAL_SOURCE.bus_pillar_cd, DBT_INTERNAL_SOURCE.pillar_state_cd, DBT_INTERNAL_SOURCE.mn_comp_nm, DBT_INTERNAL_SOURCE.country_nm, DBT_INTERNAL_SOURCE.country_formal_nm, DBT_INTERNAL_SOURCE.comp_nm, DBT_INTERNAL_SOURCE.bus_pillar_nm, DBT_INTERNAL_SOURCE.pillar_state_num, DBT_INTERNAL_SOURCE.pillar_state_nm, DBT_INTERNAL_SOURCE.division_cd, DBT_INTERNAL_SOURCE.division_nm, DBT_INTERNAL_SOURCE.prim_st_line, DBT_INTERNAL_SOURCE.prim_locy_nm, DBT_INTERNAL_SOURCE.prim_post_cd, DBT_INTERNAL_SOURCE.prim_phone_num, DBT_INTERNAL_SOURCE.prim_fax_num, DBT_INTERNAL_SOURCE.second_st_line, DBT_INTERNAL_SOURCE.second_locy_nm, DBT_INTERNAL_SOURCE.second_post_cd, DBT_INTERNAL_SOURCE.second_phone_num, DBT_INTERNAL_SOURCE.bond_rego_num, DBT_INTERNAL_SOURCE.liq_lic_num, DBT_INTERNAL_SOURCE.trade_stat_cd, DBT_INTERNAL_SOURCE.grocery_goods_ind, DBT_INTERNAL_SOURCE.perish_goods_ind, DBT_INTERNAL_SOURCE.liq_goods_ind, DBT_INTERNAL_SOURCE.tbco_goods_ind, DBT_INTERNAL_SOURCE.fresh_goods_ind, DBT_INTERNAL_SOURCE.gen_mrch_goods_ind, DBT_INTERNAL_SOURCE.on_line_pos_ind, DBT_INTERNAL_SOURCE.tbco_lic_num, DBT_INTERNAL_SOURCE.ccc_reg_zone_cd, DBT_INTERNAL_SOURCE.ccc_ws_disc_ind, DBT_INTERNAL_SOURCE.ccc_price_zone_cd, DBT_INTERNAL_SOURCE.inv_brch_num, DBT_INTERNAL_SOURCE.warehouse_branch_cd, DBT_INTERNAL_SOURCE.distribution_centre_cd, DBT_INTERNAL_SOURCE.warehouse_cd, DBT_INTERNAL_SOURCE.main_address_country_txt, DBT_INTERNAL_SOURCE.second_address_country_txt, DBT_INTERNAL_SOURCE.main_address_state_txt, DBT_INTERNAL_SOURCE.second_address_state_txt, DBT_INTERNAL_SOURCE.business_unit_num, DBT_INTERNAL_SOURCE.conv_branch_num, DBT_INTERNAL_SOURCE.chamber_nm, DBT_INTERNAL_SOURCE.invent_site_id, DBT_INTERNAL_SOURCE.warehouse_enabled_flag, DBT_INTERNAL_SOURCE.is_ndc_warehouse, DBT_INTERNAL_SOURCE.is_csd_warehouse, DBT_INTERNAL_SOURCE.location_hash_key, DBT_INTERNAL_SOURCE.eff_start_dt, DBT_INTERNAL_SOURCE.eff_end_dt, DBT_INTERNAL_SOURCE.active_flag, DBT_INTERNAL_SOURCE.created_batch_no, DBT_INTERNAL_SOURCE.updated_batch_no, DBT_INTERNAL_SOURCE.created_dt, DBT_INTERNAL_SOURCE.updated_dt, DBT_INTERNAL_SOURCE.created_by, DBT_INTERNAL_SOURCE.updated_by, DBT_INTERNAL_SOURCE.source_system_cd, DBT_INTERNAL_SOURCE.upsert_flag)'''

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
# MAGIC CREATE TABLE IF NOT EXISTS lh_cdm_int.dim_location_base (
# MAGIC           location_sk BIGINT,
# MAGIC           dataarea_id STRING,
# MAGIC           branch_num STRING,
# MAGIC           branch_long_nm STRING,
# MAGIC           branch_short_nm STRING,
# MAGIC           mn_company_cd STRING,
# MAGIC           country_cd STRING,
# MAGIC           company_cd STRING,
# MAGIC           bus_pillar_cd STRING,
# MAGIC           pillar_state_cd STRING,
# MAGIC           mn_comp_nm STRING,
# MAGIC           country_nm STRING,
# MAGIC           country_formal_nm STRING,
# MAGIC           comp_nm STRING,
# MAGIC           bus_pillar_nm STRING,
# MAGIC           pillar_state_num STRING,
# MAGIC           pillar_state_nm STRING,
# MAGIC           division_cd STRING,
# MAGIC           division_nm STRING,
# MAGIC           prim_st_line STRING,
# MAGIC           prim_locy_nm STRING,
# MAGIC           prim_post_cd STRING,
# MAGIC           prim_phone_num STRING,
# MAGIC           prim_fax_num STRING,
# MAGIC           second_st_line STRING,
# MAGIC           second_locy_nm STRING,
# MAGIC           second_post_cd STRING,
# MAGIC           second_phone_num STRING,
# MAGIC           bond_rego_num STRING,
# MAGIC           liq_lic_num STRING,
# MAGIC           trade_stat_cd STRING,
# MAGIC           grocery_goods_ind STRING,
# MAGIC           perish_goods_ind STRING,
# MAGIC           liq_goods_ind STRING,
# MAGIC           tbco_goods_ind STRING,
# MAGIC           fresh_goods_ind STRING,
# MAGIC           gen_mrch_goods_ind STRING,
# MAGIC           on_line_pos_ind STRING,
# MAGIC           tbco_lic_num STRING,
# MAGIC           ccc_reg_zone_cd STRING,
# MAGIC           ccc_ws_disc_ind STRING,
# MAGIC           ccc_price_zone_cd STRING,
# MAGIC           inv_brch_num STRING,
# MAGIC           warehouse_branch_cd STRING,
# MAGIC           distribution_centre_cd STRING,
# MAGIC           warehouse_cd STRING,
# MAGIC           main_address_country_txt STRING,
# MAGIC           second_address_country_txt STRING,
# MAGIC           main_address_state_txt STRING,
# MAGIC           second_address_state_txt STRING,
# MAGIC           business_unit_num STRING,
# MAGIC           conv_branch_num STRING,
# MAGIC           chamber_nm STRING,
# MAGIC           invent_site_id STRING,
# MAGIC           warehouse_enabled_flag STRING,
# MAGIC           is_ndc_warehouse INT,
# MAGIC           is_csd_warehouse INT,
# MAGIC           location_hash_key STRING,
# MAGIC           eff_start_dt TIMESTAMP,
# MAGIC           eff_end_dt TIMESTAMP,
# MAGIC           active_flag STRING,
# MAGIC           created_batch_no BIGINT,
# MAGIC           updated_batch_no BIGINT,
# MAGIC           created_dt TIMESTAMP,
# MAGIC           updated_dt TIMESTAMP,
# MAGIC           created_by STRING,
# MAGIC           updated_by STRING,
# MAGIC           source_system_cd STRING,
# MAGIC           upsert_flag STRING
# MAGIC       )

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC     create or replace temporary view dim_location_base__dbt_tmp as
# MAGIC WITH fabric_seq_start AS ( 
# MAGIC     SELECT 2000000000 AS FABRICSEQSTART 
# MAGIC ),
# MAGIC current_max_id AS ( 
# MAGIC     SELECT COALESCE(MAX(LOCATION_SK), 0) AS CurrentMaxId
# MAGIC     FROM lh_cdm_int.dim_location_base 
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
# MAGIC         20 AS SOURCE_SYSTEM_CD,
# MAGIC         NULL AS UPSERT_FLAG
# MAGIC     FROM lh_sc_d365.inventlocation il 
# MAGIC     LEFT JOIN lh_sc_d365.met_industrykeysetup mik
# MAGIC         ON il.metwhsubentity = mik.met_industrykey 
# MAGIC     LEFT JOIN lh_sc_d365.inventlocationlogisticslocation illl
# MAGIC         ON il.recid = illl.inventlocation
# MAGIC         AND il.partition = illl.partition        
# MAGIC     LEFT JOIN lh_sc_d365.logisticslocation ll
# MAGIC         ON illl.location = ll.recid
# MAGIC         AND il.partition = ll.partition        
# MAGIC     LEFT JOIN lh_sc_d365.logisticspostaladdress lpa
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
# MAGIC     FROM lh_cdm_stg.HANA_DIM_BRANCH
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
# MAGIC         CURRENT_TIMESTAMP() AS EFF_START_DT, 
# MAGIC         '9999-12-31' AS EFF_END_DT, 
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
# MAGIC     LEFT JOIN lh_cdm_int.dim_location_base dl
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
# MAGIC     INNER JOIN (SELECT * FROM CTE_HANA WHERE ACTIVE_FLAG = 'Y' AND SOURCE_SYSTEM_CD = 1) h1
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
# MAGIC     JOIN (SELECT * FROM CTE_HANA WHERE ACTIVE_FLAG = 'N' AND SOURCE_SYSTEM_CD = 1) h2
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
# MAGIC         sha2(
# MAGIC             concat_ws('||',
# MAGIC                 COALESCE(trim(DATAAREA_ID),'<NULL>'),
# MAGIC                 COALESCE(trim(BRANCH_LONG_NM),'<NULL>'),
# MAGIC                 COALESCE(trim(BRANCH_SHORT_NM),'<NULL>'),
# MAGIC                 COALESCE(trim(MN_COMPANY_CD),'<NULL>'),
# MAGIC                 COALESCE(trim(COUNTRY_CD),'<NULL>'),
# MAGIC                 COALESCE(trim(COMPANY_CD),'<NULL>'),
# MAGIC                 COALESCE(trim(BUS_PILLAR_CD),'<NULL>'),
# MAGIC                 COALESCE(trim(PILLAR_STATE_CD),'<NULL>'),
# MAGIC                 COALESCE(trim(MN_COMP_NM),'<NULL>'),
# MAGIC                 COALESCE(trim(COUNTRY_NM),'<NULL>'),
# MAGIC                 COALESCE(trim(COUNTRY_FORMAL_NM),'<NULL>'),
# MAGIC                 COALESCE(trim(COMP_NM),'<NULL>'),
# MAGIC                 COALESCE(trim(BUS_PILLAR_NM),'<NULL>'),
# MAGIC                 COALESCE(trim(PILLAR_STATE_NUM),'<NULL>'),
# MAGIC                 COALESCE(trim(PILLAR_STATE_NM),'<NULL>'),
# MAGIC                 COALESCE(trim(DIVISION_CD),'<NULL>'),
# MAGIC                 COALESCE(trim(DIVISION_NM),'<NULL>'),
# MAGIC                 COALESCE(trim(PRIM_ST_LINE),'<NULL>'),
# MAGIC                 COALESCE(trim(PRIM_LOCY_NM),'<NULL>'),
# MAGIC                 COALESCE(trim(PRIM_POST_CD),'<NULL>'),
# MAGIC                 COALESCE(trim(PRIM_PHONE_NUM),'<NULL>'),
# MAGIC                 COALESCE(trim(PRIM_FAX_NUM),'<NULL>'),
# MAGIC                 COALESCE(trim(SECOND_ST_LINE),'<NULL>'),
# MAGIC                 COALESCE(trim(SECOND_LOCY_NM),'<NULL>'),
# MAGIC                 COALESCE(trim(SECOND_POST_CD),'<NULL>'),
# MAGIC                 COALESCE(trim(SECOND_PHONE_NUM),'<NULL>'),
# MAGIC                 COALESCE(trim(BOND_REGO_NUM),'<NULL>'),
# MAGIC                 COALESCE(trim(LIQ_LIC_NUM),'<NULL>'),
# MAGIC                 COALESCE(trim(TRADE_STAT_CD),'<NULL>'),
# MAGIC                 COALESCE(trim(GROCERY_GOODS_IND),'<NULL>'),
# MAGIC                 COALESCE(trim(PERISH_GOODS_IND),'<NULL>'),
# MAGIC                 COALESCE(trim(LIQ_GOODS_IND),'<NULL>'),
# MAGIC                 COALESCE(trim(TBCO_GOODS_IND),'<NULL>'),
# MAGIC                 COALESCE(trim(FRESH_GOODS_IND),'<NULL>'),
# MAGIC                 COALESCE(trim(GEN_MRCH_GOODS_IND),'<NULL>'),
# MAGIC                 COALESCE(trim(ON_LINE_POS_IND),'<NULL>'),
# MAGIC                 COALESCE(trim(TBCO_LIC_NUM),'<NULL>'),
# MAGIC                 COALESCE(trim(CCC_REG_ZONE_CD),'<NULL>'),
# MAGIC                 COALESCE(trim(CCC_WS_DISC_IND),'<NULL>'),
# MAGIC                 COALESCE(trim(CCC_PRICE_ZONE_CD),'<NULL>'),
# MAGIC                 COALESCE(trim(INV_BRCH_NUM),'<NULL>'),
# MAGIC                 COALESCE(trim(WAREHOUSE_BRANCH_CD),'<NULL>'),
# MAGIC                 COALESCE(trim(DISTRIBUTION_CENTRE_CD),'<NULL>'),
# MAGIC                 COALESCE(trim(WAREHOUSE_CD),'<NULL>'),
# MAGIC                 COALESCE(trim(MAIN_ADDRESS_COUNTRY_TXT),'<NULL>'),
# MAGIC                 COALESCE(trim(SECOND_ADDRESS_COUNTRY_TXT),'<NULL>'),
# MAGIC                 COALESCE(trim(MAIN_ADDRESS_STATE_TXT),'<NULL>'),
# MAGIC                 COALESCE(trim(SECOND_ADDRESS_STATE_TXT),'<NULL>'),
# MAGIC                 COALESCE(trim(BUSINESS_UNIT_NUM),'<NULL>'),
# MAGIC                 COALESCE(trim(CONV_BRANCH_NUM),'<NULL>'),
# MAGIC                 COALESCE(trim(CHAMBER_NM),'<NULL>'),
# MAGIC                 COALESCE(trim(INVENT_SITE_ID),'<NULL>'),
# MAGIC                 COALESCE(trim(WAREHOUSE_ENABLED_FLAG),'<NULL>'),
# MAGIC                 COALESCE(trim(IS_NDC_WAREHOUSE),'<NULL>'),
# MAGIC                 COALESCE(trim(IS_CSD_WAREHOUSE),'<NULL>'),
# MAGIC                 COALESCE(trim(SOURCE_SYSTEM_CD),'<NULL>'),
# MAGIC                 COALESCE(trim(EFF_START_DT),'<NULL>'),
# MAGIC                 COALESCE(trim(EFF_END_DT),'<NULL>')
# MAGIC             ), 256) AS LOCATION_HASH_KEY,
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
# MAGIC         UPSERT_FLAG
# MAGIC     FROM CTE_FINAL
# MAGIC )
# MAGIC SELECT
# MAGIC     LOCATION_SK             AS location_sk, 
# MAGIC     DATAAREA_ID             AS dataarea_id, 
# MAGIC     BRANCH_NUM              AS branch_num, 
# MAGIC     BRANCH_LONG_NM          AS branch_long_nm, 
# MAGIC     BRANCH_SHORT_NM         AS branch_short_nm, 
# MAGIC     MN_COMPANY_CD           AS mn_company_cd, 
# MAGIC     COUNTRY_CD              AS country_cd, 
# MAGIC     COMPANY_CD              AS company_cd, 
# MAGIC     BUS_PILLAR_CD           AS bus_pillar_cd, 
# MAGIC     PILLAR_STATE_CD         AS pillar_state_cd, 
# MAGIC     MN_COMP_NM              AS mn_comp_nm, 
# MAGIC     COUNTRY_NM              AS country_nm, 
# MAGIC     COUNTRY_FORMAL_NM       AS country_formal_nm, 
# MAGIC     COMP_NM                 AS comp_nm, 
# MAGIC     BUS_PILLAR_NM           AS bus_pillar_nm, 
# MAGIC     PILLAR_STATE_NUM        AS pillar_state_num, 
# MAGIC     PILLAR_STATE_NM         AS pillar_state_nm, 
# MAGIC     DIVISION_CD             AS division_cd, 
# MAGIC     DIVISION_NM             AS division_nm, 
# MAGIC     PRIM_ST_LINE            AS prim_st_line, 
# MAGIC     PRIM_LOCY_NM            AS prim_locy_nm, 
# MAGIC     PRIM_POST_CD            AS prim_post_cd, 
# MAGIC     PRIM_PHONE_NUM          AS prim_phone_num, 
# MAGIC     PRIM_FAX_NUM            AS prim_fax_num, 
# MAGIC     SECOND_ST_LINE          AS second_st_line, 
# MAGIC     SECOND_LOCY_NM          AS second_locy_nm, 
# MAGIC     SECOND_POST_CD          AS second_post_cd, 
# MAGIC     SECOND_PHONE_NUM        AS second_phone_num, 
# MAGIC     BOND_REGO_NUM           AS bond_rego_num, 
# MAGIC     LIQ_LIC_NUM             AS liq_lic_num, 
# MAGIC     TRADE_STAT_CD           AS trade_stat_cd, 
# MAGIC     GROCERY_GOODS_IND       AS grocery_goods_ind, 
# MAGIC     PERISH_GOODS_IND        AS perish_goods_ind, 
# MAGIC     LIQ_GOODS_IND           AS liq_goods_ind, 
# MAGIC     TBCO_GOODS_IND          AS tbco_goods_ind, 
# MAGIC     FRESH_GOODS_IND         AS fresh_goods_ind, 
# MAGIC     GEN_MRCH_GOODS_IND      AS gen_mrch_goods_ind, 
# MAGIC     ON_LINE_POS_IND         AS on_line_pos_ind, 
# MAGIC     TBCO_LIC_NUM            AS tbco_lic_num, 
# MAGIC     CCC_REG_ZONE_CD         AS ccc_reg_zone_cd, 
# MAGIC     CCC_WS_DISC_IND         AS ccc_ws_disc_ind, 
# MAGIC     CCC_PRICE_ZONE_CD       AS ccc_price_zone_cd, 
# MAGIC     INV_BRCH_NUM            AS inv_brch_num, 
# MAGIC     WAREHOUSE_BRANCH_CD     AS warehouse_branch_cd, 
# MAGIC     DISTRIBUTION_CENTRE_CD  AS distribution_centre_cd, 
# MAGIC     WAREHOUSE_CD            AS warehouse_cd, 
# MAGIC     MAIN_ADDRESS_COUNTRY_TXT AS main_address_country_txt, 
# MAGIC     SECOND_ADDRESS_COUNTRY_TXT AS second_address_country_txt, 
# MAGIC     MAIN_ADDRESS_STATE_TXT  AS main_address_state_txt, 
# MAGIC     SECOND_ADDRESS_STATE_TXT AS second_address_state_txt, 
# MAGIC     BUSINESS_UNIT_NUM       AS business_unit_num, 
# MAGIC     CONV_BRANCH_NUM         AS conv_branch_num, 
# MAGIC     CHAMBER_NM              AS chamber_nm, 
# MAGIC     INVENT_SITE_ID          AS invent_site_id, 
# MAGIC     WAREHOUSE_ENABLED_FLAG  AS warehouse_enabled_flag, 
# MAGIC     IS_NDC_WAREHOUSE        AS is_ndc_warehouse, 
# MAGIC     IS_CSD_WAREHOUSE        AS is_csd_warehouse, 
# MAGIC     LOCATION_HASH_KEY       AS location_hash_key, 
# MAGIC     EFF_START_DT            AS eff_start_dt, 
# MAGIC     EFF_END_DT              AS eff_end_dt, 
# MAGIC     ACTIVE_FLAG             AS active_flag, 
# MAGIC     CREATED_BATCH_NO        AS created_batch_no, 
# MAGIC     UPDATED_BATCH_NO        AS updated_batch_no, 
# MAGIC     CREATED_DT              AS created_dt, 
# MAGIC     UPDATED_DT              AS updated_dt, 
# MAGIC     CREATED_BY              AS created_by, 
# MAGIC     UPDATED_BY              AS updated_by, 
# MAGIC     SOURCE_SYSTEM_CD        AS source_system_cd, 
# MAGIC     UPSERT_FLAG             AS upsert_flag
# MAGIC FROM CTE_Deduped_SRC

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC   merge into lh_cdm_int.dim_location_base as DBT_INTERNAL_DEST
# MAGIC       using dim_location_base__dbt_tmp as DBT_INTERNAL_SOURCE
# MAGIC       on 
# MAGIC                   DBT_INTERNAL_SOURCE.branch_num = DBT_INTERNAL_DEST.branch_num
# MAGIC                and 
# MAGIC                   DBT_INTERNAL_SOURCE.location_hash_key = DBT_INTERNAL_DEST.location_hash_key
# MAGIC       when matched then update set
# MAGIC             location_sk = DBT_INTERNAL_SOURCE.location_sk,
# MAGIC             dataarea_id = DBT_INTERNAL_SOURCE.dataarea_id,
# MAGIC             branch_num = DBT_INTERNAL_SOURCE.branch_num,
# MAGIC             branch_long_nm = DBT_INTERNAL_SOURCE.branch_long_nm,
# MAGIC             branch_short_nm = DBT_INTERNAL_SOURCE.branch_short_nm,
# MAGIC             mn_company_cd = DBT_INTERNAL_SOURCE.mn_company_cd,
# MAGIC             country_cd = DBT_INTERNAL_SOURCE.country_cd,
# MAGIC             company_cd = DBT_INTERNAL_SOURCE.company_cd,
# MAGIC             bus_pillar_cd = DBT_INTERNAL_SOURCE.bus_pillar_cd,
# MAGIC             pillar_state_cd = DBT_INTERNAL_SOURCE.pillar_state_cd,
# MAGIC             mn_comp_nm = DBT_INTERNAL_SOURCE.mn_comp_nm,
# MAGIC             country_nm = DBT_INTERNAL_SOURCE.country_nm,
# MAGIC             country_formal_nm = DBT_INTERNAL_SOURCE.country_formal_nm,
# MAGIC             comp_nm = DBT_INTERNAL_SOURCE.comp_nm,
# MAGIC             bus_pillar_nm = DBT_INTERNAL_SOURCE.bus_pillar_nm,
# MAGIC             pillar_state_num = DBT_INTERNAL_SOURCE.pillar_state_num,
# MAGIC             pillar_state_nm = DBT_INTERNAL_SOURCE.pillar_state_nm,
# MAGIC             division_cd = DBT_INTERNAL_SOURCE.division_cd,
# MAGIC             division_nm = DBT_INTERNAL_SOURCE.division_nm,
# MAGIC             prim_st_line = DBT_INTERNAL_SOURCE.prim_st_line,
# MAGIC             prim_locy_nm = DBT_INTERNAL_SOURCE.prim_locy_nm,
# MAGIC             prim_post_cd = DBT_INTERNAL_SOURCE.prim_post_cd,
# MAGIC             prim_phone_num = DBT_INTERNAL_SOURCE.prim_phone_num,
# MAGIC             prim_fax_num = DBT_INTERNAL_SOURCE.prim_fax_num,
# MAGIC             second_st_line = DBT_INTERNAL_SOURCE.second_st_line,
# MAGIC             second_locy_nm = DBT_INTERNAL_SOURCE.second_locy_nm,
# MAGIC             second_post_cd = DBT_INTERNAL_SOURCE.second_post_cd,
# MAGIC             second_phone_num = DBT_INTERNAL_SOURCE.second_phone_num,
# MAGIC             bond_rego_num = DBT_INTERNAL_SOURCE.bond_rego_num,
# MAGIC             liq_lic_num = DBT_INTERNAL_SOURCE.liq_lic_num,
# MAGIC             trade_stat_cd = DBT_INTERNAL_SOURCE.trade_stat_cd,
# MAGIC             grocery_goods_ind = DBT_INTERNAL_SOURCE.grocery_goods_ind,
# MAGIC             perish_goods_ind = DBT_INTERNAL_SOURCE.perish_goods_ind,
# MAGIC             liq_goods_ind = DBT_INTERNAL_SOURCE.liq_goods_ind,
# MAGIC             tbco_goods_ind = DBT_INTERNAL_SOURCE.tbco_goods_ind,
# MAGIC             fresh_goods_ind = DBT_INTERNAL_SOURCE.fresh_goods_ind,
# MAGIC             gen_mrch_goods_ind = DBT_INTERNAL_SOURCE.gen_mrch_goods_ind,
# MAGIC             on_line_pos_ind = DBT_INTERNAL_SOURCE.on_line_pos_ind,
# MAGIC             tbco_lic_num = DBT_INTERNAL_SOURCE.tbco_lic_num,
# MAGIC             ccc_reg_zone_cd = DBT_INTERNAL_SOURCE.ccc_reg_zone_cd,
# MAGIC             ccc_ws_disc_ind = DBT_INTERNAL_SOURCE.ccc_ws_disc_ind,
# MAGIC             ccc_price_zone_cd = DBT_INTERNAL_SOURCE.ccc_price_zone_cd,
# MAGIC             inv_brch_num = DBT_INTERNAL_SOURCE.inv_brch_num,
# MAGIC             warehouse_branch_cd = DBT_INTERNAL_SOURCE.warehouse_branch_cd,
# MAGIC             distribution_centre_cd = DBT_INTERNAL_SOURCE.distribution_centre_cd,
# MAGIC             warehouse_cd = DBT_INTERNAL_SOURCE.warehouse_cd,
# MAGIC             main_address_country_txt = DBT_INTERNAL_SOURCE.main_address_country_txt,
# MAGIC             second_address_country_txt = DBT_INTERNAL_SOURCE.second_address_country_txt,
# MAGIC             main_address_state_txt = DBT_INTERNAL_SOURCE.main_address_state_txt,
# MAGIC             second_address_state_txt = DBT_INTERNAL_SOURCE.second_address_state_txt,
# MAGIC             business_unit_num = DBT_INTERNAL_SOURCE.business_unit_num,
# MAGIC             conv_branch_num = DBT_INTERNAL_SOURCE.conv_branch_num,
# MAGIC             chamber_nm = DBT_INTERNAL_SOURCE.chamber_nm,
# MAGIC             invent_site_id = DBT_INTERNAL_SOURCE.invent_site_id,
# MAGIC             warehouse_enabled_flag = DBT_INTERNAL_SOURCE.warehouse_enabled_flag,
# MAGIC             is_ndc_warehouse = DBT_INTERNAL_SOURCE.is_ndc_warehouse,
# MAGIC             is_csd_warehouse = DBT_INTERNAL_SOURCE.is_csd_warehouse,
# MAGIC             location_hash_key = DBT_INTERNAL_SOURCE.location_hash_key,
# MAGIC             eff_start_dt = DBT_INTERNAL_SOURCE.eff_start_dt,
# MAGIC             eff_end_dt = DBT_INTERNAL_SOURCE.eff_end_dt,
# MAGIC             active_flag = DBT_INTERNAL_SOURCE.active_flag,
# MAGIC             created_batch_no = DBT_INTERNAL_SOURCE.created_batch_no,
# MAGIC             updated_batch_no = DBT_INTERNAL_SOURCE.updated_batch_no,
# MAGIC             created_dt = DBT_INTERNAL_SOURCE.created_dt,
# MAGIC             updated_dt = DBT_INTERNAL_SOURCE.updated_dt,
# MAGIC             created_by = DBT_INTERNAL_SOURCE.created_by,
# MAGIC             updated_by = DBT_INTERNAL_SOURCE.updated_by,
# MAGIC             source_system_cd = DBT_INTERNAL_SOURCE.source_system_cd,
# MAGIC             upsert_flag = DBT_INTERNAL_SOURCE.upsert_flag
# MAGIC       when not matched then insert (location_sk, dataarea_id, branch_num, branch_long_nm, branch_short_nm, mn_company_cd, country_cd, company_cd, bus_pillar_cd, pillar_state_cd, mn_comp_nm, country_nm, country_formal_nm, comp_nm, bus_pillar_nm, pillar_state_num, pillar_state_nm, division_cd, division_nm, prim_st_line, prim_locy_nm, prim_post_cd, prim_phone_num, prim_fax_num, second_st_line, second_locy_nm, second_post_cd, second_phone_num, bond_rego_num, liq_lic_num, trade_stat_cd, grocery_goods_ind, perish_goods_ind, liq_goods_ind, tbco_goods_ind, fresh_goods_ind, gen_mrch_goods_ind, on_line_pos_ind, tbco_lic_num, ccc_reg_zone_cd, ccc_ws_disc_ind, ccc_price_zone_cd, inv_brch_num, warehouse_branch_cd, distribution_centre_cd, warehouse_cd, main_address_country_txt, second_address_country_txt, main_address_state_txt, second_address_state_txt, business_unit_num, conv_branch_num, chamber_nm, invent_site_id, warehouse_enabled_flag, is_ndc_warehouse, is_csd_warehouse, location_hash_key, eff_start_dt, eff_end_dt, active_flag, created_batch_no, updated_batch_no, created_dt, updated_dt, created_by, updated_by, source_system_cd, upsert_flag)
# MAGIC       values (DBT_INTERNAL_SOURCE.location_sk, DBT_INTERNAL_SOURCE.dataarea_id, DBT_INTERNAL_SOURCE.branch_num, DBT_INTERNAL_SOURCE.branch_long_nm, DBT_INTERNAL_SOURCE.branch_short_nm, DBT_INTERNAL_SOURCE.mn_company_cd, DBT_INTERNAL_SOURCE.country_cd, DBT_INTERNAL_SOURCE.company_cd, DBT_INTERNAL_SOURCE.bus_pillar_cd, DBT_INTERNAL_SOURCE.pillar_state_cd, DBT_INTERNAL_SOURCE.mn_comp_nm, DBT_INTERNAL_SOURCE.country_nm, DBT_INTERNAL_SOURCE.country_formal_nm, DBT_INTERNAL_SOURCE.comp_nm, DBT_INTERNAL_SOURCE.bus_pillar_nm, DBT_INTERNAL_SOURCE.pillar_state_num, DBT_INTERNAL_SOURCE.pillar_state_nm, DBT_INTERNAL_SOURCE.division_cd, DBT_INTERNAL_SOURCE.division_nm, DBT_INTERNAL_SOURCE.prim_st_line, DBT_INTERNAL_SOURCE.prim_locy_nm, DBT_INTERNAL_SOURCE.prim_post_cd, DBT_INTERNAL_SOURCE.prim_phone_num, DBT_INTERNAL_SOURCE.prim_fax_num, DBT_INTERNAL_SOURCE.second_st_line, DBT_INTERNAL_SOURCE.second_locy_nm, DBT_INTERNAL_SOURCE.second_post_cd, DBT_INTERNAL_SOURCE.second_phone_num, DBT_INTERNAL_SOURCE.bond_rego_num, DBT_INTERNAL_SOURCE.liq_lic_num, DBT_INTERNAL_SOURCE.trade_stat_cd, DBT_INTERNAL_SOURCE.grocery_goods_ind, DBT_INTERNAL_SOURCE.perish_goods_ind, DBT_INTERNAL_SOURCE.liq_goods_ind, DBT_INTERNAL_SOURCE.tbco_goods_ind, DBT_INTERNAL_SOURCE.fresh_goods_ind, DBT_INTERNAL_SOURCE.gen_mrch_goods_ind, DBT_INTERNAL_SOURCE.on_line_pos_ind, DBT_INTERNAL_SOURCE.tbco_lic_num, DBT_INTERNAL_SOURCE.ccc_reg_zone_cd, DBT_INTERNAL_SOURCE.ccc_ws_disc_ind, DBT_INTERNAL_SOURCE.ccc_price_zone_cd, DBT_INTERNAL_SOURCE.inv_brch_num, DBT_INTERNAL_SOURCE.warehouse_branch_cd, DBT_INTERNAL_SOURCE.distribution_centre_cd, DBT_INTERNAL_SOURCE.warehouse_cd, DBT_INTERNAL_SOURCE.main_address_country_txt, DBT_INTERNAL_SOURCE.second_address_country_txt, DBT_INTERNAL_SOURCE.main_address_state_txt, DBT_INTERNAL_SOURCE.second_address_state_txt, DBT_INTERNAL_SOURCE.business_unit_num, DBT_INTERNAL_SOURCE.conv_branch_num, DBT_INTERNAL_SOURCE.chamber_nm, DBT_INTERNAL_SOURCE.invent_site_id, DBT_INTERNAL_SOURCE.warehouse_enabled_flag, DBT_INTERNAL_SOURCE.is_ndc_warehouse, DBT_INTERNAL_SOURCE.is_csd_warehouse, DBT_INTERNAL_SOURCE.location_hash_key, DBT_INTERNAL_SOURCE.eff_start_dt, DBT_INTERNAL_SOURCE.eff_end_dt, DBT_INTERNAL_SOURCE.active_flag, DBT_INTERNAL_SOURCE.created_batch_no, DBT_INTERNAL_SOURCE.updated_batch_no, DBT_INTERNAL_SOURCE.created_dt, DBT_INTERNAL_SOURCE.updated_dt, DBT_INTERNAL_SOURCE.created_by, DBT_INTERNAL_SOURCE.updated_by, DBT_INTERNAL_SOURCE.source_system_cd, DBT_INTERNAL_SOURCE.upsert_flag)

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }
