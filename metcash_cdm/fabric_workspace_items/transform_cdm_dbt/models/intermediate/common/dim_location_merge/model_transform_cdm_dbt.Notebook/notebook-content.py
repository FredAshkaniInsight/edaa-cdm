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
CREATE TABLE IF NOT EXISTS lh_cdm_int.dim_location_merge (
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
          upsert_flag STRING,
          action_type STRING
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
    create or replace temporary view dim_location_merge__dbt_tmp as
WITH incoming_data AS (
    SELECT * FROM lh_cdm_int.dim_location_base
),
existing_data AS (
    SELECT * FROM lh_cdm_int.dim_location_merge
),
scd_update_data AS (
    SELECT ed.location_sk, 
        ed.dataarea_id, 
        ed.branch_num, 
        ed.branch_long_nm, 
        ed.branch_short_nm, 
        ed.mn_company_cd, 
        ed.country_cd, 
        ed.company_cd, 
        ed.bus_pillar_cd, 
        ed.pillar_state_cd, 
        ed.mn_comp_nm, 
        ed.country_nm, 
        ed.country_formal_nm, 
        ed.comp_nm, 
        ed.bus_pillar_nm, 
        ed.pillar_state_num, 
        ed.pillar_state_nm, 
        ed.division_cd, 
        ed.division_nm, 
        ed.prim_st_line, 
        ed.prim_locy_nm, 
        ed.prim_post_cd, 
        ed.prim_phone_num, 
        ed.prim_fax_num, 
        ed.second_st_line, 
        ed.second_locy_nm, 
        ed.second_post_cd, 
        ed.second_phone_num, 
        ed.bond_rego_num, 
        ed.liq_lic_num, 
        ed.trade_stat_cd, 
        ed.grocery_goods_ind, 
        ed.perish_goods_ind, 
        ed.liq_goods_ind, 
        ed.tbco_goods_ind, 
        ed.fresh_goods_ind, 
        ed.gen_mrch_goods_ind, 
        ed.on_line_pos_ind, 
        ed.tbco_lic_num, 
        ed.ccc_reg_zone_cd, 
        ed.ccc_ws_disc_ind, 
        ed.ccc_price_zone_cd, 
        ed.inv_brch_num, 
        ed.warehouse_branch_cd, 
        ed.distribution_centre_cd, 
        ed.warehouse_cd, 
        ed.main_address_country_txt, 
        ed.second_address_country_txt, 
        ed.main_address_state_txt, 
        ed.second_address_state_txt, 
        ed.business_unit_num, 
        ed.conv_branch_num, 
        ed.chamber_nm, 
        ed.invent_site_id, 
        ed.warehouse_enabled_flag, 
        ed.is_ndc_warehouse, 
        ed.is_csd_warehouse, 
        ed.location_hash_key, 
        ed.eff_start_dt, 
        current_timestamp() AS eff_end_dt, 
        'N' AS active_flag, 
        ed.created_batch_no, 
        ed.updated_batch_no, 
        ed.created_dt, 
        current_timestamp() updated_dt, 
        ed.created_by, 
        ed.updated_by, 
        ed.source_system_cd,
        ed.upsert_flag
    FROM incoming_data id
    LEFT JOIN existing_data ed
        ON IFNULL(id.BRANCH_NUM, '') = IFNULL(ed.BRANCH_NUM, '')
        AND IFNULL(ed.DATAAREA_ID, '') = IFNULL(id.DATAAREA_ID, '')
        AND ed.ACTIVE_FLAG = id.ACTIVE_FLAG
    WHERE id.SOURCE_SYSTEM_CD in (1,20)
        AND IFNULL(ed.LOCATION_HASH_KEY, '') <> IFNULL(id.LOCATION_HASH_KEY, '')
        AND ed.LOCATION_SK <>  id.LOCATION_SK
        AND ed.ACTIVE_FLAG='Y'
        AND id.BRANCH_NUM IS NOT NULL
),
upsert_data AS (
    SELECT ed.location_sk, 
        ed.dataarea_id, 
        id.branch_num, 
        id.branch_long_nm, 
        id.branch_short_nm, 
        id.mn_company_cd, 
        id.country_cd, 
        id.company_cd, 
        id.bus_pillar_cd, 
        id.pillar_state_cd, 
        id.mn_comp_nm, 
        id.country_nm, 
        id.country_formal_nm, 
        id.comp_nm, 
        id.bus_pillar_nm, 
        id.pillar_state_num, 
        id.pillar_state_nm, 
        id.division_cd, 
        id.division_nm, 
        id.prim_st_line, 
        id.prim_locy_nm, 
        id.prim_post_cd, 
        id.prim_phone_num, 
        id.prim_fax_num, 
        id.second_st_line, 
        id.second_locy_nm, 
        id.second_post_cd, 
        id.second_phone_num, 
        id.bond_rego_num, 
        id.liq_lic_num, 
        id.trade_stat_cd, 
        id.grocery_goods_ind, 
        id.perish_goods_ind, 
        id.liq_goods_ind, 
        id.tbco_goods_ind, 
        id.fresh_goods_ind, 
        id.gen_mrch_goods_ind, 
        id.on_line_pos_ind, 
        id.tbco_lic_num, 
        id.ccc_reg_zone_cd, 
        id.ccc_ws_disc_ind, 
        id.ccc_price_zone_cd, 
        id.inv_brch_num, 
        id.warehouse_branch_cd, 
        id.distribution_centre_cd, 
        id.warehouse_cd, 
        id.main_address_country_txt, 
        id.second_address_country_txt, 
        id.main_address_state_txt, 
        id.second_address_state_txt, 
        id.business_unit_num, 
        id.conv_branch_num, 
        id.chamber_nm, 
        id.invent_site_id, 
        id.warehouse_enabled_flag, 
        id.is_ndc_warehouse, 
        id.is_csd_warehouse, 
        id.location_hash_key, 
        id.eff_start_dt, 
        id.eff_end_dt, 
        id.active_flag, 
        id.created_batch_no, 
        id.updated_batch_no, 
        id.created_dt, 
        id.updated_dt, 
        id.created_by, 
        id.updated_by, 
        id.source_system_cd, 
        ed.upsert_flag
    FROM incoming_data id
    LEFT JOIN existing_data ed 
        ON ed.LOCATION_SK =  id.LOCATION_SK
    WHERE id.SOURCE_SYSTEM_CD NOT IN (1,20)
        AND IFNULL(ed.LOCATION_HASH_KEY, '') <> IFNULL(id.LOCATION_HASH_KEY, '') 
        AND ed.LOCATION_SK = id.LOCATION_SK
        AND id.BRANCH_NUM IS NOT NULL
        AND ed.ACTIVE_FLAG='Y'
        AND id.ACTIVE_FLAG='Y'
),
insert_data AS (
    SELECT id.*
    FROM incoming_data id
    LEFT JOIN existing_data ed
        ON IFNULL(id.BRANCH_NUM, '') = IFNULL(ed.BRANCH_NUM, '')
        AND IFNULL(ed.DATAAREA_ID, '') = IFNULL(id.DATAAREA_ID, '')
        AND ed.ACTIVE_FLAG = id.ACTIVE_FLAG
    WHERE id.SOURCE_SYSTEM_CD IN (1,20)
        AND ed.BRANCH_NUM IS NULL
    UNION
    SELECT id.*
    FROM incoming_data id
    LEFT JOIN existing_data ed
    ON ed.LOCATION_SK =  id.LOCATION_SK
    WHERE id.SOURCE_SYSTEM_CD NOT IN (1,20)
    AND ed.BRANCH_NUM IS NULL
),
update_data AS (
    SELECT id.*
    FROM incoming_data id
    LEFT JOIN existing_data ed
    ON ed.LOCATION_SK = id.LOCATION_SK
    WHERE id.SOURCE_SYSTEM_CD NOT IN (1,20)
        AND IFNULL(ed.LOCATION_HASH_KEY, '') <> IFNULL(id.LOCATION_HASH_KEY, '')
        AND ed.LOCATION_SK <>  id.LOCATION_SK -- Do we need this condition?
        AND ed.ACTIVE_FLAG = 'Y'
        AND id.BRANCH_NUM IS NOT NULL
),
no_change_data AS (
    SELECT id.*
    FROM incoming_data id
    LEFT JOIN existing_data ed 
        ON IFNULL(id.BRANCH_NUM, '') = IFNULL(ed.BRANCH_NUM, '')
        AND IFNULL(ed.DATAAREA_ID, '') = IFNULL(id.DATAAREA_ID, '')
        AND ed.ACTIVE_FLAG = id.ACTIVE_FLAG
    WHERE id.SOURCE_SYSTEM_CD in (1,20)
        AND ed.BRANCH_NUM IS NOT NULL
        AND IFNULL(ed.LOCATION_HASH_KEY, '') = IFNULL(id.LOCATION_HASH_KEY, '')
    UNION
    SELECT id.*
    FROM incoming_data id
    LEFT JOIN existing_data ed
        ON ed.LOCATION_SK = id.LOCATION_SK
    WHERE id.SOURCE_SYSTEM_CD NOT IN (1,20)
        AND ed.BRANCH_NUM IS NOT NULL
        AND IFNULL(ed.LOCATION_HASH_KEY, '') = IFNULL(id.LOCATION_HASH_KEY, '')
),
merge_data AS (
    SELECT *, 'SCD_UPDATE' AS action_type FROM scd_update_data
    UNION ALL
    SELECT *, 'UPSERT' AS action_type FROM upsert_data
    UNION ALL
    SELECT *, 'INSERT' AS action_type FROM insert_data
    UNION ALL
    SELECT *, 'UPDATE' AS action_type FROM update_data
    UNION ALL
    SELECT *, 'NOCHANGE' AS action_type FROM no_change_data
)
SELECT
    md.location_sk, 
    md.dataarea_id, 
    md.branch_num, 
    md.branch_long_nm, 
    md.branch_short_nm, 
    md.mn_company_cd, 
    md.country_cd, 
    md.company_cd, 
    md.bus_pillar_cd, 
    md.pillar_state_cd, 
    md.mn_comp_nm, 
    md.country_nm, 
    md.country_formal_nm, 
    md.comp_nm, 
    md.bus_pillar_nm, 
    md.pillar_state_num, 
    md.pillar_state_nm, 
    md.division_cd, 
    md.division_nm, 
    md.prim_st_line, 
    md.prim_locy_nm, 
    md.prim_post_cd, 
    md.prim_phone_num, 
    md.prim_fax_num, 
    md.second_st_line, 
    md.second_locy_nm, 
    md.second_post_cd, 
    md.second_phone_num, 
    md.bond_rego_num, 
    md.liq_lic_num, 
    md.trade_stat_cd, 
    md.grocery_goods_ind, 
    md.perish_goods_ind, 
    md.liq_goods_ind, 
    md.tbco_goods_ind, 
    md.fresh_goods_ind, 
    md.gen_mrch_goods_ind, 
    md.on_line_pos_ind, 
    md.tbco_lic_num, 
    md.ccc_reg_zone_cd, 
    md.ccc_ws_disc_ind, 
    md.ccc_price_zone_cd, 
    md.inv_brch_num, 
    md.warehouse_branch_cd, 
    md.distribution_centre_cd, 
    md.warehouse_cd, 
    md.main_address_country_txt, 
    md.second_address_country_txt, 
    md.main_address_state_txt, 
    md.second_address_state_txt, 
    md.business_unit_num, 
    md.conv_branch_num, 
    md.chamber_nm, 
    md.invent_site_id, 
    md.warehouse_enabled_flag, 
    md.is_ndc_warehouse, 
    md.is_csd_warehouse, 
    md.location_hash_key, 
    md.eff_start_dt, 
    md.eff_end_dt, 
    md.active_flag, 
    md.created_batch_no, 
    md.updated_batch_no, 
    md.created_dt, 
    md.updated_dt, 
    md.created_by, 
    md.updated_by, 
    md.source_system_cd,
    md.upsert_flag,
    md.action_type
FROM merge_data md'''

for s in sql.split(';\n'):
    spark.sql(s)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


sql = '''
  merge into lh_cdm_int.dim_location_merge as DBT_INTERNAL_DEST
      using dim_location_merge__dbt_tmp as DBT_INTERNAL_SOURCE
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
            upsert_flag = DBT_INTERNAL_SOURCE.upsert_flag,
            action_type = DBT_INTERNAL_SOURCE.action_type
      when not matched then insert (location_sk, dataarea_id, branch_num, branch_long_nm, branch_short_nm, mn_company_cd, country_cd, company_cd, bus_pillar_cd, pillar_state_cd, mn_comp_nm, country_nm, country_formal_nm, comp_nm, bus_pillar_nm, pillar_state_num, pillar_state_nm, division_cd, division_nm, prim_st_line, prim_locy_nm, prim_post_cd, prim_phone_num, prim_fax_num, second_st_line, second_locy_nm, second_post_cd, second_phone_num, bond_rego_num, liq_lic_num, trade_stat_cd, grocery_goods_ind, perish_goods_ind, liq_goods_ind, tbco_goods_ind, fresh_goods_ind, gen_mrch_goods_ind, on_line_pos_ind, tbco_lic_num, ccc_reg_zone_cd, ccc_ws_disc_ind, ccc_price_zone_cd, inv_brch_num, warehouse_branch_cd, distribution_centre_cd, warehouse_cd, main_address_country_txt, second_address_country_txt, main_address_state_txt, second_address_state_txt, business_unit_num, conv_branch_num, chamber_nm, invent_site_id, warehouse_enabled_flag, is_ndc_warehouse, is_csd_warehouse, location_hash_key, eff_start_dt, eff_end_dt, active_flag, created_batch_no, updated_batch_no, created_dt, updated_dt, created_by, updated_by, source_system_cd, upsert_flag, action_type)
      values (DBT_INTERNAL_SOURCE.location_sk, DBT_INTERNAL_SOURCE.dataarea_id, DBT_INTERNAL_SOURCE.branch_num, DBT_INTERNAL_SOURCE.branch_long_nm, DBT_INTERNAL_SOURCE.branch_short_nm, DBT_INTERNAL_SOURCE.mn_company_cd, DBT_INTERNAL_SOURCE.country_cd, DBT_INTERNAL_SOURCE.company_cd, DBT_INTERNAL_SOURCE.bus_pillar_cd, DBT_INTERNAL_SOURCE.pillar_state_cd, DBT_INTERNAL_SOURCE.mn_comp_nm, DBT_INTERNAL_SOURCE.country_nm, DBT_INTERNAL_SOURCE.country_formal_nm, DBT_INTERNAL_SOURCE.comp_nm, DBT_INTERNAL_SOURCE.bus_pillar_nm, DBT_INTERNAL_SOURCE.pillar_state_num, DBT_INTERNAL_SOURCE.pillar_state_nm, DBT_INTERNAL_SOURCE.division_cd, DBT_INTERNAL_SOURCE.division_nm, DBT_INTERNAL_SOURCE.prim_st_line, DBT_INTERNAL_SOURCE.prim_locy_nm, DBT_INTERNAL_SOURCE.prim_post_cd, DBT_INTERNAL_SOURCE.prim_phone_num, DBT_INTERNAL_SOURCE.prim_fax_num, DBT_INTERNAL_SOURCE.second_st_line, DBT_INTERNAL_SOURCE.second_locy_nm, DBT_INTERNAL_SOURCE.second_post_cd, DBT_INTERNAL_SOURCE.second_phone_num, DBT_INTERNAL_SOURCE.bond_rego_num, DBT_INTERNAL_SOURCE.liq_lic_num, DBT_INTERNAL_SOURCE.trade_stat_cd, DBT_INTERNAL_SOURCE.grocery_goods_ind, DBT_INTERNAL_SOURCE.perish_goods_ind, DBT_INTERNAL_SOURCE.liq_goods_ind, DBT_INTERNAL_SOURCE.tbco_goods_ind, DBT_INTERNAL_SOURCE.fresh_goods_ind, DBT_INTERNAL_SOURCE.gen_mrch_goods_ind, DBT_INTERNAL_SOURCE.on_line_pos_ind, DBT_INTERNAL_SOURCE.tbco_lic_num, DBT_INTERNAL_SOURCE.ccc_reg_zone_cd, DBT_INTERNAL_SOURCE.ccc_ws_disc_ind, DBT_INTERNAL_SOURCE.ccc_price_zone_cd, DBT_INTERNAL_SOURCE.inv_brch_num, DBT_INTERNAL_SOURCE.warehouse_branch_cd, DBT_INTERNAL_SOURCE.distribution_centre_cd, DBT_INTERNAL_SOURCE.warehouse_cd, DBT_INTERNAL_SOURCE.main_address_country_txt, DBT_INTERNAL_SOURCE.second_address_country_txt, DBT_INTERNAL_SOURCE.main_address_state_txt, DBT_INTERNAL_SOURCE.second_address_state_txt, DBT_INTERNAL_SOURCE.business_unit_num, DBT_INTERNAL_SOURCE.conv_branch_num, DBT_INTERNAL_SOURCE.chamber_nm, DBT_INTERNAL_SOURCE.invent_site_id, DBT_INTERNAL_SOURCE.warehouse_enabled_flag, DBT_INTERNAL_SOURCE.is_ndc_warehouse, DBT_INTERNAL_SOURCE.is_csd_warehouse, DBT_INTERNAL_SOURCE.location_hash_key, DBT_INTERNAL_SOURCE.eff_start_dt, DBT_INTERNAL_SOURCE.eff_end_dt, DBT_INTERNAL_SOURCE.active_flag, DBT_INTERNAL_SOURCE.created_batch_no, DBT_INTERNAL_SOURCE.updated_batch_no, DBT_INTERNAL_SOURCE.created_dt, DBT_INTERNAL_SOURCE.updated_dt, DBT_INTERNAL_SOURCE.created_by, DBT_INTERNAL_SOURCE.updated_by, DBT_INTERNAL_SOURCE.source_system_cd, DBT_INTERNAL_SOURCE.upsert_flag, DBT_INTERNAL_SOURCE.action_type)'''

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
# MAGIC CREATE TABLE IF NOT EXISTS lh_cdm_int.dim_location_merge (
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
# MAGIC           upsert_flag STRING,
# MAGIC           action_type STRING
# MAGIC       )

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC     create or replace temporary view dim_location_merge__dbt_tmp as
# MAGIC WITH incoming_data AS (
# MAGIC     SELECT * FROM lh_cdm_int.dim_location_base
# MAGIC ),
# MAGIC existing_data AS (
# MAGIC     SELECT * FROM lh_cdm_int.dim_location_merge
# MAGIC ),
# MAGIC scd_update_data AS (
# MAGIC     SELECT ed.location_sk, 
# MAGIC         ed.dataarea_id, 
# MAGIC         ed.branch_num, 
# MAGIC         ed.branch_long_nm, 
# MAGIC         ed.branch_short_nm, 
# MAGIC         ed.mn_company_cd, 
# MAGIC         ed.country_cd, 
# MAGIC         ed.company_cd, 
# MAGIC         ed.bus_pillar_cd, 
# MAGIC         ed.pillar_state_cd, 
# MAGIC         ed.mn_comp_nm, 
# MAGIC         ed.country_nm, 
# MAGIC         ed.country_formal_nm, 
# MAGIC         ed.comp_nm, 
# MAGIC         ed.bus_pillar_nm, 
# MAGIC         ed.pillar_state_num, 
# MAGIC         ed.pillar_state_nm, 
# MAGIC         ed.division_cd, 
# MAGIC         ed.division_nm, 
# MAGIC         ed.prim_st_line, 
# MAGIC         ed.prim_locy_nm, 
# MAGIC         ed.prim_post_cd, 
# MAGIC         ed.prim_phone_num, 
# MAGIC         ed.prim_fax_num, 
# MAGIC         ed.second_st_line, 
# MAGIC         ed.second_locy_nm, 
# MAGIC         ed.second_post_cd, 
# MAGIC         ed.second_phone_num, 
# MAGIC         ed.bond_rego_num, 
# MAGIC         ed.liq_lic_num, 
# MAGIC         ed.trade_stat_cd, 
# MAGIC         ed.grocery_goods_ind, 
# MAGIC         ed.perish_goods_ind, 
# MAGIC         ed.liq_goods_ind, 
# MAGIC         ed.tbco_goods_ind, 
# MAGIC         ed.fresh_goods_ind, 
# MAGIC         ed.gen_mrch_goods_ind, 
# MAGIC         ed.on_line_pos_ind, 
# MAGIC         ed.tbco_lic_num, 
# MAGIC         ed.ccc_reg_zone_cd, 
# MAGIC         ed.ccc_ws_disc_ind, 
# MAGIC         ed.ccc_price_zone_cd, 
# MAGIC         ed.inv_brch_num, 
# MAGIC         ed.warehouse_branch_cd, 
# MAGIC         ed.distribution_centre_cd, 
# MAGIC         ed.warehouse_cd, 
# MAGIC         ed.main_address_country_txt, 
# MAGIC         ed.second_address_country_txt, 
# MAGIC         ed.main_address_state_txt, 
# MAGIC         ed.second_address_state_txt, 
# MAGIC         ed.business_unit_num, 
# MAGIC         ed.conv_branch_num, 
# MAGIC         ed.chamber_nm, 
# MAGIC         ed.invent_site_id, 
# MAGIC         ed.warehouse_enabled_flag, 
# MAGIC         ed.is_ndc_warehouse, 
# MAGIC         ed.is_csd_warehouse, 
# MAGIC         ed.location_hash_key, 
# MAGIC         ed.eff_start_dt, 
# MAGIC         current_timestamp() AS eff_end_dt, 
# MAGIC         'N' AS active_flag, 
# MAGIC         ed.created_batch_no, 
# MAGIC         ed.updated_batch_no, 
# MAGIC         ed.created_dt, 
# MAGIC         current_timestamp() updated_dt, 
# MAGIC         ed.created_by, 
# MAGIC         ed.updated_by, 
# MAGIC         ed.source_system_cd,
# MAGIC         ed.upsert_flag
# MAGIC     FROM incoming_data id
# MAGIC     LEFT JOIN existing_data ed
# MAGIC         ON IFNULL(id.BRANCH_NUM, '') = IFNULL(ed.BRANCH_NUM, '')
# MAGIC         AND IFNULL(ed.DATAAREA_ID, '') = IFNULL(id.DATAAREA_ID, '')
# MAGIC         AND ed.ACTIVE_FLAG = id.ACTIVE_FLAG
# MAGIC     WHERE id.SOURCE_SYSTEM_CD in (1,20)
# MAGIC         AND IFNULL(ed.LOCATION_HASH_KEY, '') <> IFNULL(id.LOCATION_HASH_KEY, '')
# MAGIC         AND ed.LOCATION_SK <>  id.LOCATION_SK
# MAGIC         AND ed.ACTIVE_FLAG='Y'
# MAGIC         AND id.BRANCH_NUM IS NOT NULL
# MAGIC ),
# MAGIC upsert_data AS (
# MAGIC     SELECT ed.location_sk, 
# MAGIC         ed.dataarea_id, 
# MAGIC         id.branch_num, 
# MAGIC         id.branch_long_nm, 
# MAGIC         id.branch_short_nm, 
# MAGIC         id.mn_company_cd, 
# MAGIC         id.country_cd, 
# MAGIC         id.company_cd, 
# MAGIC         id.bus_pillar_cd, 
# MAGIC         id.pillar_state_cd, 
# MAGIC         id.mn_comp_nm, 
# MAGIC         id.country_nm, 
# MAGIC         id.country_formal_nm, 
# MAGIC         id.comp_nm, 
# MAGIC         id.bus_pillar_nm, 
# MAGIC         id.pillar_state_num, 
# MAGIC         id.pillar_state_nm, 
# MAGIC         id.division_cd, 
# MAGIC         id.division_nm, 
# MAGIC         id.prim_st_line, 
# MAGIC         id.prim_locy_nm, 
# MAGIC         id.prim_post_cd, 
# MAGIC         id.prim_phone_num, 
# MAGIC         id.prim_fax_num, 
# MAGIC         id.second_st_line, 
# MAGIC         id.second_locy_nm, 
# MAGIC         id.second_post_cd, 
# MAGIC         id.second_phone_num, 
# MAGIC         id.bond_rego_num, 
# MAGIC         id.liq_lic_num, 
# MAGIC         id.trade_stat_cd, 
# MAGIC         id.grocery_goods_ind, 
# MAGIC         id.perish_goods_ind, 
# MAGIC         id.liq_goods_ind, 
# MAGIC         id.tbco_goods_ind, 
# MAGIC         id.fresh_goods_ind, 
# MAGIC         id.gen_mrch_goods_ind, 
# MAGIC         id.on_line_pos_ind, 
# MAGIC         id.tbco_lic_num, 
# MAGIC         id.ccc_reg_zone_cd, 
# MAGIC         id.ccc_ws_disc_ind, 
# MAGIC         id.ccc_price_zone_cd, 
# MAGIC         id.inv_brch_num, 
# MAGIC         id.warehouse_branch_cd, 
# MAGIC         id.distribution_centre_cd, 
# MAGIC         id.warehouse_cd, 
# MAGIC         id.main_address_country_txt, 
# MAGIC         id.second_address_country_txt, 
# MAGIC         id.main_address_state_txt, 
# MAGIC         id.second_address_state_txt, 
# MAGIC         id.business_unit_num, 
# MAGIC         id.conv_branch_num, 
# MAGIC         id.chamber_nm, 
# MAGIC         id.invent_site_id, 
# MAGIC         id.warehouse_enabled_flag, 
# MAGIC         id.is_ndc_warehouse, 
# MAGIC         id.is_csd_warehouse, 
# MAGIC         id.location_hash_key, 
# MAGIC         id.eff_start_dt, 
# MAGIC         id.eff_end_dt, 
# MAGIC         id.active_flag, 
# MAGIC         id.created_batch_no, 
# MAGIC         id.updated_batch_no, 
# MAGIC         id.created_dt, 
# MAGIC         id.updated_dt, 
# MAGIC         id.created_by, 
# MAGIC         id.updated_by, 
# MAGIC         id.source_system_cd, 
# MAGIC         ed.upsert_flag
# MAGIC     FROM incoming_data id
# MAGIC     LEFT JOIN existing_data ed 
# MAGIC         ON ed.LOCATION_SK =  id.LOCATION_SK
# MAGIC     WHERE id.SOURCE_SYSTEM_CD NOT IN (1,20)
# MAGIC         AND IFNULL(ed.LOCATION_HASH_KEY, '') <> IFNULL(id.LOCATION_HASH_KEY, '') 
# MAGIC         AND ed.LOCATION_SK = id.LOCATION_SK
# MAGIC         AND id.BRANCH_NUM IS NOT NULL
# MAGIC         AND ed.ACTIVE_FLAG='Y'
# MAGIC         AND id.ACTIVE_FLAG='Y'
# MAGIC ),
# MAGIC insert_data AS (
# MAGIC     SELECT id.*
# MAGIC     FROM incoming_data id
# MAGIC     LEFT JOIN existing_data ed
# MAGIC         ON IFNULL(id.BRANCH_NUM, '') = IFNULL(ed.BRANCH_NUM, '')
# MAGIC         AND IFNULL(ed.DATAAREA_ID, '') = IFNULL(id.DATAAREA_ID, '')
# MAGIC         AND ed.ACTIVE_FLAG = id.ACTIVE_FLAG
# MAGIC     WHERE id.SOURCE_SYSTEM_CD IN (1,20)
# MAGIC         AND ed.BRANCH_NUM IS NULL
# MAGIC     UNION
# MAGIC     SELECT id.*
# MAGIC     FROM incoming_data id
# MAGIC     LEFT JOIN existing_data ed
# MAGIC     ON ed.LOCATION_SK =  id.LOCATION_SK
# MAGIC     WHERE id.SOURCE_SYSTEM_CD NOT IN (1,20)
# MAGIC     AND ed.BRANCH_NUM IS NULL
# MAGIC ),
# MAGIC update_data AS (
# MAGIC     SELECT id.*
# MAGIC     FROM incoming_data id
# MAGIC     LEFT JOIN existing_data ed
# MAGIC     ON ed.LOCATION_SK = id.LOCATION_SK
# MAGIC     WHERE id.SOURCE_SYSTEM_CD NOT IN (1,20)
# MAGIC         AND IFNULL(ed.LOCATION_HASH_KEY, '') <> IFNULL(id.LOCATION_HASH_KEY, '')
# MAGIC         AND ed.LOCATION_SK <>  id.LOCATION_SK -- Do we need this condition?
# MAGIC         AND ed.ACTIVE_FLAG = 'Y'
# MAGIC         AND id.BRANCH_NUM IS NOT NULL
# MAGIC ),
# MAGIC no_change_data AS (
# MAGIC     SELECT id.*
# MAGIC     FROM incoming_data id
# MAGIC     LEFT JOIN existing_data ed 
# MAGIC         ON IFNULL(id.BRANCH_NUM, '') = IFNULL(ed.BRANCH_NUM, '')
# MAGIC         AND IFNULL(ed.DATAAREA_ID, '') = IFNULL(id.DATAAREA_ID, '')
# MAGIC         AND ed.ACTIVE_FLAG = id.ACTIVE_FLAG
# MAGIC     WHERE id.SOURCE_SYSTEM_CD in (1,20)
# MAGIC         AND ed.BRANCH_NUM IS NOT NULL
# MAGIC         AND IFNULL(ed.LOCATION_HASH_KEY, '') = IFNULL(id.LOCATION_HASH_KEY, '')
# MAGIC     UNION
# MAGIC     SELECT id.*
# MAGIC     FROM incoming_data id
# MAGIC     LEFT JOIN existing_data ed
# MAGIC         ON ed.LOCATION_SK = id.LOCATION_SK
# MAGIC     WHERE id.SOURCE_SYSTEM_CD NOT IN (1,20)
# MAGIC         AND ed.BRANCH_NUM IS NOT NULL
# MAGIC         AND IFNULL(ed.LOCATION_HASH_KEY, '') = IFNULL(id.LOCATION_HASH_KEY, '')
# MAGIC ),
# MAGIC merge_data AS (
# MAGIC     SELECT *, 'SCD_UPDATE' AS action_type FROM scd_update_data
# MAGIC     UNION ALL
# MAGIC     SELECT *, 'UPSERT' AS action_type FROM upsert_data
# MAGIC     UNION ALL
# MAGIC     SELECT *, 'INSERT' AS action_type FROM insert_data
# MAGIC     UNION ALL
# MAGIC     SELECT *, 'UPDATE' AS action_type FROM update_data
# MAGIC     UNION ALL
# MAGIC     SELECT *, 'NOCHANGE' AS action_type FROM no_change_data
# MAGIC )
# MAGIC SELECT
# MAGIC     md.location_sk, 
# MAGIC     md.dataarea_id, 
# MAGIC     md.branch_num, 
# MAGIC     md.branch_long_nm, 
# MAGIC     md.branch_short_nm, 
# MAGIC     md.mn_company_cd, 
# MAGIC     md.country_cd, 
# MAGIC     md.company_cd, 
# MAGIC     md.bus_pillar_cd, 
# MAGIC     md.pillar_state_cd, 
# MAGIC     md.mn_comp_nm, 
# MAGIC     md.country_nm, 
# MAGIC     md.country_formal_nm, 
# MAGIC     md.comp_nm, 
# MAGIC     md.bus_pillar_nm, 
# MAGIC     md.pillar_state_num, 
# MAGIC     md.pillar_state_nm, 
# MAGIC     md.division_cd, 
# MAGIC     md.division_nm, 
# MAGIC     md.prim_st_line, 
# MAGIC     md.prim_locy_nm, 
# MAGIC     md.prim_post_cd, 
# MAGIC     md.prim_phone_num, 
# MAGIC     md.prim_fax_num, 
# MAGIC     md.second_st_line, 
# MAGIC     md.second_locy_nm, 
# MAGIC     md.second_post_cd, 
# MAGIC     md.second_phone_num, 
# MAGIC     md.bond_rego_num, 
# MAGIC     md.liq_lic_num, 
# MAGIC     md.trade_stat_cd, 
# MAGIC     md.grocery_goods_ind, 
# MAGIC     md.perish_goods_ind, 
# MAGIC     md.liq_goods_ind, 
# MAGIC     md.tbco_goods_ind, 
# MAGIC     md.fresh_goods_ind, 
# MAGIC     md.gen_mrch_goods_ind, 
# MAGIC     md.on_line_pos_ind, 
# MAGIC     md.tbco_lic_num, 
# MAGIC     md.ccc_reg_zone_cd, 
# MAGIC     md.ccc_ws_disc_ind, 
# MAGIC     md.ccc_price_zone_cd, 
# MAGIC     md.inv_brch_num, 
# MAGIC     md.warehouse_branch_cd, 
# MAGIC     md.distribution_centre_cd, 
# MAGIC     md.warehouse_cd, 
# MAGIC     md.main_address_country_txt, 
# MAGIC     md.second_address_country_txt, 
# MAGIC     md.main_address_state_txt, 
# MAGIC     md.second_address_state_txt, 
# MAGIC     md.business_unit_num, 
# MAGIC     md.conv_branch_num, 
# MAGIC     md.chamber_nm, 
# MAGIC     md.invent_site_id, 
# MAGIC     md.warehouse_enabled_flag, 
# MAGIC     md.is_ndc_warehouse, 
# MAGIC     md.is_csd_warehouse, 
# MAGIC     md.location_hash_key, 
# MAGIC     md.eff_start_dt, 
# MAGIC     md.eff_end_dt, 
# MAGIC     md.active_flag, 
# MAGIC     md.created_batch_no, 
# MAGIC     md.updated_batch_no, 
# MAGIC     md.created_dt, 
# MAGIC     md.updated_dt, 
# MAGIC     md.created_by, 
# MAGIC     md.updated_by, 
# MAGIC     md.source_system_cd,
# MAGIC     md.upsert_flag,
# MAGIC     md.action_type
# MAGIC FROM merge_data md

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC   merge into lh_cdm_int.dim_location_merge as DBT_INTERNAL_DEST
# MAGIC       using dim_location_merge__dbt_tmp as DBT_INTERNAL_SOURCE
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
# MAGIC             upsert_flag = DBT_INTERNAL_SOURCE.upsert_flag,
# MAGIC             action_type = DBT_INTERNAL_SOURCE.action_type
# MAGIC       when not matched then insert (location_sk, dataarea_id, branch_num, branch_long_nm, branch_short_nm, mn_company_cd, country_cd, company_cd, bus_pillar_cd, pillar_state_cd, mn_comp_nm, country_nm, country_formal_nm, comp_nm, bus_pillar_nm, pillar_state_num, pillar_state_nm, division_cd, division_nm, prim_st_line, prim_locy_nm, prim_post_cd, prim_phone_num, prim_fax_num, second_st_line, second_locy_nm, second_post_cd, second_phone_num, bond_rego_num, liq_lic_num, trade_stat_cd, grocery_goods_ind, perish_goods_ind, liq_goods_ind, tbco_goods_ind, fresh_goods_ind, gen_mrch_goods_ind, on_line_pos_ind, tbco_lic_num, ccc_reg_zone_cd, ccc_ws_disc_ind, ccc_price_zone_cd, inv_brch_num, warehouse_branch_cd, distribution_centre_cd, warehouse_cd, main_address_country_txt, second_address_country_txt, main_address_state_txt, second_address_state_txt, business_unit_num, conv_branch_num, chamber_nm, invent_site_id, warehouse_enabled_flag, is_ndc_warehouse, is_csd_warehouse, location_hash_key, eff_start_dt, eff_end_dt, active_flag, created_batch_no, updated_batch_no, created_dt, updated_dt, created_by, updated_by, source_system_cd, upsert_flag, action_type)
# MAGIC       values (DBT_INTERNAL_SOURCE.location_sk, DBT_INTERNAL_SOURCE.dataarea_id, DBT_INTERNAL_SOURCE.branch_num, DBT_INTERNAL_SOURCE.branch_long_nm, DBT_INTERNAL_SOURCE.branch_short_nm, DBT_INTERNAL_SOURCE.mn_company_cd, DBT_INTERNAL_SOURCE.country_cd, DBT_INTERNAL_SOURCE.company_cd, DBT_INTERNAL_SOURCE.bus_pillar_cd, DBT_INTERNAL_SOURCE.pillar_state_cd, DBT_INTERNAL_SOURCE.mn_comp_nm, DBT_INTERNAL_SOURCE.country_nm, DBT_INTERNAL_SOURCE.country_formal_nm, DBT_INTERNAL_SOURCE.comp_nm, DBT_INTERNAL_SOURCE.bus_pillar_nm, DBT_INTERNAL_SOURCE.pillar_state_num, DBT_INTERNAL_SOURCE.pillar_state_nm, DBT_INTERNAL_SOURCE.division_cd, DBT_INTERNAL_SOURCE.division_nm, DBT_INTERNAL_SOURCE.prim_st_line, DBT_INTERNAL_SOURCE.prim_locy_nm, DBT_INTERNAL_SOURCE.prim_post_cd, DBT_INTERNAL_SOURCE.prim_phone_num, DBT_INTERNAL_SOURCE.prim_fax_num, DBT_INTERNAL_SOURCE.second_st_line, DBT_INTERNAL_SOURCE.second_locy_nm, DBT_INTERNAL_SOURCE.second_post_cd, DBT_INTERNAL_SOURCE.second_phone_num, DBT_INTERNAL_SOURCE.bond_rego_num, DBT_INTERNAL_SOURCE.liq_lic_num, DBT_INTERNAL_SOURCE.trade_stat_cd, DBT_INTERNAL_SOURCE.grocery_goods_ind, DBT_INTERNAL_SOURCE.perish_goods_ind, DBT_INTERNAL_SOURCE.liq_goods_ind, DBT_INTERNAL_SOURCE.tbco_goods_ind, DBT_INTERNAL_SOURCE.fresh_goods_ind, DBT_INTERNAL_SOURCE.gen_mrch_goods_ind, DBT_INTERNAL_SOURCE.on_line_pos_ind, DBT_INTERNAL_SOURCE.tbco_lic_num, DBT_INTERNAL_SOURCE.ccc_reg_zone_cd, DBT_INTERNAL_SOURCE.ccc_ws_disc_ind, DBT_INTERNAL_SOURCE.ccc_price_zone_cd, DBT_INTERNAL_SOURCE.inv_brch_num, DBT_INTERNAL_SOURCE.warehouse_branch_cd, DBT_INTERNAL_SOURCE.distribution_centre_cd, DBT_INTERNAL_SOURCE.warehouse_cd, DBT_INTERNAL_SOURCE.main_address_country_txt, DBT_INTERNAL_SOURCE.second_address_country_txt, DBT_INTERNAL_SOURCE.main_address_state_txt, DBT_INTERNAL_SOURCE.second_address_state_txt, DBT_INTERNAL_SOURCE.business_unit_num, DBT_INTERNAL_SOURCE.conv_branch_num, DBT_INTERNAL_SOURCE.chamber_nm, DBT_INTERNAL_SOURCE.invent_site_id, DBT_INTERNAL_SOURCE.warehouse_enabled_flag, DBT_INTERNAL_SOURCE.is_ndc_warehouse, DBT_INTERNAL_SOURCE.is_csd_warehouse, DBT_INTERNAL_SOURCE.location_hash_key, DBT_INTERNAL_SOURCE.eff_start_dt, DBT_INTERNAL_SOURCE.eff_end_dt, DBT_INTERNAL_SOURCE.active_flag, DBT_INTERNAL_SOURCE.created_batch_no, DBT_INTERNAL_SOURCE.updated_batch_no, DBT_INTERNAL_SOURCE.created_dt, DBT_INTERNAL_SOURCE.updated_dt, DBT_INTERNAL_SOURCE.created_by, DBT_INTERNAL_SOURCE.updated_by, DBT_INTERNAL_SOURCE.source_system_cd, DBT_INTERNAL_SOURCE.upsert_flag, DBT_INTERNAL_SOURCE.action_type)

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }
