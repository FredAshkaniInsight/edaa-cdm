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
CREATE TABLE IF NOT EXISTS lh_cdm_cmn.dim_location (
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
    create or replace temporary view dim_location__dbt_tmp as
WITH incoming_data AS (
    SELECT * FROM lh_cdm_int.dim_location_merge
),
existing_data AS (
    SELECT * FROM lh_cdm_cmn.dim_location
)
SELECT
    id.location_sk, 
    id.dataarea_id, 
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
    CASE 
        WHEN id.action_type IN ('SCD_UPDATE', 'UPSERT')
            THEN ed.created_dt
        ELSE CURRENT_TIMESTAMP()
    END AS created_dt,
    CURRENT_TIMESTAMP() updated_dt,
    id.created_by, 
    id.updated_by, 
    id.source_system_cd, 
    id.upsert_flag
FROM incoming_data id
LEFT JOIN existing_data ed ON id.location_sk = ed.location_sk
    AND id.dataarea_id = ed.dataarea_id
    AND id.branch_num = ed.branch_num
    AND id.active_flag = ed.active_flag
WHERE id.action_type <> 'NOCHANGE'
    -- comment to keep run error'''

for s in sql.split(';\n'):
    spark.sql(s)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


sql = '''
  merge into lh_cdm_cmn.dim_location as DBT_INTERNAL_DEST
      using dim_location__dbt_tmp as DBT_INTERNAL_SOURCE
      on DBT_INTERNAL_DEST.active_flag = 'Y' and 
                  DBT_INTERNAL_SOURCE.location_sk = DBT_INTERNAL_DEST.location_sk
               and 
                  DBT_INTERNAL_SOURCE.dataarea_id = DBT_INTERNAL_DEST.dataarea_id
               and 
                  DBT_INTERNAL_SOURCE.branch_num = DBT_INTERNAL_DEST.branch_num
               and 
                  DBT_INTERNAL_SOURCE.active_flag = DBT_INTERNAL_DEST.active_flag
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
# MAGIC CREATE TABLE IF NOT EXISTS lh_cdm_cmn.dim_location (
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
# MAGIC     create or replace temporary view dim_location__dbt_tmp as
# MAGIC WITH incoming_data AS (
# MAGIC     SELECT * FROM lh_cdm_int.dim_location_merge
# MAGIC ),
# MAGIC existing_data AS (
# MAGIC     SELECT * FROM lh_cdm_cmn.dim_location
# MAGIC )
# MAGIC SELECT
# MAGIC     id.location_sk, 
# MAGIC     id.dataarea_id, 
# MAGIC     id.branch_num, 
# MAGIC     id.branch_long_nm, 
# MAGIC     id.branch_short_nm, 
# MAGIC     id.mn_company_cd, 
# MAGIC     id.country_cd, 
# MAGIC     id.company_cd, 
# MAGIC     id.bus_pillar_cd, 
# MAGIC     id.pillar_state_cd, 
# MAGIC     id.mn_comp_nm, 
# MAGIC     id.country_nm, 
# MAGIC     id.country_formal_nm, 
# MAGIC     id.comp_nm, 
# MAGIC     id.bus_pillar_nm, 
# MAGIC     id.pillar_state_num, 
# MAGIC     id.pillar_state_nm, 
# MAGIC     id.division_cd, 
# MAGIC     id.division_nm, 
# MAGIC     id.prim_st_line, 
# MAGIC     id.prim_locy_nm, 
# MAGIC     id.prim_post_cd, 
# MAGIC     id.prim_phone_num, 
# MAGIC     id.prim_fax_num, 
# MAGIC     id.second_st_line, 
# MAGIC     id.second_locy_nm, 
# MAGIC     id.second_post_cd, 
# MAGIC     id.second_phone_num, 
# MAGIC     id.bond_rego_num, 
# MAGIC     id.liq_lic_num, 
# MAGIC     id.trade_stat_cd, 
# MAGIC     id.grocery_goods_ind, 
# MAGIC     id.perish_goods_ind, 
# MAGIC     id.liq_goods_ind, 
# MAGIC     id.tbco_goods_ind, 
# MAGIC     id.fresh_goods_ind, 
# MAGIC     id.gen_mrch_goods_ind, 
# MAGIC     id.on_line_pos_ind, 
# MAGIC     id.tbco_lic_num, 
# MAGIC     id.ccc_reg_zone_cd, 
# MAGIC     id.ccc_ws_disc_ind, 
# MAGIC     id.ccc_price_zone_cd, 
# MAGIC     id.inv_brch_num, 
# MAGIC     id.warehouse_branch_cd, 
# MAGIC     id.distribution_centre_cd, 
# MAGIC     id.warehouse_cd, 
# MAGIC     id.main_address_country_txt, 
# MAGIC     id.second_address_country_txt, 
# MAGIC     id.main_address_state_txt, 
# MAGIC     id.second_address_state_txt, 
# MAGIC     id.business_unit_num, 
# MAGIC     id.conv_branch_num, 
# MAGIC     id.chamber_nm, 
# MAGIC     id.invent_site_id, 
# MAGIC     id.warehouse_enabled_flag,
# MAGIC     id.is_ndc_warehouse, 
# MAGIC     id.is_csd_warehouse, 
# MAGIC     id.location_hash_key, 
# MAGIC     id.eff_start_dt, 
# MAGIC     id.eff_end_dt, 
# MAGIC     id.active_flag, 
# MAGIC     id.created_batch_no, 
# MAGIC     id.updated_batch_no, 
# MAGIC     CASE 
# MAGIC         WHEN id.action_type IN ('SCD_UPDATE', 'UPSERT')
# MAGIC             THEN ed.created_dt
# MAGIC         ELSE CURRENT_TIMESTAMP()
# MAGIC     END AS created_dt,
# MAGIC     CURRENT_TIMESTAMP() updated_dt,
# MAGIC     id.created_by, 
# MAGIC     id.updated_by, 
# MAGIC     id.source_system_cd, 
# MAGIC     id.upsert_flag
# MAGIC FROM incoming_data id
# MAGIC LEFT JOIN existing_data ed ON id.location_sk = ed.location_sk
# MAGIC     AND id.dataarea_id = ed.dataarea_id
# MAGIC     AND id.branch_num = ed.branch_num
# MAGIC     AND id.active_flag = ed.active_flag
# MAGIC WHERE id.action_type <> 'NOCHANGE'
# MAGIC     -- comment to keep run error

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC   merge into lh_cdm_cmn.dim_location as DBT_INTERNAL_DEST
# MAGIC       using dim_location__dbt_tmp as DBT_INTERNAL_SOURCE
# MAGIC       on DBT_INTERNAL_DEST.active_flag = 'Y' and 
# MAGIC                   DBT_INTERNAL_SOURCE.location_sk = DBT_INTERNAL_DEST.location_sk
# MAGIC                and 
# MAGIC                   DBT_INTERNAL_SOURCE.dataarea_id = DBT_INTERNAL_DEST.dataarea_id
# MAGIC                and 
# MAGIC                   DBT_INTERNAL_SOURCE.branch_num = DBT_INTERNAL_DEST.branch_num
# MAGIC                and 
# MAGIC                   DBT_INTERNAL_SOURCE.active_flag = DBT_INTERNAL_DEST.active_flag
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
