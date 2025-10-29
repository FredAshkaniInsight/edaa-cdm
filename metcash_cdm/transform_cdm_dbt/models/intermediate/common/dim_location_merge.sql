{{
    config(
        materialized = 'incremental',
        incremental_strategy = 'merge',
        unique_key = ['branch_num', 'location_hash_key'],
    )
}}

WITH incoming_data AS (
    SELECT * FROM {{ ref('dim_location_base') }}
),

existing_data AS (
    SELECT * FROM {{ this }}
),

/* Data tagged as 'SCD_UPDATE' */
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
        ed.is_deleted,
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

/* Data tagged as 'UPSERT' */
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
        id.is_deleted,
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

/* Data with action type 'INSERT' */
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

/* Data with action type 'UPDATE' */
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

/* Data with action type 'NOCHANGE' */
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
    md.is_deleted,
    md.created_batch_no, 
    md.updated_batch_no, 
    md.created_dt, 
    md.updated_dt, 
    md.created_by,
    md.updated_by,
    md.source_system_cd,
    md.upsert_flag,
    md.action_type
FROM merge_data md
