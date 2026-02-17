{{
    config(
        materialized = 'incremental',
        incremental_strategy = 'merge',
        unique_key = ['location_sk']
    )
}}

WITH fabric_seq_start AS (
    SELECT 2000000000 AS fabricseqstart
),

/* Get the maximum location_sk to ensure D365-only records start after HANA IDs */
current_max_id AS (
    SELECT COALESCE(MAX(location_sk), 0) AS currentmaxid
    FROM {{ this }}
    WHERE location_sk > 0
),

new_max_id AS (
    SELECT
        CASE
            WHEN c.currentmaxid < f.fabricseqstart THEN f.fabricseqstart
            ELSE c.currentmaxid
        END AS newmaxid
    FROM current_max_id c
    CROSS JOIN fabric_seq_start f
),

incoming_data AS (
    SELECT *
      FROM {{ ref('dim_location_base') }}
     WHERE COALESCE(bus_pillar_cd, '') <> ''  -- exclude records with null/empty bus_pillar_cd
       AND COALESCE(branch_num, '') <> ''  -- exclude records with null/empty branch_num

),

existing_data AS (
    SELECT * FROM {{ this }}
),

d365_to_hana_transitions AS (

    SELECT
        ed.location_sk,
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
        ed.warehouse_state_number,
        --ed.met_ndc_warehouse, -- duplicate column
        --ed.met_csd_warehouse, -- duplicate column
        ed.is_deleted,
        ed.eff_start_dt,
        CURRENT_TIMESTAMP() AS eff_end_dt,
        'N' AS active_flag,
        ed.created_batch_no,
        ed.updated_batch_no,
        ed.created_dt,
        CURRENT_TIMESTAMP() AS updated_dt,
        ed.created_by,
        {{ var('platform_created_by_default') }} AS updated_by,
        ed.source_system_cd,
        'U' AS upsert_flag
    FROM existing_data ed
    INNER JOIN incoming_data id
        ON ed.branch_num = id.branch_num
        AND ed.source_system_cd = {{ var('source_system_cd_d365') }}
        AND id.record_type IN ('HANA_ACTIVE')
        AND ed.active_flag = 'Y'
),

/*
New records to insert:
1. HANA records - already have location_sk from HANA
2. D365-only records
*/
records_to_insert AS (
    -- Part 1: HANA records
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
        id.warehouse_state_number,
       -- id.met_ndc_warehouse, -- duplicate column
       -- id.met_csd_warehouse, -- duplicate column
        id.is_deleted,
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
        'I' AS upsert_flag
    FROM incoming_data id
    LEFT JOIN existing_data ed
        ON id.branch_num = ed.branch_num
    WHERE ed.branch_num IS NULL
        AND id.record_type <> 'D365_NEW'

    UNION ALL

    -- Part 2: D365-only records (assign new surrogate keys)
    SELECT
        ROW_NUMBER() OVER (ORDER BY id.branch_num) + (SELECT newmaxid FROM new_max_id) AS location_sk,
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
        id.warehouse_state_number,
       -- id.met_ndc_warehouse, --duplicate column
       -- id.met_csd_warehouse, --duplicate column
        id.is_deleted,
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
        'I' AS upsert_flag
    FROM incoming_data id
    LEFT JOIN existing_data ed
        ON id.branch_num = ed.branch_num
        AND ed.source_system_cd = {{ var('source_system_cd_d365') }}
    WHERE id.record_type = 'D365_NEW'
        AND ed.branch_num IS NULL
),

/*
Records to update:
1. D365 -> HANA transitions (end-dating)
2. D365 only records getting Type 1 updates (same branch_num, upsert with latest D365 data)
3. Existing HANA active records getting D365 enrichment updates
4. HANA HISTORICAL records (update only temporal/metadata columns when active records become inactive)
*/
records_to_update AS (
    SELECT
        location_sk,
        dataarea_id,
        branch_num,
        branch_long_nm,
        branch_short_nm,
        mn_company_cd,
        country_cd,
        company_cd,
        bus_pillar_cd,
        pillar_state_cd,
        mn_comp_nm,
        country_nm,
        country_formal_nm,
        comp_nm,
        bus_pillar_nm,
        pillar_state_num,
        pillar_state_nm,
        division_cd,
        division_nm,
        prim_st_line,
        prim_locy_nm,
        prim_post_cd,
        prim_phone_num,
        prim_fax_num,
        second_st_line,
        second_locy_nm,
        second_post_cd,
        second_phone_num,
        bond_rego_num,
        liq_lic_num,
        trade_stat_cd,
        grocery_goods_ind,
        perish_goods_ind,
        liq_goods_ind,
        tbco_goods_ind,
        fresh_goods_ind,
        gen_mrch_goods_ind,
        on_line_pos_ind,
        tbco_lic_num,
        ccc_reg_zone_cd,
        ccc_ws_disc_ind,
        ccc_price_zone_cd,
        inv_brch_num,
        warehouse_branch_cd,
        distribution_centre_cd,
        warehouse_cd,
        main_address_country_txt,
        second_address_country_txt,
        main_address_state_txt,
        second_address_state_txt,
        business_unit_num,
        conv_branch_num,
        chamber_nm,
        invent_site_id,
        warehouse_enabled_flag,
        is_ndc_warehouse,
        is_csd_warehouse,
        warehouse_state_number,
        --met_ndc_warehouse,-- duplicate column
        --met_csd_warehouse,-- duplicate column
        is_deleted,
        eff_start_dt,
        eff_end_dt,
        active_flag,
        created_batch_no,
        updated_batch_no,
        created_dt,
        updated_dt,
        created_by,
        updated_by,
        source_system_cd,
        upsert_flag
    FROM d365_to_hana_transitions

    UNION ALL

    -- Part 2a: Update existing HANA records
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
        id.warehouse_state_number,
        --id.met_ndc_warehouse, -- duplicate column
        --id.met_csd_warehouse, -- duplicate column
        id.is_deleted,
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
        'U' AS upsert_flag
    FROM incoming_data id
    INNER JOIN existing_data ed
        ON id.location_sk = ed.location_sk
    WHERE id.record_type = 'HANA_ACTIVE'
        AND ed.active_flag = 'Y'

    UNION ALL

    -- Part 2b: Update existing D365-only records (Type 1)
    SELECT
        ed.location_sk,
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
        id.warehouse_state_number,
        --id.met_ndc_warehouse, -- duplicate column
        --id.met_csd_warehouse, -- duplicate column 
        id.is_deleted,
        id.eff_start_dt,
        id.eff_end_dt,
        id.active_flag,
        id.created_batch_no,
        id.updated_batch_no,
        id.created_dt,
        CURRENT_TIMESTAMP() AS updated_dt,
        id.created_by,
        {{ var('platform_created_by_default') }} AS updated_by,
        id.source_system_cd,
        'U' AS upsert_flag
    FROM incoming_data id
    INNER JOIN existing_data ed
        ON id.location_sk = ed.location_sk
        AND ed.source_system_cd = {{ var('source_system_cd_d365') }}
    WHERE id.record_type = 'D365_NEW'
        AND ed.active_flag = 'Y'

    UNION ALL

    -- Part 2c: Update HANA_HISTORICAL records - only update temporal/metadata columns, preserve all other data
    SELECT
        ed.location_sk,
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
        ed.warehouse_state_number,
       -- ed.met_ndc_warehouse, -- duplicate column
       -- ed.met_csd_warehouse, -- duplicate column
        ed.is_deleted,
        ed.eff_start_dt,
        id.eff_end_dt,
        id.active_flag,
        ed.created_batch_no,
        ed.updated_batch_no,
        ed.created_dt,
        CURRENT_TIMESTAMP() AS updated_dt,
        ed.created_by,
        {{ var('platform_created_by_default') }} AS updated_by,
        ed.source_system_cd,
        'U' AS upsert_flag
    FROM incoming_data id
    INNER JOIN existing_data ed
        ON id.location_sk = ed.location_sk
    WHERE id.record_type = 'HANA_HISTORICAL'
        AND ed.active_flag = 'Y'
),

final_merge AS (
    SELECT * FROM records_to_insert
    UNION ALL
    SELECT * FROM records_to_update
)

SELECT *
FROM final_merge
