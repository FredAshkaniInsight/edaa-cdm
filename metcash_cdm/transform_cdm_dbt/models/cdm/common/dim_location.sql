{{
    config(
        materialized = 'incremental',
        incremental_strategy = 'merge',
        unique_key = ['location_sk', 'dataarea_id', 'branch_num', 'active_flag'],
        incremental_predicates = ["DBT_INTERNAL_DEST.active_flag = 'Y'"],
    )
}}

WITH incoming_data AS (
    SELECT * FROM {{ ref('dim_location_merge') }}
),

existing_data AS (
    SELECT * FROM {{ this }}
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
    id.upsert_flag,
    id.is_deleted
FROM incoming_data id
LEFT JOIN existing_data ed ON id.location_sk = ed.location_sk
    AND id.dataarea_id = ed.dataarea_id
    AND id.branch_num = ed.branch_num
    AND id.active_flag = ed.active_flag
WHERE id.action_type <> 'NOCHANGE'
    -- comment to keep run error