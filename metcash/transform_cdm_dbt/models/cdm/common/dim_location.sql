{{
    config(
        materialized = 'incremental',
        incremental_strategy = 'merge',
        unique_key = ['location_sk']
    )
}}

SELECT
    TDL.location_sk, 
    TDL.dataarea_id, 
    TDL.bus_pillar_cd, 
    TDL.pillar_state_cd, 
    TDL.branch_num, 
    TDL.branch_short_nm, 
    TDL.warehouse_branch_cd, 
    TDL.division_cd, 
    TDL.distribution_centre_cd, 
    TDL.warehouse_cd, 
    TDL.chamber_nm, 
    TDL.prim_st_line, 
    TDL.prim_locy_nm, 
    TDL.prim_post_cd, 
    TDL.prim_phone_num, 
    TDL.prim_fax_num, 
    TDL.liq_lic_num,
    TDL.invent_site_id, 
    TDL.warehouse_enabled_flag, 
    TDL.is_ndc_warehouse, 
    TDL.is_csd_warehouse,  
    TDL.source_system_cd, 
    TDL.eff_start_dt, 
    TDL.eff_end_dt, 
    TDL.active_flag, 
    TDL.is_deleted,
    TDL.is_current,
    CURRENT_TIMESTAMP() AS created_dt, 
    CURRENT_TIMESTAMP() AS updated_dt, 
    TDL.created_by, 
    TDL.updated_by, 
    TDL.location_hash_key, 
    TDL.change_hash_key
FROM {{ ref('dim_location_merge') }} TDL

UNION

SELECT
    TDL.location_sk, 
    TDL.dataarea_id, 
    TDL.bus_pillar_cd, 
    TDL.pillar_state_cd, 
    TDL.branch_num, 
    TDL.branch_short_nm, 
    TDL.warehouse_branch_cd, 
    TDL.division_cd, 
    TDL.distribution_centre_cd, 
    TDL.warehouse_cd, 
    TDL.chamber_nm, 
    TDL.prim_st_line, 
    TDL.prim_locy_nm, 
    TDL.prim_post_cd, 
    TDL.prim_phone_num, 
    TDL.prim_fax_num, 
    TDL.liq_lic_num,
    TDL.invent_site_id, 
    TDL.warehouse_enabled_flag, 
    TDL.is_ndc_warehouse, 
    TDL.is_csd_warehouse,
    TDL.source_system_cd, 
    TDL.eff_start_dt, 
    TDL.eff_end_dt, 
    TDL.active_flag, 
    TDL.is_deleted,
    TDL.is_current,
    CURRENT_TIMESTAMP() AS created_dt, 
    CURRENT_TIMESTAMP() AS updated_dt, 
    TDL.created_by, 
    TDL.updated_by, 
    TDL.location_hash_key, 
    TDL.change_hash_key
FROM {{ ref('dim_location_base') }} TDL 
LEFT JOIN {{ this }} DL
    ON TDL.location_sk = DL.location_sk
WHERE DL.location_sk IS NULL