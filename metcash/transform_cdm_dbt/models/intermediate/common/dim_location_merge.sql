{{
    config(
        materialized = 'incremental',
        incremental_strategy = 'merge',
        unique_key = ['branch_num', 'location_hash_key'],
        merge_update_columns = ['updated_dt', 'active_flag', 'eff_end_dt'],
    )
}}

SELECT
    SRC.location_sk, 
    SRC.dataarea_id, 
    SRC.bus_pillar_cd, 
    SRC.pillar_state_cd, 
    SRC.branch_num, 
    SRC.branch_short_nm, 
    SRC.warehouse_branch_cd, 
    SRC.division_cd, 
    SRC.distribution_centre_cd, 
    SRC.warehouse_cd, 
    SRC.chamber_nm, 
    SRC.prim_st_line, 
    SRC.prim_locy_nm, 
    SRC.prim_post_cd, 
    SRC.prim_phone_num, 
    SRC.prim_fax_num, 
    SRC.active_flag, 
    SRC.liq_lic_num,
    SRC.invent_site_id, 
    SRC.warehouse_enabled_flag, 
    SRC.is_ndc_warehouse, 
    SRC.is_csd_warehouse,  
    SRC.source_system_cd, 
    SRC.eff_start_dt, 
    SRC.eff_end_dt, 
    SRC.is_current, 
    SRC.is_deleted, 
    SRC.created_dt, 
    SRC.updated_dt, 
    SRC.created_by, 
    SRC.updated_by, 
    SRC.location_hash_key, 
    SRC.change_hash_key, 
    SRC.rn
FROM {{ ref('dim_location_base') }} SRC
LEFT JOIN {{ this }} TGT
    ON SRC.branch_num = TGT.branch_num
    AND SRC.location_hash_key = TGT.location_hash_key
    AND SRC.change_hash_key <> TGT.change_hash_key
WHERE SRC.rn = 1
