
SELECT
     location_sk                   AS Location_SK   
    ,dataarea_id                   AS [DataArea Id]
    ,bus_pillar_cd                 AS [Pillar ID]
    ,distribution_centre_cd        AS [Distribution Centre ID]
    ,liq_lic_num                   AS [Warehouse Liquor Licence Number]
    ,pillar_state_cd               AS [Warehouse State ID]
    ,prim_fax_num                  AS [Primary Fax]
    ,prim_locy_nm                  AS [Suburb]
    ,prim_phone_num                AS [Primary Phone]
    ,prim_post_cd                  AS [Post ID]
    ,prim_st_line                  AS [Address]
    ,branch_num                    AS [Warehouse ID]
    ,branch_short_nm               AS [Warehouse Name]
    ,division_cd                   AS [Metcash Division ID]
    ,warehouse_branch_cd           AS [Warehouse Branch ID]
    ,warehouse_cd                  AS [Dallas Warehouse ID]
    ,invent_site_id                AS [Invent Site ID]
    ,warehouse_enabled_flag        AS [Active Warehouse Flag]
    ,is_ndc_warehouse              AS [NDC Warehouse Flag]
    ,is_csd_warehouse              AS [CSD Warehouse Flag]
    ,source_system_cd
    ,active_flag 
    ,is_deleted
    ,is_current
    ,eff_start_dt
    ,eff_end_dt
    ,created_dt
    ,updated_dt
    ,created_by
    ,updated_by
FROM {{ source('lh_cdm_cmn', 'dim_location') }}
