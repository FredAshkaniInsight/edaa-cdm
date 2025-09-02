
SELECT
     location_sk                                AS LOCATION_SK   
    ,dataarea_id                                AS [DataArea Id]
    ,bus_pillar_cd                              AS [Pillar ID]
    ,distribution_centre_cd                     AS [Distribution Centre ID]
    ,liq_lic_num                                AS [Warehouse Liquor Licence Number]
    ,pillar_state_cd                            AS [Warehouse State ID]
    ,prim_fax_num                               AS [Primary Fax]
    ,prim_locy_nm                               AS [Suburb]
    ,prim_phone_num                             AS [Primary Phone]
    ,prim_post_cd                               AS [Post ID]
    ,prim_st_line                               AS [Address]
    ,branch_num                                 AS [Warehouse ID]
    ,branch_short_nm                            AS [Warehouse Name]
    ,division_cd                                AS [Metcash Division ID]
    ,warehouse_branch_cd                        AS [Warehouse Branch ID]
    ,warehouse_cd                               AS [Dallas Warehouse ID]
    ,invent_site_id                             AS [Invent Site ID]
    ,warehouse_enabled_flag                     AS [Active Warehouse Flag]
    ,is_ndc_warehouse                           AS [NDC Warehouse Flag]
    ,is_csd_warehouse                           AS [CSD Warehouse Flag]
    ,CONCAT(pillar_state_cd, '-', branch_num)   AS [Warehouse ID State]
    ,CONCAT(branch_num, '-', branch_short_nm)   AS [Warehouse ID Description]
    ,source_system_cd                           AS SOURCE_SYSTEM_CD
    ,active_flag                                AS ACTIVE_FLAG
    ,is_deleted                                 AS IS_DELETED
    ,is_current                                 AS IS_CURRENT
    ,eff_start_dt                               AS EFF_START_DT
    ,eff_end_dt                                 AS EFF_END_DT
    ,created_dt                                 AS CREATED_DT
    ,updated_dt                                 AS UPDATED_DT
    ,created_by                                 AS CREATED_BY
    ,updated_by                                 AS UPDATED_BY
FROM {{ source('lh_cdm_cmn', 'dim_location') }}
