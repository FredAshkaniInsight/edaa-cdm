{{
    config(
        materialized='table'
    )
}}

WITH inventlocation AS (
    SELECT * FROM {{ source('lh_sc_d365', 'inventlocation') }}
),
met_industrykeysetup AS (
    SELECT * FROM {{ source('lh_sc_d365', 'met_industrykeysetup') }}
),
inventlocationlogisticslocation AS (
    SELECT * FROM {{ source('lh_sc_d365', 'inventlocationlogisticslocation') }}
),
logisticslocation AS (
    SELECT * FROM {{ source('lh_sc_d365', 'logisticslocation') }}
),
logisticspostaladdress AS (
    SELECT * FROM {{ source('lh_sc_d365', 'logisticspostaladdress') }}
),
--Contains Duplicates and d365 consultant recommended this to remove them from the join
metmetcashlicence AS (
    SELECT 
        *
        ,ROW_NUMBER () OVER (PARTITION BY inventsiteid, stateid ORDER BY sysrowversion DESC) as rownum
    FROM {{ source('lh_sc_d365', 'metmetcashlicence') }}
    WHERE licenceexpirydate >= current_date()
),
logisticselectronicaddress  AS (
    SELECT * FROM {{ source('lh_sc_d365', 'logisticselectronicaddress') }}
),
logisticsaddressstate  AS (
    SELECT * FROM {{ source('lh_sc_d365', 'logisticsaddressstate') }}
)

SELECT
    il.dataareaid AS dataarea_id,
    il.inventlocationid AS branch_num,
    il.name AS branch_short_nm,
    mik.met_businesspillar AS bus_pillar_cd,
    lpa.state AS pillar_state_cd,
    lpa.street AS prim_st_line,
    lpa.city AS prim_locy_nm,
    lpa.zipcode AS prim_post_cd,
    il.whsenabled AS warehouse_enabled_flag,
    il.metndcwarehouse AS is_ndc_warehouse,
    il.metcsdwarehouse AS is_csd_warehouse,
    il.inventsiteid AS invent_site_id,
    mcl.LicenceNumber AS liq_lic_num,
    lea.Locator AS prim_fax_num,
    leap.Locator AS prim_phone_num,
    il.inventlocationid AS warehouse_cd,
    il.inventlocationid AS warehouse_branch_cd,
    las.metstateprefixstr AS warehouse_state_number,
    il.metndcwarehouse AS met_ndc_warehouse,
    il.metcsdwarehouse AS met_csd_warehouse,
    CAST(il.IsDelete AS BOOLEAN) AS is_deleted,
    CURRENT_TIMESTAMP() AS created_dt,
    CURRENT_TIMESTAMP() AS updated_dt,
    {{ var('platform_created_by_default') }} AS created_by,
    {{ var('platform_created_by_default') }} AS updated_by,
    {{ var('source_system_cd_d365') }} AS source_system_cd
FROM inventlocation il
LEFT JOIN met_industrykeysetup mik
    ON il.metwhsubentity = mik.met_industrykey
LEFT JOIN inventlocationlogisticslocation illl
    ON il.recid = illl.inventlocation
LEFT JOIN logisticslocation ll
    ON illl.location = ll.recid
LEFT JOIN logisticspostaladdress lpa
    ON ll.recid = lpa.location
LEFT JOIN metmetcashlicence mcl
    ON mcl.InventSiteId = il.InventSiteId 
    AND mcl.stateid = lpa.state
    AND rownum = 1
LEFT JOIN logisticselectronicaddress lea
    ON lea.location = ll.recid
    AND lea.Type = '5'
LEFT JOIN logisticselectronicaddress leap
    ON leap.location = ll.recid
    AND leap.Type = '1'
LEFT JOIN logisticsaddressstate las
    ON lpa.STATE=las.STATEID
    AND lpa.countryregionid = las.countryregionid 
WHERE il.dataareaid IN (1000, 2000)
AND il.IsDelete IS NULL
AND ll.ispostaladdress = '1'
AND illl.isprimary = '1'
AND il.inventlocationtype = '0'
AND lpa.validfrom <= current_date()
AND lpa.validto >= current_date()
