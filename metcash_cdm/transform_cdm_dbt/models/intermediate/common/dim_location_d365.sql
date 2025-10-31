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
    AND il.partition = illl.partition
LEFT JOIN logisticslocation ll
    ON illl.location = ll.recid
    AND il.partition = ll.partition
LEFT JOIN logisticspostaladdress lpa
    ON ll.recid = lpa.location
    AND il.partition = lpa.partition
WHERE il.dataareaid IN (1000, 2000)
AND il.IsDelete IS NULL
AND ll.ispostaladdress = '1'
AND illl.isprimary = '1'
AND il.inventlocationtype = '0'
AND lpa.validfrom <= current_date()
AND lpa.validto >= current_date()
