{{
    config(
        materialized='view'
    )
}}
SELECT DISTINCT 
    [vendor_sk]                                 AS SOURCE_SK,
    [supplier_cd]                               AS SOURCE_CD,
    [bus_pillar_cd]                             AS BUS_PILLAR_CD,
    [pillar_state_cd]                           AS PILLAR_STATE_CD,
    'Supplier'                                  AS SOURCE_TYPE
FROM {{ source('lh_cdm_cmn', 'dim_vendor')}}  
WHERE source_system_cd = 1
    AND [active_flag] = 'Y'

UNION

-- as requested by data modeller *10000000 for branch_SK to make SK unique
SELECT DISTINCT 
    [location_sk] * 10000000                    AS SOURCE_SK,
    [branch_num]                                AS SOURCE_CD, 
    [bus_pillar_cd]                             AS BUS_PILLAR_CD,
    [pillar_state_cd]                           AS PILLAR_STATE_CD, 
    'Branch'                                    AS SOURCE_TYPE
FROM {{ source('lh_cdm_cmn', 'dim_location')}}  
WHERE source_system_cd = 1
    AND [active_flag] = 'Y'


