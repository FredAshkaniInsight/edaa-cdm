{{
    config(
        materialized='view'
    )
}}
SELECT DISTINCT 
    [VENDOR_SK]                                 AS SOURCE_SK,
    [SUPPLIER_CD]                               AS SOURCE_CD,
    [BUS_PILLAR_CD]                             AS BUS_PILLAR_CD,
    [PILLAR_STATE_CD]                           AS PILLAR_STATE_CD,
    'Supplier'                                  AS SOURCE_TYPE
FROM {{ source('lh_cdm_cmn', 'dim_vendor')}}  
WHERE SOURCE_SYSTEM_CD = 1
    AND [ACTIVE_FLAG] = 'Y'

UNION

-- as requested by data modeller *10000000 for branch_SK to make SK unique
SELECT DISTINCT 
    [LOCATION_SK] * 10000000                    AS SOURCE_SK,
    [BRANCH_NUM]                                AS SOURCE_CD, 
    [BUS_PILLAR_CD]                             AS BUS_PILLAR_CD,
    [PILLAR_STATE_CD]                           AS PILLAR_STATE_CD, 
    'Branch'                                    AS SOURCE_TYPE
FROM {{ source('lh_cdm_cmn', 'dim_location')}}  
WHERE SOURCE_SYSTEM_CD = 1
    AND [ACTIVE_FLAG] = 'Y'


