{{
  config(
    materialized='table'
  )
}}

WITH metvendsitesettingssetup AS (
    SELECT * FROM {{ source('lh_sc_d365', 'metvendsitesettingssetup')}}
),

inventbuyergroup AS (
    SELECT * FROM {{ source('lh_sc_d365', 'inventbuyergroup')}}
),

hcmworker AS (
    SELECT * FROM {{ source('lh_sc_d365', 'hcmworker')}}
),

dirpartytable AS (
    SELECT * FROM {{ source('lh_sc_d365', 'dirpartytable')}}
),

inventlocation AS (
    SELECT * FROM {{ source('lh_sc_d365', 'inventlocation')}}
),

met_industrykeysetup AS (
    SELECT * FROM {{ source('lh_sc_d365', 'met_industrykeysetup')}}
)

SELECT DISTINCT
    mvss.dataareaid AS DATAAREA_ID,
    CONCAT(
        miks.met_businesspillar,
        mvss.assignedwh,
        mvss.itembuyergroupid
    ) AS employee_cd,
    dpt.name AS first_name
FROM metvendsitesettingssetup mvss
LEFT JOIN inventbuyergroup ibg
    ON ibg.group = mvss.itembuyergroupid
    AND mvss.dataareaid = ibg.dataareaid
LEFT JOIN hcmworker hcm
    ON ibg.metorderer = hcm.recid
LEFT JOIN dirpartytable dpt
    ON dpt.recid = hcm.person
LEFT JOIN inventlocation il
    ON il.inventlocationid = mvss.assignedwh
    AND mvss.dataareaid = il.dataareaid
LEFT JOIN met_industrykeysetup miks
    ON miks.met_industrykey = il.metwhsubentity
WHERE mvss.dataareaid in (1000, 2000 )
    AND mvss.IsDelete IS NULL
