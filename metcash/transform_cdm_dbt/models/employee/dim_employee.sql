{{
    config(
    materialized = 'table',
    enabled = false
    )
}}

WITH CTE_TEST AS (
    SELECT mvss.dataareaid,
    hcm.personnelnumber,
    CONCAT(
        miks.met_businesspillar,
        mvss.assignedwh,
        mvss.itembuyergroupid
    ) AS employee_code,
    dpt.name
FROM {{ source('lh_sc_d365', 'metvendsitesettingssetup')}} mvss  
LEFT JOIN {{ source('lh_sc_d365', 'inventbuyergroup')}} ibg
    ON ibg.[group] = mvss.itembuyergroupid
    AND mvss.dataareaid = ibg.dataareaid
LEFT JOIN {{ source('lh_sc_d365', 'hcmworker')}} hcm
    ON ibg.metorderer = hcm.recid
LEFT JOIN {{ source('lh_sc_d365', 'dirpartytable')}} dpt
    ON dpt.recid = hcm.person
LEFT JOIN {{ source('lh_sc_d365', 'inventlocation')}} il
    ON il.inventlocationid = mvss.assignedwh
    AND mvss.dataareaid = il.dataareaid
LEFT JOIN {{ source('lh_sc_d365', 'met_industrykeysetup')}} miks
    ON miks.met_industrykey = il.metwhsubentity
    where mvss.dataareaid in (1000, 2000 )
)
SELECT 
    * 
FROM CTE_TEST