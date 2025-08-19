{{
    config(
    materialized = 'table',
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
    miks.met_businesspillar,
    mvss.assignedwh,
            il.metwhsubentity,
        miks.met_industrykey,
    mvss.itembuyergroupid,
    dpt.name,
    ibg.group,
    il.inventlocationid,
    ibg.metorderer,
    hcm.person
FROM {{ source('lh_sc_d365', 'metvendsitesettingssetup')}} mvss  
LEFT JOIN {{ source('lh_sc_d365', 'inventbuyergroup')}} ibg
    ON ibg.group = mvss.itembuyergroupid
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
SELECT DISTINCT * FROM CTE_TEST