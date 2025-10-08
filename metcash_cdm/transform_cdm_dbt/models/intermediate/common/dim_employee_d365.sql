{{
    config(
        materialized='table'
    )
}}

WITH metvendsitesettingssetup AS (
    SELECT * FROM {{ source('lh_sc_d365', 'metvendsitesettingssetup') }}
),
inventbuyergroup AS (
    SELECT * FROM {{ source('lh_sc_d365', 'inventbuyergroup') }}
),
hcmworker AS (
    SELECT * FROM {{ source('lh_sc_d365', 'hcmworker') }}
),
dirpartytable AS (
    SELECT * FROM {{ source('lh_sc_d365', 'dirpartytable') }}
),
inventlocation AS (
    SELECT * FROM {{ source('lh_sc_d365', 'inventlocation') }}
),
met_industrykeysetup AS (
    SELECT * FROM {{ source('lh_sc_d365', 'met_industrykeysetup') }}
),

final AS (
    SELECT DISTINCT
        NULL AS employee_sk,
        mvss.dataareaid AS dataarea_id,
        CONCAT(
            miks.met_businesspillar,
            mvss.assignedwh,
            mvss.itembuyergroupid
        ) AS employee_cd,
        dpt.name AS first_name,
        NULL AS middle_name,
        NULL AS last_name,
        NULL AS warehouse_num,
        NULL AS hire_date,
        NULL AS stock_controller_flg,
        NULL AS warehouse_employee_flg,
        NULL AS associate_num,
        NULL AS associate_birth_date,
        NULL AS social_security_num,
        NULL AS employment_typ,
        NULL AS supervisor_flg,
        NULL AS work_schedule_cd,
        NULL AS associate_status_id,
        NULL AS reporting_group_cd,
        NULL AS extract_dtm,
        NULL AS pk_hash_sk,
        NULL AS created_batch_no,
        NULL AS updated_batch_no,
        CURRENT_TIMESTAMP AS created_dt,
        CURRENT_TIMESTAMP AS updated_dt,
        'MANUAL' AS created_by,
        'MANUAL' AS updated_by,
        20 AS source_system_cd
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
    WHERE mvss.dataareaid IN ('1000', '2000')
        AND mvss.IsDelete IS NULL
)

SELECT * FROM final
