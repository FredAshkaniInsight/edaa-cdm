{{
  config(
    materialized = 'incremental',
    incremental_strategy = 'merge',
    unique_key = ['employee_sk'],
    pre_hook=[
      "SET spark.sql.legacy.parquet.datetimeRebaseModeInWrite = CORRECTED",
      "SET spark.sql.legacy.parquet.datetimeRebaseModeInRead = CORRECTED"
    ]
  )
}}

WITH fabric_seq_start AS (
    SELECT 2000000000 AS fabricseqstart
),

/* Get the maximum employee_sk to ensure D365-only records start after HANA IDs */
current_max_id AS (
    SELECT COALESCE(MAX(employee_sk), 0) AS currentmaxid
    FROM {{ this }}
    WHERE employee_sk > 0
),

new_max_id AS (
    SELECT
        CASE
            WHEN c.currentmaxid < f.fabricseqstart THEN f.fabricseqstart
            ELSE c.currentmaxid
        END AS newmaxid
    FROM current_max_id c
    CROSS JOIN fabric_seq_start f
),

incoming_data AS (
    SELECT * FROM {{ ref('dim_employee_base') }}
),

existing_data AS (
    SELECT * FROM {{ this }}
),

d365_to_hana_transitions AS (
    SELECT
        ed.employee_sk,
        ed.dataarea_id,
        ed.employee_cd,
        ed.first_name,
        ed.middle_name,
        ed.last_name,
        ed.warehouse_num,
        ed.hire_date,
        ed.stock_controller_flg,
        ed.warehouse_employee_flg,
        ed.associate_num,
        ed.associate_birth_date,
        ed.social_security_num,
        ed.employment_typ,
        ed.supervisor_flg,
        ed.work_schedule_cd,
        ed.associate_status_id,
        ed.reporting_group_cd,
        ed.extract_dtm,
        ed.pk_hash_sk,
        ed.eff_start_dt,
        CURRENT_TIMESTAMP() AS eff_end_dt,
        'N' AS active_flag,
        ed.created_batch_no,
        ed.updated_batch_no,
        ed.created_dt,
        CURRENT_TIMESTAMP() AS updated_dt,
        ed.created_by,
        {{ var('platform_created_by_default') }} AS updated_by,
        ed.source_system_cd,
        'U' AS upsert_flag
    FROM existing_data ed
    INNER JOIN incoming_data id
        ON ed.employee_cd = id.employee_cd
        AND ed.source_system_cd = {{ var('source_system_cd_d365') }}
        AND id.record_type IN ('HANA_ACTIVE')
        AND ed.active_flag = 'Y'
),

/*
New records to insert:
1. HANA records - already have employee_sk from HANA
2. D365-only records
*/
records_to_insert AS (
    -- Part 1: HANA records
    SELECT
        id.employee_sk,
        id.dataarea_id,
        id.employee_cd,
        id.first_name,
        id.middle_name,
        id.last_name,
        id.warehouse_num,
        id.hire_date,
        id.stock_controller_flg,
        id.warehouse_employee_flg,
        id.associate_num,
        id.associate_birth_date,
        id.social_security_num,
        id.employment_typ,
        id.supervisor_flg,
        id.work_schedule_cd,
        id.associate_status_id,
        id.reporting_group_cd,
        id.extract_dtm,
        id.pk_hash_sk,
        id.eff_start_dt,
        id.eff_end_dt,
        id.active_flag,
        id.created_batch_no,
        id.updated_batch_no,
        id.created_dt,
        id.updated_dt,
        id.created_by,
        id.updated_by,
        TRY_CAST(id.source_system_cd AS INT) AS source_system_cd,
        'I' AS upsert_flag
    FROM incoming_data id
    LEFT JOIN existing_data ed
        ON id.employee_cd = ed.employee_cd
    WHERE ed.employee_sk IS NULL
        AND id.record_type <> 'D365_NEW'

    UNION ALL

    -- Part 2: D365-only records (assign new surrogate keys)
    SELECT
        ROW_NUMBER() OVER (ORDER BY id.employee_cd) + (SELECT newmaxid FROM new_max_id) AS employee_sk,
        id.dataarea_id,
        id.employee_cd,
        id.first_name,
        id.middle_name,
        id.last_name,
        id.warehouse_num,
        id.hire_date,
        id.stock_controller_flg,
        id.warehouse_employee_flg,
        id.associate_num,
        id.associate_birth_date,
        id.social_security_num,
        id.employment_typ,
        id.supervisor_flg,
        id.work_schedule_cd,
        id.associate_status_id,
        id.reporting_group_cd,
        id.extract_dtm,
        id.pk_hash_sk,
        id.eff_start_dt,
        id.eff_end_dt,
        id.active_flag,
        id.created_batch_no,
        id.updated_batch_no,
        id.created_dt,
        id.updated_dt,
        id.created_by,
        id.updated_by,
        TRY_CAST(id.source_system_cd AS INT) AS source_system_cd,
        'I' AS upsert_flag
    FROM incoming_data id
    LEFT JOIN existing_data ed
        ON id.employee_cd = ed.employee_cd
        AND ed.source_system_cd = {{ var('source_system_cd_d365') }}
    WHERE id.record_type = 'D365_NEW'
        AND ed.employee_sk IS NULL
),

/*
Records to update:
1. D365 -> HANA transitions (end-dating)
2. D365 only records getting Type 1 updates
3. Existing HANA active records getting D365 enrichment updates
*/
records_to_update AS (
    SELECT * FROM d365_to_hana_transitions

    UNION ALL

    -- Part 2a: Update existing HANA records
    SELECT
        id.employee_sk,
        id.dataarea_id,
        id.employee_cd,
        id.first_name,
        id.middle_name,
        id.last_name,
        id.warehouse_num,
        id.hire_date,
        id.stock_controller_flg,
        id.warehouse_employee_flg,
        id.associate_num,
        id.associate_birth_date,
        id.social_security_num,
        id.employment_typ,
        id.supervisor_flg,
        id.work_schedule_cd,
        id.associate_status_id,
        id.reporting_group_cd,
        id.extract_dtm,
        id.pk_hash_sk,
        id.eff_start_dt,
        id.eff_end_dt,
        id.active_flag,
        id.created_batch_no,
        id.updated_batch_no,
        id.created_dt,
        id.updated_dt,
        id.created_by,
        id.updated_by,
        TRY_CAST(id.source_system_cd AS INT) AS source_system_cd,
        'U' AS upsert_flag
    FROM incoming_data id
    INNER JOIN existing_data ed
        ON id.employee_sk = ed.employee_sk
    WHERE id.record_type <> 'D365_NEW'
        AND ed.active_flag = 'Y'

    UNION ALL

    -- Part 2b: Update existing D365-only records (Type 1)
    SELECT
        ed.employee_sk,
        id.dataarea_id,
        id.employee_cd,
        id.first_name,
        id.middle_name,
        id.last_name,
        id.warehouse_num,
        id.hire_date,
        id.stock_controller_flg,
        id.warehouse_employee_flg,
        id.associate_num,
        id.associate_birth_date,
        id.social_security_num,
        id.employment_typ,
        id.supervisor_flg,
        id.work_schedule_cd,
        id.associate_status_id,
        id.reporting_group_cd,
        id.extract_dtm,
        id.pk_hash_sk,
        id.eff_start_dt,
        id.eff_end_dt,
        id.active_flag,
        id.created_batch_no,
        id.updated_batch_no,
        id.created_dt,
        CURRENT_TIMESTAMP() AS updated_dt,
        id.created_by,
        {{ var('platform_created_by_default') }} AS updated_by,
        TRY_CAST(id.source_system_cd AS INT) AS source_system_cd,
        'U' AS upsert_flag
    FROM incoming_data id
    INNER JOIN existing_data ed
        ON id.employee_cd = ed.employee_cd
        AND ed.source_system_cd = {{ var('source_system_cd_d365') }}
    WHERE id.record_type = 'D365_NEW'
        AND ed.active_flag = 'Y'
),

final_merge AS (
    SELECT * FROM records_to_insert
    UNION ALL
    SELECT * FROM records_to_update
)

SELECT *
FROM final_merge
