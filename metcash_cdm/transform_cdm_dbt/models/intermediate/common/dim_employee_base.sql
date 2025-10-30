{{
    config(
        materialized = 'table',
        pre_hook=[
          "SET spark.sql.legacy.parquet.datetimeRebaseModeInWrite = CORRECTED",
          "SET spark.sql.legacy.parquet.datetimeRebaseModeInRead = CORRECTED"
        ]
    )
}}

WITH d365_employees AS (
  SELECT
    dataarea_id,
    employee_cd,
    first_name,
    20 AS source_system_cd
  FROM {{ ref('dim_employee_d365') }}
  WHERE employee_cd IS NOT NULL
),

hana_employees AS (
  SELECT *
  FROM (
    SELECT *,
      ROW_NUMBER() OVER(PARTITION BY employee_cd ORDER BY employee_sk DESC) AS rn
    FROM {{ source('lh_cdm_stg', 'HANA_DIM_EMPLOYEE')}}
    WHERE employee_cd IS NOT NULL
  )
  WHERE rn = 1
),

-- HANA records (source_system_cd = 1) enriched with D365 data
hana_enriched AS (
  SELECT
    h.employee_sk,
    d.dataarea_id,
    h.employee_cd,
    COALESCE(d.first_name, h.first_name) AS first_name,
    h.middle_name,
    h.last_name,
    h.warehouse_num,
    h.hire_date,
    h.stock_controller_flg,
    h.warehouse_employee_flg,
    h.associate_num,
    h.associate_birth_date,
    h.social_security_num,
    h.employment_typ,
    h.supervisor_flg,
    h.work_schedule_cd,
    h.associate_status_id,
    h.reporting_group_cd,
    h.extract_dtm,
    h.pk_hash_sk,
    CAST('1900-01-01' AS TIMESTAMP) AS eff_start_dt,
    CAST('9999-12-31' AS TIMESTAMP) AS eff_end_dt,
    'Y' AS active_flag,
    h.created_batch_no,
    h.updated_batch_no,
    h.created_dt,
    h.updated_dt,
    h.created_by,
    h.updated_by,
    h.source_system_cd,
    CASE WHEN d.employee_cd IS NOT NULL THEN 'BOTH' ELSE 'HANA_ONLY' END AS record_type
  FROM hana_employees h
  LEFT JOIN d365_employees d ON h.employee_cd = d.employee_cd
  WHERE h.source_system_cd = 1
),

-- HANA employees (source_system_cd <> 1)
hana_other_sources AS (
  SELECT
    employee_sk,
    NULL AS dataarea_id,
    employee_cd,
    first_name,
    middle_name,
    last_name,
    warehouse_num,
    hire_date,
    stock_controller_flg,
    warehouse_employee_flg,
    associate_num,
    associate_birth_date,
    social_security_num,
    employment_typ,
    supervisor_flg,
    work_schedule_cd,
    associate_status_id,
    reporting_group_cd,
    extract_dtm,
    pk_hash_sk,
    CAST('1900-01-01' AS TIMESTAMP) AS eff_start_dt,
    CAST('9999-12-31' AS TIMESTAMP) AS eff_end_dt,
    'Y' AS active_flag,
    created_batch_no,
    updated_batch_no,
    created_dt,
    updated_dt,
    created_by,
    updated_by,
    source_system_cd,
    'HANA_ONLY' AS record_type
  FROM hana_employees
  WHERE source_system_cd <> 1
),

-- D365-only records
d365_new_records AS (
  SELECT
    -1 AS employee_sk,
    d.dataarea_id,
    d.employee_cd,
    d.first_name,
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
    CAST('1900-01-01' AS TIMESTAMP) AS eff_start_dt,
    CAST('9999-12-31' AS TIMESTAMP) AS eff_end_dt,
    'Y' AS active_flag,
    NULL AS created_batch_no,
    NULL AS updated_batch_no,
    CURRENT_TIMESTAMP() AS created_dt,
    CURRENT_TIMESTAMP() AS updated_dt,
    'MANUAL' AS created_by,
    'MANUAL' AS updated_by,
    d.source_system_cd,
    'D365_ONLY' AS record_type
  FROM d365_employees d
  WHERE NOT EXISTS (
    SELECT 1 FROM hana_employees h
    WHERE h.employee_cd = d.employee_cd
    AND h.source_system_cd = 1
  )
)

SELECT * FROM hana_enriched
UNION ALL
SELECT * FROM hana_other_sources
UNION ALL
SELECT * FROM d365_new_records
