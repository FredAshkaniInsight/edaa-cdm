{{
    config(
        materialized = 'table',
            pre_hook=[
      "SET spark.sql.legacy.parquet.datetimeRebaseModeInWrite = CORRECTED",
      "SET spark.sql.legacy.parquet.datetimeRebaseModeInRead = CORRECTED"
    ]
    )

}}

WITH employee_d365_raw AS (
  SELECT *
  FROM {{ ref('dim_employee_d365') }}
  WHERE employee_cd IS NOT NULL
),

employee_d365_padded AS (
  SELECT
    dataarea_id,
    employee_cd,
    first_name,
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
    NULL AS eff_start_dt,
    NULL AS eff_end_dt,
    NULL AS active_flag,
    NULL AS created_batch_no,
    NULL AS updated_batch_no,
    NULL AS created_dt,
    NULL AS updated_dt,
    NULL AS created_by,
    NULL AS updated_by,
    20 AS source_system_cd
  FROM employee_d365_raw
),

employee_hana_raw AS (
  SELECT *,
    ROW_NUMBER() OVER(PARTITION BY employee_cd ORDER BY employee_sk DESC) AS rn
  FROM {{ source('lh_cdm_stg', 'HANA_DIM_EMPLOYEE')}}
  WHERE employee_cd IS NOT NULL
),

employee_hana_raw_deduped AS (
  SELECT *
  FROM employee_hana_raw
  WHERE rn = 1
),

-- Get all HANA employees (source_system_cd = 1) enriched with D365 data
employee_hana_enriched AS (
  SELECT
    h.employee_sk,
    d.dataarea_id,
    COALESCE(d.employee_cd, h.employee_cd) AS employee_cd,
    COALESCE(d.first_name, h.first_name) AS first_name,
    COALESCE(d.middle_name, h.middle_name) AS middle_name,
    COALESCE(d.last_name, h.last_name) AS last_name,
    COALESCE(d.warehouse_num, h.warehouse_num) AS warehouse_num,
    COALESCE(d.hire_date, h.hire_date) AS hire_date,
    COALESCE(d.stock_controller_flg, h.stock_controller_flg) AS stock_controller_flg,
    COALESCE(d.warehouse_employee_flg, h.warehouse_employee_flg) AS warehouse_employee_flg,
    COALESCE(d.associate_num, h.associate_num) AS associate_num,
    COALESCE(d.associate_birth_date, h.associate_birth_date) AS associate_birth_date,
    COALESCE(d.social_security_num, h.social_security_num) AS social_security_num,
    COALESCE(d.employment_typ, h.employment_typ) AS employment_typ,
    COALESCE(d.supervisor_flg, h.supervisor_flg) AS supervisor_flg,
    COALESCE(d.work_schedule_cd, h.work_schedule_cd) AS work_schedule_cd,
    COALESCE(d.associate_status_id, h.associate_status_id) AS associate_status_id,
    COALESCE(d.reporting_group_cd, h.reporting_group_cd) AS reporting_group_cd,
    COALESCE(d.extract_dtm, h.extract_dtm) AS extract_dtm,
    COALESCE(d.pk_hash_sk, h.pk_hash_sk) AS pk_hash_sk,
    CAST('1900-01-01' AS TIMESTAMP) AS eff_start_dt,
    CAST('9999-12-31' AS TIMESTAMP) AS eff_end_dt,
    'Y' AS active_flag,
    COALESCE(d.created_batch_no, h.created_batch_no) AS created_batch_no,
    COALESCE(d.updated_batch_no, h.updated_batch_no) AS updated_batch_no,
    COALESCE(d.created_dt, h.created_dt) AS created_dt,
    COALESCE(d.updated_dt, h.updated_dt) AS updated_dt,
    COALESCE(d.created_by, h.created_by) AS created_by,
    COALESCE(d.updated_by, h.updated_by) AS updated_by,
    h.source_system_cd AS source_system_cd,
    CASE
      WHEN d.employee_cd IS NOT NULL THEN 'BOTH'
      ELSE 'HANA_ONLY'
    END AS record_type
  FROM employee_hana_raw_deduped h
  LEFT JOIN employee_d365_padded d
    ON h.employee_cd = d.employee_cd
  WHERE h.source_system_cd = 1
),

employee_hana_passthrough AS (
  SELECT
    h.employee_sk,
    NULL AS dataarea_id,
    h.employee_cd,
    h.first_name,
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
    'HANA_ONLY' AS record_type
  FROM employee_hana_raw_deduped h
  WHERE h.source_system_cd <> 1
),

-- Get D365-only employees (not in HANA with source_system_cd = 1)
employee_d365_only AS (
  SELECT
    -1 AS employee_sk,
    d.dataarea_id,
    d.employee_cd,
    d.first_name,
    d.middle_name,
    d.last_name,
    d.warehouse_num,
    d.hire_date,
    d.stock_controller_flg,
    d.warehouse_employee_flg,
    d.associate_num,
    d.associate_birth_date,
    d.social_security_num,
    d.employment_typ,
    d.supervisor_flg,
    d.work_schedule_cd,
    d.associate_status_id,
    d.reporting_group_cd,
    d.extract_dtm,
    d.pk_hash_sk,
    CAST('1900-01-01' AS TIMESTAMP) AS eff_start_dt,
    CAST('9999-12-31' AS TIMESTAMP) AS eff_end_dt,
    'Y' AS active_flag,
    d.created_batch_no,
    d.updated_batch_no,
    CURRENT_TIMESTAMP() AS created_dt,
    CURRENT_TIMESTAMP() AS updated_dt,
    'MANUAL' AS created_by,
    'MANUAL' AS updated_by,
    d.source_system_cd,
    'D365_ONLY' AS record_type
  FROM employee_d365_padded d
  LEFT JOIN employee_hana_raw_deduped h
    ON d.employee_cd = h.employee_cd
    AND h.source_system_cd = 1
  WHERE h.employee_cd IS NULL
),

employee_combined AS (
    SELECT * FROM employee_hana_enriched
    UNION ALL
    SELECT * FROM employee_hana_passthrough
    UNION ALL
    SELECT * FROM employee_d365_only
)

SELECT
  employee_sk,
  dataarea_id,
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
  eff_start_dt,
  eff_end_dt,
  active_flag,
  created_batch_no,
  updated_batch_no,
  created_dt,
  updated_dt,
  created_by,
  updated_by,
  source_system_cd,
  record_type
FROM employee_combined
