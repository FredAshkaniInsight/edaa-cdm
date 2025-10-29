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

WITH base_data AS (
  SELECT * FROM {{ ref('dim_employee_base') }}
),

max_d365_sk AS (
  SELECT COALESCE(MAX(employee_sk), 2000000000) AS max_sk
  FROM {{ this }}
  WHERE source_system_cd = 20
),

transitioned_to_both AS (
  SELECT
    existing.employee_sk AS old_employee_sk,
    existing.employee_cd,
    base.employee_sk AS new_employee_sk
  FROM {{ this }} existing
  INNER JOIN base_data base
    ON existing.employee_cd = base.employee_cd
  WHERE existing.source_system_cd = 20
    AND existing.active_flag = 'Y'
    AND base.record_type = 'BOTH'
),

end_dated_d365 AS (
  SELECT
    existing.employee_sk,
    existing.dataarea_id,
    existing.employee_cd,
    existing.first_name,
    existing.middle_name,
    existing.last_name,
    existing.warehouse_num,
    existing.hire_date,
    existing.stock_controller_flg,
    existing.warehouse_employee_flg,
    existing.associate_num,
    existing.associate_birth_date,
    existing.social_security_num,
    existing.employment_typ,
    existing.supervisor_flg,
    existing.work_schedule_cd,
    existing.associate_status_id,
    existing.reporting_group_cd,
    existing.extract_dtm,
    existing.pk_hash_sk,
    existing.eff_start_dt,
    CURRENT_TIMESTAMP() AS eff_end_dt,
    'N' AS active_flag,
    existing.created_batch_no,
    existing.updated_batch_no,
    existing.created_dt,
    CURRENT_TIMESTAMP() AS updated_dt,
    existing.created_by,
    'SYSTEM' AS updated_by,
    existing.source_system_cd
  FROM {{ this }} existing
  INNER JOIN transitioned_to_both trans
    ON existing.employee_sk = trans.old_employee_sk
),

new_d365_only AS (
  SELECT
    (ROW_NUMBER() OVER (ORDER BY base.employee_cd) + max_sk.max_sk) AS employee_sk,
    base.dataarea_id,
    base.employee_cd,
    base.first_name,
    base.middle_name,
    base.last_name,
    base.warehouse_num,
    base.hire_date,
    base.stock_controller_flg,
    base.warehouse_employee_flg,
    base.associate_num,
    base.associate_birth_date,
    base.social_security_num,
    base.employment_typ,
    base.supervisor_flg,
    base.work_schedule_cd,
    base.associate_status_id,
    base.reporting_group_cd,
    base.extract_dtm,
    base.pk_hash_sk,
    base.eff_start_dt,
    base.eff_end_dt,
    base.active_flag,
    base.created_batch_no,
    base.updated_batch_no,
    CURRENT_TIMESTAMP() AS created_dt,
    CURRENT_TIMESTAMP() AS updated_dt,
    base.created_by,
    base.updated_by,
    base.source_system_cd
  FROM base_data base
  CROSS JOIN max_d365_sk max_sk
  LEFT JOIN {{ this }} existing
    ON base.employee_cd = existing.employee_cd
    AND existing.source_system_cd = 20
  WHERE base.record_type = 'D365_ONLY'
    AND existing.employee_cd IS NULL
),

-- Get new HANA_ONLY and BOTH records (not yet in target table)
hana_and_both_new AS (
  SELECT
    base.employee_sk,
    base.dataarea_id,
    base.employee_cd,
    base.first_name,
    base.middle_name,
    base.last_name,
    base.warehouse_num,
    base.hire_date,
    base.stock_controller_flg,
    base.warehouse_employee_flg,
    base.associate_num,
    base.associate_birth_date,
    base.social_security_num,
    base.employment_typ,
    base.supervisor_flg,
    base.work_schedule_cd,
    base.associate_status_id,
    base.reporting_group_cd,
    base.extract_dtm,
    base.pk_hash_sk,
    base.eff_start_dt,
    base.eff_end_dt,
    base.active_flag,
    base.created_batch_no,
    base.updated_batch_no,
    CURRENT_TIMESTAMP() AS created_dt,
    CURRENT_TIMESTAMP() AS updated_dt,
    base.created_by,
    base.updated_by,
    base.source_system_cd
  FROM base_data base
  LEFT JOIN {{ this }} existing
    ON base.employee_sk = existing.employee_sk
  WHERE base.record_type IN ('HANA_ONLY', 'BOTH')
    AND existing.employee_sk IS NULL
),

-- Keep all existing records that haven't been modified
existing_unchanged AS (
  SELECT
    existing.employee_sk,
    existing.dataarea_id,
    existing.employee_cd,
    existing.first_name,
    existing.middle_name,
    existing.last_name,
    existing.warehouse_num,
    existing.hire_date,
    existing.stock_controller_flg,
    existing.warehouse_employee_flg,
    existing.associate_num,
    existing.associate_birth_date,
    existing.social_security_num,
    existing.employment_typ,
    existing.supervisor_flg,
    existing.work_schedule_cd,
    existing.associate_status_id,
    existing.reporting_group_cd,
    existing.extract_dtm,
    existing.pk_hash_sk,
    existing.eff_start_dt,
    existing.eff_end_dt,
    existing.active_flag,
    existing.created_batch_no,
    existing.updated_batch_no,
    existing.created_dt,
    existing.updated_dt,
    existing.created_by,
    existing.updated_by,
    existing.source_system_cd
  FROM {{ this }} existing
  LEFT JOIN transitioned_to_both trans
    ON existing.employee_sk = trans.old_employee_sk
  WHERE trans.old_employee_sk IS NULL
),

final AS (
  SELECT * FROM end_dated_d365
  UNION ALL
  SELECT * FROM new_d365_only
  UNION ALL
  SELECT * FROM hana_and_both_new
  UNION ALL
  SELECT * FROM existing_unchanged
)
SELECT *
FROM final


