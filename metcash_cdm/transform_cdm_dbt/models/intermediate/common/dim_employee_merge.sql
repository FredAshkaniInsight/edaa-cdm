{{
    config(
        materialized = 'incremental',
        incremental_strategy = 'merge',
        unique_key = ['employee_cd', 'employee_hash_key'],
        merge_update_columns = ['updated_dt', 'active_flag', 'eff_end_dt'],
    pre_hook=[
      "SET spark.sql.legacy.parquet.datetimeRebaseModeInWrite = LEGACY",
      "SET spark.sql.legacy.parquet.datetimeRebaseModeInRead = LEGACY"
    ]
    )
}}

SELECT
    SRC.employee_sk,
    SRC.dataarea_id,
    SRC.employee_cd,
    SRC.first_name,
    SRC.middle_name,
    SRC.last_name,
    SRC.warehouse_num,
    SRC.hire_date,
    SRC.stock_controller_flg,
    SRC.warehouse_employee_flg,
    SRC.associate_num,
    SRC.associate_birth_date,
    SRC.social_security_num,
    SRC.employment_typ,
    SRC.supervisor_flg,
    SRC.work_schedule_cd,
    SRC.associate_status_id,
    SRC.reporting_group_cd,
    SRC.extract_dtm,
    SRC.pk_hash_sk,
    SRC.employee_hash_key,
    SRC.eff_start_dt,
    SRC.eff_end_dt,
    SRC.active_flag,
    SRC.created_batch_no,
    SRC.updated_batch_no,
    SRC.created_dt,
    SRC.updated_dt,
    SRC.created_by,
    SRC.updated_by,
    SRC.source_system_cd
FROM {{ ref('dim_employee_base') }} SRC
LEFT JOIN {{ this }} TGT
    ON SRC.employee_cd = TGT.employee_cd
    AND SRC.employee_hash_key <> TGT.employee_hash_key