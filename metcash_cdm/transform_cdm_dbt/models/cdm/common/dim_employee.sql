{{
    config(
    materialized = 'incremental',
    incremental_strategy = 'merge',
    unique_key = ['employee_sk'],
    pre_hook=[
      "SET spark.sql.legacy.parquet.datetimeRebaseModeInWrite = LEGACY",
      "SET spark.sql.legacy.parquet.datetimeRebaseModeInRead = LEGACY"
    ]
    )
}}

SELECT DISTINCT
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
    employee_hash_key,
    eff_start_dt,
    eff_end_dt,
    active_flag,
    created_batch_no,
    updated_batch_no,
    created_dt,
    updated_dt,
    created_by,
    updated_by,
    source_system_cd
FROM (
    SELECT
        TDE.employee_sk,
        TDE.dataarea_id,
        TDE.employee_cd,
        TDE.first_name,
        TDE.middle_name,
        TDE.last_name,
        TDE.warehouse_num,
        TDE.hire_date,
        TDE.stock_controller_flg,
        TDE.warehouse_employee_flg,
        TDE.associate_num,
        TDE.associate_birth_date,
        TDE.social_security_num,
        TDE.employment_typ,
        TDE.supervisor_flg,
        TDE.work_schedule_cd,
        TDE.associate_status_id,
        TDE.reporting_group_cd,
        TDE.extract_dtm,
        TDE.pk_hash_sk,
        TDE.employee_hash_key,
        TDE.eff_start_dt,
        TDE.eff_end_dt,
        TDE.active_flag,
        TDE.created_batch_no,
        TDE.updated_batch_no,
        CURRENT_TIMESTAMP() AS created_dt,
        CURRENT_TIMESTAMP() AS updated_dt,
        TDE.created_by,
        TDE.updated_by,
        TDE.source_system_cd
    FROM {{ ref('dim_employee_merge') }} TDE

    UNION ALL

    SELECT
        TDE.employee_sk,
        TDE.dataarea_id,
        TDE.employee_cd,
        TDE.first_name,
        TDE.middle_name,
        TDE.last_name,
        TDE.warehouse_num,
        TDE.hire_date,
        TDE.stock_controller_flg,
        TDE.warehouse_employee_flg,
        TDE.associate_num,
        TDE.associate_birth_date,
        TDE.social_security_num,
        TDE.employment_typ,
        TDE.supervisor_flg,
        TDE.work_schedule_cd,
        TDE.associate_status_id,
        TDE.reporting_group_cd,
        TDE.extract_dtm,
        TDE.pk_hash_sk,
        TDE.employee_hash_key,
        CAST(TDE.eff_start_dt AS TIMESTAMP) as eff_start_dt,
        CAST(TDE.eff_end_dt AS TIMESTAMP) as eff_end_dt,
        TDE.active_flag,
        TDE.created_batch_no,
        TDE.updated_batch_no,
        CURRENT_TIMESTAMP() AS created_dt,
        CURRENT_TIMESTAMP() AS updated_dt,
        TDE.created_by,
        TDE.updated_by,
        TDE.source_system_cd
    FROM {{ ref('dim_employee_base') }} TDE
    LEFT JOIN {{ this }} DE
        ON TDE.employee_sk = DE.employee_sk
    WHERE DE.employee_sk IS NULL
) AS unioned