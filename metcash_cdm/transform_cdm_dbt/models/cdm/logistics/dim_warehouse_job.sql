{{
    config(
        materialized = 'incremental',
        incremental_strategy = 'merge',
        unique_key = ['job_sk']
    )
}}

SELECT
    JOB_SK               AS job_sk,
    JOB_CD               AS job_cd,
    JOB_DSC              AS job_dsc,
    WORK_ACTIVITY_CD     AS work_activity_cd,
    WORK_ACTIVITY_NM     AS work_activity_nm,
    WORK_FUNCTION_CD     AS work_function_cd,
    WORK_FUNCTION_NM     AS work_function_nm,
    CONTROL_TYPE_CD      AS control_type_cd,
    CONTROL_TYPE_NM      AS control_type_nm,
    WORK_TYPE_CD         AS work_type_cd,
    WORK_TYPE_NM         AS work_type_nm,
    UNPRODUCTIVE_FLG     AS unproductive_flg,
    UNPRODUCTIVE_NM      AS unproductive_nm,
    PAID_TIME_FLG        AS paid_time_flg,
    CREATED_BATCH_NO     AS created_batch_no,
    UPDATED_BATCH_NO     AS updated_batch_no,
    CREATED_DT           AS created_dt,
    UPDATED_DT           AS updated_dt,
    CREATED_BY           AS created_by,
    UPDATED_BY           AS updated_by,
    SOURCE_SYSTEM_CD     AS source_system_cd,
    MACHINE_HOURS_FLG    AS machine_hours_flg,
    REPORTED_JOB_CD      AS reported_job_cd,
    REPORTED_JOB_DSC     AS reported_job_dsc
FROM {{ source('lh_cdm_stg', 'HANA_DIM_WAREHOUSE_JOB') }};
