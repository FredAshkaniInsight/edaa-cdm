{{
    config(
      materialized = 'incremental',
      incremental_strategy = 'merge',
      unique_key = ['date_sk']
    )
}}
SELECT 
    DATE_SK                 AS date_sk,
    GREG_DATE               AS greg_date,
    FISC_WK_END_DT          AS fisc_wk_end_dt,
    CALENDAR_CD             AS calendar_cd,
    TIME_PERIOD             AS time_period,
    CURRENT_TIME_PERIOD     AS current_time_period,
    CURRENT_ABBR_MONTH_NM   AS current_abbr_month_nm,
    CURRENT_YEAR            AS current_year,
    GREG_MONTH_NUM          AS greg_month_num,
    FISC_DAY_ABBR_NM        AS fisc_day_abbr_nm,
    FISC_MONTH_NUM          AS fisc_month_num,
    FISC_MONTH_ABBR_NM      AS fisc_month_abbr_nm,
    FISC_MONTH_NM           AS fisc_month_nm,
    FISC_MONTH_WEEK_NUM     AS fisc_month_week_num,
    FISC_YEAR_NUM           AS fisc_year_num,
    FISC_QTR_NM             AS fisc_qtr_nm,
    FISC_YEAR_WK_NUM        AS fisc_year_wk_num,
    FISCAL_PERIOD           AS fiscal_period,
    LAST_WEEK_FLAG          AS last_week_flag,
    LAST_YEAR_FLG           AS last_year_flg,
    WEEK_END_DATE_PROMPT    AS week_end_date_prompt,
    CREATED_DT              AS created_dt,
    CREATED_BY              AS created_by,
    CURRENT_FISC_WK_END_DT  AS current_fisc_wk_end_dt
  FROM {{ source('lh_cdm_stg', 'HANA_DIM_TIME_PERIODS') }}