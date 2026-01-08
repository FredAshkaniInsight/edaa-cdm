{{
    config(
        materialized='table'
    )
}}

/* The source contains duplicate records that are valid. Adding a row number to each record to allow for differentiation. */
WITH ref_debtor_days AS (
    SELECT ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS row_num, * FROM {{ source('lh_cdm_stg', 'MAN_DEBTOR_DAYS') }}
),

dim_date AS (
    SELECT * FROM {{ ref('dim_date') }}
)

SELECT
    rdd.row_num AS row_num,
    COALESCE(dd.date_sk, -1) AS date_sk,
    rdd.FISCAL_YEAR_MON_END_DATE AS fiscal_year_mon_end_date,
    rdd.BUS_PILLAR_CD AS bus_pillar_cd,
    rdd.DAYS AS days,
    rdd.CREATED_DT AS created_dt,
    rdd.CREATED_BY AS created_by
FROM ref_debtor_days AS rdd
LEFT JOIN dim_date AS dd
    ON dd.date_sk = rdd.FISCAL_YEAR_MON_END_DATE