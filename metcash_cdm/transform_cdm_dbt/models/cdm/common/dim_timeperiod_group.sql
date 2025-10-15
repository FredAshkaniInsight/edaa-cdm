{{
    config(
        materialized = 'table'
    )
}}

WITH dim_timeperiod_group AS (
    SELECT *
    FROM {{ source('lh_cdm_stg', 'DIM_TIMEPERIOD_GROUP')}}
)

SELECT
    group,
    timeperiod,
    ordinal
FROM dim_timeperiod_group