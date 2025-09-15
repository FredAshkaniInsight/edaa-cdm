{{
    config(
        materialized = 'table',
    )
}}


SELECT
    MediaPriority                 AS MediaPriority,
    MediaType                     AS MediaType,
    MediaTypeDesc                 AS MediaTypeDesc,
    CreatedDt                     AS CreatedDt


FROM {{ source('lh_cdm_stg', 'BY_MediaType')}}  
