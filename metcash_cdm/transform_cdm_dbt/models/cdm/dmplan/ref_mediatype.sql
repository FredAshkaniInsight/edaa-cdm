{{
    config(
        materialized = 'table',
    )
}}


SELECT
    MediaPriority                 AS mediapriority,
    MediaType                     AS mediatype,
    MediaTypeDesc                 AS mediatypedesc,
    CreatedDt                     AS createddt


FROM {{ source('lh_cdm_stg', 'BY_MediaType')}}  
