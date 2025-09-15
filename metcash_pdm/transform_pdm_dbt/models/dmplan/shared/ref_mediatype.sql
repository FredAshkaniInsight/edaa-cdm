SELECT
    MediaPriority                 AS MediaPriority,
    MediaType                     AS MediaType,
    MediaTypeDesc                 AS MediaTypeDesc,
    CreatedDt                     AS CreatedDt


FROM {{ source('lh_cdm_dmplan', 'ref_mediatype')}}  