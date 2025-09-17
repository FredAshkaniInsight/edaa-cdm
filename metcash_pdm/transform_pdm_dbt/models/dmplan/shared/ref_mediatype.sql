SELECT
    mediapriority                 AS MediaPriority,
    mediatype                     AS MediaType,
    mediatypedesc                 AS MediaTypeDesc,
    createddt                     AS CreatedDt


FROM {{ source('lh_cdm_dmplan', 'ref_mediatype')}}  