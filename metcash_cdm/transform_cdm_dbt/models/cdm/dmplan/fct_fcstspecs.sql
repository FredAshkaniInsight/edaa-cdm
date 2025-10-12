{{
    config(
        materialized = 'incremental',
        incremental_strategy = 'merge',
        unique_key = ['dmdunit', 'dmdgroup', 'loc', 'fcstdate', 'startdate', 'createddt']
    )
}}

SELECT
    Location_sk     AS location_sk,
    Product_sk      AS product_sk,
    Loc             AS loc,
    DmdGroup        AS dmdgroup,
    DmdUnit         AS dmdunit,
    FCSTDATE        AS fcstdate,
    STARTDATE       AS startdate,
    BaseFcst        AS basefcst,
    FcstDDE         AS fcstdde,
    MarketActivity  AS marketactivity,
    FinalFcst       AS finalfcst,
    MediaType       AS mediatype,
    MediaPriority   AS mediapriority,
    BasePrice       AS baseprice,
    PromoPrice      AS promoprice,
    CreatedDt       AS createddt,
    UpdatedDt       AS updateddt
FROM {{ source('lh_cdm_stg', 'BY_FCT_FcstSpecs') }}
WHERE UpdatedDt > (SELECT COALESCE(MAX(updateddt), '1900-01-01') FROM {{ this }})
