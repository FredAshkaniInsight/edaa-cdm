{{
    config(
        materialized = 'table',
    )
}}

SELECT
    Location_sk     AS Location_sk,
    Product_sk      AS Product_sk,
    Loc             AS Loc,
    DmdGroup        AS DmdGroup,
    DmdUnit         AS DmdUnit,
    FCSTDATE        AS FCSTDATE,
    STARTDATE       AS STARTDATE,
    BaseFcst        AS BaseFcst,
    FcstDDE         AS FcstDDE,
    MarketActivity  AS MarketActivity,
    FinalFcst       AS FinalFcst,
    MediaType       AS MediaType,
    MediaPriority   AS MediaPriority,
    BasePrice       AS BasePrice,
    PromoPrice      AS PromoPrice,
    CreatedDt       AS CreatedDt,
    UpdatedDt       AS UpdatedDt
FROM {{ source('lh_cdm_stg', 'BY_FCT_FcstSpecs') }}
