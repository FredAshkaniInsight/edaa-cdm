{{
    config(
        materialized = 'table',
    )
}}

SELECT
    Product_sk       AS Product_sk,
    Location_sk      AS Location_sk,
    DMDUNIT          AS DmdUnit,
    DMDGROUP         AS DmdGroup,
    LOC              AS Loc,
    Model            AS Model,
    FCSTDate         AS FCSTDate,
    StartDate        AS StartDate,
    Dur              AS Dur,
    Lag              AS Lag,
    BaseFcst         AS BaseFcst,
    TotHist          AS TotHist,
    TotFcst          AS TotFcst,
    MarketActivity   AS MarketActivity,
    DataDrivenEvents AS DataDrivenEvents,
    MediaType        AS MediaType,
    MediaPriority    AS MediaPriority,
    BasePrice        AS BasePrice,
    PromoPrice       AS PromoPrice,
    OOSFlag          AS OOSFlag,
    NewLineInd       AS NewLineInd,
    CreatedDt        AS CreatedDt,
    UpdatedDt        AS UpdatedDt
FROM {{ source('lh_cdm_stg', 'BY_FCT_FcstPerfStatic') }}
