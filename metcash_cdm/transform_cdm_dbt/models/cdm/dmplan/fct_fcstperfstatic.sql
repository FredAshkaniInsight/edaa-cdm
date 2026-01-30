{{
    config(
        materialized = 'incremental',
        incremental_strategy = 'merge',
        unique_key = ['dmdunit', 'dmdgroup', 'loc', 'model', 'fcstdate', 'startdate', 'dur','mediatype','createddt', 'updateddt']
    )
}}
SELECT
    Product_sk       AS product_sk,
    Location_sk      AS location_sk,
    DMDUNIT          AS dmdunit,
    DMDGROUP         AS dmdgroup,
    LOC              AS loc,
    Model            AS model,
    FCSTDate         AS fcstdate,
    StartDate        AS startdate,
    Dur              AS dur,
    Lag              AS lag,
    BaseFcst         AS basefcst,
    TotHist          AS tothist,
    TotFcst          AS totfcst,
    MarketActivity   AS marketactivity,
    DataDrivenEvents AS datadrivenevents,
    MediaType        AS mediatype,
    MediaPriority    AS mediapriority,
    BasePrice        AS baseprice,
    PromoPrice       AS promoprice,
    OOSFlag          AS oosflag,
    NewLineInd       AS newlineind,
    CreatedDt        AS createddt,
    UpdatedDt        AS updateddt
FROM {{ source('lh_cdm_stg', 'BY_FCT_FcstPerfStatic') }}
WHERE UpdatedDt > (SELECT COALESCE(MAX(updateddt), '1900-01-01') FROM {{ this }})
