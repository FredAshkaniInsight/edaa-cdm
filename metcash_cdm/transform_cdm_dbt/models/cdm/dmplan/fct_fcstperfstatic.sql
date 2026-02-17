{{
    config(
        materialized = 'incremental',
        incremental_strategy = 'merge',
        unique_key = ['dmdunit', 'dmdgroup', 'loc', 'model', 'fcstdate', 'startdate']
    )
}}

WITH source_cte AS (

    SELECT *
    FROM {{ source('lh_cdm_stg', 'BY_FCT_FcstPerfStatic') }}
    WHERE UpdatedDt > (
        SELECT COALESCE(MAX(updateddt), '1900-01-01')
        FROM {{ this }}
    )

),

deduped AS (

    SELECT
        MAX_BY(
            struct(
                Product_sk,
                Location_sk,
                DMDUNIT,
                DMDGROUP,
                LOC,
                Model,
                FCSTDate,
                StartDate,
                Dur,
                Lag,
                BaseFcst,
                TotHist,
                TotFcst,
                MarketActivity,
                DataDrivenEvents,
                MediaType,
                MediaPriority,
                BasePrice,
                PromoPrice,
                OOSFlag,
                NewLineInd,
                CreatedDt,
                UpdatedDt
            ),
            UpdatedDt
        ) AS row
    FROM source_cte
    GROUP BY
        DMDUNIT,
        DMDGROUP,
        LOC,
        Model,
        FCSTDate,
        StartDate

)

SELECT
    row.Product_sk       AS product_sk,
    row.Location_sk      AS location_sk,
    row.DMDUNIT          AS dmdunit,
    row.DMDGROUP         AS dmdgroup,
    row.LOC              AS loc,
    row.Model            AS model,
    row.FCSTDate         AS fcstdate,
    row.StartDate        AS startdate,
    row.Dur              AS dur,
    row.Lag              AS lag,
    row.BaseFcst         AS basefcst,
    row.TotHist          AS tothist,
    row.TotFcst          AS totfcst,
    row.MarketActivity   AS marketactivity,
    row.DataDrivenEvents AS datadrivenevents,
    row.MediaType        AS mediatype,
    row.MediaPriority    AS mediapriority,
    row.BasePrice        AS baseprice,
    row.PromoPrice       AS promoprice,
    row.OOSFlag          AS oosflag,
    row.NewLineInd       AS newlineind,
    row.CreatedDt        AS createddt,
    row.UpdatedDt        AS updateddt
FROM deduped