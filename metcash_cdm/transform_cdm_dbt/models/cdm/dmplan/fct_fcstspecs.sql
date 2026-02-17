{{ 
    config(
        materialized = 'incremental',
        incremental_strategy = 'merge',
        unique_key = ['dmdunit', 'dmdgroup', 'loc', 'fcstdate', 'startdate', 'createddt']
    ) 
}}

WITH source_cte AS (

    SELECT *
    FROM {{ source('lh_cdm_stg', 'BY_FCT_FcstSpecs') }}
    WHERE UpdatedDt > (SELECT COALESCE(MAX(updateddt), '1900-01-01') FROM {{ this }})

),

deduped AS (

    SELECT
        MAX_BY(
            struct(
                Location_sk,
                Product_sk,
                Loc,
                DmdGroup,
                DmdUnit,
                FCSTDATE,
                STARTDATE,
                BaseFcst,
                FcstDDE,
                MarketActivity,
                FinalFcst,
                MediaType,
                MediaPriority,
                BasePrice,
                PromoPrice,
                CreatedDt,
                UpdatedDt
            ),
            UpdatedDt
        ) AS row
    FROM source_cte
    GROUP BY
        DmdUnit,
        DmdGroup,
        Loc,
        FCSTDATE,
        STARTDATE,
        CreatedDt

)

SELECT
    row.Location_sk     AS location_sk,
    row.Product_sk      AS product_sk,
    row.Loc             AS loc,
    row.DmdGroup        AS dmdgroup,
    row.DmdUnit         AS dmdunit,
    row.FCSTDATE        AS fcstdate,
    row.STARTDATE       AS startdate,
    row.BaseFcst        AS basefcst,
    row.FcstDDE         AS fcstdde,
    row.MarketActivity  AS marketactivity,
    row.FinalFcst       AS finalfcst,
    row.MediaType       AS mediatype,
    row.MediaPriority   AS mediapriority,
    row.BasePrice       AS baseprice,
    row.PromoPrice      AS promoprice,
    row.CreatedDt       AS createddt,
    row.UpdatedDt       AS updateddt
FROM deduped