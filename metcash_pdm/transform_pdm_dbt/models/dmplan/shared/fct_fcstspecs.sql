SELECT
    Location_sk                                                                                                                     AS Location_sk,
    Product_sk                                                                                                                      AS Product_sk,
    Loc                                                                                                                             AS LOC,
    DmdGroup                                                                                                                        AS DmdGroup,
    DmdUnit                                                                                                                         AS DmdUnit,
    FCSTDATE                                                                                                                        AS FCSTDATE,
    STARTDATE                                                                                                                       AS STARTDATE,
    BaseFcst                                                                                                                        AS BaseFcst,
    FcstDDE                                                                                                                         AS FcstDDE,
    MarketActivity                                                                                                                  AS MarketActivity,
    FinalFcst                                                                                                                       AS FinalFcst,
    MediaType                                                                                                                       AS MediaType,
    MediaPriority                                                                                                                   AS MediaPriority,
    BasePrice                                                                                                                       AS BasePrice,
    PromoPrice                                                                                                                      AS PromoPrice,
    CreatedDt                                                                                                                       AS CreatedDt,
    UpdatedDt                                                                                                                       AS UpdatedDt,
    DATEDIFF(DAY, CONVERT(DATE, CONVERT(VARCHAR(8), [FCSTDATE])), CONVERT(DATE, CONVERT(VARCHAR(8), [STARTDATE])))                  AS Lead_Days,
    DATEDIFF(WEEK, CONVERT(DATE, CONVERT(VARCHAR(8), [FCSTDATE])), CONVERT(DATE, CONVERT(VARCHAR(8), [STARTDATE]))) + 1             AS Lead_Weeks

FROM {{ source('lh_cdm_dmplan', 'fct_fcstspecs') }}

