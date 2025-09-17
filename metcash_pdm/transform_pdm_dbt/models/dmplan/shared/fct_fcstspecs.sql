SELECT
    location_sk                                                                                                                     AS Location_sk,
    product_sk                                                                                                                      AS Product_sk,
    loc                                                                                                                             AS LOC,
    dmdgroup                                                                                                                        AS DmdGroup,
    dmdunit                                                                                                                         AS DmdUnit,
    fcstdate                                                                                                                        AS FCSTDATE,
    startdate                                                                                                                       AS STARTDATE,
    basefcst                                                                                                                        AS BaseFcst,
    fcstdde                                                                                                                         AS FcstDDE,
    marketactivity                                                                                                                  AS MarketActivity,
    finalfcst                                                                                                                       AS FinalFcst,
    mediatype                                                                                                                       AS MediaType,
    mediapriority                                                                                                                   AS MediaPriority,
    baseprice                                                                                                                       AS BasePrice,
    promoprice                                                                                                                      AS PromoPrice,
    createddt                                                                                                                       AS CreatedDt,
    updateddt                                                                                                                       AS UpdatedDt,
    DATEDIFF(DAY, CONVERT(DATE, CONVERT(VARCHAR(8), [fcstdate])), CONVERT(DATE, CONVERT(VARCHAR(8), [startdate])))                  AS Lead_Days,
    DATEDIFF(WEEK, CONVERT(DATE, CONVERT(VARCHAR(8), [fcstdate])), CONVERT(DATE, CONVERT(VARCHAR(8), [startdate]))) + 1             AS Lead_Weeks

FROM {{ source('lh_cdm_dmplan', 'fct_fcstspecs') }}

