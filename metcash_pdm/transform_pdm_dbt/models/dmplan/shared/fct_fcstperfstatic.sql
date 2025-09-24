WITH base AS (
  SELECT
    product_sk                                                                    AS Product_sk,
    location_sk                                                                   AS Location_sk,
    dmdunit                                                                       AS DmdUnit,
    dmdgroup                                                                      AS DmdGroup,
    loc                                                                           AS LOC,
    model                                                                         AS Model,
    CAST(ROUND([fcstdate],2) AS INT)                                              AS FCSTDate,
    CAST(ROUND([startdate],2) AS INT)                                             AS StartDate,
    dur                                                                           AS Dur,
    lag                                                                           AS Lag,
    CAST(ROUND([basefcst], 2) AS DECIMAL (18, 2))                                 AS BaseFcst,
    CAST(ROUND([tothist], 2) AS DECIMAL (18, 2))                                  AS TotHist,
    CAST(ROUND([totfcst], 2) AS DECIMAL (18, 2))                                  AS TotFcst,
    CAST(ROUND([marketactivity], 2) AS DECIMAL (18, 2))                           AS MarketActivity,
    CAST(ROUND([datadrivenevents], 2) AS DECIMAL (18, 2))                         AS DataDrivenEvents,
    mediatype                                                                     AS MediaType,
    mediapriority                                                                 AS MediaPriority,
    baseprice                                                                     AS BasePrice,
    promoprice                                                                    AS PromoPrice,
    oosflag                                                                       AS OOSFlag,
    newlineind                                                                    AS NewLineInd,
    createddt                                                                     AS CreatedDt,
    updateddt                                                                     AS UpdatedDt,
    CASE 
      WHEN mediatype IS NULL OR mediatype = '' 
        THEN 'N' 
        ELSE 'Y' 
    END                                                                           AS [PROMO IND],
    CASE 
      WHEN marketactivity = 0 
        THEN 'N' 
        ELSE 'Y' 
    END                                                                           AS [Planner Adj IND],
    CASE 
      WHEN newlineind IS NULL OR newlineind = 0 
        THEN 'N' 
        ELSE 'Y' 
    END                                                                           AS [New Line Ind],

    CAST(ROUND([totfcst] - [marketactivity], 2) AS DECIMAL (18, 2))               AS [System Forecast],
    CAST(ROUND(ABS([totfcst] - [tothist]), 2) AS DECIMAL (18, 2))                 AS [Final Forecast AD],

    dur                                                                           AS DURATION
  FROM {{ source('lh_cdm_dmplan', 'fct_fcstperfstatic') }}
)
SELECT 
  b.*,
  CAST(CASE WHEN b.[PROMO IND] = 'N' THEN ABS(b.[System Forecast] - b.[TotHist]) ELSE 0 END AS DECIMAL(18,2))       AS [Nonpromo forecast AD],
  CAST(CASE WHEN b.[PROMO IND] = 'Y' THEN ABS(b.[System Forecast] - b.[TotHist]) ELSE 0 END AS DECIMAL(18,2))       AS [PROMO AD],
  CASE WHEN b.[PROMO IND] = 'N' THEN b.[TotHist] ELSE 0 END                                                         AS [NONPROMO Sales],
  CASE WHEN b.[PROMO IND] = 'Y' THEN b.[TotHist] ELSE 0 END                                                         AS [PROMO Sales],
  CASE WHEN b.[Planner Adj IND] = 'N' THEN 0 ELSE b.[TotHist] END                                                   AS [Planner Sales],
  CAST(CASE WHEN b.[Planner Adj IND] = 'N' THEN 0 ELSE ABS(b.[TotFcst] - b.[TotHist]) END AS DECIMAL(18,2))         AS [Planner AD]
FROM base b;