WITH base AS (
  SELECT
    Product_sk                                                                    AS Product_sk,
    Location_sk                                                                   AS Location_sk,
    DmdUnit                                                                       AS DmdUnit,
    DmdGroup                                                                      AS DmdGroup,
    Loc                                                                           AS LOC,
    Model                                                                         AS Model,
    CAST(ROUND([FCSTDate],2) AS INT)                                              AS FCSTDate,
    CAST(ROUND([StartDate],2) AS INT)                                             AS StartDate,
    Dur                                                                           AS Dur,
    Lag                                                                           AS Lag,
    CAST(ROUND([BaseFcst], 2) AS DECIMAL (18, 2))                                 AS BaseFcst,
    CAST(ROUND([TotHist], 2) AS DECIMAL (18, 2))                                  AS TotHist,
    CAST(ROUND([TotFcst], 2) AS DECIMAL (18, 2))                                  AS TotFcst,
    CAST(ROUND([MarketActivity], 2) AS DECIMAL (18, 2))                           AS MarketActivity,
    CAST(ROUND([DataDrivenEvents], 2) AS DECIMAL (18, 2))                         AS DataDrivenEvents,
    MediaType                                                                     AS MediaType,
    MediaPriority                                                                 AS MediaPriority,
    BasePrice                                                                     AS BasePrice,
    PromoPrice                                                                    AS PromoPrice,
    OOSFlag                                                                       AS OOSFlag,
    NewLineInd                                                                    AS NewLineInd,
    CreatedDt                                                                     AS CreatedDt,
    UpdatedDt                                                                     AS UpdatedDt,
    CASE 
      WHEN MediaType IS NULL OR MediaType = '' 
        THEN 'N' 
        ELSE 'Y' 
    END                                                                           AS [PROMO IND],
    CASE 
      WHEN MarketActivity = 0 
        THEN 'N' 
        ELSE 'Y' 
    END                                                                           AS [Planner Adj IND],
    CASE 
      WHEN NewLineInd IS NULL OR NewLineInd = 0 
        THEN 'N' 
        ELSE 'Y' 
    END                                                                           AS [New Line Ind],

    CAST(ROUND([TotFcst] - [MarketActivity], 2) AS DECIMAL (18, 2))               AS [System Forecast],
    CAST(ROUND(ABS([TotFcst] - [TotHist]), 2) AS DECIMAL (18, 2))                 AS [Final Forecast AD],

    Dur                                                                           AS DURATION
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