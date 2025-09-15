{{
    config(
        materialized = 'table',
    )
}}

SELECT
    Location_sk       AS Location_sk,
    Product_sk        AS Product_sk,
    Source_SK         AS Source_SK,
    ITEM              AS Item,
    LOC               AS Loc,
    Source            AS Source,
    StartDate         AS StartDate,
    Dur               AS Dur,
    ProcessDate       AS ProcessDate,
    TotDmd            AS TotDmd,
    IgnoreDmd         AS IgnoreDmd,
    NonFcstCustOrders AS NonFcstCustOrders,
    FcstCustOrders    AS FcstCustOrders,
    AdjAllocTotFcst   AS AdjAllocTotFcst,
    CommitIntransOut  AS CommitIntransOut,
    TotShip           AS TotShip,
    SOQ               AS SOQ,
    TotSupply         AS TotSupply,
    SchedRcpts        AS SchedRcpts,
    ActualIntransIn   AS ActualIntransIn,
    CommitIntransIn   AS CommitIntransIn,
    PlanArriv         AS PlanArriv,
    StatSS            AS StatSS,
    PresentationQty   AS PresentationQty,
    DisplayQty        AS DisplayQty,
    IncMinCovDur      AS IncMinCovDur,
    SS                AS SS,
    ProjAvail         AS ProjAvail,
    CovDur            AS CovDur,
    ProjOH            AS ProjOH,
    UnUseOH           AS UnUseOH,
    ExpOH             AS ExpOH,
    CreatedDt         AS CreatedDt,
    UpdatedDt         AS UpdatedDt
FROM {{ source('lh_cdm_stg', 'BY_FCT_SkuProjections_Weekly') }}
