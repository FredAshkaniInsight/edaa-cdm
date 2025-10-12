{{
    config(
        materialized = 'incremental',
        incremental_strategy = 'merge',
        unique_key = ['item', 'loc', 'startdate', 'processdate', 'updateddt']
    )
}}

SELECT
    Location_sk       AS location_sk,
    Product_sk        AS product_sk,
    Source_SK         AS source_sk,
    ITEM              AS item,
    LOC               AS loc,
    Source            AS source,
    StartDate         AS startdate,
    Dur               AS dur,
    ProcessDate       AS processdate,
    TotDmd            AS totdmd,
    IgnoreDmd         AS ignoredmd,
    NonFcstCustOrders AS nonfcstcustorders,
    FcstCustOrders    AS fcstcustorders,
    AdjAllocTotFcst   AS adjalloctotfcst,
    CommitIntransOut  AS commitintransout,
    TotShip           AS totship,
    SOQ               AS soq,
    TotSupply         AS totsupply,
    SchedRcpts        AS schedrcpts,
    ActualIntransIn   AS actualintransin,
    CommitIntransIn   AS commitintransin,
    PlanArriv         AS planarriv,
    StatSS            AS statss,
    PresentationQty   AS presentationqty,
    DisplayQty        AS displayqty,
    IncMinCovDur      AS incmincovdur,
    SS                AS ss,
    ProjAvail         AS projavail,
    CovDur            AS covdur,
    ProjOH            AS projoh,
    UnUseOH           AS unuseoh,
    ExpOH             AS expoh,
    CreatedDt         AS createddt,
    UpdatedDt         AS updateddt
FROM {{ source('lh_cdm_stg', 'BY_FCT_SkuProjections_Weekly') }}
WHERE UpdatedDt > (SELECT COALESCE(MAX(updateddt), '1900-01-01') FROM {{ this }})
