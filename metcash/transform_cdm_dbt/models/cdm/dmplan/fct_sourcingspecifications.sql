{{
    config(
        materialized = 'incremental',
        incremental_strategy = 'merge',
        unique_key = ['processdate', 'product', 'source', 'dest', 'createddt']
    )
}}

SELECT
    Product_sk         AS product_sk,
    Location_sk        AS location_sk,
    Source_SK          AS source_sk,
    ProcessDate        AS processdate,
    Product            AS product,
    Source             AS source,
    Dest               AS dest,
    OrderSchedule      AS orderschedule,
    TransMode          AS transmode,
    MajorShipQty       AS majorshipqty,
    MinorShipQty       AS minorshipqty,
    SplitQty           AS splitqty,
    RoundingFactor     AS roundingfactor,
    ConvenientShipQty  AS convenientshipqty,
    ConvenientAdjUpPct AS convenientadjuppct,
    UseLookAheadSw     AS uselookaheadsw,
    LoadDur            AS loaddur,
    TransLeadTime      AS transleadtime,
    UnloadDur          AS unloaddur,
    PullForwardDur     AS pullforwarddur,
    OrderGroup         AS ordergroup,
    OrderGroupMember   AS ordergroupmember,
    ShipCal            AS shipcal,
    ArrivCal           AS arrivcal,
    TransCal           AS transcal,
    Sourcing           AS sourcing,
    Eff                AS eff,
    Disc               AS disc,
    UDC_PlannerID      AS udc_plannerid,
    UDC_ManagerID      AS udc_managerid,
    AutoApprovalSw     AS autoapprovalsw,
    CreatedDt          AS createddt,
    UpdatedDt          AS updateddt
FROM {{ source('lh_cdm_stg', 'BY_FCT_SourcingSpecifications') }}
