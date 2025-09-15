{{
    config(
        materialized = 'table',
    )
}}

SELECT
    Product_sk         AS Product_sk,
    Location_sk        AS Location_sk,
    Source_SK          AS Source_SK,
    ProcessDate        AS ProcessDate,
    Product            AS Product,
    Source             AS Source,
    Dest               AS Dest,
    OrderSchedule      AS OrderSchedule,
    TransMode          AS TransMode,
    MajorShipQty       AS MajorShipQty,
    MinorShipQty       AS MinorShipQty,
    SplitQty           AS SplitQty,
    RoundingFactor     AS RoundingFactor,
    ConvenientShipQty  AS ConvenientShipQty,
    ConvenientAdjUpPct AS ConvenientAdjUpPct,
    UseLookAheadSw     AS UseLookAheadSw,
    LoadDur            AS LoadDur,
    TransLeadTime      AS TransLeadTime,
    UnloadDur          AS UnloadDur,
    PullForwardDur     AS PullForwardDur,
    OrderGroup         AS OrderGroup,
    OrderGroupMember   AS OrderGroupMember,
    ShipCal            AS ShipCal,
    ArrivCal           AS ArrivCal,
    TransCal           AS TransCal,
    Sourcing           AS Sourcing,
    Eff                AS Eff,
    Disc               AS Disc,
    UDC_PlannerID      AS UDC_PlannerID,
    UDC_ManagerID      AS UDC_ManagerID,
    AutoApprovalSw     AS AutoApprovalSw,
    CreatedDt          AS CreatedDt,
    UpdatedDt          AS UpdatedDt
FROM {{ source('lh_cdm_stg', 'BY_FCT_SourcingSpecifications') }}
