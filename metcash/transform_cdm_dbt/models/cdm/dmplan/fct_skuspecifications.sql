{{
    config(
        materialized = 'table',
    )
}}

SELECT
    Product_sk            AS Product_sk,
    Location_sk           AS Location_sk,
    ProcessDate           AS ProcessDate,
    Loc                   AS Loc,
    Item                  AS Item,
    DiscDate              AS DiscDate,
    EffDate               AS EffDate,
    PlannerID             AS PlannerID,
    ManagerID             AS ManagerID,
    NewLineInd            AS NewLineInd,
    PlanConfirmStart      AS PlanConfirmStart,
    PlanConfirmEnd        AS PlanConfirmEnd,
    PlanConfirmReasonCode AS PlanConfirmReasonCode,
    CreatedDt             AS CreatedDt,
    UpdatedDt             AS UpdatedDt
FROM {{ source('lh_cdm_stg', 'BY_FCT_SkuSpecifications') }}
