SELECT
    Product_sk                                                          AS Product_sk,
    Location_sk                                                         AS Location_sk,
    ProcessDate                                                         AS ProcessDate,
    Loc                                                                 AS Loc,
    Item                                                                AS Item,
    DiscDate                                                            AS DiscDate,
    EffDate                                                             AS EffDate,
    PlannerID                                                           AS PlannerID,
    ManagerID                                                           AS ManagerID,
    NewLineInd                                                          AS NewLineInd,
    PlanConfirmStart                                                    AS PlanConfirmStart,
    PlanConfirmEnd                                                      AS PlanConfirmEnd,
    PlanConfirmReasonCode                                               AS PlanConfirmReasonCode,
    CreatedDt                                                           AS CreatedDt,
    UpdatedDt                                                           AS UpdatedDt,
    DATEDIFF(
        DAY, 
        CONVERT(DATE, CONVERT(VARCHAR(8), [PlanConfirmStart])), 
        CONVERT(DATE, CONVERT(VARCHAR(8), [PlanConfirmEnd]))
    )                                                                   AS PlanConfirm_Days,
    DATEDIFF(
        WEEK, 
        CONVERT(DATE, CONVERT(VARCHAR(8), [PlanConfirmStart])), 
        CONVERT(DATE, CONVERT(VARCHAR(8), [PlanConfirmEnd]))
    )                                                                   AS PlanConfirm_Weeks
    
FROM {{ source('lh_cdm_dmplan', 'fct_skuspecifications') }}
