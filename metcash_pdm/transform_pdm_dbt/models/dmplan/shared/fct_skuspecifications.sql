SELECT
    product_sk                                                          AS Product_sk,
    location_sk                                                         AS Location_sk,
    processdate                                                         AS ProcessDate,
    loc                                                                 AS Loc,
    item                                                                AS Item,
    discdate                                                            AS DiscDate,
    effdate                                                             AS EffDate,
    plannerid                                                           AS PlannerID,
    managerid                                                           AS ManagerID,
    newlineind                                                          AS NewLineInd,
    planconfirmstart                                                    AS PlanConfirmStart,
    planconfirmend                                                      AS PlanConfirmEnd,
    planconfirmreasoncode                                               AS PlanConfirmReasonCode,
    createddt                                                           AS CreatedDt,
    updateddt                                                           AS UpdatedDt,
    DATEDIFF(
        DAY, 
        CONVERT(DATE, CONVERT(VARCHAR(8), [planconfirmstart])), 
        CONVERT(DATE, CONVERT(VARCHAR(8), [planconfirmend]))
    )                                                                   AS PlanConfirm_Days,
    DATEDIFF(
        WEEK, 
        CONVERT(DATE, CONVERT(VARCHAR(8), [planconfirmstart])), 
        CONVERT(DATE, CONVERT(VARCHAR(8), [planconfirmend]))
    )                                                                   AS PlanConfirm_Weeks
    
FROM {{ source('lh_cdm_dmplan', 'fct_skuspecifications') }}
