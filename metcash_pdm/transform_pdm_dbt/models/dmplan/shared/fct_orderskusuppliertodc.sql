WITH b AS (
    SELECT L1.*,
    CASE 
        WHEN [RawSystemSoq] + [UserSoqOverride] + [Soq] = 0 
            THEN 'NOT REQUIRED'
        WHEN [RawSystemSoq] = 0 AND [UserSoqOverride] = 0 AND [Soq] > 0 
            THEN 'BUILT TO MOQ'
		WHEN [ApprovalStatus] = 1 
            THEN 'SOQ NOT ORDER'
        WHEN [RawSystemSoq] > 0 AND ([UserSoqOverride] = [Soq] OR [UserSoqOverride] > 0) 
            THEN 'SOQ CHANGED'
        ELSE 'NO CHANGE' 
    END AS SOQ_Changes
    FROM {{ source('lh_cdm_dmplan', 'fct_orderskusuppliertodc') }} AS L1
)
SELECT
    b.Location_sk                                               AS Location_sk,
    b.Product_sk                                                AS Product_sk,
    b.Supplier_sk                                               AS Supplier_sk,
    b.LoadID                                                   AS LoadId,
    b.Item                                                      AS Item,
    b.Descr                                                     AS Descr,
    b.Loc                                                       AS Loc,
    b.Source                                                    AS Source,
    b.FwdBuyDate                                                AS FwdBuyDate,
    b.FwdBuyDur                                                 AS FwdBuyDur,
    b.FwdBuyQty                                                 AS FwdBuyQty,
    b.RawSystemSoq                                              AS [System Soq], 
    b.RoundedSystemSoq                                          AS [RoundedSystemSoq],
    b.UserSoqOverride                                           AS [User Soq Override],
    b.Soq                                                       AS Soq,
    (b.[UserSoqOverride] - b.[RawSystemSoq])                    AS [Soq Change QTY],
    b.SoqCovDur                                                 AS [Soq Cov Dur],
    b.OrderPlaceDate                                            AS [Order Place Date],
    b.DeliveryDate                                              AS [Delivery Date],
    b.ApprovalStatus                                            AS [Approval Status],
    b.CreateDate                                                AS [CreateDate],
    b.DueStatus                                                 AS DUESTATUS,
    b.SOQ_Changes                                               AS SOQ_Changes,
    (
    CASE 
        WHEN b.SOQ_Changes = 'SOQ CHANGED' 
            THEN 1 
        ELSE 0 
    END) +
    (
    CASE 
        WHEN b.ApprovalStatus = 1 AND b.SOQ_Changes = 'NO CHANGE' 
            THEN 1 
        ELSE 0 
    END) +
    (
    CASE 
        WHEN b.SOQ_Changes = 'SOQ NOT ORDER' 
            THEN 1 
        ELSE 0 
    END)                                                                AS Change_Made

FROM b
