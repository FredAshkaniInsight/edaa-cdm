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
    b.location_sk                                               AS Location_sk,
    b.product_sk                                                AS Product_sk,
    b.supplier_sk                                               AS Supplier_sk,
    b.loadid                                                   AS LoadId,
    b.item                                                      AS Item,
    b.descr                                                     AS Descr,
    b.loc                                                       AS Loc,
    b.source                                                    AS Source,
    b.fwdbuydate                                                AS FwdBuyDate,
    b.fwdbuydur                                                 AS FwdBuyDur,
    b.fwdbuyqty                                                 AS FwdBuyQty,
    b.rawsystemsoq                                              AS [System Soq], 
    b.roundedsystemsoq                                          AS [RoundedSystemSoq],
    b.usersoqoverride                                           AS [User Soq Override],
    b.soq                                                       AS Soq,
    (b.[usersoqoverride] - b.[rawsystemsoq])                    AS [Soq Change QTY],
    b.soqcovdur                                                 AS [Soq Cov Dur],
    b.orderplacedate                                            AS [Order Place Date],
    b.deliverydate                                              AS [Delivery Date],
    b.approvalstatus                                            AS [Approval Status],
    b.createdate                                                AS [CreateDate],
    b.duestatus                                                 AS DUESTATUS,
    b.SOQ_Changes                                               AS SOQ_Changes,
    (
    CASE 
        WHEN b.SOQ_Changes = 'SOQ CHANGED' 
            THEN 1 
        ELSE 0 
    END) +
    (
    CASE 
        WHEN b.approvalstatus = 1 AND b.SOQ_Changes = 'NO CHANGE' 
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
