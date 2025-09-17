WITH b AS (
    SELECT L1.*,
    CASE 
        WHEN ([MustGoQty] - [Qty]) <> 0 
            THEN 'SOQ CHANGED' 
        ELSE 'NO CHANGE' 
    END AS SOQ_Changes
    FROM {{ source('lh_cdm_dmplan', 'fct_orderskudctodc') }} AS L1
)
SELECT DISTINCT
    b.Product_sk                                                    AS Product_sk,
    b.Source_Location_sk                                            AS Source_Location_sk,
    b.Dest_Location_sk                                              AS Dest_Location_sk,
    b.LoadId                                                        AS LoadId,
    b.Item                                                          AS Item,
    b.Descr                                                         AS Descr,
    b.Source                                                        AS Source,
    b.Dest                                                          AS Dest,
    b.SchedShipDate                                                 AS SchedShipDate,
    b.SchedArrivDate                                                AS SchedArrivDate,
    b.ShipDate                                                      AS ShipDate,
    b.ArrivDate                                                     AS ArrivDate,
    b.Qty                                                           AS Qty,
    b.MustGoQty                                                     AS MustGoQty,
    b.ApprovalStatus                                                AS ApprovalStatus,
    b.Exported                                                      AS Exported,
    b.CreateDate                                                    AS CreateDate,
    b.SOQ_Changes                                                   AS SOQ_Changes,
    (b.MustGoQty - b.Qty)                                           AS DC_Transfer_Qty_Change,
    (
    CASE 
        WHEN b.SOQ_Changes = 'SOQ CHANGED' 
            THEN 1 
        ELSE 0 
    END
    ) + 
    (
    CASE 
        WHEN b.ApprovalStatus = 1 AND b.SOQ_Changes = 'NO CHANGE' 
            THEN 1 
        ELSE 0 
    END
    )                                                                AS Change_Made

FROM b
