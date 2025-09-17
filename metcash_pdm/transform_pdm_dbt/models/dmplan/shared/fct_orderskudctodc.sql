WITH b AS (
    SELECT L1.*,
    CASE 
        WHEN ([mustgoqty] - [qty]) <> 0 
            THEN 'SOQ CHANGED' 
        ELSE 'NO CHANGE' 
    END AS SOQ_Changes
    FROM {{ source('lh_cdm_dmplan', 'fct_orderskudctodc') }} AS L1
)
SELECT DISTINCT
    b.product_sk                                                    AS Product_sk,
    b.source_location_sk                                            AS Source_Location_sk,
    b.dest_location_sk                                              AS Dest_Location_sk,
    b.loadid                                                        AS LoadId,
    b.item                                                          AS Item,
    b.descr                                                         AS Descr,
    b.source                                                        AS Source,
    b.dest                                                          AS Dest,
    b.schedshipdate                                                 AS SchedShipDate,
    b.schedarrivdate                                                AS SchedArrivDate,
    b.shipdate                                                      AS ShipDate,
    b.arrivdate                                                     AS ArrivDate,
    b.qty                                                           AS Qty,
    b.mustgoqty                                                     AS MustGoQty,
    b.approvalstatus                                                AS ApprovalStatus,
    b.exported                                                      AS Exported,
    b.createdate                                                    AS CreateDate,
    b.SOQ_Changes                                                   AS SOQ_Changes,
    (b.mustgoqty - b.qty)                                           AS DC_Transfer_Qty_Change,
    (
    CASE 
        WHEN b.SOQ_Changes = 'SOQ CHANGED' 
            THEN 1 
        ELSE 0 
    END
    ) + 
    (
    CASE 
        WHEN b.approvalstatus = 1 AND b.SOQ_Changes = 'NO CHANGE' 
            THEN 1 
        ELSE 0 
    END
    )                                                                AS Change_Made

FROM b
