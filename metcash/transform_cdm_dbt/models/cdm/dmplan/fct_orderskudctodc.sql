{{
    config(
        materialized = 'table',
    )
}}

SELECT
    Product_sk         AS Product_sk,
    Source_Location_sk AS Source_Location_sk,
    Dest_Location_sk   AS Dest_Location_sk,
    LoadId             AS LoadId,
    Item               AS Item,
    Descr              AS Descr,
    Source             AS Source,
    Dest               AS Dest,
    SchedShipDate      AS SchedShipDate,
    SchedArrivDate     AS SchedArrivDate,
    ShipDate           AS ShipDate,
    ArrivDate          AS ArrivDate,
    Qty                AS Qty,
    MustGoQty          AS MustGoQty,
    ApprovalStatus     AS ApprovalStatus,
    Exported           AS Exported,
    CreateDate         AS CreateDate,
    CreatedDt          AS CreatedDt,
    UpdatedDt          AS UpdatedDt
FROM {{ source('lh_cdm_stg', 'BY_FCT_OrderSkuDCToDC') }}
