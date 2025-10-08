{{
    config(
        materialized = 'incremental',
        incremental_strategy = 'merge',
        unique_key = ['loadid', 'item', 'source', 'dest', 'createdate']
    )
}}

SELECT
    Product_sk         AS product_sk,
    Source_Location_sk AS source_location_sk,
    Dest_Location_sk   AS dest_location_sk,
    LoadId             AS loadid,
    Item               AS item,
    Descr              AS descr,
    Source             AS source,
    Dest               AS dest,
    SchedShipDate      AS schedshipdate,
    SchedArrivDate     AS schedarrivdate,
    ShipDate           AS shipdate,
    ArrivDate          AS arrivdate,
    Qty                AS qty,
    MustGoQty          AS mustgoqty,
    ApprovalStatus     AS approvalstatus,
    Exported           AS exported,
    CreateDate         AS createdate,
    CreatedDt          AS createddt,
    UpdatedDt          AS updateddt
FROM {{ source('lh_cdm_stg', 'BY_FCT_OrderSkuDCToDC') }}
