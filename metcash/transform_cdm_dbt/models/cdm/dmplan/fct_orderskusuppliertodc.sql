{{
    config(
        materialized = 'table',
    )
}}

SELECT
    Location_sk      AS Location_sk,
    Product_sk       AS Product_sk,
    Supplier_sk      AS Supplier_sk,
    LoadID           AS LoadID,
    Item             AS Item,
    Descr            AS Descr,
    Loc              AS Loc,
    Source           AS Source,
    FwdBuyDate       AS FwdBuyDate,
    FwdBuyDur        AS FwdBuyDur,
    FwdBuyQty        AS FwdBuyQty,
    RawSystemSoq     AS RawSystemSoq,
    RoundedSystemSoq AS RoundedSystemSoq,
    UserSoqOverride  AS UserSoqOverride,
    Soq              AS Soq,
    SoqCovDur        AS SoqCovDur,
    OrderPlaceDate   AS OrderPlaceDate,
    DeliveryDate     AS DeliveryDate,
    ApprovalStatus   AS ApprovalStatus,
    CREATEDATE       AS CreateDate,
    DUESTATUS        AS DueStatus,
    CreatedDt        AS CreatedDt,
    UpdatedDt        AS UpdatedDt
FROM {{ source('lh_cdm_stg', 'BY_FCT_OrderSkuSupplierToDC') }}
