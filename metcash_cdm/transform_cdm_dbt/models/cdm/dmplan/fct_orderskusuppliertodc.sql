{{
    config(
        materialized = 'incremental',
        incremental_strategy = 'merge',
        unique_key = ['loadid', 'item', 'source', 'loc', 'createdate']
    )
}}
SELECT
    Location_sk      AS location_sk,
    Product_sk       AS product_sk,
    Supplier_sk      AS supplier_sk,
    LoadID           AS loadid,
    Item             AS item,
    Descr            AS descr,
    Loc              AS loc,
    Source           AS source,
    FwdBuyDate       AS fwdbuydate,
    FwdBuyDur        AS fwdbuydur,
    FwdBuyQty        AS fwdbuyqty,
    RawSystemSoq     AS rawsystemsoq,
    RoundedSystemSoq AS roundedsystemsoq,
    UserSoqOverride  AS usersoqoverride,
    Soq              AS soq,
    SoqCovDur        AS soqcovdur,
    OrderPlaceDate   AS orderplacedate,
    DeliveryDate     AS deliverydate,
    ApprovalStatus   AS approvalstatus,
    CREATEDATE       AS createdate,
    DUESTATUS        AS duestatus,
    CreatedDt        AS createddt,
    UpdatedDt        AS updateddt
FROM {{ source('lh_cdm_stg', 'BY_FCT_OrderSkuSupplierToDC') }}
