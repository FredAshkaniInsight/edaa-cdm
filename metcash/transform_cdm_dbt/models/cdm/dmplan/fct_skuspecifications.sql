{{
    config(
        materialized = 'incremental',
        incremental_strategy = 'merge',
        unique_key = ['item', 'loc', 'processdate', 'updateddt']
    )
}}
SELECT
    Product_sk            AS product_sk,
    Location_sk           AS location_sk,
    ProcessDate           AS processdate,
    Loc                   AS loc,
    Item                  AS item,
    DiscDate              AS discdate,
    EffDate               AS effdate,
    PlannerID             AS plannerid,
    ManagerID             AS managerid,
    NewLineInd            AS newlineind,
    PlanConfirmStart      AS planconfirmstart,
    PlanConfirmEnd        AS planconfirmend,
    PlanConfirmReasonCode AS planconfirmreasoncode,
    CreatedDt             AS createddt,
    UpdatedDt             AS updateddt
FROM {{ source('lh_cdm_stg', 'BY_FCT_SkuSpecifications') }}
