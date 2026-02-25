{{
    config(
        materialized = 'incremental',
        incremental_strategy = 'merge',
        unique_key = ['item', 'loc', 'processdate', 'updateddt']
    )
}}

WITH source_cte AS (

    SELECT *
    FROM {{ source('lh_cdm_stg', 'BY_FCT_SkuSpecifications') }}
    WHERE UpdatedDt > (
        SELECT COALESCE(MAX(updateddt), '1900-01-01')
        FROM {{ this }}
    )

),

deduped AS (

    SELECT
        MAX_BY(
            struct(
                Product_sk,
                Location_sk,
                ProcessDate,
                Loc,
                Item,
                DiscDate,
                EffDate,
                PlannerID,
                ManagerID,
                NewLineInd,
                PlanConfirmStart,
                PlanConfirmEnd,
                PlanConfirmReasonCode,
                CreatedDt,
                UpdatedDt
            ),
            UpdatedDt
        ) AS row
    FROM source_cte
    GROUP BY
        Item,
        Loc,
        ProcessDate,
        UpdatedDt

)

SELECT
    row.Product_sk            AS product_sk,
    row.Location_sk           AS location_sk,
    row.ProcessDate           AS processdate,
    row.Loc                   AS loc,
    row.Item                  AS item,
    row.DiscDate              AS discdate,
    row.EffDate               AS effdate,
    row.PlannerID             AS plannerid,
    row.ManagerID             AS managerid,
    row.NewLineInd            AS newlineind,
    row.PlanConfirmStart      AS planconfirmstart,
    row.PlanConfirmEnd        AS planconfirmend,
    row.PlanConfirmReasonCode AS planconfirmreasoncode,
    row.CreatedDt             AS createddt,
    row.UpdatedDt             AS updateddt
FROM deduped