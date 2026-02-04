{{
    config(
        materialized='incremental',
        incremental_strategy='append',
        partition_by=['date_sk'],
        unique_key=['pk_hash_sk'],       
        pre_hook=[
            '{{ handle_unknown_dimension(
                "`lh_cdm_cmn`.`dim_location`",
                id_column="location_sk",
                id_value=-1,
                columns_list=["branch_long_nm", "created_dt", "updated_dt"],
                values_list=["\'unknown\'", "current_timestamp()", "current_timestamp()"]
            ) }}',

            '{{ handle_unknown_dimension(
                "`lh_cdm_cmn`.`dim_item`",
                id_column="item_sk",
                id_value=-1,
                columns_list=["product_cd", "created_dt", "updated_dt"],
                values_list=["\'unknown\'", "current_timestamp()", "current_timestamp()"]
            ) }}',

            '{{ handle_unknown_dimension(
                "`lh_cdm_cmn`.`dim_vendor`",
                id_column="vendor_sk",
                id_value=-1,
                columns_list=["supplier_nm", "created_dt", "updated_dt"],
                values_list=["\'unknown\'", "current_timestamp()", "current_timestamp()"]
            ) }}'
        ]       
    )
}}

WITH inventsum_cte AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'inventsum') }}
    WHERE dataareaid IN (1000, 2000)
),
metinventtable_cte AS (
    SELECT cigsleevecontents , ivts.*
      FROM {{ source('lh_sc_d365', 'metinventtable') }} m JOIN inventsum_cte ivts
        ON m.itemid = ivts.itemid
       AND m.dataareaid = ivts.dataareaid
     WHERE m.dataareaid IN (1000, 2000)
),
gupitembaseprice_cte AS (
    SELECT * ,  ROW_NUMBER() OVER (PARTITION BY itemid, accountrelation, dataareaid, pricetype ORDER BY createddatetime DESC) AS RankWithinItem
    FROM {{ source('lh_sc_d365', 'gupitembaseprice') }}
    WHERE pricetype = '2'
      AND dataareaid IN (1000, 2000)
      AND fromdate <= current_timestamp()
      AND (
            COALESCE(todate, DATE('1900-01-01')) = DATE('1900-01-01')
            OR COALESCE(todate, DATE('1900-01-01')) >= current_timestamp()
          )
),
dim_item_cte AS (
    SELECT * 
    FROM {{ ref('dim_item') }}
    WHERE active_flag = 'Y'
),
dim_location_cte AS (
    SELECT *
    FROM {{ ref('dim_location') }}
    WHERE active_flag = 'Y'
),
dim_vendor_cte AS (
    SELECT *
    FROM {{ ref('dim_vendor') }}
    WHERE active_flag = 'Y'
)

SELECT
    {{ generate_hash_key([
            'item_id',
            'invent_dim_id',
            'dataarea_id',
            'date_sk'
        ]) }} AS pk_hash_sk,
    date_sk,
    location_sk,
    item_sk,
    vendor_sk, 
    dataarea_id,
    inventlocation_id,
    inventsite_id,
    item_id,
    invent_dim_id,
    total_stock_on_hand_in_cases,
    total_stock_on_hand_in_units,
    qty_stock_on_hand_in_broken_cases,
    qty_stock_on_hand_in_cases,
    total_stock_on_hand_value,
    stock_on_order_case_qty,
    total_stock_on_order_case_value,
    total_reserved_cost_value,
    on_order_qty_in_units,
    pds_cw_on_order,
    pds_cw_physical_invent,
    pds_cw_reserv_ordered,
    reserv_ordered,
    reserv_physical,
    '' AS duty_total, -- placeholder for iteration 2
    on_order_value,
    total_sticks,
    on_order_full_case,
    on_hand_full_cases,
    -- Platform fields
    GREATEST(
        COALESCE(sink_modified_on_ivts, TIMESTAMP('1900-01-01')),
        COALESCE(sink_modified_on_gbp, TIMESTAMP('1900-01-01'))
    )                                                                 AS sink_modified_on,
    CURRENT_TIMESTAMP()                                               AS created_dt,
    CURRENT_TIMESTAMP()                                               AS updated_dt,
    {{ var('platform_created_by_default') }}                          AS created_by,
    {{ var('platform_created_by_default') }}                          AS updated_by,
    {{ var('source_system_cd_d365') }}                                AS source_system_cd,
    (COALESCE(isdelete_ivts, false) OR COALESCE(isdelete_gbp, false)) AS is_deleted

FROM (
    SELECT
        {{ generate_date_surrogate_key('current_timestamp()') }}    AS date_sk,
        COALESCE(l.location_sk, -1) AS location_sk,
        COALESCE(i.item_sk, -1) AS item_sk,
        COALESCE(v.vendor_sk, -1) AS vendor_sk,
        ivts.dataareaid                                             AS dataarea_id,
        ivts.inventlocationid                                       AS inventlocation_id,
        ivts.inventsiteid                                           AS inventsite_id,
        ivts.itemid                                                 AS item_id,
        ivts.inventdimid                                            AS invent_dim_id,
        CAST(SUM(ivts.physicalinvent) AS INT)                       AS total_stock_on_hand_in_cases,
        CAST(SUM(ivts.physicalinvent) / MAX(i.item_pack) AS DECIMAL(7,0))    AS qty_stock_on_hand_in_cases,
        CAST(SUM(ivts.onorder) / MAX(i.item_pack) AS INT) * MAX(gbp.price) AS total_stock_on_order_case_value,
        (SUM(ivts.physicalinvent) %% MAX(i.item_pack))              AS qty_stock_on_hand_in_broken_cases,
        SUM(ivts.physicalinvent)                                    AS total_stock_on_hand_in_units,
        SUM(ivts.reservphysical) / MAX(gbp.price)                   AS total_reserved_cost_value,
        SUM(ivts.physicalinvent) * MAX(gbp.price)                   AS total_stock_on_hand_value,
        CAST(SUM(ivts.onorder) / MAX(i.item_pack) AS INT)           AS stock_on_order_case_qty,
        SUM(ivts.onorder)                                           AS on_order_qty_in_units,
        SUM(ivts.pdscwonorder)                                      AS pds_cw_on_order,
        SUM(ivts.pdscwphysicalinvent)                               AS pds_cw_physical_invent,
        SUM(ivts.pdscwreservordered)                                AS pds_cw_reserv_ordered,
        SUM(ivts.reservordered)                                     AS reserv_ordered,
        SUM(ivts.reservphysical)                                    AS reserv_physical,
        MAX(ivts.sinkmodifiedon)                                    AS sink_modified_on_ivts,
        MAX(gbp.sinkmodifiedon)                                     AS sink_modified_on_gbp,
        MAX(ivts.isdelete)                                          AS isdelete_ivts,
        MAX(gbp.isdelete)                                           AS isdelete_gbp,
        SUM(ivts.onorder) * MAX(gbp.price)                          AS on_order_value,
        (SUM(ivts.physicalinvent) %% MAX(i.item_pack)) * MAX(mt.cigsleevecontents)  AS total_sticks,
        SUM(ivts.onorder) / MAX(i.item_pack)                        AS on_order_full_case,
        CAST(SUM(ivts.physicalinvent) / MAX(i.item_pack) AS INT)    AS on_hand_full_cases     
    FROM inventsum_cte ivts
    LEFT JOIN dim_item_cte i
           ON i.brch_num    = ivts.inventlocationid
          AND i.product_cd = ivts.itemid
          AND i.source_system_cd IN (1, 20)
    LEFT JOIN gupitembaseprice_cte gbp
           ON gbp.itemid = ivts.itemid
          AND gbp.accountrelation = i.buyfrom_vendor
          AND gbp.dataareaid      = ivts.dataareaid
          AND gbp.dataareaid      = i.dataareaid
          AND RankWithinItem =1 -- Multiple records found with same createddate timestamp or same price with different createddate timestamps
    LEFT JOIN metinventtable_cte mt
           ON ivts.inventsiteid   = mt.inventsiteid
          AND ivts.itemid         = mt.itemid
    LEFT JOIN dim_location_cte l
           ON l.branch_num   = ivts.inventlocationid
    LEFT JOIN dim_vendor_cte v
           ON i.buyfrom_vendor       = v.supplier_cd
           AND ivts.inventlocationid = v.assigned_wh
    GROUP BY
        date_sk,
        location_sk,
        item_sk,
        vendor_sk,
        ivts.dataareaid,
        ivts.inventlocationid,
        ivts.inventsiteid,
        ivts.itemid,
        ivts.inventdimid
) sub
WHERE date_sk > COALESCE((SELECT MAX(date_sk) FROM {{ this }}), '19900101')