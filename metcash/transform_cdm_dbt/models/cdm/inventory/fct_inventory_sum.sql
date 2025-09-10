{{
    config(
        materialized = 'incremental',
        incremental_strategy = 'append',
        partition_by = ['date_sk']
    )
}}

WITH inventsum_cte AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'inventsum') }}
),
dim_item_cte AS (
    SELECT *
    FROM {{ source('lh_cdm_cmn', 'dim_item') }}
),
gupitembaseprice_cte AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'gupitembaseprice') }}
),
dim_location_cte AS (
    SELECT *
    FROM {{ source('lh_cdm_cmn', 'dim_location') }}
),
dim_vendor_cte AS (
    SELECT *
    FROM {{ source('lh_cdm_cmn', 'dim_vendor') }}
)

SELECT
    NULL                                                                     AS date_sk,
    location_sk,
    item_sk,
    vendor_sk,
    ivts.dataareaid                                                         AS dataarea_id,
    ivts.inventlocationid                                                   AS invent_location_id,
    ivts.inventsiteid                                                       AS inventsite_id,
    ivts.itemid                                                             AS item_id,
    ivts.inventdimid                                                        AS invent_dim_id,
    CAST(SUM(ivts.physicalinvent) / MAX(i.item_pack) AS INT)                AS total_stock_on_hand_in_cases,
    CAST(SUM(ivts.onorder) / MAX(i.item_pack) AS INT) * MAX(gbp.price)      AS total_stock_on_order_case_value,
    (SUM(ivts.physicalinvent) % MAX(i.item_pack))                           AS qty_stock_on_hand_in_broken_cases,
    SUM(ivts.physicalinvent)                                                AS total_stock_on_hand_in_units,
    SUM(ivts.reservphysical) / MAX(gbp.price)                               AS total_reserved_cost_value,
    SUM(ivts.physicalinvent) * MAX(gbp.price)                               AS total_stock_on_hand_value,
    CAST(SUM(ivts.onorder) / MAX(i.item_pack) AS INT)                       AS stock_on_order_case_qty,
    SUM(ivts.onorder)                                                       AS on_order_qty_in_units,
    SUM(ivts.pdscwonorder)                                                  AS pds_cw_on_order,
    SUM(ivts.pdscwphysicalinvent)                                           AS pds_cw_physical_invent,
    SUM(ivts.pdscwreservordered)                                            AS pds_cw_reserv_ordered,
    SUM(ivts.reservordered)                                                 AS reserv_ordered,
    SUM(ivts.reservphysical)                                                AS reserv_physical
FROM inventsum_cte ivts
LEFT JOIN dim_item_cte i
    ON i.brch_num = ivts.inventlocationid
    AND i.product_cd = ivts.itemid
LEFT JOIN gupitembaseprice_cte gbp
    ON gbp.itemid = ivts.itemid
    AND gbp.accountrelation = i.BUYFROM_VENDOR
    AND gbp.pricetype = '2'
LEFT JOIN dim_location_cte l
    ON l.branch_num = ivts.inventlocationid
JOIN dim_vendor_cte v
    ON i.BUYFROM_VENDOR = v.SUPPLIER_CD
    AND ivts.inventlocationid = v.ASSIGNED_WH
GROUP BY
    DATE_SK,
    LOCATION_SK,
    ITEM_SK,
    VENDOR_SK,
    ivts.dataareaid,