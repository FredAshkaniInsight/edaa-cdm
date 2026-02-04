{{
    config(
    materialized = 'table',
    pre_hook=[
        '{{ handle_unknown_dimension(
            "`lh_cdm_cmn`.`dim_item`",
            id_column="item_sk",
            id_value=-1,
            columns_list=["product_cd", "created_dt", "updated_dt"],
            values_list=["\'unknown\'", "current_timestamp()", "current_timestamp()"]
        ) }}',
        '{{ handle_unknown_dimension(
            "`lh_cdm_cmn`.`dim_location`",
            id_column="location_sk",
            id_value=-1,
            columns_list=["branch_long_nm", "created_dt", "updated_dt"],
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

with gupitembaseprice_cte AS (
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
inventsum_cte AS (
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
), inventsum_calcs AS (
    SELECT v.itemid,
    v.inventlocationid,
    CAST(SUM(v.physicalinvent) AS INT)                       AS total_stock_on_hand_in_cases,
        CAST(SUM(v.physicalinvent) / MAX(i.item_pack) AS INT)    AS qty_stock_on_hand_in_cases,
        CAST(SUM(v.onorder) / MAX(i.item_pack) AS INT) * MAX(gbp.price) AS total_stock_on_order_case_value,
        (SUM(v.physicalinvent) %% MAX(i.item_pack))              AS qty_stock_on_hand_in_broken_cases,
        SUM(v.physicalinvent)                                    AS total_stock_on_hand_in_units,
        SUM(v.reservphysical) / MAX(gbp.price)                   AS total_reserved_cost_value,
        SUM(v.physicalinvent) * MAX(gbp.price)                   AS total_stock_on_hand_value,
        CAST(SUM(v.onorder) / MAX(i.item_pack) AS INT)           AS stock_on_order_case_qty,
        SUM(v.onorder)                                           AS on_order_qty_in_units,
        SUM(v.pdscwonorder)                                      AS pds_cw_on_order,
        SUM(v.pdscwphysicalinvent)                               AS pds_cw_physical_invent,
        SUM(v.pdscwreservordered)                                AS pds_cw_reserv_ordered,
        SUM(v.reservordered)                                     AS reserv_ordered,
        SUM(v.reservphysical)                                    AS reserv_physical,
        SUM(v.onorder) * MAX(gbp.price)                          AS on_order_value,
        (SUM(v.physicalinvent) %% MAX(i.item_pack)) * MAX(mt.cigsleevecontents)  AS total_sticks,
        SUM(v.onorder) / MAX(i.item_pack)                        AS on_order_full_case,
        CAST(SUM(v.physicalinvent) / MAX(i.item_pack) AS INT)    AS on_hand_full_cases 
    FROM inventsum_cte v
    
    LEFT JOIN {{ ref('dim_item') }} i
           ON i.brch_num    = v.inventlocationid
          AND i.product_cd = v.itemid
          AND i.source_system_cd in (1,20)
    LEFT JOIN gupitembaseprice_cte gbp
           ON gbp.itemid = v.itemid
          AND gbp.accountrelation = i.buyfrom_vendor
          AND gbp.dataareaid      = v.dataareaid
          AND RankWithinItem =1
    LEFT JOIN metinventtable_cte mt
           ON v.inventsiteid   = mt.inventsiteid
          AND v.itemid         = mt.itemid
    WHERE v.dataareaid IN (1000, 2000)
    group by 
        v.itemid,
        v.inventlocationid
), dim_date_cte as (
    select *
    from {{ ref('dim_date') }}
),

dim_item_cte AS (
    select *
    from {{ ref('dim_item') }}
    where active_flag = 'Y'
    and source_system_cd in (1,20)
),

dim_location_cte AS (
    select *
    from {{ ref('dim_location') }}
    where ACTIVE_FLAG = 'Y'
),

dim_vendor_cte AS (
    select *
    from {{ ref('dim_vendor') }}
    where ACTIVE_FLAG = 'Y'
)

select
    -- SKs
    {{ generate_hash_key([
        'sdb.record_id',
        'sdb.distribution_center',
        'sdb.warehouse',
        'sdb.product'
    ]) }}  as pk_hash_sk,
    coalesce(dim_date_cte.date_sk, -1) as date_sk,
    coalesce(dim_location_cte.LOCATION_SK, -1) as location_sk,
    coalesce(dim_item_cte.item_sk, -1) as item_sk, -- currently no overlap between dim_item and src_dallas_balanceonhand
    coalesce(dim_vendor_cte.VENDOR_SK, -1) as vendor_sk, -- currently no overlap between dim_vendor and src_dallas_balanceonhand

    -- src_dallas_balanceonhand
    sdb.record_id,
    sdb.distribution_center as distribution_center_id,
    right('000' + sdb.warehouse, 3) as warehouse_id,
    sdb.date_created,
    sdb.time_created,
    ltrim(sdb.product, '0') as item_id,
    sdb.product_status as item_status,
    sdb.total_balance_on_hand as total_balance_on_hand,
    sdb.total_to_receive as total_to_receive,
    sdb.total_to_ship as total_to_ship,
    sdb.total_rush_to_ship as total_rush_to_ship,
    sdb.total_buyer_reserve as total_buyer_reserve,
    sdb.account_dept_code as account_department_code,
    sdb.total_received_not_verified as total_received_not_verified,
    sdb.total_received_verified as total_received_verified,
    sdb.total_received_verified_putaway as total_received_verified_putaway,
    sdb.total_not_picked as total_not_picked,
    sdb.filler as filler,

    -- D365 financial inventory (from fct_inventory_sum for variance comparison)
    ivs.total_stock_on_hand_in_cases as total_stock_on_hand_in_cases,
    ivs.total_stock_on_hand_in_units as total_stock_on_hand_in_units,
    ivs.on_hand_full_cases as on_hand_full_cases,
    ivs.stock_on_order_case_qty as stock_on_order_case_qty,
    ivs.on_order_qty_in_units as on_order_qty_in_units,
    ivs.on_order_full_case as on_order_full_case,
    ivs.reserv_ordered as reserv_ordered,
    ivs.reserv_physical as reserv_physical,
    
    -- Variance calculations (Dallas operational vs D365 financial)
    cast(sdb.total_balance_on_hand as float) - coalesce(ivs.total_stock_on_hand_in_cases, 0) as variance_on_hand_qty,
    cast(sdb.total_to_receive as float) - coalesce(ivs.stock_on_order_case_qty, 0) as variance_to_receive_qty,
    cast(sdb.total_to_ship as float) - coalesce(cast(ivs.reserv_ordered as float), 0) as variance_to_ship_qty,
    cast(sdb.total_buyer_reserve as float) - coalesce(cast(ivs.reserv_physical as float), 0) as variance_reserved_qty,

    -- platform fields
    CAST(null as TIMESTAMP) as sink_modified_on,
    CURRENT_TIMESTAMP()                                               AS created_dt,
    CURRENT_TIMESTAMP()                                               AS updated_dt,
    {{ var('platform_created_by_default') }}                          AS created_by,
    {{ var('platform_created_by_default') }}                          AS updated_by,
    {{ var('source_system_cd_d365') }}                                AS source_system_cd,
    CAST(null as boolean) as is_deleted

from {{ ref('src_dallas_balanceonhand') }} sdb

-- left join to D365 financial inventory for variance comparison
left join inventsum_calcs ivs
   on ltrim(sdb.product, '0') = ivs.itemid
   and right('000' + sdb.warehouse, 3) = ivs.inventlocationid

-- dim joins
left join dim_date_cte
    on sdb.date_created = dim_date_cte.greg_date

left join dim_item_cte
    on dim_item_cte.product_cd = ltrim(sdb.product, '0')
    and dim_item_cte.brch_num = right(concat('000', sdb.warehouse), 3)
left join dim_location_cte
    on dim_location_cte.BRANCH_NUM = right(concat('000', sdb.warehouse), 3)

left join dim_vendor_cte
    on dim_vendor_cte.SUPPLIER_CD = dim_item_cte.buyfrom_vendor
    and dim_vendor_cte.ASSIGNED_WH = right(concat('000', sdb.warehouse), 3)
where
    sdb.warehouse is not null
    and sdb.warehouse <> ''
    --comment else will not work