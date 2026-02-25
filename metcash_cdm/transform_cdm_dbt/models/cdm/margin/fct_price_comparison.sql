{{
    config(
<<<<<<< HEAD
        materialized='table',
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
            ) }}'
        ]
=======
        materialized='incremental',
        unique_key='pk_hash_sk',
        incremental_strategy='merge',
        merge_exclude_columns=['created_dt', 'created_by']
>>>>>>> upstream/main
    )
}}

WITH pe_item_ref_cte AS ( 
    SELECT *
           FROM {{ ref('src_pe_item_ref') }}
),
inventitemprice_cte AS(   
    SELECT *
    FROM {{ ref('src_d365_inventitemprice') }}
),
inventdim_cte AS(
    SELECT *
    FROM {{ source('lh_sc_d365', 'inventdim') }}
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

final AS (
    SELECT 
        {{ generate_hash_key([
                'i.brch_num',
                'i.product_cd'
            ]) }}                                                                         AS pk_hash_sk,
        COALESCE(l.location_sk, -1)                                                       AS location_sk,
        COALESCE(i.item_sk, -1)                                                           AS item_sk,
        i.brch_num                                                                        AS location_id,   
        i.product_cd                                                                      AS item_id,       
        CAST(i.product_pack_qty AS DECIMAL(18,6))                                         AS retail_pack_size,
        CAST(inventitemprice_inventory.price AS DECIMAL(18,4))                            AS case_price_d365,
        CAST(inventitemprice_purchase.price AS DECIMAL(18,4))                             AS base_price_purchase,
        CAST((inventitemprice_inventory.price * ir.sales_item_pack) AS DECIMAL(18,4))     AS base_price_inventory,
        ir.sales_item_pack                                                                AS sales_item_pack,
        CAST(ir.market_cost AS DECIMAL(18,4))                                             AS market_cost,
        CAST(ir.actual_cost AS DECIMAL(18,4))                                             AS actual_cost,
        CAST(ir.proforma_cost AS DECIMAL(18,4))                                           AS proforma_cost,
        CAST(ir.last_po_cost AS DECIMAL(18,4))                                            AS case_price_pe,
        CAST(ir.sales_rep_cost AS DECIMAL(18,4))                                          AS sales_rep_cost,
        CAST(ir.comp_retail_srp AS DECIMAL(18,4))                                         AS comp_retail_srp,
        ir.actual_market_spread_calc_code                                                 AS actual_market_spread_calc_code,
        CAST(ir.actual_market_spread_calc_rate AS DECIMAL(18,4))                          AS actual_market_spread_calc_rate,
        ir.product_grade                                                                  AS product_grade,
        ir.date_first_available_for_sale                                                  AS date_first_available_for_sale,
        ir.common_srp                                                                     AS common_srp,
        ir.australian_made_and_grown                                                      AS australian_made_and_grown,
        ir.cool_code                                                                      AS cool_code,
        ir.cool_code_level                                                                AS cool_code_level,
        ir.active_record_flag                                                             AS active_record_flag,
        GREATEST(
            COALESCE(inventitemprice_inventory.sinkmodifiedon, TIMESTAMP('1900-01-01')),
            COALESCE(inventitemprice_purchase.sinkmodifiedon, TIMESTAMP('1900-01-01')),
            COALESCE(inventdim_inventory.sinkmodifiedon, TIMESTAMP('1900-01-01')),  
            COALESCE(inventdim_purchase.sinkmodifiedon, TIMESTAMP('1900-01-01'))
            )                                                                             AS sink_modified_on,
        CURRENT_TIMESTAMP()                                                               AS created_dt,
        CURRENT_TIMESTAMP()                                                               AS updated_dt,
        {{ var('platform_created_by_default')}}                                           AS created_by,
        {{ var('platform_created_by_default') }}                                          AS updated_by,
        {{ var('source_system_cd_d365') }}                                                AS source_system_cd,
        (COALESCE(inventitemprice_inventory.isdelete, false) 
        OR COALESCE(inventitemprice_purchase.isdelete, false)
        OR COALESCE(inventdim_inventory.isdelete, false)
        OR COALESCE(inventdim_purchase.isdelete, false))                                 AS is_deleted
    FROM dim_item_cte i
    JOIN pe_item_ref_cte ir
    ON i.product_cd = TRIM(ir.item_id)
    AND i.brch_num   = TRIM(ir.location_id)
    AND i.source_system_cd IN (1, 20)
    LEFT JOIN inventitemprice_cte AS inventitemprice_inventory
    ON inventitemprice_inventory.itemid  = i.product_cd
    AND inventitemprice_inventory.unitid  = i.inventory_unit
    AND inventitemprice_inventory.dataareaid = i.dataareaid
    AND inventitemprice_inventory.pricetype = 0
    LEFT JOIN inventitemprice_cte AS inventitemprice_purchase
    ON inventitemprice_purchase.itemid  = i.product_cd
    AND inventitemprice_purchase.unitid  = i.inventory_unit
    AND inventitemprice_purchase.dataareaid = i.dataareaid
    AND inventitemprice_purchase.pricetype = 1
    LEFT JOIN inventdim_cte AS inventdim_inventory
    ON inventdim_inventory.inventdimid = inventitemprice_inventory.inventdimid
    AND inventdim_inventory.inventsiteid = i.location
    AND inventdim_inventory.dataareaid = i.dataareaid
    LEFT JOIN inventdim_cte AS inventdim_purchase
    ON inventdim_purchase.inventdimid = inventitemprice_purchase.inventdimid
    AND inventdim_purchase.inventsiteid = i.location
    AND inventdim_inventory.dataareaid = i.dataareaid
    LEFT JOIN dim_location_cte AS l
    ON l.branch_num = i.brch_num
    WHERE inventitemprice_inventory.activationdate <= CAST(CURRENT_TIMESTAMP() AS date) -- active prices only
    AND inventitemprice_purchase.activationdate <= CAST(CURRENT_TIMESTAMP() AS date) -- active prices only
    AND inventitemprice_inventory.costingtype = 2 -- standard cost
    AND inventitemprice_purchase.costingtype  = 2 -- standard cost
)

SELECT *
FROM final
WHERE sink_modified_on >= COALESCE((SELECT DATE_SUB(MAX(sink_modified_on), 1) FROM {{ this }}), '1900-01-01')