{{
    config(
        materialized='table'
    )
}}

WITH pe_item_ref_cte AS ( 
    SELECT *
           FROM {{ source('lh_sc_perep', 'PE_ITEM_REF') }}
),
inventitemprice_cte AS(
    SELECT *
    FROM {{ source('lh_sc_d365', 'inventitemprice') }}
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
)
SELECT 
    {{ generate_hash_key([
            'i.brch_num',
            'i.product_cd'
        ]) }}                                                                         AS pk_hash_sk,
    l.location_sk                                                                     AS location_sk,
    i.item_sk                                                                         AS item_sk,
    i.brch_num                                                                        AS location_id,   
    i.product_cd                                                                      AS item_id,       
    CAST(i.product_pack_qty AS DECIMAL(18,6))                                         AS retail_pack_size,
    CAST(inventitemprice_inventory.price AS DECIMAL(18,4))                            AS case_price_d365,
    CAST(inventitemprice_purchase.price AS DECIMAL(18,4))                             AS base_price_purchase,
    CAST((inventitemprice_inventory.price * ir.Sales_Item_Pack) AS DECIMAL(18,4))     AS base_price_inventory,
    ir.Sales_Item_Pack                                                                AS sales_item_pack,
    CAST(ir.Market_cost AS DECIMAL(18,4))                                             AS market_cost,
    CAST(ir.Actual_cost_Base_Price_Inventory AS DECIMAL(18,4))                        AS actual_cost,
    CAST(ir.Proforma_Cost_Base_Price_Purchase AS DECIMAL(18,4))                       AS proforma_cost,
    CAST(ir.Last_po_cost AS DECIMAL(18,4))                                            AS case_price_pe,
    CAST(ir.Sales_Rep_Cost AS DECIMAL(18,4))                                          AS sales_rep_cost,
    CAST(ir.Comp_Retails AS DECIMAL(18,4))                                            AS comp_retail_srp,
    ir.Act_Mkt_Spread_Calc_Code                                                       AS actual_market_spread_calc_code,
    CAST(ir.Act_Mkt_Spread_Calc_Rate AS DECIMAL(18,4))                                AS actual_market_spread_calc_rate,
    ir.Product_Grade                                                                  AS product_grade,
    ir.Date_added_to_order_guide                                                      AS date_first_available_for_sale,
    ir.Common_SRP_Flag                                                                AS common_srp,
    ir.AMAG                                                                           AS australian_made_and_grown,
    ir.COOL_Code                                                                      AS cool_code,
    ir.COOL_Code_Level                                                                AS cool_code_level,
    ir.Active_Record_Flag                                                             AS active_record_flag,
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
  ON i.product_cd = TRIM(ir.Item_Id)
 AND i.brch_num   = TRIM(ir.Location_Id)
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
 AND l.dataarea_id = i.dataareaid
WHERE inventitemprice_inventory.activationdate <= CAST(CURRENT_TIMESTAMP() AS date) -- active prices only
  AND inventitemprice_purchase.activationdate <= CAST(CURRENT_TIMESTAMP() AS date) -- active prices only
  AND inventitemprice_inventory.costingtype = 2 -- standard cost
  AND inventitemprice_purchase.costingtype  = 2 -- standard cost