SELECT
    pk_hash_sk                          AS [PK_HASH_SK],
    date_sk                             AS [DATE_SK],
    location_sk                         AS [LOCATION_SK],
    ivts.item_sk                        AS [ITEM_SK],
    vendor_sk                           AS [VENDOR_SK],
    dataarea_id                         AS [Dataarea ID],
    inventlocation_id                   AS [Warehouse ID],
    inventsite_id                       AS [Site ID],
    item_id                             AS [Item ID],
    total_stock_on_hand_in_cases        AS [Total On Hand Full Case],
    total_stock_on_hand_in_units        AS [OnHandQtyInUnits],
    qty_stock_on_hand_in_broken_cases   AS [On Hand Broken Case],
    qty_stock_on_hand_in_cases          AS [Qty On Hand Full Case],
    total_stock_on_hand_value           AS [On Hand Value],
    stock_on_order_case_qty             AS [Stock On Order Cases],
    total_stock_on_order_case_value     AS [On OrderFull Case Value],
    total_reserved_cost_value           AS [Reserved Cost Vaule],
    on_order_qty_in_units               AS [On Order Qty In Units],
    pds_cw_on_order                     AS [Pds CW On Order],
    pds_cw_physical_invent              AS [On Hand Catch Weight],
    pds_cw_reserv_ordered               AS [Pds CW Reserv Ordered],
    reserv_ordered                      AS [Reserv Ordered],
    reserv_physical                     AS [Reserv Physical],
    duty_total                          AS [Invent Duty],
    CASE
        WHEN i.item_pack = 0 THEN 0
        ELSE i.standard_cost_per_retailer_case / i.item_pack
    END                                 AS [Cost per unit],
    total_stock_on_hand_in_units * 
    CASE
        WHEN i.item_pack = 0 THEN 0
        ELSE i.standard_cost_per_retailer_case / i.item_pack
    END                                 AS [Cost For Units],
    qty_stock_on_hand_in_broken_cases * 
    CASE
        WHEN i.item_pack = 0 THEN 0
        ELSE i.standard_cost_per_retailer_case / i.item_pack 
    END                                 AS [Broken Cases Value],
    CASE
        WHEN total_stock_on_hand_in_cases <= 0 THEN total_stock_on_hand_in_cases
        ELSE 0
    END                                 AS [Negative SOH Cases],
    CASE
        WHEN total_stock_on_hand_value <= 0 THEN total_stock_on_hand_value
        ELSE 0
    END                                 AS [Negative SOH Value],
    qty_stock_on_hand_in_cases 
    * i.standard_cost_per_retailer_case AS [Total Cases Value],
    total_stock_on_hand_in_units - (qty_stock_on_hand_in_cases * i.item_pack) AS [Total Units],   
    (total_stock_on_hand_in_units - (qty_stock_on_hand_in_cases * i.item_pack)) *
    CASE
        WHEN i.item_pack = 0 THEN 0
        ELSE i.standard_cost_per_retailer_case / i.item_pack
    END                                AS [Total Unit Value],
    CASE
        WHEN total_stock_on_hand_in_units <= 0 THEN total_stock_on_hand_in_units
        ELSE 0
    END                                AS [Negative SOH Units],
    CASE
    WHEN total_stock_on_hand_in_units < 0 THEN 
        (total_stock_on_hand_in_units * 
        CASE
            WHEN i.item_pack = 0 THEN 0
            ELSE i.standard_cost_per_retailer_case / i.item_pack
        END)
    ELSE 0
END                                           AS [Negative SOH Unit Value],
(total_stock_on_hand_in_units  / i.item_pack) * i.standard_cost_per_retailer_case AS [Stock on Hand Value],
total_sticks                                 AS [TotalCigSleeveContents],  
on_order_value                               AS [On Order Value],
'' AS [Average Weekly Sales],                  -- Iteration 2       
'' AS [Inventory Turns],                       -- Iteration 2
'' AS [Out Of Stock Days],                      -- Iteration 2      
on_order_full_case                           AS [On Order Full Case],
'' AS [Weeks Cover],                           -- Iteration 2 
'' AS [Weeks Cover Demand],                    -- Iteration 2 
'' AS [Weeks Cover Sales],                     -- Iteration 2 
on_hand_full_cases                           AS [On Hand Full Cases],
'' AS [Reserv GSR],                            -- Iteration 2
ivts.created_dt                              AS [CREATED_DT],
ivts.updated_dt                              AS [UPDATED_DT],
ivts.created_by                              AS [CREATED_BY],
ivts.updated_by                              AS [UPDATED_BY],
ivts.is_deleted                              AS [IS_DELETED],
ivts.source_system_cd                        AS [SOURCE_SYSTEM_CD]
FROM {{ source('lh_cdm_invtry', 'fct_inventory_sum') }} ivts 
LEFT JOIN {{ source('lh_cdm_cmn', 'dim_item') }} i
   ON i.item_sk = ivts.item_sk 