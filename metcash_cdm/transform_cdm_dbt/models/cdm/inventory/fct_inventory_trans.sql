{{
    config(
        materialized = 'incremental',
        incremental_strategy = 'merge',
        unique_key = ['pk_hash_sk'],
        merge_exclude_columns=['created_dt', 'created_by'],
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

WITH inventtrans_cte AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'inventtrans') }}
    WHERE dataareaid IN (1000, 2000)
),
inventtransorigin_cte AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'inventtransorigin') }}
    WHERE dataareaid IN (1000, 2000)
),
inventdim_cte AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'inventdim') }}
    WHERE dataareaid IN (1000, 2000)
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
vendpackingsliptrans_cte AS (
    SELECT vendpackingsliptrans.*,vendpackingslipjour.sinkmodifiedon AS vspj_sinkmodifiedon, ROW_NUMBER() OVER (PARTITION BY vendpackingsliptrans.inventtransid ORDER BY vendpackingslipjour.createddatetime DESC)AS RankPackingSlipJour
      FROM {{ source('lh_sc_d365', 'vendpackingsliptrans') }} JOIN {{ source('lh_sc_d365', 'vendpackingslipjour') }}
        ON vendpackingslipjour.packingslipid = vendpackingsliptrans.packingslipid
       AND vendpackingslipjour.dataareaid    = vendpackingsliptrans.dataareaid
    WHERE vendpackingsliptrans.dataareaid IN (1000, 2000)
),
purchtable_cte AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'purchtable') }}
    WHERE dataareaid IN (1000, 2000)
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
),
final AS(
SELECT
    {{ generate_hash_key([
        'inv.inventdimid',
        'inv.inventtransorigin',
        'inv.recid',
        'inv.dataareaid'
    ]) }}                                                       AS pk_hash_sk,
    {{ generate_date_surrogate_key('current_timestamp()') }}    AS date_sk,
    COALESCE(l.location_sk, -1) AS location_sk,
    COALESCE(i.item_sk, -1) AS item_sk,
    COALESCE(v.vendor_sk, -1) AS vendor_sk,
    inv.dataareaid                                              AS datearea_id,
    inv.invoiceid                                               AS invoice_id,
    inv.createdby                                               AS user_id,
    inv.createddatetime                                         AS transaction_date,
    inv.datephysical                                            AS physical_date,
    CASE invt.referencecategory
        WHEN 1   THEN 'Sales order'
        WHEN 2   THEN 'Production'
        WHEN 3   THEN 'Purchase order'
        WHEN 4   THEN 'Transaction'
        WHEN 5   THEN 'Inventory Adjustment'
        WHEN 6   THEN 'Transfer'
        WHEN 7   THEN 'Weighted average inventory closing'
        WHEN 8   THEN 'Production line'
        WHEN 9   THEN 'BOM line'
        WHEN 10  THEN 'BOM'
        WHEN 11  THEN 'Output Order'
        WHEN 12  THEN 'Project'
        WHEN 13  THEN 'Counting'
        WHEN 14  THEN 'Pallet Transport'
        WHEN 15  THEN 'Quarantine Order'
        WHEN 20  THEN 'Fixed Asset'
        WHEN 21  THEN 'Transfer Order Shipment'
        WHEN 22  THEN 'Transfer Order Receive'
        WHEN 23  THEN 'Transfer Order Scrap'
        WHEN 24  THEN 'Quotation'
        WHEN 25  THEN 'Quality Order'
        WHEN 26  THEN 'Inventory Blocking'
        WHEN 27  THEN 'Kanban Job Process'
        WHEN 28  THEN 'Kanban Transfer Job Receipt'
        WHEN 29  THEN 'Kanban Job Transfer Issue'
        WHEN 30  THEN 'Kanban Job Consumption'
        WHEN 31  THEN 'Kanban Job Work In Progress'
        WHEN 32  THEN 'Kanban Emptied'
        WHEN 33  THEN 'Consignment Replenishment Order'
        WHEN 34  THEN 'Ownership Change'
        WHEN 100 THEN 'Co-product production'
        WHEN 150 THEN 'Statement'
        WHEN 201 THEN 'Work'
        WHEN 202 THEN 'Inventory status change'
        WHEN 203 THEN 'Container'
        WHEN 204 THEN 'Order-Committed Reservation'
        WHEN 205 THEN 'Archived inventory transactions'
        WHEN 206 THEN 'Archived warehouse transaction type only affects location and below'
        ELSE invt.referencecategory
    END                                                                 AS reference_category,
    vpst.packingslipid                                                  AS packing_slip_id,
    p.orderaccount                                                      AS buy_from_vend_id,
    inv.qty / i.item_pack                                               AS qty_in_sales_unit,
    inv.qty                                                             AS last_po_received_qty_in_units,
    CASE WHEN invt.referencecategory = 3
         THEN invt.referenceid
    END                                                                 AS trans_reference,
    inv.itemid                                                          AS item_id,
    inv.inventdimid                                                     AS invent_dim_id,
    inv.inventtransorigin                                               AS invent_trans_origin,
    inv.recid                                                           AS rec_id,
    invd.inventlocationid                                               AS invent_location_id,
    inv.pdscwqty                                                        AS pds_cw_qty,
    inv.voucher                                                         AS voucher,
    inv.qty * g.price                                                   AS inventory_value,
    CASE 
        WHEN invt.referencecategory = 3 AND inv.statusreceipt = 5 AND inv.dateexpected >= current_timestamp() 
        THEN inv.qty 
        ELSE 0
    END                                                                 AS next_po_order_qty_in_units,
    CASE 
        WHEN invt.referencecategory = 3 AND inv.statusreceipt = 5 AND inv.dateexpected >= current_timestamp() 
        THEN inv.dateexpected 
        ELSE NULL
    END                                                                 AS next_po_date,    
    -- Platform fields
    GREATEST(
        COALESCE(inv.sinkmodifiedon, TIMESTAMP('1900-01-01')),
        COALESCE(invt.sinkmodifiedon, TIMESTAMP('1900-01-01')),
        COALESCE(invd.sinkmodifiedon, TIMESTAMP('1900-01-01')),
        COALESCE(g.sinkmodifiedon, TIMESTAMP('1900-01-01')),
        COALESCE(vpst.sinkmodifiedon, TIMESTAMP('1900-01-01')),
        COALESCE(vpst.vspj_sinkmodifiedon, TIMESTAMP('1900-01-01')),
        COALESCE(p.sinkmodifiedon, TIMESTAMP('1900-01-01'))
    )                                                                   AS sink_modified_on,
    CURRENT_TIMESTAMP()                                                 AS created_dt,
    CURRENT_TIMESTAMP()                                                 AS updated_dt,
    {{ var('platform_created_by_default') }}                            AS created_by,
    {{ var('platform_created_by_default') }}                            AS updated_by,
    {{ var('source_system_cd_d365') }}                                  AS source_system_cd,
    (COALESCE(inv.isdelete, false) OR COALESCE(invt.isdelete, false))   AS is_deleted
FROM inventtrans_cte inv
LEFT JOIN inventtransorigin_cte invt
       ON invt.recid       = inv.inventtransorigin
      AND invt.dataareaid  = inv.dataareaid
LEFT JOIN inventdim_cte invd
       ON invd.inventdimid = inv.inventdimid
      AND invd.dataareaid  = inv.dataareaid
LEFT JOIN dim_item_cte i
       ON i.brch_num   = invd.inventlocationid
      AND i.product_cd = inv.itemid
      AND  i.source_system_cd IN (1, 20)      
LEFT JOIN gupitembaseprice_cte g
       ON g.itemid           = inv.itemid
      AND g.accountrelation  = i.buyfrom_vendor
      AND g.dataareaid       = inv.dataareaid
      AND g.dataareaid       = i.dataareaid
      AND RankWithinItem =1 -- Multiple records found with same createddate timestamp or same price with different createddate timestamps
     JOIN inventdim_cte AS GUPBasePriceInventDim 
       ON g.InventDimId = GUPBasePriceInventDim.InventDimId
      AND GUPBasePriceInventDim.InventSiteId = invd.InventSiteId  
      AND GUPBasePriceInventDim.dataareaid = invd.dataareaid
LEFT JOIN vendpackingsliptrans_cte vpst
       ON vpst.inventtransid = invt.inventtransid
      AND vpst.dataareaid    = invt.dataareaid
      AND RankPackingSlipJour =1  -- Multiple packingslipid found with different created date time
LEFT JOIN purchtable_cte p
       ON p.purchid              = invt.referenceid
      AND p.dataareaid           = invt.dataareaid
      AND invt.referencecategory = 3
LEFT JOIN dim_location_cte l
       ON l.branch_num = invd.inventlocationid
LEFT JOIN dim_vendor_cte v
       ON i.buyfrom_vendor        = v.supplier_cd
      AND invd.inventlocationid   = v.assigned_wh

)
SELECT *
FROM final
WHERE sink_modified_on >= COALESCE((SELECT DATE_SUB(MAX(sink_modified_on), 1) FROM {{ this }}), '1900-01-01')