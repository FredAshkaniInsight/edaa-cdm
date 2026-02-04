{{
    config(
        materialized='incremental',
        unique_key='pk_hash_sk',
        incremental_strategy='merge',
        merge_exclude_columns=['created_dt', 'created_by'],
        pre_hook = [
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
            ) }}',

           '{{ handle_unknown_dimension(
             "`lh_cdm_cmn`.`dim_item`",
             id_column="item_sk",
             id_value=-1,
             columns_list=["product_cd", "created_dt", "updated_dt"],
             values_list=["\'unknown\'", "current_timestamp()", "current_timestamp()"]    
            ) }}'

        ]
    )
}}
WITH vendinvoicetrans AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'vendinvoicetrans') }}
    WHERE dataareaid IN (1000, 2000)
),

vendinvoicejour AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'vendinvoicejour') }}
    WHERE dataareaid IN (1000, 2000)
),

inventdim AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'inventdim') }}
    WHERE dataareaid IN (1000, 2000)
),

purchtable AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'purchtable') }}
    WHERE dataareaid IN (1000, 2000)
),

dim_location AS (
    SELECT *
    FROM {{ ref('dim_location') }}
    WHERE active_flag = 'Y'
),

dim_vendor AS (
    SELECT *
    FROM {{ ref('dim_vendor') }}
    WHERE active_flag = 'Y'
),


dim_item AS (
    SELECT *
    FROM {{ ref('dim_item') }}
    WHERE active_flag = 'Y'
),

gupiteminventorybaseprice AS (
    SELECT
        *,
        COALESCE(
            LEAST(
                NULLIF(todate, DATE('1900-01-01')),
                LEAD(fromdate) OVER (PARTITION BY itemid, accountrelation, dataareaid, pricetype ORDER BY fromdate)
            ),
            todate
        ) AS effective_todate
    FROM (
        SELECT
            *,
            ROW_NUMBER() OVER (PARTITION BY itemid, accountrelation, dataareaid, pricetype, fromdate ORDER BY createddatetime DESC) AS rn
        FROM {{ source('lh_sc_d365', 'gupitembaseprice') }}
        WHERE pricetype = '2' -- Inventory Base Price
        AND dataareaid IN (1000, 2000)
    ) k WHERE rn = 1
),

final AS (
    SELECT
        {{ generate_hash_key([
            'vij.dataareaid',
            'vit.purchid',
            'vij.internalinvoiceid',
            'vit.linenum'
        ]) }} AS pk_hash_sk,
        COALESCE(dl.location_sk, -1) AS location_sk,
        COALESCE(dv.vendor_sk, -1) AS vendor_sk,
        COALESCE(di.item_sk, -1) AS item_sk,
        {{ generate_date_surrogate_key('vit.inventdate') }} AS date_invoiced_sk,
        {{ generate_date_surrogate_key('vij.createddatetime') }} AS date_created_sk,
        {{ generate_date_surrogate_key('vij.modifieddatetime') }} AS date_modified_sk,
        vij.dataareaid AS dataarea_id,
        vit.purchid AS purch_id,
        vij.internalinvoiceid AS internal_invoice_id,
        vit.linenum AS line_num,
        vij.invoiceid AS invoice_id,
        vit.origpurchid AS orig_purch_id,
        vit.inventtransid AS invent_trans_id,
        vit.purchaselinelinenumber AS purchase_line_line_number,
        vit.itemid AS item_id,
        CONCAT(vij.dataareaid,vit.inventtransid) AS trans_rec_id,  -- DN 21/10/2025 added
        vit.recid AS recid, -- DN 21/10/2025 added
        vij.orderaccount AS order_account,
        id.inventlocationid AS invent_location_id,
        vit.qty AS qty_purch_units_inv,
        vit.inventqty AS qty_invent_units,
        vit.pdscwqty AS pds_cw_qty_inv,
        TRY_DIVIDE(vit.inventqty, di.item_pack) AS qty_sales_units,
        vit.purchunit AS purch_units,
        vit.purchprice AS purch_price,
        vit.purchprice AS proforma_unit_price,
        vit.lineamount AS invoiced_line_amount,
        vit.lineamountmst AS invoiced_amount_actual,
        TRY_DIVIDE(vit.lineamountmst, vit.inventqty) / gibp.price AS retained_amount,
        vit.taxamount AS tax_amount,
        vij.invoiceamount AS invoice_amount,
        vij.sumtax AS sum_tax,
        vij.importedamount AS imported_amount,
        vij.importedsalestax AS imported_sales_tax,
        vij.currencycode AS currency_code,
        vij.exchrate AS exchange_rate,
        vij.intercompanycompanyid AS inter_company_company_id,
        vit.partdelivery AS part_delivery,
        vij.invoicedate AS inv_header_date,
        vit.inventdate AS invoice_date,
        vij.createddatetime AS inv_created_date,
        vij.modifieddatetime AS modified_date_time,
        vij.createdby AS inv_created_by,
        GREATEST(
            COALESCE(vij.sinkmodifiedon, TIMESTAMP('1900-01-01')),
            COALESCE(vit.sinkmodifiedon, TIMESTAMP('1900-01-01'))
        ) AS sink_modified_on,
        CURRENT_TIMESTAMP() AS created_dt,
        CURRENT_TIMESTAMP() AS updated_dt,
        {{ var('platform_created_by_default') }} AS created_by,
        {{ var('platform_created_by_default') }} AS updated_by,
        {{ var('source_system_cd_d365') }} AS source_system_cd,
        (COALESCE(vij.isdelete, false) OR COALESCE(vit.isdelete, false)) AS is_deleted
    FROM vendinvoicejour AS vij
    JOIN vendinvoicetrans AS vit
        ON vij.dataareaid = vit.dataareaid
        AND vij.purchid = vit.purchid
        AND vij.internalinvoiceid = vit.internalinvoiceid
    LEFT JOIN inventdim AS id
        ON id.dataareaid = vij.dataareaid
        AND id.inventdimid = vit.inventdimid
    LEFT JOIN purchtable pt
        ON pt.purchid = vit.purchid
        AND pt.dataareaid = vit.dataareaid
    LEFT JOIN gupiteminventorybaseprice gibp
        ON gibp.accountrelation = vij.orderaccount
        AND gibp.itemid = vit.itemid
        AND gibp.dataareaid = vij.dataareaid
        AND pt.createddatetime >= gibp.fromdate
        AND (
            COALESCE(gibp.effective_todate, DATE('1900-01-01')) = DATE('1900-01-01')
            OR pt.createddatetime < gibp.effective_todate
        )
    LEFT JOIN dim_location dl
        ON dl.branch_num = id.inventlocationid
    LEFT JOIN dim_vendor dv
        ON dv.supplier_cd = vij.orderaccount
        AND dv.assigned_wh = id.inventlocationid
    LEFT JOIN dim_item di
        ON di.product_cd = vit.itemid
        AND di.brch_num = id.inventlocationid
        AND di.source_system_cd IN (1, 20)
)

SELECT *
FROM final
WHERE sink_modified_on >= COALESCE((SELECT DATE_SUB(MAX(sink_modified_on), 1) FROM {{ this }}), '1900-01-01')
