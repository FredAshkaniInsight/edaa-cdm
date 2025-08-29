{{
    config(
        materialized='incremental',
        incremental_strategy='append'
    )
}}

WITH vendinvoicejour AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'vendinvoicejour') }}
    WHERE SinkModifiedOn >= (SELECT COALESCE(MAX(sink_modified_on), '1900-01-01') FROM {{ this }})
),

vendinvoicetrans AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'vendinvoicetrans')}}
),

inventdim AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'inventdim')}}
),

final AS (
    SELECT
        vij.dataareaid AS data_area_id,
        vit.invoiceid AS invoice_id,
        vit.purchid AS purch_id,
        vit.origpurchid AS orig_purch_id,
        vit.inventtransid AS invent_trans_id,
        vit.purchaselinelinenumber AS purchase_line_line_number,
        vit.itemid AS item_id,
        vij.orderaccount AS order_account,
        id.inventlocationid AS invent_location_id,
        vit.qty AS qty_purch_units,
        vit.inventqty AS qty_invent_units,
        vit.pdscwqty AS pds_cw_qty_inv,
        vit.purchunit AS purch_units,
        vit.purchprice AS purch_price,
        vit.purchprice AS proforma_unit_price,
        vit.lineamount AS line_amount,
        vit.lineamountmst AS line_amount_in_main_system_currency,
        vit.taxamount AS tax_amount,
        vij.invoiceamount AS invoice_amount,
        vij.sumtax AS sum_tax,
        vij.importedamount AS imported_amount,
        vij.importedsalestax AS imported_sales_tax,
        vij.currencycode AS currency_code,
        vij.exchrate AS exchange_rate,
        vij.intercompanycompanyid AS inter_company_company_id,
        vit.partdelivery AS part_delivery,
        vit.inventdate AS invoice_date,
        vij.invoicedate AS inv_date_time,
        vij.createddatetime AS created_date_time,
        vij.modifieddatetime AS modified_date_time,
        vij.createdby AS inv_created_by,
        vij.SinkModifiedOn AS sink_modified_on,
        current_timestamp() AS created_dt,
        {{ var('platform_created_by_default') }} AS created_by,
        {{ var('source_system_cd_d365') }} AS source_system_cd
    FROM vendinvoicejour AS vij
    JOIN vendinvoicetrans AS vit
        ON vij.purchid = vit.purchid
        AND vij.invoiceid = vit.invoiceid
        AND vij.invoicedate = vit.invoicedate
    LEFT JOIN inventdim AS id
        ON id.inventdimid = vit.inventdimid
)
SELECT *
FROM final