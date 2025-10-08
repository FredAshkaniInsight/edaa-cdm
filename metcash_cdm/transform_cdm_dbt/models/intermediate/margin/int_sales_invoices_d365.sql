{{
    config(
        materialized='table'
    )
}}

WITH custinvoicejour AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'custinvoicejour') }}
),

custinvoicetrans AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'custinvoicetrans') }}
),

taxtrans AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'taxtrans') }}
),

taxtable AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'taxtable') }}
),

items AS (
    SELECT
        dataareaid,
        product_cd,
        brch_num,
        cigs_sleeve_contents,
        standard_cost_per_retailer_case
    FROM {{ ref('dim_item_d365') }}
),

base AS (
    SELECT
        -- Keys
        cij.dataareaid AS data_area_id,
        cij.salesid AS sales_id,
        cij.invoiceid AS invoice_id,
        cit.linenum AS invoice_line_number,
        cit.linecreationsequencenumber AS invoice_line_sequence_num,
        cit.inventtransid AS invent_trans_id,

        -- Invoice Header Fields
        cij.invoicedate AS invoice_date,
        cij.invoiceamount AS invoice_amount,
        CASE cij.custgroup WHEN 'MT11' THEN 'Y' ELSE 'N' END AS internal_sales_flag,
        cij.inventlocationid AS invent_location_id,
        cij.intercompanyposted AS inter_company_posted,
        cij.intercompanypurchid AS inter_company_purch_id,
        cij.createddatetime AS invoice_created_date_time,
        cij.customerref AS customer_ref,

        -- Invoice Line Fields
        cit.itemid AS item_id,
        cit.pdscwqty AS extended_catch_weight,
        cit.linedisc AS invoice_line_disc,
        CASE WHEN cit.linedisc = 0 THEN 'N'
             WHEN cit.linedisc = 1 THEN 'Y'
        END AS promo_line_flag,
        cit.metlitres AS extended_litres,
        cit.metgrossweight AS gross_weight,
        cit.lineamount AS invoice_line_amount,
        cit.lineamount AS extended_non_inventory_sales,
        cit.discamount AS discount_amount,
        cit.taxamount AS invoice_tax_amount,
        cit.lineamount + cit.taxamount AS line_amount_incl_tax,
        CASE WHEN cit.pdscwqty = 0 THEN cit.qty
             ELSE cit.pdscwqty
        END AS invoiced_qty,
        CASE WHEN cit.salesunit = 'EA' THEN 0
             ELSE cit.qty
        END AS standard_case_qty,
        CASE WHEN cit.pdscwqty <> 0 THEN cit.pdscwqty
             WHEN cit.salesunit = 'EA' THEN cit.qty
             ELSE 0
        END AS standard_unit_qty,
        cit.taxitemgroup AS tax_item_group,
        cit.inventqty AS invoice_invent_qty_raw,

        -- Tax Calculations
        (SELECT MAX(ttrans.taxvalue)
         FROM taxtrans ttrans
         JOIN taxtable tt
           ON ttrans.taxcode = tt.taxcode
           AND ttrans.dataareaid = tt.dataareaid
         WHERE ttrans.inventtransid = cit.inventtransid
           AND ttrans.dataareaid = cit.dataareaid
           AND tt.taxaccountgroup = 'GST') AS gst_rate,

        (SELECT MAX(ttrans.taxvalue)
         FROM taxtrans ttrans
         JOIN taxtable tt
           ON ttrans.taxcode = tt.taxcode
           AND ttrans.dataareaid = tt.dataareaid
         WHERE ttrans.inventtransid = cit.inventtransid
           AND ttrans.dataareaid = cit.dataareaid
           AND tt.taxaccountgroup = 'WET') AS wet_rate,

        COALESCE((SELECT SUM(ttrans.taxamount)
         FROM taxtrans ttrans
         JOIN taxtable tt
           ON ttrans.taxcode = tt.taxcode
           AND ttrans.dataareaid = tt.dataareaid
         WHERE ttrans.inventtransid = cit.inventtransid
           AND ttrans.dataareaid = cit.dataareaid
           AND tt.taxaccountgroup = 'GST'), 0) AS line_gst,

        COALESCE((SELECT SUM(ttrans.taxamount)
         FROM taxtrans ttrans
         JOIN taxtable tt
           ON ttrans.taxcode = tt.taxcode
           AND ttrans.dataareaid = tt.dataareaid
         WHERE ttrans.inventtransid = cit.inventtransid
           AND ttrans.dataareaid = cit.dataareaid
           AND tt.taxaccountgroup = 'WET'), 0) AS line_wet,

        -- Product Derived Calcs
        cit.qty * COALESCE(itm.cigs_sleeve_contents, 0) AS cig_sleeve_qty,
        cit.inventqty * COALESCE(itm.standard_cost_per_retailer_case, 0) AS line_cogs_amount


    FROM custinvoicejour cij
    JOIN custinvoicetrans cit
        ON cit.invoiceid = cij.invoiceid
        AND cit.salesid = cij.salesid
        AND cit.dataareaid = cij.dataareaid
    LEFT JOIN items itm
        ON itm.dataareaid = cij.dataareaid
        AND itm.product_cd = cit.itemid
        AND itm.brch_num = cij.inventlocationid
)

SELECT *
FROM base
