{{
    config(
        materialized = 'incremental',
        incremental_strategy = 'merge',
        unique_key = ['pk_hash_sk'],
        merge_exclude_columns=['created_dt','created_by']
    )
}}


WITH metsaleslinepricecomponentdetail AS (
    SELECT 
        inventtransid,
        component,
        code,
        pricecoderef,
        dataareaid,
        reference,
        value,
        vendorvalue,
        fromdate,
        todate,
        SinkModifiedOn,
        isdelete,
        ROW_NUMBER() OVER (
            PARTITION BY inventtransid, component, pricecoderef, dataareaid
            ORDER BY sysrowversion DESC
        ) AS rownum
    FROM {{ source('lh_sc_d365', 'metsaleslinepricecomponentdetail') }}
),
gupdiscountclaim AS (
    SELECT * FROM {{ source('lh_sc_d365', 'gupdiscountclaim') }}
),
gupdiscountclaimtransaction AS (
    SELECT * FROM {{ source('lh_sc_d365', 'gupdiscountclaimtransaction') }}
),
vendinvoicejour AS (
    SELECT * FROM {{ source('lh_sc_d365', 'vendinvoicejour') }}
),
vendinvoicetrans AS (
    SELECT * FROM {{ source('lh_sc_d365', 'vendinvoicetrans') }}
),
inventdim AS (
    SELECT * FROM {{ source('lh_sc_d365', 'inventdim') }}
),
custinvoicejour AS (
    SELECT * FROM {{ source('lh_sc_d365', 'custinvoicejour') }}
),
metcomponentcode AS (
    SELECT * FROM {{ source('lh_sc_d365', 'metcomponentcode') }}
),
gupdiscountvendorclaimfeecalculation AS (
    SELECT dataareaid, discountclaimid, sinkmodifiedon,  SUM(amount) AS amount
    FROM {{ source('lh_sc_d365', 'gupdiscountvendorclaimfeecalculation') }}
    GROUP BY dataareaid, discountclaimid, sinkmodifiedon
),
salesline AS (
    SELECT * FROM {{ source('lh_sc_d365', 'salesline') }}
),
metsaleslinepricecomponent AS (
    SELECT * FROM {{ source('lh_sc_d365', 'metsaleslinepricecomponent') }}
),
dim_item AS (
    SELECT *
    FROM {{ ref('dim_item') }}
    WHERE active_flag = 'Y'
),
dim_location AS (
    SELECT *
    FROM {{ ref('dim_location') }}
    WHERE active_flag = 'Y'
),
dim_date AS (
    SELECT *
    FROM {{ ref('dim_date') }}
),
dim_vendor AS (
    SELECT *
    FROM {{ ref('dim_vendor') }}
    WHERE active_flag = 'Y'
),
final AS (
SELECT
    {{ generate_hash_key([
                    'gdct.inventtransid',
                    'gdct.ledgeraccount',
                    'gdct.itemnumber',
                    'gdc.vendoraccount',
                    'gdc.discountid',
                    'gdc.salesinvoice',
                    'mslpcd.pricecoderef'
                                ]) }}             AS pk_hash_sk,
    COALESCE(v.vendor_sk  , -1)                   AS vendor_sk,
    COALESCE(i.item_sk  , -1)                     AS item_sk,
    COALESCE(l.location_sk , -1)                  AS location_sk,
    COALESCE(d_claimdt.date_sk , -1)              AS claim_date_sk,
    COALESCE(d_invdt.date_sk , -1)                AS invoice_date_sk,
    CASE WHEN gdc.status = 1  
         THEN gdc.createdby ELSE '' END           AS claim_created_by,
    gdc.discountid                                AS pad_code,
    gdc.salesinvoice                              AS sales_invoice,
    gdc.metinventsiteid                           AS site_id,
    gdc.vendoraccount                             AS invoice_account,
    gdc.metcomponent                              AS vendor_claim_component_type,
    mslpcd.pricecoderef                           AS discount_id,
    gdc.vendorclaiminvoice                        AS vendor_claim_invoice,
    CASE WHEN gdc.status = 1  
         THEN gdc.modifiedon ELSE '' END          AS claim_date,
    gdct.amount                                   AS claim_amount,
    (gdct.amount + COALESCE(gdvcfc.amount, 0))    AS total_claim_amount,
    gdct.itemnumber                               AS vendor_claim_item_id,
    vij.qty                                       AS qty_invoiced,
    vij.description                               AS invoice_description,
    vij.invoicedate                               AS invoice_date,
    vit.linenum                                   AS line_num,
    id.inventlocationid                           AS invent_location_id,
    mcc.component                                 AS component,
    mcc.mainaccountid                             AS main_account_id,
    cij.invoiceid                                 AS invoice_id,
    mslpcd.value                                  AS allowance_value,
    gdct.inventtransid                            AS invent_trans_id,
    gdct.ledgeraccount                            AS ledger_account,
    gdvcfc.amount                                 AS admin_fee_amount,
    GREATEST(
         COALESCE(gdc.sinkmodifiedon, TIMESTAMP('1900-01-01')),
         COALESCE(gdct.sinkmodifiedon, TIMESTAMP('1900-01-01')),
         COALESCE(vij.sinkmodifiedon, TIMESTAMP('1900-01-01')),  
         COALESCE(vit.sinkmodifiedon, TIMESTAMP('1900-01-01')),  
         COALESCE(id.sinkmodifiedon, TIMESTAMP('1900-01-01')),  
         COALESCE(cij.sinkmodifiedon, TIMESTAMP('1900-01-01')),  
         COALESCE(mcc.sinkmodifiedon, TIMESTAMP('1900-01-01')),  
         COALESCE(gdvcfc.sinkmodifiedon, TIMESTAMP('1900-01-01')),  
         COALESCE(mslpcd.sinkmodifiedon, TIMESTAMP('1900-01-01'))        
        )                                         AS sink_modified_on,
    CURRENT_TIMESTAMP()                           AS created_dt,
    CURRENT_TIMESTAMP()                           AS updated_dt,
    {{ var('platform_created_by_default')}}       AS created_by,
    {{ var('platform_created_by_default') }}      AS updated_by,
    {{ var('source_system_cd_d365') }}            AS source_system_cd,
    (COALESCE(gdc.isdelete, false) 
     OR COALESCE(gdct.isdelete, false)
     OR COALESCE(vij.isdelete, false)
     OR COALESCE(mcc.isdelete, false)
     OR COALESCE(mslpcd.isdelete, false))          AS is_deleted
  FROM gupdiscountclaim gdc
     JOIN gupdiscountclaimtransaction gdct
       ON gdct.discountclaimid = gdc.discountclaimid
      AND gdct.dataareaid = gdc.dataareaid
     JOIN vendinvoicejour vij
       ON gdc.vendorclaiminvoice = vij.invoiceid
      AND gdct.dataareaid = gdc.dataareaid
LEFT JOIN vendinvoicetrans vit
       ON vij.invoiceid = vit.invoiceid
      AND vit.dataareaid = gdc.dataareaid
LEFT JOIN inventdim id
       ON id.inventdimid = vit.inventdimid
      AND id.dataareaid = gdc.dataareaid
LEFT JOIN custinvoicejour cij
       ON cij.invoiceid = gdc.salesinvoice
      AND cij.dataareaid = gdc.dataareaid
     JOIN metcomponentcode mcc
       ON mcc.component = gdc.metcomponent
      AND mcc.dataareaid = gdc.dataareaid
      AND mcc.pricecomponent =2   --Discounts only
LEFT JOIN gupdiscountvendorclaimfeecalculation gdvcfc
       ON gdvcfc.discountclaimid = gdc.discountclaimid
      AND gdvcfc.dataareaid = gdc.dataareaid
LEFT JOIN salesline sl
       ON gdct.inventtransid = sl.inventtransid
      AND gdct.dataareaid     = sl.dataareaid
LEFT JOIN metsaleslinepricecomponent mslpc
       ON sl.inventtransid = mslpc.inventtransid
      AND sl.dataareaid     = mslpc.dataareaid
     JOIN metsaleslinepricecomponentdetail mslpcd
       ON mslpcd.inventtransid = mslpc.inventtransid
      AND mslpcd.component     = mslpc.component
      AND mslpcd.pricecoderef  = mslpc.pricecoderef
      AND sl.dataareaid        = mslpcd.dataareaid
      AND cij.invoicedate BETWEEN mslpcd.fromdate AND mslpcd.todate
      AND mslpcd.rownum = 1
LEFT JOIN dim_item i
       ON i.product_cd = gdct.itemnumber
      AND i.brch_num = cij.inventlocationid
      AND i.dataareaid = gdct.dataareaid
      AND i.source_system_cd IN (1, 20)
LEFT JOIN dim_location l
       ON l.branch_num = cij.inventlocationid
      AND l.dataarea_id = cij.dataareaid
LEFT JOIN dim_vendor v
       ON v.supplier_cd = gdc.vendoraccount
      AND v.assigned_wh = cij.inventlocationid
      AND v.dataarea_id = gdc.dataareaid
      AND v.dataarea_id = cij.dataareaid
LEFT JOIN dim_date d_claimdt
       ON d_claimdt.greg_date = CASE WHEN gdc.status = 1 THEN CAST(gdc.modifiedon AS DATE) ELSE '' END
LEFT JOIN dim_date d_invdt
       ON d_invdt.greg_date = vij.invoicedate
 )
SELECT *
  FROM final
WHERE sink_modified_on >= COALESCE((SELECT DATE_SUB(MAX(sink_modified_on), 1) FROM {{ this }}), '1900-01-01')