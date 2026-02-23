{{
    config(
        materialized='incremental',
        unique_key='pk_hash_sk',
        incremental_strategy='merge',
        merge_exclude_columns=['created_dt', 'created_by']
    )
}}

WITH salestable AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'salestable') }}
),

salesline AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'salesline') }}
),

metsalestable AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'metsalestable') }}
    WHERE COALESCE(isdelete, false) = false
),

custinvoicejour AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'custinvoicejour') }}
),

custinvoicetrans AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'custinvoicetrans') }}
    WHERE COALESCE(isdelete, false) = false
),

metsaleslinepricecomponent AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'metsaleslinepricecomponent') }}
    WHERE COALESCE(isdelete, false) = false
),

metsaleslinepricecomponentdetail AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'metsaleslinepricecomponentdetail') }}
    WHERE COALESCE(isdelete, false) = false
),

metcomponentcode AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'metcomponentcode') }}
    WHERE COALESCE(isdelete, false) = false
),

metcomponentcodedetail AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'metcomponentcodedetail') }}
    WHERE COALESCE(isdelete, false) = false
),

dimensionattributevaluecombination AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'dimensionattributevaluecombination') }}
    WHERE COALESCE(isdelete, false) = false
),

-- Dimensional tables

dim_location AS (
    SELECT *
    FROM {{ ref('dim_location') }}
    WHERE active_flag = 'Y'
),

dim_customer AS (
    SELECT *
    FROM {{ ref('dim_customer') }}
    WHERE active_flag = 'Y'
),

dim_item AS (
    SELECT *
    FROM {{ ref('dim_item') }}
    WHERE active_flag = 'Y'
),

dim_vendor AS (
    SELECT *
    FROM {{ ref('dim_vendor') }}
    WHERE active_flag = 'Y'
),

dim_date AS (
    SELECT *
    FROM {{ ref('dim_date') }}
),

final AS (
    SELECT distinct
        {{ generate_hash_key([
            'st.dataareaid',
            'st.salesid',
            'cij2.invoiceid',
            'sl.inventtransid',
            'COALESCE(sl2.itemid, sl3.itemid)',
            'COALESCE(sl2.inventtransid,sl3.inventtransid)',
            'mslpc.pricecoderef'
            ]) }} AS pk_hash_sk,
        COALESCE(dl.location_sk, -1) AS location_sk,
        COALESCE(dc.customer_sk, -1) AS customer_sk,
        COALESCE(di.item_sk, -1) AS item_sk,
        COALESCE(dv.vendor_sk, -1) AS vendor_sk,
        COALESCE(dd.date_sk, -1) AS date_sk,
        st.dataareaid AS data_area_id,
        st.returnitemnum AS return_number,
        sl.returnstatus AS return_status,
        st.salesid AS return_sales_id,
        COALESCE(st2.salesid, st3.salesid) AS original_sales_id,
        cij2.invoiceid AS return_invoice_id,
        COALESCE(cij.invoiceid, cij3.invoiceid) AS original_invoice_id,
        sl.inventtransid AS return_invent_trans_id,
        COALESCE(sl2.inventtransid,sl3.inventtransid) AS original_invent_trans_id,
        COALESCE(sl2.itemid, sl3.itemid) AS item_id,
        sl.expectedretqty AS claim_qty,
        davc.displayvalue AS claim_gl,
        mcc.pricecomponent AS price_component,
        mcc.mainaccountid AS component_gl,
        mcc.component AS component,
        mccd.code AS component_code,
        mccd.mainaccountid AS component_detail_gl,
        mslpc.value AS component_value,
        mslpc.feecode AS fee_code,
        mslpc.pricecoderef AS price_code_ref,
        mslpcd.value AS discount_value,
        mslpcd.vendorvalue AS discount_vendor_value,
        mslpcd.code AS discount_code,
        mslpcd.reference AS discount_reference,
        mslpcd.component AS discount_component,
        -- Metadata fields
        GREATEST(
            COALESCE(st.sinkmodifiedon, TIMESTAMP('1900-01-01')),
            COALESCE(sl.sinkmodifiedon, TIMESTAMP('1900-01-01')),
            COALESCE(cij.sinkmodifiedon, TIMESTAMP('1900-01-01')),
            COALESCE(mslpc.sinkmodifiedon, TIMESTAMP('1900-01-01'))
        ) AS sink_modified_on,
        CURRENT_TIMESTAMP() AS created_dt,
        CURRENT_TIMESTAMP() AS updated_dt,
        {{ var('platform_created_by_default') }} AS created_by,
        {{ var('platform_created_by_default') }} AS updated_by,
        {{ var('source_system_cd_d365') }} AS source_system_cd,
        (COALESCE(st.isdelete, false)
            OR COALESCE(sl.isdelete, false)
            OR COALESCE(cij.isdelete, false)
            OR COALESCE(mslpc.isdelete, false)) AS is_deleted
    FROM salestable AS st
    JOIN salesline AS sl 
        ON sl.salesid = st.salesid 
        AND sl.dataareaid = st.dataareaid
    JOIN metsalestable AS mst 
        ON mst.salestable = st.recid 
        AND mst.dataareaid = st.dataareaid
    LEFT JOIN custinvoicejour AS cij 
        ON cij.invoiceid = mst.originalinvoice 
        AND cij.dataareaid = mst.dataareaid
    LEFT JOIN salestable AS st2 
        ON cij.salesid = st2.salesid 
        AND cij.dataareaid = st2.dataareaid
    LEFT JOIN salesline AS sl2 
        ON sl2.salesid = st2.salesid 
        AND sl.itemid = sl2.itemid 
        AND sl2.dataareaid = st2.dataareaid 
    LEFT JOIN custinvoicetrans AS cit 
        ON cit.invoiceid = cij.invoiceid 
        AND cit.salesid = cij.salesid 
        AND cit.dataareaid = cij.dataareaid 
        AND cit.inventtransid = sl2.inventtransid
    LEFT JOIN custinvoicejour AS cij2 
        ON cij2.salesid = st.salesid 
        AND cij2.dataareaid = st.dataareaid
    LEFT JOIN custinvoicetrans AS cit2 
        ON cit2.invoiceid = cij2.invoiceid 
        AND cit2.salesid = cij2.salesid 
        AND cit2.dataareaid = cij2.dataareaid 
        AND cit2.inventtransid = sl.inventtransid
    LEFT JOIN salestable AS st3 
        ON mst.originalinvoice = st3.salesid 
        AND mst.dataareaid = st3.dataareaid
    LEFT JOIN custinvoicejour AS cij3 
        ON cij3.salesid = st3.salesid 
        AND cij3.dataareaid = st3.dataareaid
    LEFT JOIN salesline AS sl3 
        ON sl3.salesid = st3.salesid 
        AND sl.itemid = sl3.itemid 
        AND sl3.dataareaid = st3.dataareaid
    LEFT JOIN metsaleslinepricecomponent AS mslpc 
        ON mslpc.inventtransid = COALESCE(sl2.inventtransid, sl3.inventtransid)  
        AND mslpc.dataareaid = COALESCE(sl2.dataareaid, sl3.dataareaid)
    LEFT JOIN metsaleslinepricecomponentdetail AS mslpcd 
        ON mslpcd.inventtransid = COALESCE(sl2.inventtransid, sl3.inventtransid) 
        and mslpc.pricecoderef = mslpcd.pricecoderef 
        AND mslpcd.component = mslpc.component 
        AND mslpcd.dataareaid = mslpc.dataareaid
    LEFT JOIN metcomponentcode AS mcc 
        ON mslpc.component = mcc.component 
        AND mslpc.dataareaid = mcc.dataareaid
    LEFT JOIN metcomponentcodedetail AS mccd 
        ON mccd.component = mcc.component 
        AND mccd.code = mslpcd.code 
        AND mccd.dataareaid = mcc.dataareaid
    LEFT JOIN dimensionattributevaluecombination AS davc 
        ON cit2.ledgerdimension = davc.recid
    LEFT JOIN dim_location AS dl 
        ON dl.branch_num = COALESCE(st2.inventlocationid, st3.inventlocationid)
    LEFT JOIN dim_customer AS dc 
        ON dc.customer_cd = COALESCE(st2.custaccount, st3.custaccount) 
        AND dc.bus_pillar_cd = dl.bus_pillar_cd
    LEFT JOIN dim_item AS di 
        ON di.product_cd = COALESCE(sl2.itemid, sl3.itemid) 
        AND di.brch_num = COALESCE(st2.inventlocationid, st3.inventlocationid) 
        AND di.source_system_cd IN (1, 20)
    LEFT JOIN dim_vendor AS dv 
        ON dv.supplier_cd = di.buyfrom_vendor 
        AND dv.assigned_wh = COALESCE(st2.inventlocationid, st3.inventlocationid)
    LEFT JOIN dim_store AS ds 
        ON ds.store_sk = dc.store_sk
    LEFT JOIN dim_date AS dd
        ON dd.greg_date = cij.invoicedate
    WHERE st.dataareaid IN ('1000', '2000') AND mslpc.pricecoderef IS NOT NULL
)

SELECT *
FROM final
WHERE sink_modified_on >= COALESCE((SELECT DATE_SUB(MAX(sink_modified_on), 1) FROM {{ this }}), '1900-01-01')