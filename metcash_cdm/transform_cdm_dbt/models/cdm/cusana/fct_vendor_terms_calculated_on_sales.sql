{{
    config(
        materialized = 'incremental',
        incremental_strategy = 'merge',
        unique_key = ['pk_hash_sk'],
        merge_exclude_columns=['created_dt', 'created_by']
    )
}}

WITH custinvoicetrans AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'custinvoicetrans') }}
    WHERE NOT COALESCE(IsDelete, False)
),

custinvoicejour AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'custinvoicejour') }}
    WHERE NOT COALESCE(IsDelete, False)
),

salestable AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'salestable') }}
    WHERE NOT COALESCE(IsDelete, False)
),

inventdim AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'inventdim') }}
    WHERE NOT COALESCE(IsDelete, False)
),

guppricingrulecondition AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'guppricingrulecondition') }}
    WHERE NOT COALESCE(IsDelete, False)
),

guppricetermjournaltable AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'guppricetermjournaltable') }}
    WHERE NOT COALESCE(IsDelete, False)
),

guppricetermtable AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'guppricetermtable') }}
    WHERE NOT COALESCE(IsDelete, False)
),

guppricetermjournaltrans AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'guppricetermjournaltrans') }}
    WHERE NOT COALESCE(IsDelete, False)
),

-- SUBQUERIES
custinvoice_v AS (
    SELECT 
        cit.itemid,
        cj.salesid,
        cit.inventdimid,
        cj.invoiceid,
        cj.invoiceaccount,
        cj.invoicedate,
        cit.lineamount,
        cit.linenum,
        cit.salesunit,
        cit.salesprice,
        cit.qty,
        cit.inventqty,
        cj.inventlocationid,
        cit.dataareaid,
        cit.metfreeitemexcisevendclaimstatus,
        cit.inventtransid,
        id.inventsiteid,
        GREATEST(
            COALESCE(cit.sinkmodifiedon, TIMESTAMP('1900-01-01')),
            COALESCE(cj.sinkmodifiedon, TIMESTAMP('1900-01-01'))
        )                                         AS sinkmodifiedon,
        (COALESCE(cit.isdelete, false)
        OR COALESCE(cj.isdelete, false))            AS isdelete
    FROM custinvoicetrans AS cit
    INNER JOIN custinvoicejour AS cj
        ON cj.salesid = cit.salesid
        AND cj.invoiceid = cit.invoiceid
        AND cj.invoicedate = cit.invoicedate
        AND cj.dataareaid = cit.dataareaid
    LEFT JOIN inventdim AS id
        ON id.inventdimid = cit.inventdimid
        AND id.dataareaid = cit.dataareaid
),

guppricetermjournaltrans_v AS (
    SELECT * FROM 
        (SELECT
            *,
            ROW_NUMBER() OVER (PARTITION BY inventdimid, pricingrule, validfrom, validto, dataareaid ORDER BY linenum DESC) AS rn
        FROM guppricetermjournaltrans ) -- linenum, inventdimid, pricingrule, validfrom, validto, dataareaid
    WHERE rn = 1
),

-- DIM TABLES
dim_location AS (
    SELECT *
    FROM {{ ref('dim_location') }}
    WHERE active_flag = 'Y'
),

dim_item AS (
    SELECT *
    FROM {{ ref('dim_item') }}
    WHERE active_flag = 'Y'
    AND source_system_cd IN (1, 20)
),

dim_date AS (
    SELECT *
    FROM {{ ref('dim_date') }}
),

dim_customer AS (
    SELECT *
    FROM {{ ref('dim_customer') }}
    WHERE active_flag = 'Y'
),

dim_vendor AS (
    SELECT *
    FROM {{ ref('dim_vendor') }}
    WHERE active_flag = 'Y'
),

final AS (
    SELECT
        {{ generate_hash_key([
            'gptjtr.inventdimid',
            'gptjtr.pricingrule',
            'gptjtr.validfrom',
            'gptjtr.validto',
            'gptjtr.dataareaid',
            'civ.inventtransid', 
            'civ.invoiceid', 
            'civ.salesid',
            'civ.itemid'
                                ]) }} AS pk_hash_sk,
        -- SURROGATE KEYS
        COALESCE(di.item_sk, -1) AS item_sk, --item_sk  civ.itemid 
        COALESCE(dc.customer_sk, -1) AS customer_sk, --customer_sk  st.custaccount 
        COALESCE(dl.location_sk, -1) AS location_sk, --vendor_sk gptt.accountrelation
        COALESCE(dv.vendor_sk, -1) AS vendor_sk, --location_sk civ.inventlocationid
        COALESCE(dd.date_sk, -1) AS date_sk, --date_sk civ.invoicedate    
        st.custaccount                                       AS custaccount,           -- salesTable.custAccount
        civ.itemid                                           AS item_id,               -- custInvoiceTrans.itemId
        civ.salesid                                           AS sales_id,              -- custInvoiceJour.salesId
        civ.inventdimid                                      AS inventdimid,
        civ.invoiceid                                         AS invoice_id,             -- custInvoiceJour.invoiceId
        civ.invoiceaccount                                    AS invoice_account,         -- custInvoiceJour.invoiceAccount
        civ.invoicedate                                       AS invoice_date,            -- custInvoiceJour.invoiceDate
        civ.lineamount                                       AS invoice_line_amount,      -- custInvoiceTrans.lineAmount
        civ.linenum                                          AS invoice_line_number,      -- custInvoiceTrans.lineNum
        civ.salesunit                                        AS sales_unit,             -- custInvoiceTrans.salesUnit
        civ.salesprice                                       AS sales_price,            -- custInvoiceTrans.salesPrice
        civ.qty                                              AS qty_sales_units,
        civ.inventqty                                        AS qty_invent_units,
        CASE 
            WHEN civ.salesunit = 'ea' THEN 0 
            ELSE civ.qty 
        END                                                  AS standard_case_qty,
        CASE 
            WHEN civ.salesunit = 'ea' THEN civ.qty 
            ELSE 0 
        END                                                  AS standard_unit_qty,
        civ.inventlocationid                                  AS warehouse_number,       -- custInvoiceJour.inventLocationId
        civ.dataareaid                                       AS dataareaid,
        id.inventsiteid                                      AS site,
        gprc.ruleid                                          AS ruleid,
        gptjtr.validfrom                                     AS term_valid_from,
        gptjtr.validto                                       AS term_valid_to,
        gptjtr.agreementid                                   AS agreement_id,
        case 
            WHEN gpt.calculatemethod = 1 THEN 'Amount' 
            WHEN gpt.calculatemethod = 0 THEN 'Percentage' 
        END                                                   AS calculate_method,       
        gpt.chargecode                                        AS item_charge_code,      
        gptjtr.code                                           AS trading_term_type,      -- gupPriceTermJournalTrans.code
        gptt.accountrelation                                  AS vendor_number,         -- gupPriceTermJournalTrans.accountRelation
        gptjtr.value                                          AS rate_per_pack,
        CASE 
            WHEN gpt.calculatemethod =1 THEN civ.qty * gptjtr.value
            WHEN gpt.calculatemethod = 0 THEN civ.qty * gptjtr.value/100 * civ.salesprice 
        END                                                     AS total_amount,
        -- Add new fields for RS 087 
        di.product_pack_qty                                     As pack_size,
        di.product_desc                                         AS item_description,
        -- Platform Feilds --
        GREATEST(
            COALESCE(gptjtr.sinkmodifiedon, TIMESTAMP('1900-01-01')),
            COALESCE(civ.sinkmodifiedon, TIMESTAMP('1900-01-01'))
            )                                         AS sink_modified_on,
        CURRENT_TIMESTAMP()                           AS created_dt,
        CURRENT_TIMESTAMP()                           AS updated_dt,
        {{ var('platform_created_by_default')}}       AS created_by,
        {{ var('platform_created_by_default') }}      AS updated_by,
        {{ var('source_system_cd_d365') }}            AS source_system_cd,
        (COALESCE(gptjtr.isdelete, false)
        OR COALESCE(civ.isdelete, false))            AS is_deleted
    FROM guppricetermjournaltrans_v AS gptjtr       -- inventdimid, pricingrule, validfrom, validto, dataareaid
    LEFT JOIN guppricetermjournaltable AS gptt    -- agreementid, dataareaid
        ON gptt.agreementid = gptjtr.agreementid
        AND gptt.dataareaid = gptjtr.dataareaid
    LEFT JOIN guppricetermtable AS gpt            -- code, dataareaid
        ON gpt.code = gptjtr.code 
        AND gptjtr.dataareaid = gpt.dataareaid
    LEFT JOIN inventdim AS id                      -- inventdimid, dataareaid
        ON id.inventdimid = gptjtr.inventdimid
        AND id.dataareaid = gptjtr.dataareaid
    LEFT JOIN guppricingrulecondition AS gprc      -- ruleid, conditionattribute, dataareaid
        ON gprc.ruleid = gptjtr.pricingrule
        AND gprc.dataareaid = gptjtr.dataareaid
        AND gprc.conditionvalue IS NOT NULL
    INNER JOIN custinvoice_v AS civ                  -- businesskeys: civ.inventtransid (id.inventsiteid), civ.invoiceid, civ.salesid, civ.dataareaid
        ON civ.itemid = gprc.conditionvalue
        AND civ.inventsiteid = id.inventsiteid
        AND ((civ.invoicedate BETWEEN gptjtr.validfrom AND gptjtr.validto) OR (gptjtr.validto = TO_DATE('1900-01-01') AND civ.invoicedate >= gptjtr.validfrom))
        AND civ.dataareaid = gprc.dataareaid
    LEFT JOIN salestable AS st                      -- salesid, dataareaid
        ON st.salesid = civ.salesid
        AND st.dataareaid = civ.dataareaid
    -- JOINS TO DIM TABLES
    LEFT JOIN dim_location AS dl
        ON dl.branch_num = civ.inventlocationid
    LEFT JOIN dim_customer AS dc
        ON dc.customer_cd = st.custaccount 
        AND dl.bus_pillar_cd = dc.bus_pillar_cd
    LEFT JOIN dim_item AS di
        ON civ.itemid = di.product_cd
        AND civ.inventlocationid = di.brch_num
        AND di.source_system_cd IN (1, 20)
    LEFT JOIN dim_vendor AS dv
        ON dv.assigned_wh = civ.inventlocationid
        AND dv.supplier_cd = di.buyfrom_vendor
    LEFT JOIN dim_date AS dd
        ON dd.greg_date = civ.invoicedate
    -- where condition
    WHERE gptt.status = 1 AND civ.metfreeitemexcisevendclaimstatus = 0 
)

SELECT * FROM final
WHERE sink_modified_on >= COALESCE((SELECT DATE_SUB(MAX(sink_modified_on), 1) FROM {{ this }}), '1900-01-01')

