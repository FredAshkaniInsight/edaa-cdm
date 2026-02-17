{{
    config(
        materialized = 'incremental',
        incremental_strategy = 'merge',
        unique_key = ['pk_hash_sk'],
        merge_exclude_columns=['created_dt', 'created_by']
    )
}}

WITH inventtransfertable AS (
    SELECT * FROM {{ source('lh_sc_d365', 'inventtransfertable') }}
),

inventtransferline AS (
    SELECT * FROM {{ source('lh_sc_d365', 'inventtransferline') }}
    WHERE NOT COALESCE(IsDelete, False)
),

inventtransorigin AS (
    SELECT * FROM {{ source('lh_sc_d365', 'inventtransorigin') }}
    WHERE NOT COALESCE(IsDelete, False)
),

inventtrans AS (
    SELECT * FROM {{ source('lh_sc_d365', 'inventtrans') }}
    WHERE NOT COALESCE(IsDelete, False)
),

metinventtransferline AS (
    SELECT * FROM {{ source('lh_sc_d365', 'metinventtransferline') }}
    WHERE NOT COALESCE(IsDelete, False)
),

metinventtransfertableext AS (
    SELECT * FROM {{ source('lh_sc_d365', 'metinventtransfertableext') }}
    WHERE NOT COALESCE(IsDelete, False)
),

pdscatchweightitem AS (
    SELECT * FROM {{ source('lh_sc_d365', 'pdscatchweightitem') }}
    WHERE NOT COALESCE(IsDelete, False)
),

whsinventtransferline AS (
    SELECT * FROM {{ source('lh_sc_d365', 'whsinventtransferline') }}
    WHERE NOT COALESCE(IsDelete, False)
),

inventlocation AS (
    SELECT * FROM {{ source('lh_sc_d365', 'inventlocation') }}
    WHERE NOT COALESCE(IsDelete, False)
),

guppricetermjournaltrans AS (
    SELECT * FROM {{ source('lh_sc_d365', 'guppricetermjournaltrans') }}
),

guppricetermjournaltable AS (
    SELECT * FROM {{ source('lh_sc_d365', 'guppricetermjournaltable') }}
    WHERE NOT COALESCE(IsDelete, False)
),

guppricetermtable AS (
    SELECT * FROM {{ source('lh_sc_d365', 'guppricetermtable') }}
    WHERE NOT COALESCE(IsDelete, False)
),

inventdim AS (
    SELECT * FROM {{ source('lh_sc_d365', 'inventdim') }}
    WHERE NOT COALESCE(IsDelete, False)
),

guppricingrulecondition AS (
    SELECT * FROM {{ source('lh_sc_d365', 'guppricingrulecondition') }}
    WHERE NOT COALESCE(IsDelete, False)
),

markuptable AS (
    SELECT * FROM {{ source('lh_sc_d365', 'markuptable') }}
    WHERE NOT COALESCE(IsDelete, False)
),

dimensionattributevaluecombination AS (
    SELECT * FROM {{ source('lh_sc_d365', 'dimensionattributevaluecombination') }}
    WHERE NOT COALESCE(IsDelete, False)
),

-- DIMENSION TABLES

dim_location AS (
    SELECT *
    FROM {{ ref('dim_location') }}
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

dim_customer AS (
    SELECT * 
    FROM {{ ref('dim_customer') }}
    WHERE active_flag = 'Y'
),

dim_date AS (
    SELECT * 
    FROM {{ ref('dim_date') }}
),

-- SUB-QUERIES

transfer_base AS (
    SELECT
        itt.dataareaid,
        itt.transferstatus,
        itt.transferid,
        itt.inventlocationidfrom,
        itt.inventlocationidto,
        il1.inventsiteid AS inventsiteidfrom,
        il2.inventsiteid AS inventsiteidto,
        itt.inventlocationidtransit,
        it.costamountposted,
        itl.shipdate,
        itl.receivedate,
        itl.itemid,
        itl.qtytransfer,
        itl.qtyreceived,
        itl.linenum,
        itl.pdscwqtytransfer,
        itl.unitid,
        itl.qtyshipped,
        itl.qtyremainship,
        mitl.itemtype, 
        mitl.warehousecategory,
        mitl.cases,
        mitl.brokencase,
        mitl.salesid,
        mitl.totalweight,
        mitte.transfertype,
        mitte.appointmentid,
        mitte.appointmentstartdatetime,
        mitte.appointmentenddatetime,
        mitte.internalcustomer,
        pcwi.pdscwunitid,
        witl.packingqty,
        it.createdon,
        itt.sinkmodifiedon,
        itt.isdelete
    FROM inventtransfertable AS itt
    LEFT JOIN inventtransferline AS itl 
        ON itt.transferid = itl.transferid 
        AND itt.dataareaid = itl.dataareaid
    LEFT JOIN inventtransorigin AS ito  
        ON itl.inventtransid = ito.inventtransid 
        AND ito.dataareaid = itl.dataareaid
    LEFT JOIN inventtrans AS it  
        ON it.inventtransorigin = ito.recid 
        AND it.dataareaid = ito.dataareaid
    LEFT JOIN metinventtransferline AS mitl  
        ON mitl.inventtransferline = itl.recid  
        AND mitl.dataareaid = itl.dataareaid
    LEFT JOIN metinventtransfertableext AS mitte  
        ON mitte.inventtransfertable = itt.recid  
        AND mitte.dataareaid = itt.dataareaid
    LEFT JOIN pdscatchweightitem AS pcwi  
        ON pcwi.itemid = itl.itemid 
        AND pcwi.dataareaid = itl.dataareaid
    LEFT JOIN whsinventtransferline AS witl 
        ON witl.inventtransferline = itl.recid 
        AND witl.dataareaid = itl.dataareaid
    LEFT JOIN inventlocation AS il1 
        ON itt.inventlocationidfrom = il1.inventlocationid 
        AND il1.whsenabled = 1
    LEFT JOIN inventlocation AS il2 
        ON itt.inventlocationidto = il2.inventlocationid 
        AND il2.whsenabled = 1
    WHERE itt.transferstatus = 2
),

_priceterms AS (
    SELECT 
        gprc.conditionvalue,                 -- item match
        id.inventsiteid,                     -- site match
        gptjtr.validfrom,
        gptjtr.validto,
        gptjtr.agreementid,
        gptjtr.dataareaid,
        CASE gpt.calculatemethod
            WHEN 1 THEN 'Amount'
            WHEN 0 THEN 'Percentage'
        END AS calculate_method,
        gpt.chargecode,
        gptjtr.code AS trading_term_type,
        gptt.accountrelation,
        gptjtr.value,
        davc.displayvalue,
        gptjtr.sinkmodifiedon,
        gptjtr.isdelete,
        ROW_NUMBER() OVER (
            PARTITION BY 
                gprc.conditionvalue,
                id.inventsiteid,
                gptt.accountrelation
            ORDER BY gptjtr.validfrom DESC
        ) AS rn
    FROM guppricetermjournaltrans AS gptjtr
    LEFT JOIN guppricetermjournaltable AS gptt
        ON gptt.agreementid = gptjtr.agreementid
        AND gptt.dataareaid = gptjtr.dataareaid
    LEFT JOIN guppricetermtable AS gpt
        ON gpt.code = gptjtr.code
        AND gpt.dataareaid = gptjtr.dataareaid
    LEFT JOIN inventdim AS id
        ON id.inventdimid = gptjtr.inventdimid
        AND id.dataareaid = gptjtr.dataareaid
    LEFT JOIN guppricingrulecondition AS gprc
        ON gprc.ruleid = gptjtr.pricingrule
        AND gprc.dataareaid = gptjtr.dataareaid
        AND gprc.conditionvalue IS NOT NULL
    LEFT JOIN markuptable AS mut 
        ON gpt.chargecode = mut.markupcode 
        AND gpt.dataareaid = mut.dataareaid
    LEFT JOIN dimensionattributevaluecombination AS davc 
        ON mut.vendorledgerdimension = davc.recid
),

priceterms AS (
    select * from _priceterms
    WHERE rn = 1
),

final AS (
    SELECT
        {{ generate_hash_key([
            'trf.transferid',
            'trf.itemid',
            'trf.linenum',
            'trf.salesid',
            'trf.createdon',
            'trf.internalcustomer',
            'pt.agreementid',
            'pt.chargecode',
            'pt.trading_term_type'
                    ]) }}                     AS pk_hash_sk,
        COALESCE(dl_f.location_sk, -1)        AS location_from_sk,
        COALESCE(dl_t.location_sk, -1)        AS location_to_sk,
        COALESCE(di.item_sk, -1)              AS item_sk,
        COALESCE(dv.vendor_sk, -1)            AS vendor_sk,
        COALESCE(dc.customer_sk, -1)          AS customer_sk,
        COALESCE(dd_r.date_sk, -1)            AS receive_date_sk,
        COALESCE(dd_s.date_sk, -1)           AS ship_date_sk,
        -- TRANSER BASE
        trf.dataareaid,
        trf.transferid                        AS transfer_number,
        trf.inventlocationidfrom              AS from_warehouse,
        trf.inventlocationidto                AS to_warehouse,
        trf.inventsiteidfrom                  AS site_from,
        trf.inventsiteidto                    AS site_to,
        trf.inventlocationidtransit           AS transit_warehouse,
        trf.costamountposted                  AS cost_amount,
        trf.shipdate                          AS ship_date,
        trf.receivedate                       AS receipt_date,
        trf.itemid                            AS item_number,
        trf.qtytransfer                       AS transfer_qty,
        trf.qtyreceived                       AS received_qty,
        trf.linenum                           AS line_number,
        trf.pdscwqtytransfer                  AS cw_transfer_qty,
        trf.unitid                            AS inventory_unit,
        trf.qtyshipped                        AS shipped_qty,
        trf.qtyremainship                     AS remaining_qty,
        trf.itemtype                          AS item_type,
        trf.warehousecategory                 AS warehouse_category,
        trf.cases                             AS case_qty,
        trf.brokencase                        AS broken_case,
        trf.salesid                           AS sales_order_number,
        trf.totalweight                       AS total_weight,
        trf.transfertype                      AS transfer_type,
        trf.appointmentid                     AS appointment_id,
        trf.appointmentstartdatetime          AS appointment_start_date_time,
        trf.appointmentenddatetime            AS appointment_end_date_time,
        trf.internalcustomer                  AS customer_number,
        trf.pdscwunitid                       AS cw_unit,
        trf.packingqty                        AS packing_qty,
        trf.createdon                         AS order_created_date,
        -- PRICE TERMS
        pt.agreementid                        AS agreement_id,
        pt.calculate_method                   AS calculate_method,
        pt.chargecode                         AS item_charge_code,
        pt.trading_term_type                  AS trading_term_type,       
        pt.accountrelation                    AS vendor_number,
        pt.value                              AS rebate_rate,
        pt.validfrom                          AS term_valid_from,
        pt.validto                            AS term_valid_to,
        CASE 
            when pt.calculate_method = 'Percentage' then trf.costamountposted * pt.value
            when pt.calculate_method = 'Amount' then trf.qtyreceived   * pt.value
            ELSE 0 END AS rebate_amount,
        pt.displayvalue                     AS display_value,
        -- Platform Feilds --
        GREATEST(
            COALESCE(pt.sinkmodifiedon, TIMESTAMP('1900-01-01')),
            COALESCE(trf.sinkmodifiedon, TIMESTAMP('1900-01-01'))
            )                                         AS sink_modified_on,
        CURRENT_TIMESTAMP()                           AS created_dt,
        CURRENT_TIMESTAMP()                           AS updated_dt,
        {{ var('platform_created_by_default')}}       AS created_by,
        {{ var('platform_created_by_default') }}      AS updated_by,
        {{ var('source_system_cd_d365') }}            AS source_system_cd,
        (COALESCE(trf.isdelete, false) 
        OR COALESCE(pt.isdelete, false))            AS is_deleted
    FROM transfer_base AS trf
    LEFT JOIN priceterms pt
        ON trf.itemid = pt.conditionvalue
        AND trf.inventsiteidfrom = pt.inventsiteid
        AND trf.dataareaid = pt.dataareaid
        AND ((trf.receivedate BETWEEN pt.validfrom AND pt.validto)
            OR 
            (pt.validto = '1900-01-01'))
    LEFT JOIN dim_location AS dl_f
        ON dl_f.branch_num = trf.inventlocationidfrom
    LEFT JOIN dim_location AS dl_t
        ON dl_t.branch_num = trf.inventlocationidto    
    LEFT JOIN dim_item AS di
        ON trf.itemid = di.product_cd
        AND trf.inventlocationidto = di.brch_num
        AND di.source_system_cd IN (1, 20)
    LEFT JOIN dim_vendor AS dv
        ON dv.assigned_wh = trf.inventlocationidto
        AND dv.supplier_cd = di.buyfrom_vendor
    LEFT JOIN dim_customer AS dc
        ON dc.customer_cd = trf.internalcustomer
        AND dc.bus_pillar_cd = dl_t.bus_pillar_cd
    LEFT JOIN dim_date AS dd_r
        ON dd_r.greg_date = trf.receivedate
    LEFT JOIN dim_date AS dd_s
        ON dd_s.greg_date = trf.shipdate
)

SELECT * FROM final
WHERE sink_modified_on >= COALESCE((SELECT DATE_SUB(MAX(sink_modified_on), 1) FROM {{ this }}), '1900-01-01')  