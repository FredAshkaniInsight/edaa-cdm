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

tamrebatetrans AS (
    SELECT * FROM {{ source('lh_sc_d365', 'tamrebatetrans') }}
),

tamrebatedatetrans AS (
    SELECT * FROM {{ source('lh_sc_d365', 'tamrebatedatetrans') }}
    WHERE NOT COALESCE(IsDelete, False)
),

tamrebatedate AS (
    SELECT * FROM {{ source('lh_sc_d365', 'tamrebatedate') }}
    WHERE NOT COALESCE(IsDelete, False)
),

GlobalOptionsetMetadata AS (
    SELECT * FROM {{ source('lh_sc_d365', 'GlobalOptionsetMetadata') }}
),

tamrebatetable AS (
    SELECT * FROM {{ source('lh_sc_d365', 'tamrebatetable') }}
    WHERE NOT COALESCE(IsDelete, False)
),

tamrebateline AS (
    SELECT * FROM {{ source('lh_sc_d365', 'tamrebateline') }}
    WHERE NOT COALESCE(IsDelete, False)
),

inventdim AS (
    SELECT * FROM {{ source('lh_sc_d365', 'inventdim') }}
    WHERE NOT COALESCE(IsDelete, False)
),

tamrebatedeal AS (
    SELECT * FROM {{ source('lh_sc_d365', 'tamrebatedeal') }}
    WHERE NOT COALESCE(IsDelete, False)
),

tamrebateposting AS (
    SELECT * FROM {{ source('lh_sc_d365', 'tamrebateposting') }}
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
    -- filtering ON transfer status = 2
    WHERE itt.transferstatus = 2
),

rebates AS (
    SELECT
        id.inventlocationid,
        rtr.itemid,
        rtr.rebateamount,
        rtr.rebateid,
        rtr.refcompanyid AS dataareaid,
        rtr.mettaxitemgroup,
        gom1.ExternalValue AS rebatetransactiontype,
        rdtr.rebatedeal,
        rdtr.rebatefromdate,
        rdtr.rebatetodate,
        rt.rebatepostingid,
        rt.description,
        rt.metvendaccount,
        gom4.ExternalValue AS rebatebasis,
        gom5.ExternalValue AS rebatepricebasis,
        gom6.ExternalValue AS unittype,
        gom8.ExternalValue AS mettierlinetype,
        gom9.ExternalValue AS metenablevendorpayback,
        gom10.ExternalValue AS sourcetype,
        gom11.ExternalValue AS calculationmethod,
        gom13.ExternalValue AS rebateclaimby,
        CASE WHEN rl.reflinenum = 1 THEN rl.rebatemethod END AS DOLLAR_OR_PERC_FLAG,
        CASE WHEN rl.reflinenum = 1 THEN rl.rebatefrom END AS FROM_QTY_VALUE_1,
        CASE WHEN rl.reflinenum = 1 THEN rl.rebatelimit END AS TO_QTY_VALUE_1,
        CASE WHEN rl.reflinenum = 2 THEN rl.rebatefrom END AS FROM_QTY_VALUE_2,
        CASE WHEN rl.reflinenum = 2 THEN rl.rebatelimit END AS TO_QTY_VALUE_2,
        CASE WHEN rl.reflinenum = 3 THEN rl.rebatefrom END AS FROM_QTY_VALUE_3,
        CASE WHEN rl.reflinenum = 3 THEN rl.rebatelimit END AS TO_QTY_VALUE_3,
        rtr.modifiedon,
        davc.displayvalue,
        rtr.sinkmodifiedon,
        rtr.isdelete,
        ROW_NUMBER() OVER (
            PARTITION BY 
                rtr.itemid,
                id.inventlocationid,
                rt.metvendaccount
            ORDER BY rtr.modifiedon DESC
        ) AS rn
    FROM tamrebatetrans AS rtr
    LEFT JOIN tamrebatedatetrans AS rdtr 
        ON rdtr.rebatetransid = rtr.rebatetransid 
        AND rtr.refcompanyid = rdtr.refcompanyid 
    LEFT JOIN GlobalOptionsetMetadata AS gom1 
        ON gom1.EntityName = 'tamrebatedatetrans' 
        AND gom1.OptionSetName = 'rebatetransactiontype' 
        AND gom1.Option = rdtr.rebatetransactiontype
    LEFT JOIN GlobalOptionsetMetadata AS gom2 
        ON gom2.EntityName = 'tamrebatedatetrans' 
        AND gom2.OptionSetName = 'moduleinventcustvend' 
        AND gom2.Option = rdtr.moduleinventcustvend
    LEFT JOIN tamrebatetable AS rt 
        ON rt.rebateid = rdtr.rebateid
        AND rt.rebatedeal = rdtr.rebatedeal
    LEFT JOIN GlobalOptionsetMetadata AS gom3 
        ON gom3.EntityName = 'tamrebatetable'
        AND gom3.OptionSetName = 'accountcode'
        AND gom3.Option = rt.accountcode
    LEFT JOIN GlobalOptionsetMetadata AS gom4 
        ON gom4.EntityName = 'tamrebatetable'
        AND gom4.OptionSetName = 'rebatebasis'
        AND gom4.Option = rt.rebatebasis
    LEFT JOIN GlobalOptionsetMetadata AS gom5 
        ON gom5.EntityName = 'tamrebatetable'
        AND gom5.OptionSetName = 'rebatepricebasis'
        AND gom5.Option = rt.rebatepricebasis
    LEFT JOIN GlobalOptionsetMetadata AS gom6 
        ON gom6.EntityName = 'tamrebatetable'
        AND gom6.OptionSetName = 'unittype'
        AND gom6.Option = rt.unittype
    LEFT JOIN GlobalOptionsetMetadata AS gom7 
        ON gom7.EntityName = 'tamrebatetable'
        AND gom7.OptionSetName = 'metitemdistributionmethod'
        AND gom7.Option = rt.metitemdistributionmethod
    LEFT JOIN GlobalOptionsetMetadata AS gom8 
        ON gom8.EntityName = 'tamrebatetable'
        AND gom8.OptionSetName = 'mettierlinetype'
        AND gom8.Option = rt.mettierlinetype
    LEFT JOIN GlobalOptionsetMetadata AS gom9 
        ON gom9.EntityName = 'tamrebatetable'
        AND gom9.OptionSetName = 'metenablevendorpayback'
        AND gom9.Option = rt.metenablevendorpayback
    LEFT JOIN GlobalOptionsetMetadata AS gom10 
        ON gom10.EntityName = 'tamrebatetable'
        AND gom10.OptionSetName = 'sourcetype'
        AND gom10.Option = rt.sourcetype
    LEFT JOIN GlobalOptionsetMetadata AS gom11 
        ON gom11.EntityName = 'tamrebatetable'
        AND gom11.OptionSetName = 'calculationmethod'
        AND gom11.Option = rt.calculationmethod
    LEFT JOIN tamrebatedate AS rtd 
        ON rtd.rebateid = rtr.rebateid
    LEFT JOIN GlobalOptionsetMetadata AS gom12 
        ON gom12.EntityName = 'tamrebatedate'
        AND gom12.OptionSetName = 'rebateperiodcode'
        AND gom12.Option = rtd.rebateperiodcode
    LEFT JOIN GlobalOptionsetMetadata AS gom13 
        ON gom13.EntityName = 'tamrebatedate'
        AND gom13.OptionSetName = 'rebateclaimby'
        AND gom13.Option = rtd.rebateclaimby
    LEFT JOIN tamrebateline AS rl 
        ON rl.reflinenum = rtd.linenum
        AND rl.rebateid = rtd.rebateid 
        --AND rtr.rebateamount = rl.rebateamount
    LEFT JOIN inventdim AS id 
        ON id.inventdimid = rtr.inventdimid
    LEFT JOIN tamrebatedeal AS rd 
        ON rt.rebatedeal = rd.recid
        AND rt.dataareaid = rd.dataareaid
    LEFT JOIN tamrebateposting AS rp 
        ON rd.rebatepostingid = rp.rebatepostingid
        AND rp.dataareaid = rd.dataareaid
    LEFT JOIN dimensionattributevaluecombination AS davc 
        ON rp.creditledgerdimension = davc.recid
    WHERE rt.moduleinventcustvend = 2
),

final AS (
    SELECT
        {{ generate_hash_key([
            'trf.transferid',
            'trf.itemid',
            'trf.linenum',
            'trf.salesid',
            'trf.createdon',
            'rt.rebateid',
            'rt.rebatedeal',
            'trf.internalcustomer',
            'rt.metvendaccount'
                    ]) }}                     AS pk_hash_sk,
        COALESCE(dl_f.location_sk, -1)        AS location_from_sk,
        COALESCE(dl_t.location_sk, -1)        AS location_to_sk,
        COALESCE(di.item_sk, -1)              AS item_sk,
        COALESCE(dv.vendor_sk, -1)            AS vendor_sk,
        COALESCE(dc.customer_sk, -1)          AS customer_sk,
        COALESCE(dd_r.date_sk, -1)            AS receive_date_sk,
        COALESCE(dd_s.date_sk, -1)            AS ship_date_sk,
        -- TRANSER BASE
        trf.dataareaid                        AS data_area_id, 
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
        -- REBATE FIELDS
        rt.rebatebasis                        AS rebate_basis,
        rt.rebateamount                       AS rebate_rate,
        rt.rebateid                           AS rebate_id,
        rt.rebatedeal                         AS rebate_deal,
        rt.rebatefromdate                     AS rebate_from_date,
        rt.rebatetodate                       AS rebate_to_date,
        rt.rebatepostingid                    AS posting_id,
        rt.description                        AS rebate_description,
        rt.metvendaccount                     AS vendor_account,
        rt.metenablevendorpayback             AS enable_vendor_payback,
        rt.DOLLAR_OR_PERC_FLAG                AS dollar_or_percent_flag,
        CASE 
            WHEN rt.rebatebasis = 'Value' THEN trf.costamountposted * rt.rebateamount
            WHEN rt.rebatebasis = 'Quantity' THEN trf.qtyreceived * rt.rebateamount
            ELSE 0 
        END                                   AS rebate_amount,
        rt.displayvalue                       AS display_value,
        -- Platform Feilds --
        GREATEST(
            COALESCE(rt.sinkmodifiedon, TIMESTAMP('1900-01-01')),
            COALESCE(trf.sinkmodifiedon, TIMESTAMP('1900-01-01'))
            )                                         AS sink_modified_on,
        CURRENT_TIMESTAMP()                           AS created_dt,
        CURRENT_TIMESTAMP()                           AS updated_dt,
        {{ var('platform_created_by_default')}}       AS created_by,
        {{ var('platform_created_by_default') }}      AS updated_by,
        {{ var('source_system_cd_d365') }}            AS source_system_cd,
        (COALESCE(trf.isdelete, false) 
        OR COALESCE(rt.isdelete, false))            AS is_deleted
    FROM transfer_base AS trf
    LEFT JOIN rebates AS rt
        ON trf.itemid = rt.itemid
        AND trf.inventlocationidfrom = rt.inventlocationid
        AND ((trf.receivedate BETWEEN rt.rebatefromdate AND rt.rebatetodate)
            OR 
            (rt.rebatetodate = '1900-01-01'))
        AND trf.dataareaid = rt.dataareaid
        AND rt.rn = 1 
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