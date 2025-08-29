{{
    config(
        materialized='incremental',
        incremental_strategy='append'
    )
}}

WITH purchtable AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'purchtable') }}
    WHERE sinkmodifiedon > (SELECT COALESCE(MAX(sink_modified_on), '1900-01-01') FROM {{ this }})
),

purchtableversion AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'purchtableversion') }}
),

purchlinehistory AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'purchlinehistory') }}
),

purchline AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'purchline') }}
),

itmline AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'itmline') }}
),

itmcontaineractivitytable AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'itmcontaineractivitytable') }}
),

itmcontainertable AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'itmcontainertable') }}
),

itmcosttrans AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'itmcosttrans') }}
),

itmtable AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'itmtable') }}
),

itmjourneytable AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'itmjourneytable') }}
),

metpurchline AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'metpurchline') }}
),

metpochangereasoncodesetup AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'metpochangereasoncodesetup') }}
),

metpurchtable AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'metpurchtable') }}
),

reasontableref AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'reasontableref') }}
),

ptv_latest AS (
    SELECT 
        ptv.purchid,
        ptv.purchiddataareaid,
        plh.deliverydate,
        ptv.versiondatetime,
        ROW_NUMBER() OVER (
            PARTITION BY ptv.purchid,
            ptv.purchiddataareaid ORDER BY ptv.versiondatetime DESC
        ) AS rn
    FROM purchtableversion AS ptv
    JOIN purchlinehistory AS plh ON plh.purchid = ptv.purchid
),

ptv_earliest AS (
    SELECT 
        ptv.purchid,
        ptv.purchiddataareaid,
        plh.purchqty,
        ptv.versiondatetime,
        ROW_NUMBER() OVER (
            PARTITION BY ptv.purchid,
            ptv.purchiddataareaid ORDER BY ptv.versiondatetime ASC
        ) AS rn
    FROM purchtableversion AS ptv
    JOIN purchlinehistory AS plh ON plh.purchid = ptv.purchid
),

final AS (
    SELECT 
        pt.dataareaid AS data_area_id,
        pl.purchid AS purch_id,
        pl.linenumber AS line_number,
        pl.inventtransid AS invent_trans_id,
        pt.purchname AS purch_name,
        pt.orderaccount AS order_account,
        pt.purchstatus AS purch_status_code,
        pt.documentstatus AS document_status,
        pt.intercompanyorder AS inter_company_order,
        pt.purchpoolid AS pool_id,
        pt.requester AS requester,
        pt.itembuyergroupid AS item_buyer_group_id,
        pt.inventsiteid AS invent_site_id,
        pt.inventlocationid AS invent_location_id,
        pt.changerequestrequired AS change_request_required, -- Question raised in IssueTracker #1
        pt.reqattention AS req_attention,
        pt.confirmeddlv AS confirmed_dlv,
        pt.dlvterm AS delivery_terms,
        pl.itemid AS item_id,
        pl.name AS item_name,
        pl.purchasetype AS purchase_type,
        pl.purchstatus AS line_status_code,
        pl.purchunit AS purch_unit,
        pl.blocked AS blocked,
        pl.barcode AS bar_code,
        pl.modifiedby AS modified_by,
        pl.purchreceivednow AS received,
        pl.purchqty AS qty_purch_units_ord,
        pl.qtyordered AS qty_invent_units_ord,
        ptvE.purchqty AS qty_orig_purch_units,      -- earliest version per PO (ptv_earliest)
        pl.pdscwqty AS pds_cw_qty_ord,
        mpl.volumeperqty AS volume_per_qty,
        mpl.weightperqty AS po_line_unit_weight,
        pt.currencycode AS currency_code,
        pl.purchprice AS purch_price,
        pl.lineamount AS purch_line_net_amount,
        pl.taxgroup AS tax_group,
        pl.taxitemgroup AS tax_item_group,
        icost.estimatedcurrency AS estimated_currency,
        icost.shipestimatedcost AS voyage_estimated_cost_amt_local,
        itl.lineamountmst AS voyage_estimated_cost_amt,
        it.shipid AS voyage_id,
        it.shipvoyage AS voyage,
        it.shipvesselid AS vessel,
        it.shipstatusid AS voyage_status,
        it.dlvmodeid AS mode_of_delivery,
        it.shiplocalforwarder AS agent__freight_forwarder,
        it.shipfromport AS from_port,
        it.shiptoport AS destination_port,
        it.shipjourneyid AS journey_template,
        ijt.description AS journey_description,
        itl.shipcontainerid AS container,
        icont.shipcontainertypeid AS ship_container_type,
        itl.volume AS container_volume,
        itl.weight AS container_weight,
        icat.shipactivityid AS ship_activity,
        icat.shiplegid AS ship_leg,
        icat.notes AS ship_note,
        DATEDIFF(DAY, icat.esimateddate, icat.startdate) AS estimated_days,
        pl.itmid AS itm_id,
        pl.itmarrivalgroupid AS itm_arrival_group_id,
        pl.itmcustomsdescid AS itm_customs_desc_id,
        pl.itmfreightresponsibility AS itm_freight_responsibility,
        pl.itmfromport AS itm_from_port,
        pl.itmoverunder AS itm_over_under,
        pl.itmoverundertransid AS itm_over_under_trans_id,
        pl.itmstatusid AS itm_status_id,
        mpt.poasnsetting AS po_asn_setting,
        mpt.pobackordersetting AS po_back_order_setting,
        mpt.pochngsubmode AS po_chng_sub_mode,
        mpt.poimpdestinationport AS po_imp_destination_port,
        mpt.posentflag AS po_sent_flag,
        mpt.poyarddappointmentid AS po_yard_d_appointment_id,
        mpt.posubsource AS po_subsource,
        mpt.underbond AS under_bond,
        mpt.eventid AS event_id,
        mpt.poasnresp AS po_asn_resp,
        mpt.poedipoamsg AS edi_po_a_msg, -- Check transformation in CDL mapping
        mpt.poedifamsg AS edi_fa_msg,
        mpt.poedipoamsg AS po_edi_poa_flag,         -- Question raised in IssueTracker #3,4
        mpt.poedipoamsg AS poa_confirm_flag,
        mpl.poachangeindicator AS poa_change_indicator,
        rtr.reason AS reason_code,
        rtr.reasoncomment AS reason_comment,
        mpcr.changereasondesc AS change_reason_desc,
        mpcr.changereasoncodetype AS change_reason_code_type,
        icat.actualenddate AS actual_end_date,
        icat.shipactualdays AS actual_days,
        icat.esimateddate AS ship_estimated_end_date,
        icat.startdate AS ship_startdate,
        pl.itmdate AS itm_date,
        pl.itmexfactorydate AS itm_ex_factory_date,
        pl.itmintostoredate AS itm_into_store_date,
        mpt.poimpgoodsreadynoltrthandate AS po_imp_goods_ready_no_ltr_than_date,
        mpt.poimpgoodsreadynoltrthandate AS goods_ready_no_later_than,
        mpt.poyarddappointmentstartdatetime AS po_yard_d_appointment_start_date_time,
        mpt.poimplastshipdate AS last_shipment_date,
        DATE_FORMAT(pt.createddatetime, 'yyyy-MM-dd') AS po_header_created_date,
        DATE_FORMAT(pl.createddatetime, 'yyyy-MM-dd') AS line_created_date,
        pt.deliverydate AS delivery_date,
        ptvL.deliverydate AS expected_delivery_date, -- latest version per PO (ptv_latest)
        pl.deliverydate AS requested_receipt_date,  -- Question raised in IssueTracker #5
        pt.receiptdateconfirmed AS confirmed_receipt_date,
        it.shipdate AS ship_date,
        pt.sinkmodifiedon as sink_modified_on,
        CURRENT_TIMESTAMP() AS created_dt,
        {{ var('platform_created_by_default') }} AS created_by,
        {{ var('source_system_cd_d365') }} AS source_system_cd
    FROM purchtable pt
    LEFT JOIN purchline pl ON pt.purchid = pl.purchid
    LEFT JOIN itmline itl ON itl.inventtransid = pl.inventtransid
        AND itl.transrefid = pl.purchid
    LEFT JOIN itmcontaineractivitytable icat ON itl.shipid = icat.shipid
        AND itl.transtype = 2 --inventtranstype::purch
        AND icat.actualenddate IS NULL
    LEFT JOIN itmcontainertable icont ON icat.shipcontainerid = icont.shipcontainerid
    LEFT JOIN itmcosttrans icost ON icost.dataareaid = pt.dataareaid
        AND icost.transrecid = pt.recid
        AND icost.tableid = pt.tableid
    LEFT JOIN itmtable it ON it.shipid = pl.itmid
    LEFT JOIN itmjourneytable ijt ON ijt.journeyid = it.shipjourneyid
    LEFT JOIN metpurchline mpl ON pl.recid = mpl.purchline
        AND pl.dataareaid = mpl.dataareaid
    LEFT JOIN metpochangereasoncodesetup mpcr ON mpl.changereasoncode = mpcr.changereasoncode
    LEFT JOIN metpurchtable mpt ON pt.recid = mpt.purchtable
    LEFT JOIN purchtableversion ptv ON ptv.purchid = pt.purchid
        AND ptv.purchiddataareaid = pt.dataareaid
    LEFT JOIN reasontableref rtr ON pt.reasontableref = rtr.recid
    LEFT JOIN ptv_latest AS ptvL ON ptvL.purchid = pt.purchid
        AND ptvL.purchiddataareaid = pt.dataareaid
        AND ptvL.rn = 1
    LEFT JOIN ptv_earliest AS ptvE ON ptvE.purchid = pt.purchid
        AND ptvE.purchiddataareaid = pt.dataareaid
        AND ptvE.rn = 1
    -- WHERE pt.documentstate = 40 -- Confirmed POs     -- Removed the filter to include all POs as per the discussion with BAs and modelling team (27/08/2025)
)

SELECT *
FROM final
