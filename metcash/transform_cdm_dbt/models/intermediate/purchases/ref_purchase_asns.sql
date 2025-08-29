{{
    config(
        materialized='incremental',
        incremental_strategy='append'
    )
}}

WITH met_advancedshippingnotification AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'met_advancedshippingnotification') }}
    WHERE SinkModifiedOn > (SELECT COALESCE(MAX(sink_modified_on), '1900-01-01') FROM {{ this }})
),

met_advancedshippingnotificationline AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'met_advancedshippingnotificationline')}}
),

met_asnvalidationlog AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'met_asnvalidationlog')}}
),

met_asnerrorcode AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'met_asnerrorcode')}}
),

purchtable AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'purchtable')}}
),

final AS (
    SELECT
        asn.met_name AS asn_number,
        asn.met_ponumber AS purch_id,
        asnl.met_asnlinenumber AS asn_line,
        asnl.met_polinenumber AS line_number,
        asnl.met_itemnumber AS item_id,
        asn.met_vendornumber AS order_account,
        asn.met_warehouseidname AS invent_location_id,
        asnl.met_gtin AS purch_gtin,
        asnl.met_sscc AS sscc,
        asnl.met_deliveryquantity AS asn_qty,
        asnl.met_weight AS weight_asnl,
        asn.statuscode AS asn_status,
        asn.met_asnconfirmed AS asn_confirmed,
        asn.met_asnconfirmed AS asn_conf_asnl,
        asn.met_mixeditempallets AS mixed_item_pallets,
        asn.met_shipmentcompletesorder AS shipment_cmplts_order,
        asn.met_splitshipment AS split_shipment,
        asn.met_standardpackshipment AS std_pack_shipment,
        asn.met_asntransdate AS date_asnl,
        ec.met_asnerrorcodeid AS error,
        ec.met_name AS failure_code,
        vl.met_additionalinfo AS error_description,
        vl.met_errorwarningcodeid AS reason_auto_send_failed,
        asn.met_asntransdate AS asn_trans_date,
        asn.met_asndispatchdate AS asn_dispatch_date,
        asn.met_porequesteddeliverydate AS requested_delivery_date,
        asn.met_estimateddeliverdatetime AS estimated_delivery_date,
        asnl.met_expirydatebestbeforedate AS expiry_date,
        asn.SinkModifiedOn AS sink_modified_on,
        current_timestamp() AS created_dt,
        {{ var('platform_created_by_default') }} AS created_by,
        {{ var('source_system_cd_d365') }} AS source_system_cd
    FROM met_advancedshippingnotification AS asn
    JOIN met_advancedshippingnotificationline AS asnl
        ON asn.Id = asnl.met_asnheaderid
    LEFT JOIN purchtable AS pt
        ON asn.met_ponumber = pt.purchid
    LEFT JOIN met_asnvalidationlog AS vl
        ON asn.Id = vl.met_asnheaderid
    LEFT JOIN met_asnerrorcode AS ec
        ON ec.met_asnerrorcodeid = vl.met_errorwarningcodeid
)

SELECT *
FROM final