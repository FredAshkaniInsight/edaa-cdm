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

WITH met_advancedshippingnotification AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'met_advancedshippingnotification') }}
),

met_advancedshippingnotificationline AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'met_advancedshippingnotificationline') }}
),

met_asnvalidationlog AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'met_asnvalidationlog') }}
),

met_asnerrorcode AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'met_asnerrorcode') }}
),

purchtable AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'purchtable') }}
),

purchline AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'purchline') }}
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

final AS (
    SELECT
        {{ generate_hash_key([
            'asn.met_advancedshippingnotificationid',
            'asnl.met_advancedshippingnotificationlineid',
            'vl.met_asnvalidationlogid'
        ]) }} AS pk_hash_sk,
        COALESCE(dl.location_sk, -1) AS location_sk,
        COALESCE(dv.vendor_sk, -1) AS vendor_sk,
        {{ generate_date_surrogate_key('asn.met_asntransdate') }} AS date_asn_trans_sk,
        {{ generate_date_surrogate_key('asn.met_asndispatchdate') }} AS date_asn_dispatch_sk,
        {{ generate_date_surrogate_key('asn.met_porequesteddeliverydate') }} AS date_requested_delivery_sk,
        {{ generate_date_surrogate_key('asn.met_estimateddeliverdatetime') }} AS date_estimated_delivery_sk,
        {{ generate_date_surrogate_key('asnl.met_expirydatebestbeforedate') }} AS date_expiry_sk,
        COALESCE(di.item_sk, -1) AS item_sk,
        asn.met_advancedshippingnotificationid AS asn_id,
        asnl.met_advancedshippingnotificationlineid AS asn_line_id,
        vl.met_asnvalidationlogid AS asn_validation_log_id,
        asn.met_companyidname as dataarea_id, 								--DN 4/11/2025
		pl.inventtransid AS invent_trans_id, 								--DN 4/11/2025
		CONCAT(asn.met_companyidname, pl.inventtransid) AS trans_rec_id,  	--DN 4/11/2025
        asn.met_name AS asn_number,
        asn.met_ponumber AS purch_id,
        asnl.met_asnlinenumber AS asn_line,
        asnl.met_polinenumber AS line_number,
        asnl.met_itemnumber AS item_id,
        asn.met_vendornumber AS order_account,
        asn.met_warehouseidentifier AS invent_location_id,
        asnl.met_gtin AS purch_gtin,
        asnl.met_sscc AS sscc,
        asnl.met_deliveryquantity AS asn_qty,
        asnl.met_weight AS weight_asnl,
        asn.statuscode AS asn_status,
        asn.met_asnconfirmed AS asn_confirmed,
        asn.met_mixeditempallets AS mixed_item_pallets,
        asn.met_shipmentcompletesorder AS shipment_cmplts_order,
        asn.met_splitshipment AS split_shipment,
        asn.met_standardpackshipment AS std_pack_shipment,
        ec.met_asnerrorcodeid AS error,
        CASE 
            WHEN ec.met_name = 'ASN Reused' THEN 'Yes'
            ELSE 'No' 
        END AS reused,
        ec.met_name AS failure_code,
        vl.met_additionalinfo AS error_description,
        vl.met_errorwarningcodeid AS reason_auto_send_failed,
        asn.met_asntransdate AS asn_trans_date,
        asn.met_asndispatchdate AS asn_dispatch_date,
        asn.met_porequesteddeliverydate AS requested_delivery_date,
        asn.met_estimateddeliverdatetime AS estimated_delivery_date,
        asnl.met_expirydatebestbeforedate AS expiry_date,
        CASE 
            WHEN ec.met_name LIKE '%%Purchase order not found%%'
                OR ec.met_name LIKE '%%Invalid Order%%'
            THEN 'Y'
            ELSE 'N'
        END AS invalid_po,
        CASE 
            WHEN ec.met_name LIKE '%%Vendor Mismatched%%'
                OR ec.met_name LIKE '%%Vendor Not Found%%'
            THEN 'Y'
            ELSE 'N'
        END AS dif_shp,
        CASE 
            WHEN ec.met_name LIKE '%%Invalid Delivery Date%%'
            THEN 'Y'
            ELSE 'N'
        END AS dlv_dt_ex,
        CASE 
            WHEN asn.statuscode = 4
            THEN 'Y'
            ELSE 'N'
        END AS lin_rej,
        CASE 
            WHEN ec.met_name = 'Duplicate ASN'
            THEN 'Yes'
            ELSE 'No'
        END AS duplicate_flag,
        COUNT(ec.met_asnerrorcodeid) OVER (PARTITION BY asn.met_ponumber) AS error_count,
        GREATEST(
            COALESCE(asn.sinkmodifiedon, TIMESTAMP('1900-01-01')),
            COALESCE(asnl.sinkmodifiedon, TIMESTAMP('1900-01-01'))
        ) AS sink_modified_on,
        CURRENT_TIMESTAMP() AS created_dt,
        CURRENT_TIMESTAMP() AS updated_dt,
        {{ var('platform_created_by_default') }} AS created_by,
        {{ var('platform_created_by_default') }} AS updated_by,
        {{ var('source_system_cd_d365') }} AS source_system_cd,
        (COALESCE(asn.isdelete, false) OR COALESCE(asnl.isdelete, false)) AS is_deleted
    FROM met_advancedshippingnotification AS asn 
    JOIN purchtable AS pt
        ON asn.met_ponumber = pt.purchid
    JOIN met_advancedshippingnotificationline AS asnl
        ON asn.Id = asnl.met_asnheaderid
	LEFT JOIN purchline as pl 						--DN 4/11/2025
		ON asn.met_ponumber = pl.purchid			--DN 4/11/2025
		AND asn.met_companyidname = pl.dataareaid	--DN 4/11/2025
		AND pl.itemid = asnl.met_itemnumber			--DN 4/11/2025
		AND pl.linenumber = asnl.met_polinenumber	--DN 4/11/2025
    LEFT JOIN met_asnvalidationlog AS vl
        ON asn.Id = vl.met_asnheaderid
    LEFT JOIN met_asnerrorcode AS ec
        ON ec.met_asnerrorcodeid = vl.met_errorwarningcodeid
    LEFT JOIN dim_location dl
        ON dl.branch_num = asn.met_warehouseidentifier
    LEFT JOIN dim_vendor dv
        ON dv.supplier_cd = asn.met_vendornumber
        AND dv.assigned_wh = asn.met_warehouseidentifier
    LEFT JOIN dim_item di
        ON di.product_cd = asnl.met_itemnumber
        AND di.brch_num = asn.met_warehouseidentifier
        AND di.source_system_cd IN (1, 20)
    WHERE IFNULL(asn.met_ponumber,'') <> ''
)

SELECT *
FROM final
WHERE sink_modified_on >= COALESCE((SELECT DATE_SUB(MAX(sink_modified_on), 1) FROM {{ this }}), '1900-01-01')