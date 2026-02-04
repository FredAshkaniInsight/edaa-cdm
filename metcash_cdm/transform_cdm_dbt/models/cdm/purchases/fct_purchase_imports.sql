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
             "`lh_cdm_cmn`.`dim_employee`",
             id_column="employee_sk",
             id_value=-1,
             columns_list=["first_name", "last_name", "created_dt", "updated_dt"],
             values_list=["\'unknown\'", "\'unknown\'", "current_timestamp()", "current_timestamp()"]    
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

WITH itmtable AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'itmtable') }}
    WHERE dataareaid IN (1000, 2000)
),

itmline AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'itmline') }}
    WHERE dataareaid IN (1000, 2000)
),

purchtable AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'purchtable') }}
    WHERE dataareaid IN (1000, 2000)
),

purchline AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'purchline') }}
    WHERE dataareaid IN (1000, 2000)
),

itmcontaineractivitytable AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'itmcontaineractivitytable') }}
    WHERE dataareaid IN (1000, 2000)
),

itmcontainertable AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'itmcontainertable') }}
    WHERE dataareaid IN (1000, 2000)
),

itmcosttrans AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'itmcosttrans') }}
    WHERE dataareaid IN (1000, 2000)
),

itmjourneytable AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'itmjourneytable') }}
    WHERE dataareaid IN (1000, 2000)
),

metpurchtable AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'metpurchtable') }}
    WHERE dataareaid IN (1000, 2000)
),


dim_location AS (
    SELECT *
    FROM {{ ref('dim_location') }}
    WHERE active_flag = 'Y'
),

dim_employee AS (
    SELECT *
    FROM {{ ref('dim_employee') }}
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
            'itl.dataareaid',
            'itl.shipdataarea',
            'itl.inventtransid'
        ]) }} AS pk_hash_sk,
        {{ generate_date_surrogate_key('pt.createddatetime') }} AS date_po_ordered_sk,
        {{ generate_date_surrogate_key('pt.deliverydate') }} AS date_po_expected_sk,
        COALESCE(de.employee_sk, -1) AS employee_sk,
        COALESCE(dl.location_sk, -1) AS location_sk,
        COALESCE(dv.vendor_sk, -1) AS vendor_sk,
        COALESCE(di.item_sk, -1) AS item_sk,
        it.dataareaid AS dataarea_id,
        it.shipid AS voyage_id,
        it.shipstatusid AS voyage_status,
        pt.purchid AS purch_id,
        pt.inventlocationid AS invent_location_id,
        CONCAT(it.dataareaid,itl.inventtransid) AS trans_rec_id,  -- DN 21/10/2025 added
	    itl.recid AS recid, -- DN 21/10/2025 added
        itl.inventtransid AS invent_trans_id,
        pt.orderaccount AS order_account,
        pl.itemid AS item_id,
        pt.currencycode AS currency_code,
        it.shiplocalforwarder AS agent_freight_forwarder,
        it.shipfromport AS from_port,
        it.shiptoport AS destination_port,
        it.shipjourneyid AS journey_template,
        it.dlvmodeid AS mode_of_delivery,
        it.shipdate AS ship_date,
        it.shipvesselid AS vessel,
        it.shipvoyage AS voyage,
        icat.shipactualdays AS actual_days,
        icat.actualenddate AS actual_end_date,
        DATEDIFF(DAY, icat.esimateddate, icat.startdate) AS estimated_days,
        icat.shipactivityid AS ship_activity,
        icat.esimateddate AS ship_estimated_end_date,
        icat.shiplegid AS ship_leg,
        icat.notes AS ship_note,
        icat.startdate AS ship_startdate,
        icont.shipcontainertypeid AS ship_container_type,
        icost.estimatedcurrency AS estimated_currency,
        icost.shipestimatedcost AS voyage_estimated_cost_amt_local,
        ijt.description AS journey_description,
        itl.shipcontainerid AS container,
        itl.volume AS container_volume,
        itl.weight AS container_weight,
        itl.lineamountmst AS voyage_estimated_cost_amt,
        pl.itmarrivalgroupid AS itm_arrival_group_id,
        pl.itmcustomsdescid AS itm_customs_desc_id,
        pl.itmdate AS itm_date,
        pl.itmexfactorydate AS itm_ex_factory_date,
        pl.itmfreightresponsibility AS itm_freight_responsibility,
        pl.itmfromport AS itm_from_port,
        pl.itmid AS itm_id,
        pl.itmintostoredate AS itm_into_store_date,
        pl.itmoverunder AS itm_over_under,
        pl.itmoverundertransid AS itm_over_under_trans_id,
        pl.itmstatusid AS itm_status_id,
        mpt.poimpgoodsreadynoltrthandate AS goods_ready_no_later_than,
        mpt.poimplastshipdate AS last_shipment_date,
        DATE(pt.createddatetime) AS po_header_created_date,
        DATE(pt.deliverydate) AS updated_expected_delivery_date,
        GREATEST(
            COALESCE(it.sinkmodifiedon, TIMESTAMP('1900-01-01')),
            COALESCE(itl.sinkmodifiedon, TIMESTAMP('1900-01-01'))
        ) AS sink_modified_on,
        CURRENT_TIMESTAMP() AS created_dt,
        CURRENT_TIMESTAMP() AS updated_dt,
        {{ var('platform_created_by_default') }} AS created_by,
        {{ var('platform_created_by_default') }} AS updated_by,
        {{ var('source_system_cd_d365') }} AS source_system_cd,
        (COALESCE(it.isdelete, false) OR COALESCE(itl.isdelete, false)) AS is_deleted
    FROM itmtable it
    JOIN itmline itl 
        ON it.shipid = itl.shipid
    LEFT JOIN purchtable pt 
        ON pt.purchid = itl.transrefid
    LEFT JOIN purchline pl 
        ON itl.inventtransid = pl.inventtransid
        AND itl.transrefid = pl.purchid
        AND itl.dataareaid = pt.dataareaid
    LEFT JOIN itmcontaineractivitytable icat 
        ON itl.shipid = icat.shipid
        AND itl.transtype = 2
        AND icat.actualenddate IS NULL
        AND icat.dataareaid = pt.dataareaid
    LEFT JOIN itmcontainertable icont 
        ON icat.shipcontainerid = icont.shipcontainerid
        AND icont.dataareaid = pt.dataareaid
    LEFT JOIN itmcosttrans icost 
        ON icost.dataareaid = pt.dataareaid
        AND icost.transrecid = pt.recid
        AND icost.tableid = pt.tableid
    LEFT JOIN itmjourneytable ijt 
        ON ijt.journeyid = it.shipjourneyid
        AND ijt.dataareaid = pt.dataareaid
    LEFT JOIN metpurchtable mpt 
        ON mpt.purchtable = pt.recid
    LEFT JOIN dim_location dl 
        ON dl.branch_num = pt.inventlocationid
    LEFT JOIN dim_employee de 
        ON de.employee_cd = CONCAT(
            dl.bus_pillar_cd,
            dl.branch_num,
            pt.itembuyergroupid
        )
    LEFT JOIN dim_vendor dv 
        ON dv.supplier_cd = pt.orderaccount
        AND dv.assigned_wh = pt.inventlocationid
    LEFT JOIN dim_item di 
        ON di.product_cd = pl.itemid
        AND di.brch_num = pt.inventlocationid
        --AND di.dataareaid = pt.dataareaid
        AND di.source_system_cd IN (1, 20)
    WHERE IFNULL(it.shipid, '') <> ''
        AND IFNULL(itl.transrefid, '') <> ''
)

SELECT *
FROM final
WHERE sink_modified_on >= COALESCE((SELECT DATE_SUB(MAX(sink_modified_on), 1) FROM {{ this }}), '1900-01-01')
