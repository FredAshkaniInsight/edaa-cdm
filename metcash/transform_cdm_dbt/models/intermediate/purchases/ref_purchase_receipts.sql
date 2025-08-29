{{
    config(
        materialized='incremental',
        incremental_strategy='append'
    )
}}

WITH vendpackingslipjour AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'vendpackingslipjour') }}
    WHERE sinkmodifiedon > (SELECT COALESCE(MAX(sink_modified_on), '1900-01-01') FROM {{ this }})
),

vendpackingsliptrans AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'vendpackingsliptrans') }}
),

inventdim AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'inventdim') }}
),

final AS (
    SELECT
        vpsj.dataareaid AS data_area_id,
        vpst.packingslipid AS packing_slip_id,
        vpst.origpurchid AS orig_purch_id,
        vpst.linenum AS line_number,
        vpst.purchaselinelinenumber AS purchase_line_line_number,
        vpst.itemid AS item_id,
        vpsj.orderaccount AS order_account,
        idim.inventlocationid AS invent_location_id,
        vpst.inventtransid AS invent_trans_id,
        vpst.packingslipid AS receiving_number,
        vpst.inventqty AS qty_invent_units,
        vpst.qty AS qty_purch_units,
        vpst.remain AS remain,
        vpst.pdscwqty AS pds_cw_qty_rec,
        vpst.pdscwremain AS pds_cw_remain,
        vpst.valuemst AS value_mst,
        vpst.deliverydate AS delivery_date,
        vpsj.deliverydate AS received_date_time,
        vpsj.sinkmodifiedon AS sink_modified_on,
        CURRENT_TIMESTAMP() AS created_dt,
        {{ var('platform_created_by_default') }} AS created_by,
        {{ var('source_system_cd_d365') }} AS source_system_cd
    FROM vendpackingslipjour AS vpsj
    JOIN vendpackingsliptrans AS vpst 
        ON vpsj.packingslipid = vpst.packingslipid
        AND vpsj.purchid = vpst.origpurchid
        AND vpsj.dataareaid = vpst.dataareaid
    LEFT JOIN inventdim AS idim 
        ON idim.inventdimid = vpst.inventdimid
        AND idim.dataareaid = vpst.dataareaid
)

SELECT *
FROM final
