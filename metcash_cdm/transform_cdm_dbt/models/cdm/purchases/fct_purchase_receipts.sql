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

WITH vendpackingslipjour AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'vendpackingslipjour') }}
    WHERE dataareaid IN (1000, 2000)
),

vendpackingsliptrans AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'vendpackingsliptrans') }}
    WHERE dataareaid IN (1000, 2000)
),

inventdim AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'inventdim') }}
    WHERE dataareaid IN (1000, 2000)
),

purchline AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'purchline') }}
    WHERE dataareaid IN (1000, 2000)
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
            'vpsj.dataareaid',
            'vpsj.sourcedocumentheader',
            'vpst.sourcedocumentline'
        ]) }} AS pk_hash_sk,
        COALESCE(dl.location_sk, -1) AS location_sk,
        COALESCE(dv.vendor_sk, -1) AS vendor_sk,
        COALESCE(di.item_sk, -1) AS item_sk,
        {{ generate_date_surrogate_key('vpst.deliverydate') }} AS date_delivery_sk,
        vpsj.dataareaid as dataarea_id,
        vpsj.sourcedocumentheader AS source_document_header,
        vpst.sourcedocumentline AS source_document_line,
        vpst.deliverydate AS delivery_date,
        vpst.origpurchid AS orig_purch_id,
        vpst.packingslipid AS packing_slip_id,
        vpst.inventtransid AS invent_trans_id,
        CONCAT(vpsj.dataareaid,vpst.inventtransid) AS trans_rec_id,  -- DN 21/10/2025 added
	    vpst.recid AS recid, -- DN 21/10/2025 added
        vpst.pdscwqty AS pds_cw_qty_rec,
        vpst.pdscwremain AS pds_cw_remain,
        vpst.purchaselinelinenumber AS purchase_line_line_number,
        vpst.remain AS remain,
        vpst.valuemst AS value_mst,
        vpst.lineamount_w AS value,
        vpst.inventqty AS qty_invent_units,
        vpst.qty AS qty_purch_units,
        vpst.inventqty / NULLIF(di.item_pack, 0) AS qty_sales_units,
        (vpst.inventqty / NULLIF(di.item_pack, 0)) * di.cigs_sleeve_contents AS sticks_sale_unit_rec,
        vpst.inventqty * di.cigs_sleeve_contents AS sticks_invent_unit_rec,
        CASE 
            WHEN vpst.qty = 0 THEN 'Open'
            WHEN vpst.qty = pl.qtyordered THEN 'Fully Received'
            WHEN vpst.qty < pl.qtyordered THEN 'Partial'
            ELSE NULL
        END AS delivery_status,
        idim.inventlocationid AS invent_location_id,
        vpsj.orderaccount AS order_account,
        vpst.itemid AS item_id,
        vpst.linenum AS line_number,
        GREATEST(
            COALESCE(vpsj.sinkmodifiedon, TIMESTAMP('1900-01-01')),
            COALESCE(vpst.sinkmodifiedon, TIMESTAMP('1900-01-01'))
        ) AS sink_modified_on,
        CURRENT_TIMESTAMP() AS created_dt,
        CURRENT_TIMESTAMP() AS updated_dt,
        {{ var('platform_created_by_default') }} AS created_by,
        {{ var('platform_created_by_default') }} AS updated_by,
        {{ var('source_system_cd_d365') }} AS source_system_cd,
        (COALESCE(vpsj.isdelete, false) OR COALESCE(vpst.isdelete, false)) AS is_deleted
    FROM vendpackingslipjour AS vpsj
    JOIN vendpackingsliptrans AS vpst 
        ON vpsj.packingslipid = vpst.packingslipid
        AND vpsj.purchid = vpst.origpurchid
        AND vpsj.dataareaid = vpst.dataareaid
        AND vpsj.recid = vpst.vendpackingslipjour
    LEFT JOIN inventdim AS idim 
        ON idim.inventdimid = vpst.inventdimid
        AND idim.dataareaid = vpst.dataareaid
    LEFT JOIN purchline pl
        ON pl.inventtransid = vpst.inventtransid
        AND pl.dataareaid = vpst.dataareaid
    LEFT JOIN dim_location dl
        ON dl.branch_num = idim.inventlocationid
    LEFT JOIN dim_vendor dv
        ON dv.supplier_cd = vpsj.orderaccount
        AND dv.assigned_wh = idim.inventlocationid
    LEFT JOIN dim_item di
        ON di.product_cd = vpst.itemid
        AND di.brch_num = idim.inventlocationid
        --AND di.dataareaid = vpst.dataareaid
        AND di.source_system_cd IN (1, 20)
    WHERE IFNULL(vpst.origpurchid,'') <> ''
)

SELECT *
FROM final
WHERE sink_modified_on >= COALESCE((SELECT DATE_SUB(MAX(sink_modified_on), 1) FROM {{ this }}), '1900-01-01')
