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
            )  }}'

        ]
    )
}}

WITH purchtable AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'purchtable') }}
    WHERE 
        dataareaid IN (1000, 2000)
        AND IFNULL(purchid,'') <> ''
),

purchtableversion AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'purchtableversion') }}
    WHERE dataareaid IN (1000, 2000)
),

purchlinehistory AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'purchlinehistory') }}
    WHERE dataareaid IN (1000, 2000)
),

purchline AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'purchline') }}
    WHERE dataareaid IN (1000, 2000)
),

metpurchline AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'metpurchline') }}
    WHERE dataareaid IN (1000, 2000)
),

metpochangereasoncodesetup AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'metpochangereasoncodesetup') }}
    WHERE dataareaid IN (1000, 2000)
),

metpurchtable AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'metpurchtable') }}
    WHERE dataareaid IN (1000, 2000)
),

reasontableref AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'reasontableref') }}
    WHERE dataareaid IN (1000, 2000)
),

inventbuyergroup AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'inventbuyergroup')}}
    WHERE dataareaid IN (1000, 2000)
),
 
hcmworker AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'hcmworker') }}
    WHERE dataareaid IN (1000, 2000)
),
 
dirpartytable AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'dirpartytable') }}
    WHERE dataareaid IN (1000, 2000)
),

gupiteminventorybaseprice AS (
    SELECT
        *,
        COALESCE(
            LEAST(
                NULLIF(todate, DATE('1900-01-01')),
                LEAD(fromdate) OVER (PARTITION BY itemid, accountrelation, dataareaid, pricetype ORDER BY fromdate)
            ),
            todate
        ) AS effective_todate
    FROM (
        SELECT
            *,
            ROW_NUMBER() OVER (PARTITION BY itemid, accountrelation, dataareaid, pricetype, fromdate ORDER BY createddatetime DESC) AS rn
        FROM {{ source('lh_sc_d365', 'gupitembaseprice') }}
        WHERE pricetype = '2' -- Inventory Base Price
        AND dataareaid IN (1000, 2000)
    ) k WHERE rn = 1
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

dim_employee AS (
    SELECT *
    FROM {{ ref('dim_employee') }}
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
        plh.qtyordered, 					-- new line added DN 05/01/2026
        plh.deliverydate,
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
        {{ generate_hash_key([
            'pl.dataareaid',
            'pl.inventtransid'
        ]) }} AS pk_hash_sk,
        {{ generate_date_surrogate_key('pt.deliverydate') }} AS date_expected_new_sk,
        {{ generate_date_surrogate_key('ptvE.deliverydate') }} AS date_expected_sk,
        {{ generate_date_surrogate_key('pt.createddatetime') }} AS date_ordered_sk,
        {{ generate_date_surrogate_key('mpt.poyarddappointmentenddatetime') }} AS po_appointment_end_sk,
        COALESCE(de.employee_sk, -1) AS employee_sk,
        COALESCE(dl.location_sk, -1) AS location_sk,
        COALESCE(dv.vendor_sk, -1) AS vendor_sk,
        COALESCE(di.item_sk, -1) AS item_sk,
        pt.dataareaid AS dataarea_id,
        pt.purchid AS purch_id,
        DATE(pt.createddatetime) AS po_header_created_date,
        pl.linenumber AS line_number,
        DATE(pl.createddatetime) AS po_line_created_date,
        pl.itemid AS item_id,
        CONCAT(pt.dataareaid,pl.inventtransid) AS trans_rec_id,  -- DN 21/10/2025 added
	    pl.recid AS recid, -- DN 21/10/2025 added
        pt.orderaccount AS order_account,
        pt.inventlocationid AS invent_location_id,
        ptvL.deliverydate AS expected_delivery_date, -- latest version per PO (ptv_latest)
        pt.currencycode AS currency_code,
        mpcr.changereasondesc AS change_reason_desc,
        CAST(NULL as BIGINT) AS poa_change_indicator,  -- Sathish 07-FEB-2026 , remove the column poachangeindicator as it is removed in PBMSBIZ
        mpl.volumeperqty AS volume_per_qty,
        mpl.weightperqty AS po_line_unit_weight,
        mpt.poasnsetting AS po_asn_setting,
        mpt.pobackordersetting AS po_back_order_setting,
        mpt.pochngsubmode AS po_chng_sub_mode,
        mpt.poimpdestinationport AS po_imp_destination_port,
        mpt.poimpgoodsreadynoltrthandate AS po_imp_goods_ready_no_ltr_than_date,
        mpt.posentflag AS po_sent_flag,
        mpt.poyarddappointmentid AS po_yard_appointment_id,
        mpt.poyarddappointmentstartdatetime AS po_yard_appointment_date,
        mpt.posubsource AS po_subsource,
        mpt.underbond AS under_bond,
        mpt.eventid AS event_id,
        mpt.poasnresp AS po_asn_resp,
        mpt.poedipoamsg AS edi_po_a_msg, -- Check transformation in CDL mapping
        mpt.poedifamsg AS edi_fa_msg,
        pl.barcode AS bar_code,
        pl.modifiedby AS po_modified_by,
        pt.reqattention AS attention_info,
        pt.confirmeddlv AS confirmed_delivery_date,
        pt.inventsiteid AS invent_site_id,
        pt.changerequestrequired AS change_request_required, -- Question raised in IssueTracker #1
        ptvE.deliverydate AS orig_expected_delivery_date,
        pt.itembuyergroupid AS item_buyer_group_id,
        pt.intercompanyorder AS inter_company_order,
        pt.purchname AS purch_name,
        pt.purchpoolid AS pool_id,
        pt.requester AS requester,
        pt.receiptdateconfirmed AS confirmed_receipt_date,
        pt.dlvterm AS delivery_terms,
        pt.documentstatus AS document_status,
        pt.purchstatus AS purch_status_code,
        ptvE.purchqty AS qty_orig_purch_units, 									-- modified DN 05/01/2025
        ptvE.qtyordered AS qty_orig_invent_units,								-- new line added DN 05/01/2026
        TRY_DIVIDE(CAST(IFNULL(ptvE.qtyordered, 0) AS DECIMAL(18,2)), di.item_pack) AS qty_orig_sales_units, 	-- new line added DN 05/01/2026
        rtr.reason AS reason_code,
        rtr.reasoncomment AS reason_comment,
        pl.name AS item_name,
        pl.taxitemgroup AS tax_item_group,
        pl.purchstatus AS line_status_code,
        pl.purchasetype AS purchase_type,
        pl.purchunit AS purch_unit,
        pl.blocked AS blocked,
        pl.taxgroup AS tax_group,
        pl.deliverydate AS requested_receipt_date, -- Question raised in IssueTracker #5
        pl.purchreceivednow AS received,
        pl.lineamount AS ordered_amount,
        pl.pdscwqty AS pds_cw_qty_ord,
        pl.purchprice AS purch_price,
        mpt.poedipoamsg AS po_edi_poa_flag, -- Question raised in IssueTracker #3,4
        mpt.poedipoamsg AS poa_confirm_flag,
        pl.purchqty AS qty_purch_units_ord,
        pl.qtyordered AS qty_invent_units_ord,
        TRY_DIVIDE(CAST(IFNULL(pl.qtyordered, 0) AS DECIMAL(18,2)), di.item_pack) AS qty_sales_units_ord,
        pl.inventtransid AS invent_trans_id,
        mpcr.changereasoncodetype AS change_reason_code_type,
        CASE 
            WHEN pt.vendgroup = 'Intercmp'
                THEN 'Internal'
            ELSE 'Not Internal'
            END AS vend_group,
        dpt.name AS planner_name,
        CASE 
            WHEN pt.purchstatus = 0
                THEN 'None'
            WHEN pt.purchstatus = 1
                THEN 'Open order'
            WHEN pt.purchstatus = 2
                THEN 'Received'
            WHEN pt.purchstatus = 3
                THEN 'Invoiced'
            WHEN pt.purchstatus = 4
                THEN 'Canceled'
            ELSE 'UNKNOWN'
            END AS purch_status_description,
        CASE 
            WHEN pt.documentstate = 0
                THEN 'Draft'
            WHEN pt.documentstate = 10
                THEN 'In review'
            WHEN pt.documentstate = 20
                THEN 'Rejected'
            WHEN pt.documentstate = 30
                THEN 'Approved'
            WHEN pt.documentstate = 35
                THEN 'In external review'
            WHEN pt.documentstate = 40 -- Changed status mapping after consultation with Rondell
                THEN 'Confirmed'
            WHEN pt.documentstate = 50
                THEN 'Finalized'
            ELSE 'UNKNOWN'
            END AS document_state,
        CASE 
            WHEN mpcr.changereasoncodetype = '0'
                THEN 'Metcash'
            WHEN mpcr.changereasoncodetype = '1'
                THEN 'Vendor'
            WHEN mpcr.changereasoncodetype = '2'
                THEN 'External'
            ELSE 'UNKNOWN'
            END AS change_reason_code_type_desc,
        TRY_DIVIDE(CAST(pl.qtyordered AS DECIMAL(18,2)), di.item_pack) * gibp.price AS line_amount_at_base_price_inventory,
        pl.purchprice - gibp.price AS proforma_amt_retained_cost,
        CASE 
            WHEN pt.purchstatus = 1
                THEN 'Open Order'
            WHEN pt.purchstatus = 2
                THEN 'Received'
            WHEN pt.purchstatus = 3
                THEN 'Invoiced'
            WHEN pt.purchstatus = 4
                THEN 'Canceled'
            ELSE '-'
            END AS line_status_description,
        CAST(IFNULL(pl.qtyordered, 0) AS DECIMAL(18, 2)) - CAST(IFNULL(pl.purchreceivednow, 0) AS DECIMAL(18, 2)) AS remaining_qty,
        CAST(IFNULL(pl.qtyordered, 0) AS DECIMAL(18, 2)) * CAST(IFNULL(di.item_weight, 0) AS DECIMAL(18, 2)) AS invent_weight,
        CAST(IFNULL(pl.qtyordered, 0) AS DECIMAL(18, 2)) * CAST(IFNULL(di.bottle_size, 0) AS DECIMAL(18, 2)) AS extended_literage,
        TRY_DIVIDE(CAST(IFNULL(pl.qtyordered, 0) AS DECIMAL(18,2)), di.item_pack) * di.cigs_sleeve_contents AS sticks_in_sales_unit,
        CAST(IFNULL(pl.qtyordered, 0) AS DECIMAL(18,2)) * di.cigs_sleeve_contents AS sticks_in_invent_unit,
        GREATEST(
            COALESCE(pt.sinkmodifiedon, TIMESTAMP('1900-01-01')),
            COALESCE(pl.sinkmodifiedon, TIMESTAMP('1900-01-01'))
        ) AS sink_modified_on,
        CURRENT_TIMESTAMP() AS created_dt,
        CURRENT_TIMESTAMP() AS updated_dt,
        {{ var('platform_created_by_default') }} AS created_by,
        {{ var('platform_created_by_default') }} AS updated_by,
        {{ var('source_system_cd_d365') }} AS source_system_cd,
        (COALESCE(pt.isdelete, false) OR COALESCE(pl.isdelete, false)) AS is_deleted
    FROM purchtable pt
    JOIN purchline pl ON pt.purchid = pl.purchid
        AND pt.dataareaid = pl.dataareaid
    LEFT JOIN metpurchline mpl ON pl.recid = mpl.purchline
        AND pt.dataareaid = mpl.dataareaid
    LEFT JOIN metpochangereasoncodesetup mpcr ON mpl.changereasoncode = mpcr.changereasoncode
    LEFT JOIN metpurchtable mpt ON pt.recid = mpt.purchtable
        AND mpt.dataareaid = pt.dataareaid
    LEFT JOIN reasontableref rtr ON pt.reasontableref = rtr.recid
        AND rtr.dataareaid = pt.dataareaid
    LEFT JOIN inventbuyergroup ibg ON ibg.group = pt.itembuyergroupid
        AND ibg.dataareaid = pt.dataareaid
    LEFT JOIN hcmworker hcm ON hcm.recid = ibg.metorderer
    LEFT JOIN dirpartytable dpt ON hcm.person = dpt.recid
    LEFT JOIN ptv_latest AS ptvL ON ptvL.purchid = pt.purchid
        AND ptvL.purchiddataareaid = pt.dataareaid
        AND ptvL.rn = 1
    LEFT JOIN ptv_earliest AS ptvE ON ptvE.purchid = pt.purchid
        AND ptvE.purchiddataareaid = pt.dataareaid
        AND ptvE.rn = 1
    LEFT JOIN gupiteminventorybaseprice gibp
        ON gibp.accountrelation = pt.orderaccount
        AND gibp.itemid = pl.itemid
        AND gibp.dataareaid = pt.dataareaid
        AND pt.createddatetime >= gibp.fromdate
        AND (
            COALESCE(gibp.effective_todate, DATE('1900-01-01')) = DATE('1900-01-01')
            OR pt.createddatetime < gibp.effective_todate
        )
    LEFT JOIN dim_location dl ON dl.branch_num = pt.inventlocationid
    LEFT JOIN dim_employee de ON de.employee_cd = CONCAT(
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
    -- WHERE pt.documentstate = 40 -- Confirmed POs     -- Removed the filter to include all POs as per the discussion with BAs and modelling team (27/08/2025)
    WHERE IFNULL(pl.purchid,'') <> ''
)

SELECT *
FROM final
WHERE sink_modified_on >= COALESCE((SELECT DATE_SUB(MAX(sink_modified_on), 1) FROM {{ this }}), '1900-01-01')
