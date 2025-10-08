{{
    config(
        materialized='table'
    )
}}

WITH salestable AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'salestable') }}
),

salesline AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'salesline') }}
),

metsalesline AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'metsalesline') }}
),

metsalestable AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'metsalestable') }}
),

logisticspostaladdress AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'logisticspostaladdress') }}
),

mcrreturnsalestable AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'mcrreturnsalestable') }}
),

inventdim AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'inventdim') }}
),

hcmworker AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'hcmworker') }}
),

dirpartytable AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'dirpartytable') }}
),

retailsalesline AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'retailsalesline') }}
),

globaloptionsetmetadata AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'globaloptionsetmetadata') }}
),

markuptrans AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'markuptrans') }}
),

base AS (
    SELECT
        -- Keys
        st.dataareaid AS data_area_id,
        st.salesid AS sales_id,
        sl.linenum AS order_line_number,
        sl.linecreationsequencenumber AS line_sequence_num,
        sl.inventtransid AS invent_trans_id,

        -- Order Header
        st.salesoriginid AS sales_origin_id,
        st.salesstatus AS sales_status_code,
        COALESCE(gom_salesstatus.LocalizedLabel, 'Unknown') AS sales_status,
        st.salestype AS sales_type_code,
        COALESCE(gom_salestype.LocalizedLabel, 'Unknown') AS sales_type,
        mst.orderprocessingstatus AS order_processing_status_code,
        COALESCE(gom_orderprocessingstatus.LocalizedLabel, 'Unknown') AS order_processing_status,
        st.intercompanyorder AS inter_company_order,
        st.metsalesordertype AS met_sales_order_type,
        st.custgroup AS banner_group_cd,
        st.currencycode AS currency_code,

        -- Customer Information
        st.custaccount AS cust_account,
        st.customerref AS customer_ref,
        st.customerref AS customer_po_ref,
        st.invoiceaccount AS invoice_account,
        st.contactpersonid AS contact_person_id,
        st.deliverypostaladdress AS customer_delivery_address,
        --st.customerstate AS customer_state, cant find it

        -- Sales Representative
        hw.personnelnumber AS sales_responsible_id,
        dpt.name AS sales_rep_name,
        st.salesname AS sales_name,

        -- Line Item Details
        sl.itemid AS item_id,
        sl.salescategory AS category_code,
        sl.salesunit AS sales_unit,
        CASE WHEN msl.substitutioncode = 0 THEN 'N'
             ELSE 'Y'
        END AS item_substitute_flag,
        msl.substitutioncode AS substitution_code,
        CASE WHEN sl.isfreeitemline = 0 THEN 'N'
             WHEN sl.isfreeitemline = 1 THEN 'Y'
        END AS is_bonus_item,
        CASE WHEN sl.metbrokencaseforclaims = 0 THEN 'N'
             ELSE 'Y'
        END AS broken_case_flg,

        -- Quantities
        sl.qtyordered AS qty_ordered,
        sl.salesqty AS sold_units_sales_order,
        CASE WHEN sl.pdscwqty = 0 THEN sl.salesqty
             ELSE sl.pdscwqty
        END AS ordered_qty_in_sales_unit,
        sl.pdscwqty AS extended_catch_weight,
        sl.expectedretqty AS expected_ret_qty,
        sl.pdscwexpectedretqty AS pds_cw_expected_ret_qty,

        -- Prices and Amounts
        sl.salesprice AS unit_price,
        sl.lineamount AS order_line_amount,
        COALESCE((SELECT SUM(value)
         FROM markuptrans mt
         WHERE mt.transtableid = st.tableid
           AND mt.transrecid = st.recid
           AND mt.dataareaid = st.dataareaid), 0) AS header_line_charges,
        COALESCE((SELECT SUM(value)
         FROM markuptrans mt
         WHERE mt.transtableid = sl.tableid
           AND mt.transrecid = sl.recid
           AND mt.dataareaid = sl.dataareaid), 0) AS line_charge,
        msl.valueofduty AS case_inventory_price_including_duty,
        msl.salesunitweight AS sales_unit_weight,

        -- Routing and Logistics
        st.metroute AS met_route,
        st.metroutestopnum AS met_route_stop,
        msl.transferordernumber AS transfer_order_number,
        st.inventlocationid AS invent_location_id,
        st.inventsiteid AS invent_site_id,
        idm.inventstatusid AS invent_status_id,
        idm.wmslocationid AS original_location_id,

        -- Returns and Claims
        st.returnitemnum AS return_number,
        st.returnreasoncodeid AS return_reason_code_id,
        sl.returnstatus AS return_status,
        sl.inventtransidreturn AS invent_trans_id_return,
        sl.returndispositioncodeid AS update_inventory_line_flg,
        mst.parentclaimid AS parent_claim_id,
        mst.originalinvoice AS original_invoice,
        rsl.returnreasoncodeid AS return_reason_code_id,

        -- Special Handling
        st.mcrorderstopped AS do_not_process_flg,
        st.metcreditchecksalesorder AS met_credit_check_sales_order,
        st.returnreplacementid AS replacement,
        st.returnreplacementcreated AS upfront_replacement,
        mrst.applycredittoexchange AS apply_credit_to_exchange,
        mrst.advanceexchange AS advance_exchange,

        -- Additional Attributes
        mst.eventid AS event_id,
        st.tamdeductionid AS deduction_id,
        sl.sourcingvendaccount AS buy_from_vend_id,
        msl.purchasewmsfactor AS purchase_wms_factor,

        -- Dates
        st.receiptdaterequested AS receipt_date_requested,
        st.receiptdateconfirmed AS receipt_date_confirmed,
        st.shippingdaterequested AS shipping_date_requested,
        st.shippingdateconfirmed AS shipping_date_confirmed,

        -- D365 Audit Fields
        st.createddatetime AS sales_created_date_time,
        st.modifieddatetime AS sales_modified_date_time,
        st.createdby AS sales_created_by,
        st.modifiedby AS sales_modified_by

    FROM salestable st
    JOIN salesline sl
        ON sl.salesid = st.salesid
        AND sl.dataareaid = st.dataareaid
    JOIN metsalesline msl
        ON msl.salesline = sl.recid
        AND msl.dataareaid = sl.dataareaid
    JOIN metsalestable mst
        ON mst.salestable = st.recid
        AND mst.dataareaid = st.dataareaid
    LEFT JOIN logisticspostaladdress lpa
        ON st.deliverypostaladdress = lpa.recid
    LEFT JOIN mcrreturnsalestable mrst
        ON mrst.salestable = st.recid
    LEFT JOIN inventdim idm
        ON sl.inventdimid = idm.inventdimid
    LEFT JOIN hcmworker hw
        ON hw.recid = st.workersalesresponsible
    LEFT JOIN dirpartytable dpt
        ON dpt.recid = hw.person
    LEFT JOIN retailsalesline rsl
        ON rsl.salesline = sl.recid
    LEFT JOIN globaloptionsetmetadata gom_salesstatus
        ON gom_salesstatus.entityname = 'salestable'
        AND gom_salesstatus.optionsetname = 'salesstatus'
        AND gom_salesstatus.option = st.salesstatus
    LEFT JOIN globaloptionsetmetadata gom_salestype
        ON gom_salestype.entityname = 'salestable'
        AND gom_salestype.optionsetname = 'salestype'
        AND gom_salestype.option = st.salestype
    LEFT JOIN globaloptionsetmetadata gom_orderprocessingstatus
        ON gom_orderprocessingstatus.entityname = 'metsalestable'
        AND gom_orderprocessingstatus.optionsetname = 'orderprocessingstatus'
        AND gom_orderprocessingstatus.option = mst.orderprocessingstatus
)

SELECT *
FROM base
