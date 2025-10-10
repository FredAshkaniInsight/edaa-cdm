{{
    config(
        materialized='incremental',
        unique_key='pk_hash_sk',
        incremental_strategy='merge',
        merge_exclude_columns=['created_dt', 'created_by']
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

custinvoicejour AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'custinvoicejour') }}
),

custinvoicetrans AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'custinvoicetrans') }}
),

taxtrans AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'taxtrans') }}
),

taxtable AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'taxtable') }}
),

dim_location AS (
    SELECT *
    FROM {{ ref('dim_location') }}
    WHERE active_flag = 'Y'
),

dim_customer AS (
    SELECT *
    FROM {{ ref('dim_customer') }}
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

final AS (
    SELECT
        {{ generate_hash_key([
            'cij.dataareaid',
            'cij.invoiceid',
            'cit.linenum',
            'cit.linecreationsequencenumber'
        ]) }} AS pk_hash_sk,

        -- Surrogate Keys
        {{ generate_date_surrogate_key('cij.invoicedate') }} AS date_sk,
        COALESCE(dl.location_sk, -1) AS location_sk,
        COALESCE(dc.customer_sk, -1) AS customer_sk,
        COALESCE(di.item_sk, -1) AS item_sk,
        COALESCE(dv.vendor_sk, -1) AS vendor_sk,

        -- Keys
        cij.dataareaid AS data_area_id,
        st.salesid AS sales_id,
        sl.linenum AS order_line_number,
        sl.inventtransid AS invent_trans_id,
        cij.invoiceid AS invoice_id,
        cit.linenum AS invoice_line_number,
        cit.linecreationsequencenumber AS invoice_line_sequence_num,
        cit.qty AS qty_shipped,

        -- Order Fields
        COALESCE(gom_salestype.LocalizedLabel, 'Unknown') AS sales_type,
        st.salestype AS sales_type_code,
        st.salesoriginid AS sales_origin_id,
        st.custgroup AS cust_group,
        st.intercompanyorder AS inter_company_order,
        st.currencycode AS currency_code,
        COALESCE(gom_orderprocessingstatus.LocalizedLabel, 'Unknown') AS order_processing_status,
        mst.orderprocessingstatus AS order_processing_status_code,
        COALESCE(gom_salesstatus.LocalizedLabel, 'Unknown') AS sales_status,
        st.salesstatus AS sales_status_code,
        st.custaccount AS cust_account,
        cij.customerref AS customer_ref,
        st.customerref AS customer_po_ref,
        st.deliverypostaladdress AS customer_delivery_address,
        st.contactpersonid AS contact_person_id,
        st.invoiceaccount AS invoice_account,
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
        sl.qtyordered AS qty_ordered,
        sl.salesqty AS sold_units_sales_order,
        CASE WHEN sl.pdscwqty = 0 THEN sl.salesqty
             ELSE sl.pdscwqty
        END AS ordered_qty_in_sales_unit,
        sl.salesprice AS unit_price,
        sl.lineamount AS order_line_amount,
        COALESCE((SELECT SUM(value)
         FROM markuptrans mt
         WHERE mt.transtableid = sl.tableid
           AND mt.transrecid = sl.recid
           AND mt.dataareaid = sl.dataareaid), 0) AS line_charge,
        COALESCE((SELECT SUM(value)
         FROM markuptrans mt
         WHERE mt.transtableid = st.tableid
           AND mt.transrecid = st.recid
           AND mt.dataareaid = st.dataareaid), 0) AS header_line_charges,
        msl.valueofduty AS case_inventory_price_including_duty,
        msl.salesunitweight AS sales_unit_weight,
        st.metroute AS met_route,
        st.metroutestopnum AS met_route_stop,
        msl.transferordernumber AS transfer_order_number,
        st.inventlocationid AS invent_location_id,
        st.inventsiteid AS invent_site_id,
        idm.inventstatusid AS invent_status_id,
        idm.wmslocationid AS original_location_id,
        st.mcrorderstopped AS do_not_process_flg,
        st.metcreditchecksalesorder AS met_credit_check_sales_order,
        st.metsalesordertype AS met_sales_order_type,
        mst.eventid AS event_id,
        st.tamdeductionid AS deduction_id,
        sl.sourcingvendaccount AS buy_from_vend_id,
        msl.purchasewmsfactor AS purchase_wms_factor,
        hw.personnelnumber AS sales_responsible_id,
        dpt.name AS sales_rep_name,
        st.salesname AS sales_name,

        -- Invoice Fields
        CASE WHEN cit.linedisc = 0 THEN 'N'
             WHEN cit.linedisc = 1 THEN 'Y'
        END AS promo_line_flag,
        cij.invoicedate AS invoice_date,
        cij.invoiceamount AS invoice_amount,
        cit.metgrossweight AS gross_weight,
        cit.lineamount + cit.taxamount AS line_amount_incl_tax,
        CASE WHEN cit.pdscwqty = 0 THEN cit.qty
             ELSE cit.pdscwqty
        END AS invoiced_qty,
        CASE WHEN cit.salesunit = 'EA' THEN 0
             ELSE cit.qty
        END AS standard_case_qty,
        cit.lineamount AS invoice_line_amount,
        CASE WHEN cit.pdscwqty <> 0 THEN cit.pdscwqty
             WHEN cit.salesunit = 'EA' THEN cit.qty
             ELSE 0
        END AS standard_unit_qty,
        cit.pdscwqty AS extended_catch_weight,
        cit.lineamount AS extended_non_inventory_sales,
        cit.taxitemgroup AS tax_item_group,
        (SELECT MAX(ttrans.taxvalue)
         FROM taxtrans ttrans
         JOIN taxtable tt
           ON ttrans.taxcode = tt.taxcode
           AND ttrans.dataareaid = tt.dataareaid
         WHERE ttrans.inventtransid = cit.inventtransid
           AND ttrans.dataareaid = cit.dataareaid
           AND tt.taxaccountgroup = 'GST') AS gst_rate,
        COALESCE((SELECT SUM(ttrans.taxamount)
         FROM taxtrans ttrans
         JOIN taxtable tt
           ON ttrans.taxcode = tt.taxcode
           AND ttrans.dataareaid = tt.dataareaid
         WHERE ttrans.inventtransid = cit.inventtransid
           AND ttrans.dataareaid = cit.dataareaid
           AND tt.taxaccountgroup = 'GST'), 0) AS line_gst,
        (SELECT MAX(ttrans.taxvalue)
         FROM taxtrans ttrans
         JOIN taxtable tt
           ON ttrans.taxcode = tt.taxcode
           AND ttrans.dataareaid = tt.dataareaid
         WHERE ttrans.inventtransid = cit.inventtransid
           AND ttrans.dataareaid = cit.dataareaid
           AND tt.taxaccountgroup = 'WET') AS wet_rate,
        COALESCE((SELECT SUM(ttrans.taxamount)
         FROM taxtrans ttrans
         JOIN taxtable tt
           ON ttrans.taxcode = tt.taxcode
           AND ttrans.dataareaid = tt.dataareaid
         WHERE ttrans.inventtransid = cit.inventtransid
           AND ttrans.dataareaid = cit.dataareaid
           AND tt.taxaccountgroup = 'WET'), 0) AS line_wet,
        CASE cij.custgroup WHEN 'MT11' THEN 'Y' ELSE 'N' END AS internal_sales_flag,
        cij.intercompanyposted AS inter_company_posted,
        cij.intercompanypurchid AS inter_company_purch_id,
        cit.metlitres AS extended_litres,
        cit.discamount AS discount_amount,
        cit.qty * COALESCE(di.cigs_sleeve_contents, 0) AS cig_sleeve_qty,
        cit.inventqty * COALESCE(di.standard_cost_per_retailer_case, 0) AS line_cogs_amount,

        -- Dates
        cij.createddatetime AS invoice_created_date_time,
        st.createddatetime AS sales_created_date_time,
        st.modifieddatetime AS sales_modified_date_time,
        st.receiptdaterequested AS receipt_date_requested,
        st.receiptdateconfirmed AS receipt_date_confirmed,
        st.shippingdaterequested AS shipping_date_requested,
        st.shippingdateconfirmed AS shipping_date_confirmed,

        -- User Tracking
        st.createdby AS sales_created_by,
        st.modifiedby AS sales_modified_by,

        -- Metadata
        GREATEST(
            COALESCE(st.sinkmodifiedon, TIMESTAMP('1900-01-01')),
            COALESCE(sl.sinkmodifiedon, TIMESTAMP('1900-01-01')),
            COALESCE(msl.sinkmodifiedon, TIMESTAMP('1900-01-01')),
            COALESCE(mst.sinkmodifiedon, TIMESTAMP('1900-01-01')),
            COALESCE(lpa.sinkmodifiedon, TIMESTAMP('1900-01-01')),
            COALESCE(mrst.sinkmodifiedon, TIMESTAMP('1900-01-01')),
            COALESCE(idm.sinkmodifiedon, TIMESTAMP('1900-01-01')),
            COALESCE(hw.sinkmodifiedon, TIMESTAMP('1900-01-01')),
            COALESCE(dpt.sinkmodifiedon, TIMESTAMP('1900-01-01')),
            COALESCE(rsl.sinkmodifiedon, TIMESTAMP('1900-01-01')),
            COALESCE(cij.sinkmodifiedon, TIMESTAMP('1900-01-01')),
            COALESCE(cit.sinkmodifiedon, TIMESTAMP('1900-01-01'))
        ) AS sink_modified_on,
        CURRENT_TIMESTAMP() AS created_dt,
        CURRENT_TIMESTAMP() AS updated_dt,
        {{ var('platform_created_by_default') }} AS created_by,
        {{ var('platform_created_by_default') }} AS updated_by,
        {{ var('source_system_cd_d365') }} AS source_system_cd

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
    JOIN custinvoicejour cij
        ON cij.salesid = st.salesid
        AND cij.dataareaid = st.dataareaid
    JOIN custinvoicetrans cit
        ON cit.invoiceid = cij.invoiceid
        AND cit.salesid = cij.salesid
        AND cit.dataareaid = cij.dataareaid
        AND cit.inventtransid = sl.inventtransid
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
    LEFT JOIN dim_location dl
        ON dl.branch_num = st.inventlocationid
        AND dl.dataarea_id = cij.dataareaid
    LEFT JOIN dim_customer dc
        ON dc.customer_cd = st.custaccount
        AND dc.warehouse = st.inventlocationid
        AND dc.dataareaid = st.dataareaid
    LEFT JOIN dim_item di
        ON di.product_cd = cit.itemid
        AND di.brch_num = cij.inventlocationid
        AND di.source_system_cd IN (1, 20)
    LEFT JOIN dim_vendor dv
        ON dv.supplier_cd = sl.sourcingvendaccount
        AND dv.assigned_wh = st.inventlocationid
    WHERE st.dataareaid IN ('1000', '2000')
        AND st.salesstatus = 3 -- Invoiced only
        AND st.salestype = 3  -- Sales orders only
        AND st.metsalesordertype IS NOT NULL -- No missing order types
        AND st.metsalesordertype NOT IN ('CHARGE THROUGH', '') -- No charge through orders
)

SELECT *
FROM final
WHERE sink_modified_on >= COALESCE((SELECT DATE_SUB(MAX(sink_modified_on), 1) FROM {{ this }}), '1900-01-01')
