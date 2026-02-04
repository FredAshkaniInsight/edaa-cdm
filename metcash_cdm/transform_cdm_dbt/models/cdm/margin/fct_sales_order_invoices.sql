{{
    config(
        materialized='incremental',
        unique_key='pk_hash_sk',
        incremental_strategy='merge',
        merge_exclude_columns=['created_dt', 'created_by'],
        pre_hook=[
            '{{ handle_unknown_dimension(
                "`lh_cdm_cmn`.`dim_location`",
                id_column="location_sk",
                id_value=-1,
                columns_list=["branch_long_nm", "created_dt", "updated_dt"],
                values_list=["\'unknown\'", "current_timestamp()", "current_timestamp()"]
            ) }}',

            '{{ handle_unknown_dimension(
                "`lh_cdm_cmn`.`dim_item`",
                id_column="item_sk",
                id_value=-1,
                columns_list=["product_cd", "created_dt", "updated_dt"],
                values_list=["\'unknown\'", "current_timestamp()", "current_timestamp()"]
            ) }}',

            '{{ handle_unknown_dimension(
                "`lh_cdm_cmn`.`dim_customer`",
                id_column="customer_sk",
                id_value=-1,
                columns_list=["customer_cd", "created_dt", "updated_dt"],
                values_list=["\'unknown\'", "current_timestamp()", "current_timestamp()"]
            ) }}',

            '{{ handle_unknown_dimension(
                "`lh_cdm_cmn`.`dim_vendor`",
                id_column="vendor_sk",
                id_value=-1,
                columns_list=["supplier_nm", "created_dt", "updated_dt"],
                values_list=["\'unknown\'", "current_timestamp()", "current_timestamp()"]
            ) }}'
        ]    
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
    FROM {{ source('lh_sc_d365', 'GlobalOptionsetMetadata') }}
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

reasontable AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'reasontable') }}
),

custconfirmtrans AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'custconfirmtrans') }}
),

custconfirmjour AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'custconfirmjour') }}
),

metsaleslinepricecomponent AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'metsaleslinepricecomponent') }}
),

metcomponentcode AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'metcomponentcode') }}
),

metsaleslinepricecomponentdetail AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'metsaleslinepricecomponentdetail') }}
),

metwaveline AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'metwaveline') }}
),

-- SUBQUERIES --

_custconfirmjour AS (
    SELECT 
        trans.qty, 
        trans.inventtransid, 
        jour.salesid 
    FROM custconfirmtrans AS trans
    INNER JOIN custconfirmjour AS jour
        ON jour.confirmid = trans.confirmid
        AND jour.confirmdate = trans.confirmdate
        AND jour.salesid = trans.salesid
    ORDER BY jour.createddatetime ASC
    LIMIT 1
),

_metsaleslinepricecomponent_a AS (
    SELECT 
        mslpc.inventtransid, 
        mslpc.dataareaid, 
        SUM(mslpc.value) AS value
    FROM metsaleslinepricecomponent AS mslpc
    INNER JOIN metcomponentcode AS mcc
        ON mslpc.component = mcc.component
        AND mcc.dataareaid = mslpc.dataareaid
    INNER JOIN globaloptionsetmetadata AS g_pc
        ON g_pc.EntityName = 'metcomponentcode'
        AND g_pc.OptionSetName = 'pricecomponent' 
        AND g_pc.Option = mcc.pricecomponent
    WHERE g_pc.LocalizedLabel = 'Base Price'
        AND mcc.component IN ('Actual Cost', 'Market Cost', 'PBH')
    GROUP BY mslpc.inventtransid, mslpc.dataareaid
),

_metsaleslinepricecomponent_b AS (
    SELECT 
        mslpc.inventtransid, 
        mslpc.dataareaid, 
        SUM(mslpc.value) AS value
    FROM metsaleslinepricecomponent AS mslpc
    INNER JOIN metcomponentcode AS mcc 
        ON mslpc.component = mcc.component 
        AND mcc.dataareaid = mslpc.dataareaid
    INNER JOIN globaloptionsetmetadata AS g_pc 
        ON g_pc.EntityName = 'metcomponentcode' 
        AND g_pc.OptionSetName = 'pricecomponent' 
        AND g_pc.Option = mcc.pricecomponent
    WHERE g_pc.LocalizedLabel = 'Discounts' 
        AND mslpc.component IN ('Promotion', 'Deal')
    GROUP BY mslpc.inventtransid, mslpc.dataareaid
),

_metsaleslinepricecomponent_c AS (
    SELECT 
        mslpc.inventtransid, 
        mslpc.dataareaid, 
        SUM(mslpc.value) AS value
    FROM metsaleslinepricecomponent AS mslpc
    INNER JOIN metcomponentcode AS mcc 
        ON mslpc.component = mcc.component 
        AND mcc.dataareaid = mslpc.dataareaid
    INNER JOIN globaloptionsetmetadata AS g_pc 
        ON g_pc.EntityName = 'metcomponentcode' 
        AND g_pc.OptionSetName = 'pricecomponent' 
        AND g_pc.Option = mcc.pricecomponent
    WHERE g_pc.LocalizedLabel = 'Line Charges' 
        AND mslpc.component IN ('Admin Fee',
                                'Base Deal',
                                'Broken case Fee',
                                'CCC TIC Nat Rebate',
                                'Credit Card Fee',
                                'Delivery Fee',
                                'Finance Fee',
                                'Foodworks PP',
                                'Handling Fee',
                                'Levy Charge',
                                'Pick Fee',
                                'Price Match',
                                'Refrigeration Fee',
                                'RMS Fee',
                                'Service Fee',
                                'Short term Supply Fee',
                                'Tobacco Imports',
                                'Tobacco Levy',
                                'Tobacco Levy',
                                'Tobacco OIR',
                                'Tobacco Service Fee',
                                'Ullage Allowance', 
                                'Volumetric Rebate')
    GROUP BY mslpc.inventtransid, mslpc.dataareaid
),

_metsaleslinepricecomponent_d AS (
    SELECT 
        mslpc.inventtransid, 
        mslpc.dataareaid, 
        SUM(mslpc.value) AS value
    FROM metsaleslinepricecomponent AS mslpc
    INNER JOIN metcomponentcode AS mcc 
        ON mslpc.component = mcc.component 
        AND mcc.dataareaid = mslpc.dataareaid
    INNER JOIN globaloptionsetmetadata AS g_pc 
        ON g_pc.EntityName = 'metcomponentcode' 
        AND g_pc.OptionSetName = 'pricecomponent' 
        AND g_pc.Option = mcc.pricecomponent
    WHERE g_pc.LocalizedLabel = 'Discounts' 
        AND mslpc.component IN ('Promotion', 'Deal')
    GROUP BY mslpc.inventtransid, mslpc.dataareaid
),

_metsaleslinepricecomponent_e AS (
    SELECT 
        mslpc.inventtransid, 
        mslpc.dataareaid, 
        SUM(mslpc.value) AS value
    FROM metsaleslinepricecomponent AS mslpc
    INNER JOIN metcomponentcode AS mcc
        ON mslpc.component = mcc.component 
        AND mcc.dataareaid = mslpc.dataareaid
    INNER JOIN globaloptionsetmetadata AS g_pc 
        ON g_pc.EntityName = 'metcomponentcode' 
        AND g_pc.OptionSetName = 'pricecomponent' 
        AND g_pc.Option = mcc.pricecomponent
    WHERE (g_pc.LocalizedLabel = 'Line Charges' 
        AND mslpc.component IN ('Foodworks PP', 'Tobacco OIR')) 
        OR (g_pc.LocalizedLabel = 'Margins' AND mslpc.component IN ('B&G Fee', 'B&G PM', 'B&G PRR'))
    GROUP BY mslpc.inventtransid, mslpc.dataareaid
),

_metsaleslinepricecomponent_f AS (
    SELECT 
        mslpc.inventtransid, 
        mslpc.dataareaid, 
        SUM(mslpc.value) AS value
    FROM metsaleslinepricecomponent AS mslpc
    INNER JOIN metcomponentcode AS mcc 
        ON mslpc.component = mcc.component 
        AND mcc.dataareaid = mslpc.dataareaid
    INNER JOIN globaloptionsetmetadata AS g_pc 
        ON g_pc.EntityName = 'metcomponentcode' 
        AND g_pc.OptionSetName = 'pricecomponent' 
        AND g_pc.Option = mcc.pricecomponent
    WHERE g_pc.LocalizedLabel = 'Margins' 
        AND mslpc.component IN ('Excise')
    GROUP BY mslpc.inventtransid, mslpc.dataareaid
),

_metsaleslinepricecomponent_g AS (
    SELECT 
        mslpc.inventtransid, 
        mslpc.dataareaid, 
        SUM(mslpc.value) AS value
    FROM metsaleslinepricecomponent AS mslpc
    INNER JOIN metcomponentcode AS mcc
        ON mslpc.component = mcc.component
        AND mcc.dataareaid = mslpc.dataareaid
    INNER JOIN globaloptionsetmetadata AS g_pc 
        ON g_pc.EntityName = 'metcomponentcode' 
        AND g_pc.OptionSetName = 'pricecomponent' 
        AND g_pc.Option = mcc.pricecomponent
    WHERE g_pc.LocalizedLabel = 'Line Charges' 
        AND mslpc.component IN ('Admin Fee', 
                                'Base Deal', 
                                'Broken case Fee', 
                                'CCC TIC Nat Rebate', 
                                'Credit Card Fee', 
                                'Delivery Fee', 
                                'Finance Fee', 
                                'Foodworks PP', 
                                'Handling Fee', 
                                'Levy Charge', 
                                'Pick Fee', 
                                'Price Match', 
                                'Refrigeration Fee', 
                                'RMS Fee', 
                                'Service Fee', 
                                'Short term Supply Fee', 
                                'Tobacco Imports', 
                                'Tobacco Levy', 
                                'Tobacco OIR', 
                                'Tobacco Service Fee', 
                                'Ullage Allowance', 
                                'Volumetric Rebate')
    GROUP BY mslpc.inventtransid, mslpc.dataareaid
),

_metsaleslinepricecomponent_aa AS (
    SELECT 
        mslpcd.inventtransid, 
        mslpcd.dataareaid, 
        SUM(mslpcd.vendorvalue) as vendorvalue
    FROM metsaleslinepricecomponent AS mslpc
    INNER JOIN metsaleslinepricecomponentdetail AS mslpcd 
        ON mslpcd.inventtransid = mslpc.inventtransid 
        AND mslpcd.component = mslpc.component 
        AND mslpcd.pricecoderef = mslpc.pricecoderef 
        AND mslpcd.dataareaid = mslpc.dataareaid
    WHERE mslpcd.component = 'Promotion'
    GROUP BY mslpcd.inventtransid, mslpcd.dataareaid

),

_metsaleslinepricecomponent_bb AS (
    SELECT 
        mslpcd.inventtransid, 
        mslpcd.dataareaid, 
        SUM(mslpcd.value) as value
    FROM metsaleslinepricecomponent AS mslpc
    INNER JOIN metsaleslinepricecomponentdetail AS mslpcd 
        ON mslpcd.inventtransid = mslpc.inventtransid 
        AND mslpcd.component = mslpc.component 
        AND mslpcd.pricecoderef = mslpc.pricecoderef 
        AND mslpcd.dataareaid = mslpc.dataareaid
    WHERE mslpcd.component = 'Promotion' AND mslpcd.code = 'MPO'
    GROUP BY mslpcd.inventtransid, mslpcd.dataareaid

),

_metsaleslinepricecomponent_cc AS (
    SELECT 
        mslpcd.inventtransid, 
        mslpcd.dataareaid, 
        SUM(mslpcd.value) as value
    FROM metsaleslinepricecomponent AS mslpc
    INNER JOIN metsaleslinepricecomponentdetail AS mslpcd 
        ON mslpcd.inventtransid = mslpc.inventtransid 
        AND mslpcd.component = mslpc.component 
        AND mslpcd.pricecoderef = mslpc.pricecoderef 
        AND mslpcd.dataareaid = mslpc.dataareaid
    WHERE mslpcd.component = 'Override'
    GROUP BY mslpcd.inventtransid, mslpcd.dataareaid
),

_metsaleslinepricecomponent_dd AS (
    SELECT 
        mslpcd.inventtransid,
        mslpcd.dataareaid, 
        SUM(mslpcd.value) as value
    FROM metsaleslinepricecomponent AS mslpc
    INNER JOIN metsaleslinepricecomponentdetail AS mslpcd 
        ON mslpcd.inventtransid = mslpc.inventtransid 
        AND mslpcd.component = mslpc.component 
        AND mslpcd.pricecoderef = mslpc.pricecoderef 
        AND mslpcd.dataareaid = mslpc.dataareaid
    WHERE mslpcd.component = 'Promotion' AND mslpcd.code = 'SCO'
    GROUP BY mslpcd.inventtransid, mslpcd.dataareaid
),

_metsaleslinepricecomponent_ee AS (
    SELECT 
        mslpcd.inventtransid, 
        mslpcd.dataareaid, 
        SUM(mslpcd.vendorvalue) AS vendorvalue
    FROM metsaleslinepricecomponent AS mslpc
    INNER JOIN metsaleslinepricecomponentdetail AS mslpcd 
        ON mslpcd.inventtransid = mslpc.inventtransid 
        AND mslpcd.component = mslpc.component 
        AND mslpcd.pricecoderef = mslpc.pricecoderef 
        AND mslpcd.dataareaid = mslpc.dataareaid
    WHERE mslpcd.component IN ('Promotion','Deal') AND mslpcd.code = 'CLM' AND mslpcd.value = '0'
    GROUP BY mslpcd.inventtransid, mslpcd.dataareaid
),

_metsaleslinepricecomponent_ff AS (
    SELECT 
        mslpcd.inventtransid, 
        mslpcd.dataareaid, 
        SUM(mslpcd.value) AS value
    FROM metsaleslinepricecomponent AS mslpc
    INNER JOIN metsaleslinepricecomponentdetail AS mslpcd 
        ON mslpcd.inventtransid = mslpc.inventtransid 
        AND mslpcd.component = mslpc.component 
        AND mslpcd.pricecoderef = mslpc.pricecoderef 
        AND mslpcd.dataareaid = mslpc.dataareaid
    WHERE mslpcd.component = 'Ullage Allowance'
    GROUP BY mslpcd.inventtransid, mslpcd.dataareaid
),

_metsaleslinepricecomponent_gg AS (
    SELECT 
        mslpcd.inventtransid, 
        mslpcd.dataareaid, 
        SUM(mslpcd.value) as value
    FROM metsaleslinepricecomponent AS mslpc
    INNER JOIN metsaleslinepricecomponentdetail AS mslpcd 
        ON mslpcd.inventtransid = mslpc.inventtransid 
        AND mslpcd.component = mslpc.component 
        AND mslpcd.pricecoderef = mslpc.pricecoderef 
        AND mslpcd.dataareaid = mslpc.dataareaid
    WHERE mslpcd.component = 'Price Match'
    GROUP BY mslpcd.inventtransid, mslpcd.dataareaid
),

_metsaleslinepricecomponent_hh AS (
    SELECT 
        mslpcd.inventtransid, 
        mslpcd.dataareaid, 
        mslpcd.code
    FROM metsaleslinepricecomponent AS mslpc
    INNER JOIN metsaleslinepricecomponentdetail AS mslpcd 
        ON mslpcd.inventtransid = mslpc.inventtransid 
        AND mslpcd.component = mslpc.component 
        AND mslpcd.pricecoderef = mslpc.pricecoderef 
        AND mslpcd.dataareaid = mslpc.dataareaid
    WHERE mslpcd.component = 'Override'
),

-- MASTER TABLES --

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
        sl.linenum AS order_number_line,
        sl.inventtransid AS invent_trans_id,
        cij.invoiceid AS invoice_id,
        cit.linenum AS invoice_line_number,
        cit.linecreationsequencenumber AS invoice_line_sequence_num,
        cit.qty AS qty_shipped,

        -- Order Fields
        st.salesoriginid AS sales_origin_id,
        st.intercompanyorder AS inter_company_order,
        st.currencycode AS currency_code,
        COALESCE(gom_orderprocessingstatus.LocalizedLabel, 'Unknown') AS order_processing_status,
        COALESCE(gom_salesstatus.LocalizedLabel, 'Unknown') AS sales_status,
        st.custaccount AS cust_account,
        cij.customerref AS customer_ref,
        st.customerref AS customer_po_ref,
        st.invoiceaccount AS invoice_account,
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
        END AS broken_case_flag,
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
        st.metcreditchecksalesorder AS met_credit_check_sales_order,
        st.metsalesordertype AS met_sales_order_type,
        mst.eventid AS event_id,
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
        CASE cij.custgroup WHEN 'MT11' THEN 'Y' ELSE 'N' END AS internal_flag,
        cij.intercompanyposted AS inter_company_posted,
        cij.intercompanypurchid AS inter_company_purch_id,
        cit.metlitres AS extended_litres,
        cit.discamount AS discount_amount,
        cit.qty * COALESCE(di.cigs_sleeve_contents, 0) AS cig_sleeve_qty,
        cit.inventqty * COALESCE(di.standard_cost_per_retailer_case, 0) AS line_cogs_amount,

        msl.reasonid AS fulfillment_cd,  --Iteration 2
        rt.description AS fulfillment_dsc,  --Iteration 2

        -- Dates
        cij.createddatetime AS invoice_created_date_time,
        st.createddatetime AS sales_created_date_time,
        st.modifieddatetime AS sales_modified_date_time,
        st.receiptdaterequested AS receipt_date_requested,
        st.receiptdateconfirmed AS receipt_date_confirmed,
        st.shippingdaterequested AS shipping_date_requested,
        st.shippingdateconfirmed AS shipping_date_confirmed,

        ----Iteration 2-----
        g_st.LocalizedLabel AS order_type,
        st.metsalesordertype AS invoice_typ,
        (sl.salesprice*sl.salesqty) - COALESCE(
            (SELECT 
                SUM(ttrans.taxamount)
            FROM taxtrans AS ttrans
            JOIN taxtable AS tt
                ON ttrans.taxcode = tt.taxcode
                AND ttrans.dataareaid = tt.dataareaid
            WHERE ttrans.inventtransid = cit.inventtransid
                AND ttrans.dataareaid = cit.dataareaid
                AND tt.taxaccountgroup = 'GST'
            ), 0) AS total_cost_xmt, --Total Cost Amount
        COALESCE((
            SELECT
                SUM(value)
            FROM markuptrans AS mt
            WHERE mt.transtableid = st.tableid
                AND mt.transrecid = st.recid
                AND mt.dataareaid = st.dataareaid
            ), 0)*cit.qty AS broken_load_xmt,
        cct.qty AS orig_ordered_qty, --Ordered Quantity (Original)
        cij.sumtax AS gst_amt, --Actual GST Amount
        (sl.salesprice*sl.salesqty) AS extended_gross_sales, --Extended Gross Sales
        a.value AS base_case_rate,
        --CASE WHEN pe_im.price_match_flag = 'Y' THEN b.value END AS funded_claim_xmt, --no longer required
        c.value AS margin_xmt,
        --CASE WHEN pe_im.price_match_flag = 'N' THEN d.value END AS unfunded_claim_xmt, -no longer required
        e.value AS warehouse_sales_fee_xmt,
        f.value AS duty_free_cost_xmt,
        g.value AS warehouse_sales_xmt,
        aa.vendorvalue AS claim_vendor_xmt,
        bb.value AS mpo_allowance_xmt,
        cc.value AS price_override_amt,
        dd.value AS sco_allowance_xmt,
        ee.vendorvalue AS shorten_buy_income_xmt,
        ff.value AS ullage_allowance_xmt,
        gg.value AS vendor_price_match_xmt,
        hh.code AS price_override_cd,
        mwl.waveid AS wave_number,

        -- Dimensional Attributes
        di.cds_item_ind AS cds_item_ind,
        di.prod_mat_nm AS prod_mat_nm,
        di.consumer_unit_qty AS consumer_unit_qty,
        di.contract_bottler_flg AS hist_contract_bottler_flg,
        di.prod_mat_cd AS prod_mat_cd,

        -- User Tracking
        st.createdby AS sales_created_by,
        st.modifiedby AS sales_modified_by,

        -- Metadata
        GREATEST(
            COALESCE(st.sinkmodifiedon, TIMESTAMP('1900-01-01')),
            COALESCE(sl.sinkmodifiedon, TIMESTAMP('1900-01-01')),
            COALESCE(msl.sinkmodifiedon, TIMESTAMP('1900-01-01')),
            COALESCE(mst.sinkmodifiedon, TIMESTAMP('1900-01-01')),
            COALESCE(cij.sinkmodifiedon, TIMESTAMP('1900-01-01')),
            COALESCE(cit.sinkmodifiedon, TIMESTAMP('1900-01-01'))
        ) AS sink_modified_on,
        CURRENT_TIMESTAMP() AS created_dt,
        CURRENT_TIMESTAMP() AS updated_dt,
        {{ var('platform_created_by_default') }} AS created_by,
        {{ var('platform_created_by_default') }} AS updated_by,
        {{ var('source_system_cd_d365') }} AS source_system_cd,
        (COALESCE(cij.isdelete, false) OR COALESCE(cit.isdelete, false)) AS is_deleted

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
    LEFT JOIN globaloptionsetmetadata gom_orderprocessingstatus
        ON gom_orderprocessingstatus.entityname = 'metsalestable'
        AND gom_orderprocessingstatus.optionsetname = 'orderprocessingstatus'
        AND gom_orderprocessingstatus.option = mst.orderprocessingstatus
    LEFT JOIN dim_location dl
        ON dl.branch_num = st.inventlocationid
    LEFT JOIN dim_customer dc
        ON dc.customer_cd = st.custaccount
        AND dc.bus_pillar_cd = dl.bus_pillar_cd -- get business pillar from dim location
    LEFT JOIN dim_item di
        ON di.product_cd = cit.itemid
        AND di.brch_num = cij.inventlocationid
        AND di.source_system_cd IN (1, 20)
    LEFT JOIN dim_vendor dv
        ON dv.assigned_wh = st.inventlocationid
        AND dv.supplier_cd = di.buyfrom_vendor
    LEFT JOIN reasontable rt 
        ON msl.reasonid = rt.reason
        AND msl.dataareaid = rt.dataareaid
        AND rt.cust = 1
    -- Iteration 2 --
    LEFT JOIN globaloptionsetmetadata AS g_st 
        ON g_st.EntityName = 'salestable'
        AND g_st.OptionSetName = 'salestype'
        AND st.salestype = g_st.Option
    LEFT JOIN _custconfirmjour AS cct 
        ON cct.inventtransid = sl.inventtransid
        AND cct.salesid = sl.salesid
    LEFT JOIN _metsaleslinepricecomponent_a AS a
        ON a.inventtransid = sl.inventtransid
        AND a.dataareaid = sl.dataareaid
    LEFT JOIN _metsaleslinepricecomponent_b AS b
        ON b.inventtransid = sl.inventtransid
        AND b.dataareaid = sl.dataareaid
    LEFT JOIN _metsaleslinepricecomponent_c AS c
        ON c.inventtransid = sl.inventtransid
        AND c.dataareaid = sl.dataareaid
    LEFT JOIN _metsaleslinepricecomponent_d AS d
        ON d.inventtransid = sl.inventtransid
        AND d.dataareaid = sl.dataareaid
    LEFT JOIN _metsaleslinepricecomponent_e AS e
        ON e.inventtransid = sl.inventtransid
        AND e.dataareaid = sl.dataareaid
    LEFT JOIN _metsaleslinepricecomponent_f AS f
        ON f.inventtransid = sl.inventtransid
        AND f.dataareaid = sl.dataareaid
    LEFT JOIN _metsaleslinepricecomponent_g AS g 
        ON g.inventtransid = sl.inventtransid
        AND g.dataareaid = sl.dataareaid
    LEFT JOIN _metsaleslinepricecomponent_aa AS aa
        ON aa.inventtransid = sl.inventtransid
        AND aa.dataareaid = sl.dataareaid
    LEFT JOIN _metsaleslinepricecomponent_bb AS bb
        ON bb.inventtransid = sl.inventtransid
        AND bb.dataareaid = sl.dataareaid
    LEFT JOIN _metsaleslinepricecomponent_cc AS cc
        ON cc.inventtransid = sl.inventtransid
        AND cc.dataareaid = sl.dataareaid
    LEFT JOIN _metsaleslinepricecomponent_dd AS dd
        ON dd.inventtransid = sl.inventtransid
        AND dd.dataareaid = sl.dataareaid
    LEFT JOIN _metsaleslinepricecomponent_ee AS ee
        ON ee.inventtransid = sl.inventtransid
        AND ee.dataareaid = sl.dataareaid
    LEFT JOIN _metsaleslinepricecomponent_ff AS ff
        ON ff.inventtransid = sl.inventtransid 
        AND ff.dataareaid = sl.dataareaid
    LEFT JOIN _metsaleslinepricecomponent_gg AS gg
        ON gg.inventtransid = sl.inventtransid
        AND gg.dataareaid = sl.dataareaid
    LEFT JOIN _metsaleslinepricecomponent_hh AS hh 
        ON hh.inventtransid = sl.inventtransid 
        AND hh.dataareaid = sl.dataareaid
    LEFT JOIN metwaveline AS mwl
        ON mwl.docnumrefrecid = sl.recid
        AND mwl.dataareaid = sl.dataareaid
    -- filters --
    WHERE st.dataareaid IN ('1000', '2000')
        AND st.salesstatus = 3 -- Invoiced only
        AND st.salestype = 3  -- Sales orders only
        AND st.metsalesordertype IS NOT NULL -- No missing order types
        AND st.metsalesordertype NOT IN ('CHARGE THROUGH', '') -- No charge through orders
)

SELECT *
FROM final
WHERE sink_modified_on >= COALESCE((SELECT DATE_SUB(MAX(sink_modified_on), 1) FROM {{ this }}), '1900-01-01')
