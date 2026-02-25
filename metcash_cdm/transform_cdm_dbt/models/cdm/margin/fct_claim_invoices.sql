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

contactperson AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'contactperson') }}
),

custconfirmtrans AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'custconfirmtrans') }}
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

gupdiscountclaimtransaction AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'gupdiscountclaimtransaction') }}
),

gupdiscountvendorclaimfeecalculation AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'gupdiscountvendorclaimfeecalculation') }}
),

custconfirmjour AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'custconfirmjour') }}
),

pe_item_mpc AS (
    SELECT *
    FROM {{ ref('src_pe_item_mpc') }}
),

-- SUB_QUERIES --

custconfirmtrans_sq AS (
    SELECT trans.qty, trans.inventtransid, jour.salesid
    FROM custconfirmtrans AS trans
    INNER JOIN custconfirmjour AS jour 
        ON jour.confirmid = trans.confirmid
        AND jour.confirmdate = trans.confirmdate
        AND jour.salesid = trans.salesid
    ORDER BY jour.createddatetime ASC
    LIMIT 1
),

metsaleslinepricecomponent_a AS (
    SELECT mslpc.inventtransid, mslpc.dataareaid, SUM(mslpc.value) AS value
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

metsaleslinepricecomponent_b AS (
    SELECT mslpc.inventtransid, mslpc.dataareaid, SUM(mslpc.value) AS value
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

metsaleslinepricecomponent_c AS (
    SELECT mslpc.inventtransid, mslpc.dataareaid, SUM(mslpc.value) AS value
    FROM metsaleslinepricecomponent AS mslpc
    INNER JOIN metcomponentcode AS mcc
        ON mslpc.component = mcc.component
        AND mcc.dataareaid = mslpc.dataareaid
    INNER JOIN globaloptionsetmetadata AS g_pc
        ON g_pc.EntityName = 'metcomponentcode' 
        AND g_pc.OptionSetName = 'pricecomponent' 
        AND g_pc.Option = mcc.pricecomponent
    WHERE g_pc.LocalizedLabel = 'Line Charges'
        AND mslpc.component IN ('Admin Fee', 'Base Deal', 'Broken case Fee', 'CCC TIC Nat Rebate', 'Credit Card Fee', 'Delivery Fee', 'Finance Fee', 
                                'Foodworks PP', 'Handling Fee', 'Levy Charge', 'Pick Fee', 'Price Match', 'Refrigeration Fee', 'RMS Fee', 'Service Fee', 'Short term Supply Fee', 'Tobacco Imports', 
                                'Tobacco Levy', 'Tobacco Levy', 'Tobacco OIR', 'Tobacco Service Fee', 'Ullage Allowance', 'Volumetric Rebate')
    GROUP BY mslpc.inventtransid, mslpc.dataareaid
),

metsaleslinepricecomponent_d AS (
    SELECT mslpc.inventtransid, mslpc.dataareaid, SUM(mslpc.value) AS value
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

metsaleslinepricecomponent_e AS (
    SELECT mslpc.inventtransid, mslpc.dataareaid, SUM(mslpc.value) AS value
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

metsaleslinepricecomponent_f AS (
    SELECT mslpc.inventtransid, mslpc.dataareaid, SUM(mslpc.value) AS value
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

metsaleslinepricecomponent_g AS (
    SELECT mslpc.inventtransid, mslpc.dataareaid, SUM(mslpc.value) AS value
    FROM metsaleslinepricecomponent AS mslpc
    INNER JOIN metcomponentcode AS mcc
        ON mslpc.component = mcc.component
        AND mcc.dataareaid = mslpc.dataareaid
    INNER JOIN globaloptionsetmetadata AS g_pc
        ON g_pc.EntityName = 'metcomponentcode' 
        AND g_pc.OptionSetName = 'pricecomponent' 
        AND g_pc.Option = mcc.pricecomponent
    WHERE g_pc.LocalizedLabel = 'Line Charges' 
        AND mslpc.component IN ('Admin Fee', 'Base Deal', 'Broken case Fee', 'CCC TIC Nat Rebate', 'Credit Card Fee', 'Delivery Fee', 'Finance Fee', 
                                'Foodworks PP', 'Handling Fee', 'Levy Charge', 'Pick Fee', 'Price Match', 'Refrigeration Fee', 'RMS Fee', 'Service Fee', 
                                'Short term Supply Fee', 'Tobacco Imports', 'Tobacco Levy', 'Tobacco OIR', 'Tobacco Service Fee', 'Ullage Allowance', 
                                'Volumetric Rebate')
    GROUP BY mslpc.inventtransid, mslpc.dataareaid
),

metsaleslinepricecomponent_aa AS (
    SELECT mslpcd.inventtransid, mslpcd.dataareaid, SUM(mslpcd.vendorvalue) as vendorvalue
    FROM metsaleslinepricecomponent AS mslpc
    INNER JOIN metsaleslinepricecomponentdetail AS mslpcd 
        ON mslpcd.inventtransid = mslpc.inventtransid 
        AND mslpcd.component = mslpc.component 
        AND mslpcd.pricecoderef = mslpc.pricecoderef 
        AND mslpcd.dataareaid = mslpc.dataareaid
    WHERE mslpcd.component = 'Promotion'
    GROUP BY mslpcd.inventtransid, mslpcd.dataareaid
),

metsaleslinepricecomponent_bb AS (
    SELECT mslpcd.inventtransid, mslpcd.dataareaid, SUM(mslpcd.value) as value
    FROM metsaleslinepricecomponent AS mslpc
    INNER JOIN metsaleslinepricecomponentdetail AS mslpcd 
        ON mslpcd.inventtransid = mslpc.inventtransid 
        AND mslpcd.component = mslpc.component 
        AND mslpcd.pricecoderef = mslpc.pricecoderef 
        AND mslpcd.dataareaid = mslpc.dataareaid
    WHERE mslpcd.component = 'Promotion' AND mslpcd.code = 'MPO'
    GROUP BY mslpcd.inventtransid, mslpcd.dataareaid
),

metsaleslinepricecomponent_cc AS (
    SELECT mslpcd.inventtransid, mslpcd.dataareaid, SUM(mslpcd.value) as value
    FROM metsaleslinepricecomponent AS mslpc
    INNER JOIN metsaleslinepricecomponentdetail AS mslpcd 
        ON mslpcd.inventtransid = mslpc.inventtransid 
        AND mslpcd.component = mslpc.component 
        AND mslpcd.pricecoderef = mslpc.pricecoderef
        AND mslpcd.dataareaid = mslpc.dataareaid
    WHERE mslpcd.component = 'Override'
    GROUP BY mslpcd.inventtransid, mslpcd.dataareaid
),

metsaleslinepricecomponent_dd AS (
    SELECT mslpcd.inventtransid, mslpcd.dataareaid, SUM(mslpcd.value) as value
    FROM metsaleslinepricecomponent AS mslpc
    INNER JOIN metsaleslinepricecomponentdetail AS mslpcd 
        ON mslpcd.inventtransid = mslpc.inventtransid 
        AND mslpcd.component = mslpc.component 
        AND mslpcd.pricecoderef = mslpc.pricecoderef
        AND mslpcd.dataareaid = mslpc.dataareaid
    WHERE mslpcd.component = 'Promotion' 
        AND mslpcd.code = 'SCO'
    GROUP BY mslpcd.inventtransid, mslpcd.dataareaid
),

metsaleslinepricecomponent_ee AS (
    SELECT mslpcd.inventtransid, mslpcd.dataareaid, SUM(mslpcd.vendorvalue) as vendorvalue
    FROM metsaleslinepricecomponent AS mslpc
    INNER JOIN metsaleslinepricecomponentdetail AS mslpcd 
        ON mslpcd.inventtransid = mslpc.inventtransid 
        AND mslpcd.component = mslpc.component 
        AND mslpcd.pricecoderef = mslpc.pricecoderef
        AND mslpcd.dataareaid = mslpc.dataareaid
    WHERE mslpcd.component IN ('Promotion','Deal') 
        AND mslpcd.code = 'CLM' 
        AND mslpcd.value = '0'
    GROUP BY mslpcd.inventtransid, mslpcd.dataareaid
),

metsaleslinepricecomponent_ff AS (
    SELECT mslpcd.inventtransid, mslpcd.dataareaid, SUM(mslpcd.value) as value
    FROM metsaleslinepricecomponent AS mslpc
    INNER JOIN metsaleslinepricecomponentdetail AS mslpcd 
        ON mslpcd.inventtransid = mslpc.inventtransid 
        AND mslpcd.component = mslpc.component 
        AND mslpcd.pricecoderef = mslpc.pricecoderef
        AND mslpcd.dataareaid = mslpc.dataareaid
    WHERE mslpcd.component = 'Ullage Allowance'
    GROUP BY mslpcd.inventtransid, mslpcd.dataareaid
),

metsaleslinepricecomponent_gg AS (
    SELECT mslpcd.inventtransid, mslpcd.dataareaid, SUM(mslpcd.value) as value
    FROM metsaleslinepricecomponent AS mslpc
    INNER JOIN metsaleslinepricecomponentdetail AS mslpcd 
        ON mslpcd.inventtransid = mslpc.inventtransid 
        AND mslpcd.component = mslpc.component 
        AND mslpcd.pricecoderef = mslpc.pricecoderef
        AND mslpcd.dataareaid = mslpc.dataareaid
    WHERE mslpcd.component = 'Price Match'
    GROUP BY mslpcd.inventtransid, mslpcd.dataareaid
),

metsaleslinepricecomponent_hh AS (
    SELECT mslpcd.inventtransid, mslpcd.dataareaid, mslpcd.code
    FROM metsaleslinepricecomponent AS mslpc
    INNER JOIN metsaleslinepricecomponentdetail AS mslpcd 
        ON mslpcd.inventtransid = mslpc.inventtransid 
        AND mslpcd.component = mslpc.component 
        AND mslpcd.pricecoderef = mslpc.pricecoderef
        AND mslpcd.dataareaid = mslpc.dataareaid
    WHERE mslpcd.component = 'Override'
),

metsaleslinepricecomponent_ii AS (
    SELECT mslpcd.inventtransid, mslpcd.dataareaid, SUM(mslpcd.vendorvalue) as vendorvalue
    FROM metsaleslinepricecomponent AS mslpc
    INNER JOIN metsaleslinepricecomponentdetail AS mslpcd 
        ON mslpcd.inventtransid = mslpc.inventtransid 
        AND mslpcd.component = mslpc.component 
        AND mslpcd.pricecoderef = mslpc.pricecoderef
        AND mslpcd.dataareaid = mslpc.dataareaid
    WHERE mslpcd.component IN ('Bonus', 'Deal', 'Override', 'Promotion', 'Deal')
    GROUP BY mslpcd.inventtransid, mslpcd.dataareaid
),

metsaleslinepricecomponent_jj AS (
    SELECT mslpcd.inventtransid, mslpcd.dataareaid, SUM(mslpcd.vendorvalue) as vendorvalue
    FROM metsaleslinepricecomponent AS mslpc
    INNER JOIN metsaleslinepricecomponentdetail AS mslpcd 
        ON mslpcd.inventtransid = mslpc.inventtransid 
        AND mslpcd.component = mslpc.component 
        AND mslpcd.pricecoderef = mslpc.pricecoderef
        AND mslpcd.dataareaid = mslpc.dataareaid
    GROUP BY mslpcd.inventtransid, mslpcd.dataareaid
),

gupdiscountclaimtransaction_sq AS (
    SELECT gdct.inventtransid, gdct.dataareaid, sum(gdvcfc.amount) AS amount
    FROM gupdiscountclaimtransaction AS gdct
    INNER JOIN gupdiscountvendorclaimfeecalculation AS gdvcfc 
        ON gdvcfc.discountclaimid = gdct.discountclaimid 
        AND gdvcfc.dataareaid = gdct.dataareaid
    GROUP BY gdct.inventtransid, gdct.dataareaid
),

-- DIMENSION TABLES --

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

dim_store AS (
    SELECT *
    FROM {{ ref('dim_store') }}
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

        -- Order Fields
        st.salesoriginid AS sales_origin_id,
        st.custgroup AS cust_group,
        st.intercompanyorder AS inter_company_order,
        COALESCE(gom_orderprocessingstatus.LocalizedLabel, 'Unknown') AS order_processing_status,
        st.metsalesordertype AS met_sales_order_type,
        st.metcreditchecksalesorder AS met_credit_check_sales_order,
        st.metroute AS met_route,
        COALESCE((SELECT SUM(value)
         FROM markuptrans mt
         WHERE mt.transtableid = st.tableid
           AND mt.transrecid = st.recid
           AND mt.dataareaid = st.dataareaid), 0) AS header_line_charges,
        st.custaccount AS cust_account,
        st.customerref AS customer_ref,
        st.deliverypostaladdress AS customer_delivery_address,
        st.contactpersonid AS contact_person_id,
        st.invoiceaccount AS invoice_account,
        sl.itemid AS item_id,
        sl.salescategory AS category_code,
        sl.salesunit AS sales_unit,
        CASE WHEN msl.substitutioncode = 0 THEN 'N'
             ELSE 'Y'
        END AS item_substitute_flag,
        CASE WHEN sl.metbrokencaseforclaims = 0 THEN 'N'
             ELSE 'Y'
        END AS broken_case_flag,
        sl.qtyordered AS qty_ordered,
        sl.salesqty AS sales_qty,
        CASE WHEN sl.pdscwqty = 0 THEN sl.salesqty
             ELSE sl.pdscwqty
        END AS ordered_qty_in_sales_unit,
        sl.expectedretqty AS expected_ret_qty,
        sl.pdscwexpectedretqty AS pds_cw_expected_ret_qty,
        sl.salesprice AS unit_price,
        sl.lineamount AS order_line_amount,
        COALESCE((SELECT SUM(value)
         FROM markuptrans mt
         WHERE mt.transtableid = sl.tableid
           AND mt.transrecid = sl.recid
           AND mt.dataareaid = sl.dataareaid), 0) AS line_charge,
        st.inventlocationid AS invent_location_id,
        st.inventsiteid AS invent_site_id,
        idm.inventstatusid AS invent_status_id,
        idm.wmslocationid AS original_location_id,
        st.returnitemnum AS return_number,
        st.returnreasoncodeid AS return_reason_code_id,
        sl.returnstatus AS return_status,
        sl.inventtransidreturn AS invent_trans_id_return,
        sl.returndispositioncodeid AS update_inventory_line_flg,
        mst.parentclaimid AS parent_claim_id,
        mst.originalinvoice AS original_invoice,
        st.returnreplacementid AS replacement,
        st.returnreplacementcreated AS upfront_replacement,
        mrst.applycredittoexchange AS apply_credit_to_exchange,
        mrst.advanceexchange AS advance_exchange,
        st.mcrorderstopped AS do_not_process_flg,
        st.tamdeductionid AS deduction_id,
        sl.sourcingvendaccount AS buy_from_vend_id,
        msl.purchasewmsfactor AS purchase_wms_factor,
        dpt.name AS sales_rep_name,
        st.salesname AS sales_name,

        -- Invoice Fields
        CASE WHEN cit.linedisc = 0 THEN 'N'
             WHEN cit.linedisc = 1 THEN 'Y'
        END AS promo_line_flag,
        cij.invoicedate AS invoice_date,
        cij.invoiceamount AS invoice_amount,
        CASE WHEN cit.pdscwqty = 0 THEN cit.qty
             ELSE cit.pdscwqty
        END AS invoiced_qty,
        cit.metlitres AS extended_litres,
        cit.metgrossweight AS gross_weight,
        cit.lineamount + cit.taxamount AS line_amount_incl_tax,
        CASE WHEN cit.salesunit = 'EA' THEN 0
             ELSE cit.qty
        END AS standard_case_qty,
        cit.pdscwqty AS extended_catch_weight,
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
        COALESCE((SELECT SUM(ttrans.taxamount)
         FROM taxtrans ttrans
         JOIN taxtable tt
           ON ttrans.taxcode = tt.taxcode
           AND ttrans.dataareaid = tt.dataareaid
         WHERE ttrans.inventtransid = cit.inventtransid
           AND ttrans.dataareaid = cit.dataareaid
           AND tt.taxaccountgroup = 'WET'), 0) AS line_wet,
        CASE cij.custgroup WHEN 'MT11' THEN 'Y' ELSE 'N' END AS internal_sales_flag,
        cit.qty * COALESCE(di.cigs_sleeve_contents, 0) AS cig_sleeve_qty,

        ----Iteration 2-----
        msl.reasonid AS fulfillment_cd,
        rt.description AS fulfillment_dsc,
        COALESCE((SELECT SUM(value)
            FROM markuptrans mt
            WHERE mt.transtableid = st.tableid
            AND mt.transrecid = st.recid
            AND mt.dataareaid = st.dataareaid), 0) * cit.qty AS broken_load_xmt,
        (sl.salesprice*sl.salesqty) - COALESCE((SELECT SUM(ttrans.taxamount)
            FROM taxtrans ttrans
            JOIN taxtable tt
            ON ttrans.taxcode = tt.taxcode
            AND ttrans.dataareaid = tt.dataareaid
            WHERE ttrans.inventtransid = cit.inventtransid
            AND ttrans.dataareaid = cit.dataareaid
            AND tt.taxaccountgroup = 'GST'), 0) AS total_cost_xmt,
        a.value AS base_case_rate,
        --CASE WHEN pe_im.price_match_flag = 'Y' THEN b.value END AS funded_claim_xmt,
        --CASE WHEN pe_im.price_match_flag = 'N' THEN d.value END AS unfunded_claim_xmt,
        f.value AS duty_free_cost_xmt,
        aa.vendorvalue AS claim_vendor_xmt,
        bb.value AS mpo_allowance_xmt,
        cc.value AS price_override_amt,
        dd.value AS sco_allowance_xmt,
        ee.vendorvalue AS shorten_buy_income_xmt,
        ff.value AS ullage_allowance_xmt,
        gg.value AS vendor_price_match_xmt,
        hh.code AS price_override_cd,
        CASE 
            WHEN cit.pdscwqty <> 0 THEN cit.pdscwqty
            WHEN cit.salesunit = 'EA' THEN cit.qty
            ELSE 0
        END AS standard_unit_qty,
        cct.qty AS orig_ordered_qty,
        (sl.salesprice*sl.salesqty) AS extended_gross_sales,
        sl.lineamount AS claim_xmt,
        sl.lineamount AS claimed_cogs_xmt,
        sl.expectedretqty AS nett_claim_qty,
        sl.expectedretqty AS standard_case_claim_qty,
        sl.salesunit AS standard_unit_claim,
        sl.projcategoryid AS class_type,
        CASE 
            WHEN sl.returnstatus IN (4, 5) THEN sl.returncloseddate 
            ELSE NULL 
        END AS date_authorised,  --missing returnedcloseddate
        st.returnstatus AS claim_return_status,
        st.returnitemnum AS pickup_number,
        st.returnreasoncodeid AS claim_category_dsc,
        COALESCE((
            SELECT SUM(ttrans.taxamount)
            FROM taxtrans AS ttrans
            JOIN taxtable AS tt
                ON ttrans.taxcode = tt.taxcode
                AND ttrans.dataareaid = tt.dataareaid
            WHERE ttrans.inventtransid = cit.inventtransid
                AND ttrans.dataareaid = cit.dataareaid
                AND tt.taxaccountgroup = 'GST'), 0) AS goods_gst_xmt,
        cp.contactforparty AS contact, 
        idm.inventsiteid AS original_invent_location_id,
        gdct.amount AS claim_fee_xmt,
        st.returndeadline AS return_deadline,
        msl.actualunitcase AS case_qty_allocated,
        COALESCE((
            SELECT SUM(ttrans.taxamount)
            FROM taxtrans AS ttrans
            JOIN taxtable AS tt
                ON ttrans.taxcode = tt.taxcode
                AND ttrans.dataareaid = tt.dataareaid
            WHERE ttrans.inventtransid = cit.inventtransid
                AND ttrans.dataareaid = cit.dataareaid
                AND tt.taxaccountgroup = 'WET' AND tt.dataareaid = '2000'), 0) AS wet_xmt,
        COALESCE((
            SELECT SUM(ttrans.taxamountcur)
            FROM taxtrans AS ttrans
            JOIN taxtable AS tt
                ON ttrans.taxcode = tt.taxcode
                AND ttrans.dataareaid = tt.dataareaid
            WHERE ttrans.inventtransid = cit.inventtransid
                AND ttrans.dataareaid = cit.dataareaid
                AND tt.taxaccountgroup = 'WET' AND tt.dataareaid = '2000'), 0) AS wet_amt,
        COALESCE((
            SELECT SUM(ttrans.taxamountcur)
            FROM taxtrans AS ttrans
            JOIN taxtable AS tt
                ON ttrans.taxcode = tt.taxcode
                AND ttrans.dataareaid = tt.dataareaid
            WHERE ttrans.inventtransid = cit.inventtransid
                AND ttrans.dataareaid = cit.dataareaid
                AND tt.taxaccountgroup = 'GST'), 0) AS gst_amt,
        ii.vendorvalue AS allowance_per_case,
        jj.vendorvalue AS ext_bid_allowance_amt,
        mt.markupcode AS markup_code,

        ---Iteration 3---

        st.salestype AS order_type,  --PDM Sales Order Type
        cit.Qty * di.cigs_sleeve_contents AS cigarette_sleeve_count_qty,  --PDM Cigarette Sleeve Qty

        --- new fields for RS 085
        di.sales_rep_cost AS sales_rep_cost,
        di.standard_cost_per_retailer_case AS actual_cost,
        di.market_cost_per_retailer_case AS market_cost,
        di.msc_category_cd AS class_code,
        di.msc_sub_comm_cd  AS price_book_heading,
        di.trade_show_only_item  AS trade_show_only,                                         
        di.consumer_unit_qty AS consumer_units_per_tradeable_unit,
        di.contract_bottler_flg AS contract_bottling_flag,
        di.cds_item_ind AS cds_item_flag,
        di.prod_mat_cd AS cds_material_type,
        ds.main_address_line AS store_address,
        ds.main_address_suburb AS store_suburb,
        
        -- Dates
        st.createddatetime AS sales_created_date_time,
        st.modifieddatetime AS sales_modified_date_time,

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

    FROM salestable AS st
    JOIN salesline AS sl
        ON sl.salesid = st.salesid
        AND sl.dataareaid = st.dataareaid
    JOIN metsalesline AS msl
        ON msl.salesline = sl.recid
        AND msl.dataareaid = sl.dataareaid
    JOIN metsalestable AS mst
        ON mst.salestable = st.recid
        AND mst.dataareaid = st.dataareaid
    JOIN custinvoicejour AS cij
        ON cij.salesid = st.salesid
        AND cij.dataareaid = st.dataareaid
    JOIN custinvoicetrans AS cit
        ON cit.invoiceid = cij.invoiceid
        AND cit.salesid = cij.salesid
        AND cit.dataareaid = cij.dataareaid
        AND cit.inventtransid = sl.inventtransid
    LEFT JOIN logisticspostaladdress AS lpa
        ON st.deliverypostaladdress = lpa.recid
    LEFT JOIN mcrreturnsalestable AS mrst
        ON mrst.salestable = st.recid
    LEFT JOIN inventdim AS idm
        ON sl.inventdimid = idm.inventdimid
    LEFT JOIN hcmworker AS hw
        ON hw.recid = st.workersalesresponsible
    LEFT JOIN dirpartytable AS dpt
        ON dpt.recid = hw.person
    LEFT JOIN retailsalesline AS rsl
        ON rsl.salesline = sl.recid
    LEFT JOIN globaloptionsetmetadata AS gom_salesstatus
        ON gom_salesstatus.EntityName = 'salestable'
        AND gom_salesstatus.OptionSetName = 'salesstatus'
        AND gom_salesstatus.Option = st.salesstatus
    LEFT JOIN globaloptionsetmetadata AS gom_salestype
        ON gom_salestype.EntityName = 'salestable'
        AND gom_salestype.OptionSetName = 'salestype'
        AND gom_salestype.Option = st.salestype
    LEFT JOIN globaloptionsetmetadata AS gom_orderprocessingstatus
        ON gom_orderprocessingstatus.EntityName = 'metsalestable'
        AND gom_orderprocessingstatus.OptionSetName = 'orderprocessingstatus'
        AND gom_orderprocessingstatus.Option = mst.orderprocessingstatus

    ----Iteration 2-----
    LEFT JOIN reasontable AS rt
        ON msl.reasonid = rt.reason
        AND msl.dataareaid = rt.dataareaid
        AND rt.cust = 1
    LEFT JOIN custconfirmtrans_sq AS cct 
        ON cct.inventtransid = sl.inventtransid
        AND cct.salesid = sl.salesid
    LEFT JOIN metsaleslinepricecomponent_a AS a 
        ON a.inventtransid = sl.inventtransid 
        AND a.dataareaid = sl.dataareaid
    LEFT JOIN metsaleslinepricecomponent_b AS b
        ON b.inventtransid = sl.inventtransid 
        AND b.dataareaid = sl.dataareaid
    LEFT JOIN metsaleslinepricecomponent_c AS c
        ON c.inventtransid = sl.inventtransid 
        AND c.dataareaid = sl.dataareaid
    LEFT JOIN metsaleslinepricecomponent_d AS d
        ON d.inventtransid = sl.inventtransid 
        AND d.dataareaid = sl.dataareaid
    LEFT JOIN metsaleslinepricecomponent_e AS e
        ON e.inventtransid = sl.inventtransid 
        AND e.dataareaid = sl.dataareaid
    LEFT JOIN metsaleslinepricecomponent_f AS f
        ON f.inventtransid = sl.inventtransid 
        AND f.dataareaid = sl.dataareaid
    LEFT JOIN metsaleslinepricecomponent_g AS g
        ON g.inventtransid = sl.inventtransid 
        AND g.dataareaid = sl.dataareaid
    LEFT JOIN metsaleslinepricecomponent_aa AS aa
        ON aa.inventtransid = sl.inventtransid 
        AND aa.dataareaid = sl.dataareaid
    LEFT JOIN metsaleslinepricecomponent_bb AS bb
        ON bb.inventtransid = sl.inventtransid 
        AND bb.dataareaid = sl.dataareaid
    LEFT JOIN metsaleslinepricecomponent_cc AS cc
        ON cc.inventtransid = sl.inventtransid 
        AND cc.dataareaid = sl.dataareaid
    LEFT JOIN metsaleslinepricecomponent_dd AS dd
        ON dd.inventtransid = sl.inventtransid 
        AND dd.dataareaid = sl.dataareaid
    LEFT JOIN metsaleslinepricecomponent_ee AS ee
        ON ee.inventtransid = sl.inventtransid 
        AND ee.dataareaid = sl.dataareaid
    LEFT JOIN metsaleslinepricecomponent_ff AS ff
        ON ff.inventtransid = sl.inventtransid 
        AND ff.dataareaid = sl.dataareaid
    LEFT JOIN metsaleslinepricecomponent_gg AS gg
        ON gg.inventtransid = sl.inventtransid 
        AND gg.dataareaid = sl.dataareaid
    LEFT JOIN metsaleslinepricecomponent_hh AS hh
        ON hh.inventtransid = sl.inventtransid 
        AND hh.dataareaid = sl.dataareaid
    LEFT JOIN metsaleslinepricecomponent_ii AS ii
        ON ii.inventtransid = sl.inventtransid 
        AND ii.dataareaid = sl.dataareaid
    LEFT JOIN metsaleslinepricecomponent_jj AS jj
        ON jj.inventtransid = sl.inventtransid 
        AND jj.dataareaid = sl.dataareaid
    --LEFT JOIN pe_item_mpc AS pe_im 
    --    ON pe_im.item_id = sl.itemid
    LEFT JOIN contactperson AS cp 
        ON st.contactpersonid = cp.contactpersonid 
        AND st.dataareaid = cp.dataareaid
    LEFT JOIN gupdiscountclaimtransaction_sq AS gdct 
        ON gdct.inventtransid = sl.inventtransid 
        AND gdct.dataareaid = sl.dataareaid
    LEFT JOIN markuptrans AS mt 
        ON mt.transtableid = sl.tableid 
        AND mt.transrecid = sl.recid 
        AND mt.dataareaid = sl.dataareaid
    LEFT JOIN dim_location AS dl
        ON dl.branch_num = st.inventlocationid
    LEFT JOIN dim_customer AS dc
        ON dc.customer_cd = st.custaccount
        AND dc.bus_pillar_cd = dl.bus_pillar_cd
    LEFT JOIN dim_item AS di
        ON di.product_cd = sl.itemid
        AND di.brch_num = st.inventlocationid
        AND di.source_system_cd IN (1, 20)
    LEFT JOIN dim_vendor AS dv
        ON dv.supplier_cd = di.buyfrom_vendor
        AND dv.assigned_wh = st.inventlocationid
    LEFT JOIN dim_store AS ds
        ON ds.store_sk = dc.store_sk
    -- Filters --
    WHERE st.dataareaid IN ('1000', '2000')
        AND st.salestype = 4  -- Claims/Returns only
        AND st.salesstatus = 3  -- Invoiced only
        AND st.metsalesordertype IS NOT NULL -- No missing order types (bad data)
        AND st.metsalesordertype NOT IN ('CHARGE THROUGH', '') -- No charge through orders
)

SELECT *
FROM final
WHERE sink_modified_on >= COALESCE((SELECT DATE_SUB(MAX(sink_modified_on), 1) FROM {{ this }}), '1900-01-01')
