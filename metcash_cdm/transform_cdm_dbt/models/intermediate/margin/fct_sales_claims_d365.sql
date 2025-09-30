{{
    config(
        materialized='incremental',
        incremental_strategy='append'
    )
}}

WITH salestable AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'salestable') }}
),

salesline AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'salesline') }}
    WHERE sinkmodifiedon > (SELECT COALESCE(MAX(sink_modified_on), '1900-01-01') FROM {{ this }})
),

custinvoicejour AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'custinvoicejour') }}
),

custinvoicetrans AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'custinvoicetrans') }}
),

logisticspostaladdress AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'logisticspostaladdress') }}
),

metsalesline AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'metsalesline') }}
),

metsalestable AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'metsalestable') }}
),

mcrreturnsalestable AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'mcrreturnsalestable') }}
),

inventdim AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'inventdim') }}
),

markuptrans AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'markuptrans') }}
),

hcmworker AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'hcmworker') }}
),

retailsalesline AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'retailsalesline') }}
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

final AS (
    SELECT
       {{ generate_hash_key([
            'cit.dataareaid',
            'st.salesid',
            'cit.invoiceid',
            'cit.linenum',
            'cit.linecreationsequencenumber'
        ]) }} AS pk_hash_sk,
        {{ generate_date_surrogate_key('cij.invoicedate') }} AS date_sk,
        COALESCE(dl.location_sk, -1) AS location_sk,
        COALESCE(dc.customer_sk, -1) AS customer_sk,
        COALESCE(di.item_sk, -1) AS item_sk,
        COALESCE(dv.vendor_sk, -1) AS vendor_sk,

        st.dataareaid AS data_area_id,
        sl.linenum AS sales_line_number,
        st.salesid AS order_num,
        cij.invoicedate AS invoice_pricing_dt,
        CASE WHEN cit.linedisc = 0 THEN 'N'
             WHEN cit.linedisc = 1 THEN 'Y' 
        END AS promotion_price_ind,
        st.salesoriginid AS order_origin_cd,
        CASE WHEN st.salestype = 3 THEN 'Sales'
             WHEN st.salestype = 4 THEN 'Returns' 
        END AS order_typ,
        st.custgroup AS sale_banner_grp_cd,
        st.returnitemnum AS claim_num,
        st.intercompanyorder AS inter_branch_typ,
        cij.invoiceid AS invoice_num,
        cit.qty*di.cigs_sleeve_contents AS cigarette_sleeve_count_qty,
        sl.salesqty/di.item_pack AS cases_claim_qty,
        cit.metlitres AS extended_litreage_qty,
        cit.metgrossweight AS extended_weight_qty,
        cit.lineamount + cit.taxamount AS gross_case_xmt,
        CASE WHEN sl.pdscwqty = 0 THEN cit.qty
             ELSE sl.pdscwqty 
        END AS gross_ordered_qty,
        CASE WHEN cit.pdscwqty = 0 THEN cit.qty 
             ELSE cit.pdscwqty 
        END AS nett_supplied_qty,
        CASE WHEN sl.metbrokencaseforclaims = 0 THEN 'N'
             ELSE 'Y' 
        END AS broken_case_flg,
        CASE cij.custgroup WHEN 'MT11' THEN 'Y' ELSE 'N' END AS internal_sales_ind,
        st.custaccount AS cust_account,
        mst.parentclaimid AS parent_claim_id,
        st.returnreasoncodeid AS return_reason_code_id,
        st.customerref AS customer_ref,
        st.salesname AS sales_name,
        st.invoiceaccount AS invoice_account,
        st.contactpersonid AS contact_person_id,
        st.mcrorderstopped AS do_not_process_flg,
        st.returnreplacementid AS replacement,
        st.returnreplacementcreated AS upfront_replacement,
        mst.originalinvoice AS original_invoice,
        st.inventsiteid AS invent_site_id,
        st.inventlocationid AS invent_location_id,
        st.tamdeductionid AS deduction_id,
        st.createddatetime AS created_date_time,
        mrst.applycredittoexchange AS apply_credit_to_exchange,
        mrst.advanceexchange AS advance_exchange,
        sl.itemid AS item_id,
        sl.pdscwexpectedretqty AS pds_cw_expected_ret_qty,
        sl.expectedretqty AS expected_ret_qty,
        sl.salesunit AS sales_unit,
        msl.purchasewmsfactor AS purchase_wms_factor,
        idm.inventlocationid AS warehouse,
        idm.inventstatusid AS invent_status_id,
        idm.wmslocationid AS original_location_id,
        sl.salesprice AS sales_price,
        sl.lineamount AS line_net_amount,
        sl.pdscwqty AS pds_cw_qty,
        sl.salesqty AS sales_qty,
        sl.inventtransidreturn AS invent_trans_id_return,
        mt.markupcode AS markup_code,
        rsl.returnreasoncodeid AS retail_reason_code_id,
        st.deliverypostaladdress AS customer_delivery_address,
        sl.returndispositioncodeid AS update_inventory_line_flg,
        sl.sourcingvendaccount AS buy_from_vend_id,
        di.item_pack AS units_per_case,
        di.consumer_unit_qty AS consumer_unit_qty,
        dc.customer_nm AS customer_name,
        dc.ship_to_details_phone_number AS cust_phone,
        
        -- Additional columns from mapping table
        st.createdby AS created_by_user,
        st.modifieddatetime AS modified_date,
        st.custgroup AS customer_group,
        st.dataareaid AS division_number,
        cit.lineamount + cit.taxamount AS line_amount_including_tax,
        cit.lineamount AS line_amount_incl_tax,
        cit.taxamount AS line_gst,
        sl.returnstatus AS return_status,
        {# di.itemname AS item_name_from_item,
        di.itemsize AS item_size,
        di.itemtype AS item_type,
        di.actualcost AS actual_cost,
        di.marketcost AS market_cost,
        di.dealitemid AS deal_item_id,
        di.subrangeid AS subrange_id,
        di.subrangedesc AS subrange_desc,
        di.categorycode AS category_code,
        di.name AS category_description,
        di.cdsmaterialtype AS cds_material_type,
        di.cdsitemflag AS cds_item_flag,
        di.istradeshowitem AS is_trade_show_item,
        cit.qty AS invoiced_qty,
        sl.qtyordered AS qty_ordered, #}
        --sl.originalorderedqty AS original_ordered_qty,
        sl.lineamount AS order_line_amount,
        sl.linenum AS order_number_line,
        CAST(NULL AS STRING) AS order_pricing_code,
        cit.pdscwqty AS extended_catch_weight,
        (SELECT MAX(ttrans.taxvalue)
         FROM taxtrans ttrans
         JOIN taxtable tt 
           ON ttrans.taxcode = tt.taxcode 
           AND ttrans.dataareaid = tt.dataareaid
         WHERE ttrans.inventtransid = cit.inventtransid
           AND ttrans.dataareaid = cit.dataareaid
           AND tt.taxaccountgroup = 'GST') AS gst_rate,
        CASE WHEN msl.substitutioncode = 0 THEN 'N' 
             ELSE 'Y' 
        END AS item_substitute_flag,
        COALESCE((SELECT SUM(value) 
         FROM markuptrans mt 
         WHERE mt.transtableid = sl.tableid 
           AND mt.transrecid = sl.recid 
           AND mt.dataareaid = sl.dataareaid), 0) AS line_charge,
        cit.taxitemgroup AS tax_item_group,
        sl.salesqty AS sold_units_sales_order,
        CAST(NULL AS DOUBLE) AS sco_allowance_xmt,
        CAST(NULL AS DOUBLE) AS shorten_buy_income_xmt,
        CAST(NULL AS DOUBLE) AS total_cost_xmt,
        CAST(NULL AS DOUBLE) AS ullage_allowance_xmt,
        CAST(NULL AS DOUBLE) AS vendor_price_match_xmt,
        COALESCE((SELECT SUM(ttrans.taxamount)
         FROM taxtrans ttrans
         JOIN taxtable tt 
           ON ttrans.taxcode = tt.taxcode 
           AND ttrans.dataareaid = tt.dataareaid
         WHERE ttrans.inventtransid = cit.inventtransid
           AND ttrans.dataareaid = cit.dataareaid
           AND tt.taxaccountgroup = 'WET'), 0) AS wet_xmt,
        CAST(NULL AS DOUBLE) AS price_override_amt,
        
        -- Header level fields  
        st.headerlinecharges AS header_line_charges,
        st.grossweight AS gross_weight,
        st.extendedlitres AS extended_litres,
        st.buyFromvendor AS buy_from_vendor,
        st.customerstate AS customer_state,
        st.internalcustomer AS internal_customer,
        st.invoiceamount AS invoice_amount,
        st.metcreditchecksalesorder AS met_credit_check_sales_order,
        st.metroute AS met_route,
        st.metsalesordertype AS met_sales_order_type,
        st.orderprocessingstatus AS order_processing_status,
        st.salesrepname AS sales_rep_name,
        CAST(NULL AS DOUBLE) AS claim_broken_load_xmt, -- Iteration 2
        CAST(NULL AS DOUBLE) AS nett_claim_qty, -- Iteration 2
        CAST(NULL AS DOUBLE) AS duty_free_cost_xmt, -- Iteration 2
        CAST(NULL AS STRING) AS cds_item_ind, -- Iteration 2: column from cdl_i.cds_item_ind
        CAST(NULL AS STRING) AS prod_mat_cd, -- Iteration 2: column from cdl_i.prod_mat_cd
        CAST(NULL AS STRING) AS prod_mat_nm, -- Iteration 2: column from cdl_i.prod_mat_cd
        CAST(NULL AS STRING) AS hist_contract_bottler_flg, -- Iteration 2
        CAST(NULL AS STRING) AS item_name, -- Based on cdl_i.ItemName
        CAST(NULL AS STRING) AS contact, -- Iteration 2
        CAST(NULL AS TIMESTAMP) AS return_deadline, -- Iteration 2
        CAST(NULL AS TIMESTAMP) AS claim_dt,
        CAST(NULL AS TIMESTAMP) AS invoice_print_dt,
        CAST(NULL AS STRING) AS claim_pricing_ind,
        CAST(NULL AS STRING) AS manual_claim_ind,
        CAST(NULL AS STRING) AS qda_bonus_stock_ind,
        CAST(NULL AS STRING) AS slow_moving_line_ind,
        CAST(NULL AS STRING) AS claim_category_cd,
        CAST(NULL AS STRING) AS claim_line_stat_cd,
        CAST(NULL AS STRING) AS claim_status_cd,
        CAST(NULL AS STRING) AS pricing_unit_cd,
        CAST(NULL AS STRING) AS qda_level_cd,
        CAST(NULL AS STRING) AS src_claim_category_cd,
        CAST(NULL AS STRING) AS src_claim_line_stat_cd,
        CAST(NULL AS STRING) AS src_claim_status_ind,
        CAST(NULL AS STRING) AS fulfillment_cd,
        CAST(NULL AS STRING) AS invoice_line_num,
        CAST(NULL AS STRING) AS invoice_page_num,
        CAST(NULL AS STRING) AS claim_line_seq_num,
        CAST(NULL AS STRING) AS claim_category_dsc,
        CAST(NULL AS STRING) AS claim_line_status_dsc,
        CAST(NULL AS STRING) AS claim_status_dsc,
        CAST(NULL AS STRING) AS invoice_order_type_dsc,
        CAST(NULL AS STRING) AS order_origin_dsc,
        CAST(NULL AS STRING) AS pricing_unit_dsc,
        CAST(NULL AS STRING) AS fulfillment_dsc,
        CAST(NULL AS DOUBLE) AS actual_cust_lev_deal_amt,
        CAST(NULL AS DOUBLE) AS actual_deal_rate,
        CAST(NULL AS DOUBLE) AS actual_group_allow_amt,
        CAST(NULL AS DOUBLE) AS actual_price_override_amt,
        CAST(NULL AS DOUBLE) AS actual_promotion_deal_amt,
        CAST(NULL AS DOUBLE) AS actual_qda_amt,
        CAST(NULL AS DOUBLE) AS actual_universal_deal_amt,
        CAST(NULL AS DOUBLE) AS base_case_rate,
        CAST(NULL AS DOUBLE) AS broken_load_xmt,
        CAST(NULL AS DOUBLE) AS cch_vendor_xmt,
        CAST(NULL AS DOUBLE) AS claim_xmt,
        CAST(NULL AS DOUBLE) AS claim_nwsale_price,
        CAST(NULL AS DOUBLE) AS claim_price_amt,
        CAST(NULL AS DOUBLE) AS claim_vendor_xmt,
        CAST(NULL AS DOUBLE) AS clm_new_price_amt,
        CAST(NULL AS DOUBLE) AS cost_price,
        CAST(NULL AS DOUBLE) AS cost_xmt,
        CAST(NULL AS DOUBLE) AS standard_case_claim_qty,
        CAST(NULL AS DOUBLE) AS duty_free_cost_case_rate_amt,
        CAST(NULL AS DOUBLE) AS extended_milk_litreage_qty,
        CAST(NULL AS DOUBLE) AS funded_claim_xmt,
        CAST(NULL AS DOUBLE) AS gca_claimable_xmt,
        CAST(NULL AS DOUBLE) AS gca_non_claimable_xmt,
        CAST(NULL AS DOUBLE) AS goods_gst_xmt,
        CAST(NULL AS DOUBLE) AS gross_case_rate,
        CAST(NULL AS DOUBLE) AS group_allowance_amt,
        CAST(NULL AS DOUBLE) AS liquor_subsidy_xmt,
        CAST(NULL AS DOUBLE) AS list_price_amt,
        CAST(NULL AS DOUBLE) AS margin_xmt,
        CAST(NULL AS DOUBLE) AS milk_levy_xmt,
        CAST(NULL AS DOUBLE) AS mpo_allowance_xmt,
        CAST(NULL AS DOUBLE) AS recoverable_price_override_amt,
        CAST(NULL AS DOUBLE) AS recoverable_promotion_deal_amt,
        CAST(NULL AS DOUBLE) AS recoverable_qda_amt,
        CAST(NULL AS DOUBLE) AS recoverable_universal_deal_amt,
        CAST(NULL AS DOUBLE) AS claim_fee_xmt,
        CAST(NULL AS DOUBLE) AS sco_allowance_xmt,
        CAST(NULL AS DOUBLE) AS shorten_buy_income_xmt,
        CAST(NULL AS DOUBLE) AS standard_cost_case_rate_amt,
        CAST(NULL AS DOUBLE) AS strata_markup_amt,
        CAST(NULL AS DOUBLE) AS total_cost_xmt,
        CAST(NULL AS DOUBLE) AS ullage_rebate_xmt,
        CAST(NULL AS DOUBLE) AS ullage_allowance_xmt,
        CAST(NULL AS DOUBLE) AS unfunded_claim_xmt,
        CAST(NULL AS DOUBLE) AS vendor_price_match_xmt,
        CAST(NULL AS DOUBLE) AS wet_xmt,
        CAST(NULL AS DOUBLE) AS standard_units_per_case,
        CAST(NULL AS DOUBLE) AS standard_unit_claim_qty,
        CAST(NULL AS DOUBLE) AS claimed_cogs_xmt,
        CAST(NULL AS STRING) AS cds_include_ind,
        CAST(NULL AS DOUBLE) AS price_override_amt,
        CAST(NULL AS STRING) AS price_override_cd,
        CAST(NULL AS DOUBLE) AS gst_amt,
        CAST(NULL AS DOUBLE) AS wet_amt,

        -- Platform Fields
        sl.sinkmodifiedon AS sink_modified_on,
        CAST(NULL AS STRING) AS created_by,
        CAST(NULL AS STRING) AS updated_by,
        CAST(NULL AS DECIMAL(38,0)) AS created_batch_no,
        CAST(NULL AS DECIMAL(38,0)) AS extract_day_num,
        CAST(NULL AS DECIMAL(38,0)) AS updated_batch_no,
        CURRENT_TIMESTAMP() AS created_dt,
        CURRENT_TIMESTAMP() AS updated_dt,
        20 AS source_system_cd

    FROM salestable st
    JOIN salesline sl ON sl.salesid = st.salesid
    LEFT JOIN metsalesline msl ON msl.salesline = sl.recid
    LEFT JOIN metsalestable mst ON mst.salestable = st.recid
    LEFT JOIN custinvoicejour cij ON cij.salesid = st.salesid
    LEFT JOIN custinvoicetrans cit ON cit.inventtransid = sl.inventtransid
    LEFT JOIN logisticspostaladdress lpa ON st.deliverypostaladdress = lpa.recid
    LEFT JOIN mcrreturnsalestable mrst ON mrst.salestable = st.recid
    LEFT JOIN inventdim idm ON sl.inventdimid = idm.inventdimid
    LEFT JOIN markuptrans mt 
        ON mt.transtableid = st.tableid 
        AND mt.transrecid = st.recid
    LEFT JOIN hcmworker hw 
        ON hw.recid = st.workersalesresponsible
    LEFT JOIN retailsalesline rsl ON rsl.salesline = sl.recid
    LEFT JOIN dim_customer dc 
        ON st.custaccount = dc.customer_cd 
        AND st.inventlocationid = dc.warehouse
    LEFT JOIN dim_item di 
        ON cij.inventlocationid = di.brch_num
        AND cit.itemid = di.product_cd
        AND di.source_system_cd IN (1, 20)
    LEFT JOIN dim_location dl ON dl.branch_num = st.inventlocationid
    LEFT JOIN dim_vendor dv 
        ON dv.supplier_cd = sl.sourcingvendaccount
        AND dv.assigned_wh = st.inventlocationid
    WHERE st.salestype = 4 
        AND st.metsalesordertype IS NOT NULL 
        AND st.metsalesordertype NOT IN ('CHARGE THROUGH','')
)

SELECT *
FROM final


      