{{
    config(
        materialized='incremental',
        incremental_strategy='append'
    )
}}

WITH custinvoicetrans AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'custinvoicetrans') }}
    WHERE 
        dataareaid IN (1000, 2000)
        AND sinkmodifiedon > (SELECT COALESCE(MAX(sink_modified_on), '1900-01-01') FROM {{ this }})
), 

custinvoicejour AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'custinvoicejour') }}
    WHERE 
        dataareaid IN (1000, 2000)
),

salestable AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'salestable') }}
    WHERE dataareaid IN (1000, 2000)
        AND salesstatus = 3
        AND metsalesordertype IS NOT NULL
        AND metsalesordertype NOT IN ('CHARGE THROUGH','')
),

salesline AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'salesline') }}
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

logisticspostaladdress AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'logisticspostaladdress') }}
    WHERE dataareaid IN (1000, 2000)
),

markuptrans AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'markuptrans') }}
    WHERE dataareaid IN (1000, 2000)
),

metsalesline AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'metsalesline') }}
    WHERE dataareaid IN (1000, 2000)
),

metsalestable AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'metsalestable') }}
    WHERE dataareaid IN (1000, 2000)
),

taxtrans AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'taxtrans') }}
    WHERE dataareaid IN (1000, 2000)
),

taxtable AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'taxtable') }}
    WHERE dataareaid IN (1000, 2000)
),

dim_item AS (
    SELECT *
    FROM {{ ref('dim_item') }}
    WHERE active_flag = 'Y'
),

dim_customer AS (
    SELECT *
    FROM {{ ref('dim_customer') }}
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
            'cit.linenum'
        ]) }} AS pk_hash_sk,
        {{ generate_date_surrogate_key('cij.invoicedate') }} AS date_sk,
        COALESCE(dl.location_sk, -1) AS location_sk,
        COALESCE(dc.customer_sk, -1) AS customer_sk,
        COALESCE(di.item_sk, -1) AS item_sk,
        COALESCE(dv.vendor_sk, -1) AS vendor_sk,
        cit.dataareaid AS dataareaid,
        st.salesid AS order_num,
        sl.linenum AS line_sequence_num,
        cit.invoiceid AS invoice_num,
        cit.linenum AS invoice_line_num,
        st.salesoriginid AS order_origin_cd,
        st.intercompanyorder AS inter_branch_typ,
        CASE WHEN cit.linedisc = 0 THEN 'N' 
             ELSE 'Y' 
        END AS promotion_price_ind,
        cit.qty AS cases_supplied_qty,
        msl.valueofduty AS cost_case_rate,
        cit.metlitres AS extended_litreage_qty,
        cit.metgrossweight AS extended_weight_qty,
        cit.lineamount + cit.taxamount AS gross_case_xmt,
        CASE WHEN sl.pdscwqty = 0 THEN cit.qty
             ELSE sl.pdscwqty
        END AS gross_ordered_qty,
        CASE WHEN cit.pdscwqty = 0 THEN cit.qty 
             ELSE cit.pdscwqty 
        END AS nett_supplied_qty,
        CASE WHEN cit.salesunit = 'EA' THEN cit.qty
             WHEN cit.pdscwqty <> 0 THEN cit.pdscwqty
             ELSE 0 
        END AS standard_sales_case_qty,
        cit.lineamount AS warehouse_sales_xmt,
        CASE WHEN cit.salesunit = 'EA' THEN 0 
             ELSE cit.qty 
        END AS standard_sales_unit_qty,
        CASE WHEN sl.metbrokencaseforclaims = 0 THEN 'No'
             ELSE 'Yes' 
        END AS broken_case_flg,
        cij.invoicedate AS invoice_pricing_dt,
        cit.qty * COALESCE(di.cigs_sleeve_contents, 0) AS cigarette_sleeve_count_qty,
        cit.inventqty * COALESCE(di.standard_cost_per_retailer_case, 0) AS warehouse_cogs_xmt,
        COALESCE((SELECT SUM(ttrans.taxamount)
         FROM taxtrans ttrans
         JOIN taxtable tt 
           ON ttrans.taxcode = tt.taxcode 
           AND ttrans.dataareaid = tt.dataareaid
         WHERE ttrans.inventtransid = cit.inventtransid
           AND ttrans.dataareaid = cit.dataareaid
           AND tt.taxaccountgroup = 'WET'), 0) AS wet_xmt,
        COALESCE((SELECT SUM(ttrans.taxamount)
         FROM taxtrans ttrans
         JOIN taxtable tt 
           ON ttrans.taxcode = tt.taxcode 
           AND ttrans.dataareaid = tt.dataareaid
         WHERE ttrans.inventtransid = cit.inventtransid
           AND ttrans.dataareaid = cit.dataareaid
           AND tt.taxaccountgroup = 'GST'), 0) AS gst_xmt,
        st.custaccount AS cust_account,
        cit.linenum AS invoice_line_number,
        CASE WHEN msl.substitutioncode = 0 THEN 'N' 
             ELSE 'Y' 
        END AS item_substitute_flag,
        sl.linenum AS order_number_line,
        sl.salescategory AS category_code,
        CAST(NULL AS STRING) AS order_pricing_code,
        cit.pdscwqty AS extended_catch_weight,
        sl.lineamount AS order_line_amount,
        cij.invoiceamount AS invoice_amount,
        cit.lineamount AS extended_non_inventory_sales,
        CASE WHEN sl.isfreeitemline = 0 THEN 'No'
             WHEN sl.isfreeitemline = 1 THEN 'Yes'
        END AS is_bonus_item,
        st.metcreditchecksalesorder AS met_credit_check_sales_order,
        st.metsalesordertype AS met_sales_order_type,
        CAST(NULL AS STRING) AS normal_price,
        CAST(NULL AS STRING) AS claim_amount,
        st.createdby AS sales_created_by,
        st.createddatetime AS sales_created_date_time,
        st.currencycode AS currency_code,
        cij.customerref AS customer_ref,
        st.customerref AS customer_po_ref,
        cit.dataareaid AS dataarea_id,
        mst.eventid AS event_id,
        cij.intercompanyposted AS inter_company_posted,
        cij.intercompanypurchid AS inter_company_purch_id,
        st.metroute AS met_route,
        st.metroutestopnum AS met_route_stop,
        st.modifiedby AS sales_modified_by,
        dpt.name AS sales_rep_name,
        CASE mst.orderprocessingstatus
            WHEN 0 THEN 'None'
            WHEN 1 THEN 'IOM Sync Completed'
            WHEN 2 THEN 'Ready For Pricing'
            WHEN 3 THEN 'Pricing Completed'
            WHEN 4 THEN 'Optimisation Completed'
            WHEN 5 THEN 'Pending Processing'
            WHEN 6 THEN 'Ready For Invoicing'
            ELSE 'Unknown'
        END AS order_processing_status,
        hw.personnelnumber AS sales_responsible_id,
        st.receiptdateconfirmed AS receipt_date_confirmed,
        st.receiptdaterequested AS receipt_date_requested,
        st.salesname AS sales_name,
        'Invoiced' AS sales_status,
        st.shippingdateconfirmed AS shipping_date_confirmed,
        st.shippingdaterequested AS shipping_date_requested,
        cit.discamount AS discount_amount,
        sl.salesprice AS unit_price,
        sl.qtyordered AS qty_ordered,
        sl.salesunit AS sales_unit,
        msl.salesunitweight AS sales_unit_weight,
        sl.salesqty AS sold_units_sales_order,
        cit.taxitemgroup AS tax_item_group,
        cij.createddatetime AS invoice_created_date_time,
        msl.transferordernumber AS transfer_order_number,
        msl.substitutioncode AS substitution_code,
        (SELECT MAX(ttrans.taxvalue)
         FROM taxtrans ttrans
         JOIN taxtable tt 
           ON ttrans.taxcode = tt.taxcode 
           AND ttrans.dataareaid = tt.dataareaid
         WHERE ttrans.inventtransid = cit.inventtransid
           AND ttrans.dataareaid = cit.dataareaid
           AND tt.taxaccountgroup = 'GST') AS gst_rate,
        (SELECT MAX(ttrans.taxvalue)
         FROM taxtrans ttrans
         JOIN taxtable tt 
           ON ttrans.taxcode = tt.taxcode 
           AND ttrans.dataareaid = tt.dataareaid
         WHERE ttrans.inventtransid = cit.inventtransid
           AND ttrans.dataareaid = cit.dataareaid
           AND tt.taxaccountgroup = 'WET') AS wet_rate,
        COALESCE((SELECT SUM(value) 
         FROM markuptrans mt 
         WHERE mt.transtableid = st.tableid 
           AND mt.transrecid = st.recid 
           AND mt.dataareaid = st.dataareaid), 0) +
        COALESCE((SELECT SUM(value) 
         FROM markuptrans mt 
         WHERE mt.transtableid = sl.tableid 
           AND mt.transrecid = sl.recid 
           AND mt.dataareaid = sl.dataareaid), 0) AS header_line_charges,
        COALESCE((SELECT SUM(value) 
         FROM markuptrans mt 
         WHERE mt.transtableid = sl.tableid 
           AND mt.transrecid = sl.recid 
           AND mt.dataareaid = sl.dataareaid), 0) AS line_charge,
        sl.salesqty * sl.salesprice AS extended_gross_sales,
        di.item_pack AS units_per_case,
        di.prod_mat_nm,
        CASE cij.custgroup WHEN 'MT11' THEN 'Y' ELSE 'N' END AS internal_sales_ind,
        CAST(NULL AS STRING) AS memo_code, -- waiting on business Iteration 2 missing field
        CAST(NULL AS DOUBLE) AS standard_cost_case_rate_amt, -- di.ActualCost Iteration 2 missing item field
        CAST(NULL AS STRING) AS cds_item_ind,           -- di.IsCdsItem Iteration 2 missing item field
        CAST(NULL AS STRING) AS prod_mat_cd, -- di.CDSMaterialType Iteration 2 missing item field
        CAST(NULL AS INT) AS consumer_unit_qty,         -- di.ConsUnitPerTradeUnit Iteration 2 missing item field
        CAST(NULL AS STRING) AS hist_contract_bottler_flg, -- di.ContractBottling Iteration 2 missing item field
        CAST(NULL AS STRING) AS banner_group_cd,
        CAST(NULL AS STRING) AS fulfillment_cd,
        CAST(NULL AS STRING) AS fulfillment_dsc,
        CAST(NULL AS STRING) AS invoice_page_num,
        CAST(NULL AS STRING) AS invoice_typ,
        CAST(NULL AS STRING) AS item_type_cd,
        CAST(NULL AS STRING) AS order_typ,
        CAST(NULL AS STRING) AS original_order_typ,
        CAST(NULL AS STRING) AS original_product_cd,
        CAST(NULL AS STRING) AS parcel_buy_group_cd,
        CAST(NULL AS STRING) AS qda_bonus_stock_ind,
        CAST(NULL AS STRING) AS qda_level_cd,
        CAST(NULL AS STRING) AS src_fulfillment_cd,
        CAST(NULL AS STRING) AS substitue_product_cd,
        CAST(NULL AS STRING) AS underbond_sale_invoice_ind,
        CAST(NULL AS DOUBLE) AS actual_deal_rate,
        CAST(NULL AS DOUBLE) AS actual_group_allow_amt,
        CAST(NULL AS DOUBLE) AS actual_price_override_amt,
        CAST(NULL AS DOUBLE) AS actual_promotion_deal_amt,
        CAST(NULL AS DOUBLE) AS actual_universal_deal_amt,
        CAST(NULL AS DOUBLE) AS adjusted_qty,
        CAST(NULL AS DOUBLE) AS available_deal_rate,
        CAST(NULL AS DOUBLE) AS base_case_rate,
        CAST(NULL AS DOUBLE) AS broken_load_xmt,
        CAST(NULL AS DOUBLE) AS cch_vendor_xmt,
        CAST(NULL AS DOUBLE) AS claim_vendor_xmt,
        CAST(NULL AS DOUBLE) AS deli_weight_sh_qty,
        CAST(NULL AS DOUBLE) AS duty_case_rate_amt,
        CAST(NULL AS DOUBLE) AS duty_free_cost_case_rate_amt,
        CAST(NULL AS DOUBLE) AS duty_per_lt_alcohol_rate_amt,
        CAST(NULL AS DOUBLE) AS extended_milk_litreage_qty,
        CAST(NULL AS DOUBLE) AS funded_claim_xmt,
        CAST(NULL AS DOUBLE) AS gca_claimable_xmt,
        CAST(NULL AS DOUBLE) AS gca_non_claimable_xmt,
        CAST(NULL AS DOUBLE) AS duty_free_cost_xmt,
        CAST(NULL AS DOUBLE) AS gross_case_rate,
        CAST(NULL AS DOUBLE) AS group_allowance_amt,
        CAST(NULL AS DOUBLE) AS margin_xmt,
        CAST(NULL AS DOUBLE) AS milk_levy_xmt,
        CAST(NULL AS DOUBLE) AS mpo_allowance_xmt,
        CAST(NULL AS DOUBLE) AS promo_retail_price,
        CAST(NULL AS DOUBLE) AS qda_actual_amt,
        CAST(NULL AS DOUBLE) AS qda_claimable_amt,
        CAST(NULL AS DOUBLE) AS rebate_retail_unit_amt,
        CAST(NULL AS DOUBLE) AS rebate_retail_unit_xmt,
        CAST(NULL AS DOUBLE) AS recoverable_price_override_amt,
        CAST(NULL AS DOUBLE) AS recoverable_promotion_deal_amt,
        CAST(NULL AS DOUBLE) AS recoverable_universal_deal_amt,
        CAST(NULL AS DOUBLE) AS retail_case_rate,
        CAST(NULL AS DOUBLE) AS sco_allowance_xmt,
        CAST(NULL AS DOUBLE) AS shorten_buy_income_xmt,
        CAST(NULL AS DOUBLE) AS standard_cost_xmt,
        CAST(NULL AS DOUBLE) AS strata_markup_amt,
        CAST(NULL AS DOUBLE) AS total_cost_xmt,
        CAST(NULL AS DOUBLE) AS ullage_rebate_xmt,
        CAST(NULL AS DOUBLE) AS ullage_allowance_xmt,
        CAST(NULL AS DOUBLE) AS unfunded_claim_xmt,
        CAST(NULL AS DOUBLE) AS vendor_price_match_xmt,
        CAST(NULL AS DOUBLE) AS wholesale_price_amt,
        CAST(NULL AS DOUBLE) AS warehouse_sales_fee_xmt,
        CAST(NULL AS DOUBLE) AS standard_units_per_case,
        CAST(NULL AS DOUBLE) AS price_override_amt,
        CAST(NULL AS STRING) AS price_override_cd,
        CAST(NULL AS STRING) AS deleted_flg,
        CAST(NULL AS DOUBLE) AS orig_ordered_qty,
        CAST(NULL AS DOUBLE) AS wet_amt,
        CAST(NULL AS DOUBLE) AS gst_amt,
        CAST(NULL AS DOUBLE) AS luc_excl_gst_xmt,
        CAST(NULL AS INT) AS fisc_year,
        CAST(NULL AS DECIMAL(10,0)) AS extract_day_num,

        -- System Columns
        cit.sinkmodifiedon AS sink_modified_on,
        CURRENT_TIMESTAMP() AS created_dt,
        CURRENT_TIMESTAMP() AS updated_dt, 
        CAST(NULL AS INT) AS created_batch_no,
        'MANUAL' AS created_by,
        CAST(NULL AS INT) AS updated_batch_no,
        'MANUAL' AS updated_by,
        {{ var('source_system_cd_d365') }} AS source_system_cd
    FROM custinvoicetrans cit
    JOIN custinvoicejour cij
        ON cij.invoiceid = cit.invoiceid 
        AND cij.dataareaid = cit.dataareaid
    JOIN salesline sl 
        ON sl.inventtransid = cit.inventtransid 
        AND sl.dataareaid = cit.dataareaid
    JOIN salestable st 
        ON st.salesid = sl.salesid 
        AND st.dataareaid = sl.dataareaid
    LEFT JOIN hcmworker hw 
        ON hw.recid = st.workersalesresponsible 
        AND hw.dataareaid = st.dataareaid
    LEFT JOIN dirpartytable dpt 
        ON dpt.recid = hw.person 
        AND dpt.dataareaid = hw.dataareaid
    LEFT JOIN logisticspostaladdress lpa 
        ON st.deliverypostaladdress = lpa.recid 
        AND lpa.dataareaid = st.dataareaid
    LEFT JOIN metsalesline msl 
        ON msl.salesline = sl.recid 
        AND msl.dataareaid = sl.dataareaid
    LEFT JOIN metsalestable mst 
        ON mst.salestable = st.recid 
        AND mst.dataareaid = st.dataareaid
    LEFT JOIN dim_item di 
        ON di.product_cd = cit.itemid 
        AND di.brch_num = cij.inventlocationid
        --AND di.dataareaid = cit.dataareaid
        AND di.source_system_cd IN (1, 20)
    LEFT JOIN dim_customer dc
        ON dc.customer_cd = st.custaccount
        AND dc.warehouse = st.inventlocationid
        AND dc.dataareaid = st.dataareaid
    LEFT JOIN dim_location dl
        ON dl.branch_num = st.inventlocationid
        AND dl.dataarea_id = cit.dataareaid
    LEFT JOIN dim_vendor dv
        ON dv.supplier_cd = sl.sourcingvendaccount
        AND dv.assigned_wh = st.inventlocationid
)

SELECT *
FROM final