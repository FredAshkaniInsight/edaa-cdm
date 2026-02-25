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

with 
dim_location AS (
    SELECT *
    FROM {{ ref('dim_location') }}
    WHERE active_flag = 'Y'
),

dim_item AS (
    SELECT *
    FROM {{ ref('dim_item') }}
    WHERE active_flag = 'Y'
),

dim_date AS (
    SELECT *
    FROM {{ ref('dim_date') }}
),

dim_customer AS (
    SELECT *
    FROM {{ ref('dim_customer') }}
    WHERE active_flag = 'Y'
),

dim_vendor AS (
    SELECT *
    FROM {{ ref('dim_vendor') }}
    WHERE active_flag = 'Y'
), metsaleslinepricecomponentdetail AS (
    SELECT 
        inventtransid,
        component,
        code,
        pricecoderef,
        dataareaid,
        reference,
        value,
        vendorvalue,
        fromdate,
        todate,
        sinkmodifiedon,
        ROW_NUMBER () OVER (PARTITION BY inventtransid,component,pricecoderef, dataareaid ORDER BY sysrowversion DESC) as rownum
    FROM {{ source('lh_sc_d365', 'metsaleslinepricecomponentdetail') }}
), cte_final as
(

SELECT DISTINCT
    {{ generate_hash_key([
            'st.dataareaid',
            'st.salesid',
            'sl.linenum',
            'cij.invoiceid',
            'mslpcd.pricecoderef',
            'mslpcd.code'
        ]) }} AS PK_HASH_SK,
    COALESCE(cdl_d.date_sk, -1) AS DATE_SK,
    COALESCE(cdl_l.location_sk, -1) AS LOCATION_SK,
    COALESCE(cdl_c.customer_sk, -1) AS CUSTOMER_SK,
    COALESCE(cdl_i.item_sk, -1) AS ITEM_SK,
    COALESCE(cdl_v.vendor_sk, -1) AS VENDOR_SK,
    st.dataareaid AS DATA_AREA_ID,
    st.salesid AS SALES_ID,
    sl.linenum AS ORDER_LINE_NUMBER,
    cij.invoiceid AS INVOICE_ID,
    cij.invoicedate AS INVOICE_DATE,
    (sl.salesqty * sl.salesprice) AS EXTENDED_GROSS_SALES,
    cit.lineamount AS INVOICE_AMOUNT,
    cit.lineamount + cit.taxamount AS ORDER_LINE_AMOUNT, 
    --NULL AS ACTUAL_COST, --Iteration 2
    CASE WHEN tt.taxaccountgroup = 'GST' THEN ttrans.taxvalue END AS GST_RATE,
    st.createddatetime AS SALES_CREATED_DATE_TIME,
    CASE WHEN sl.metbrokencaseforclaims = 0 THEN 'No'
         ELSE 'Yes' 
    END AS BROKEN_CASE_FLG,
    ttrans.taxamount AS LINE_GST,
    cit.qty AS QTY_SHIPPED,
    sl.salescategory AS CATEGORY_CODE,
    cij.invoiceaccount AS INVOICE_ACCOUNT,

    mcc.cimponentinvoiceindicator AS COMPONENT_INVOICE_INDICATOR,  
    gom_1.LocalizedLabel AS ALLOWANCE_OVERRIDE,
    gom_2.LocalizedLabel AS PRICE_COMPONENT_CODE,

    mslpcd.pricecoderef AS PAD_CODE,
    mslpcd.value AS ALLOWANCE_AMOUNT,
    mslpcd.vendorvalue AS VENDOR_ALLOWANCE_AMOUNT,
    CASE WHEN mslpcd.vendorvalue > 0 THEN 'Y' ELSE 'N' END AS VENDOR_FUNDED_FLAG,
    mslpcd.component AS COMPONENT_CODE,
    mslpcd.code AS ALLOWANCE_TYPE_CODE,

    COALESCE(prom_item.allowance_description, prom_subrange.allowance_description) AS ALLOWANCE_DESCRIPTION,
    COALESCE(prom_item.item_attach_type, prom_subrange.item_attach_type) AS ITEM_SUBRANGE_FLAG,
    COALESCE(prom_item.promotion_plan_code, prom_subrange.promotion_plan_code) AS PROMOTION_PLAN_CODE,
    --COALESCE(prom_item.description, prom_subrange.description) AS DESCRIPTION, --excluded
    COALESCE(prom_item.deal_type_code, prom_subrange.deal_type_code) AS DEAL_TYPE_CODE,
    COALESCE(prom_item.promotion_type_code, prom_subrange.promotion_type_code) AS PROMOTION_TYPE_CODE,
    COALESCE(prom_item.promotion_number, prom_subrange.promotion_number) AS PROMOTION_NUMBER,
    COALESCE(prom_item.allocation_deal, prom_subrange.allocation_deal) AS ALLOCATION_DEAL,
    COALESCE(prom_item.scan_deal, prom_subrange.scan_deal) AS SCAN_DEAL,
    COALESCE(prom_item.psrp_1, prom_subrange.psrp_1) AS PSRP1,
    COALESCE(prom_item.srp_amount, prom_subrange.srp_amount) AS SRP_AMOUNT,
    COALESCE(prom_item.deduct_allowance_from_srp, prom_subrange.deduct_allowance_from_srp) AS DEDUCT_ALLOWANCE_FROM_SRP,
    COALESCE(prom_item.media_placement_code, prom_subrange.media_placement_code) AS MEDIA_PLACEMENT_CODE,
    COALESCE(prom_item.allocation_deal_flag, prom_subrange.allocation_deal_flag) AS ALLOCATION_DEAL_FLAG,
    COALESCE(prom_item.psrp_3, prom_subrange.psrp_3) AS PSRP3,
    COALESCE(prom_item.style_code, prom_subrange.style_code) AS STYLE_CODE,
    COALESCE(prom_item.whs_buy_start_date, prom_subrange.whs_buy_start_date) AS WHS_BUY_START_DATE,
    COALESCE(prom_item.whs_buy_end_date, prom_subrange.whs_buy_end_date) AS WHS_BUY_END_DATE,
    COALESCE(prom_item.pad_claim_review_flag, prom_subrange.pad_claim_review_flag) AS PAD_CLAIM_REVIEW_FLAG,
    COALESCE(prom_item.item_attach_code, prom_subrange.item_attach_code) AS ITEM_SUBRANGE_CODE,
    COALESCE(prom_item.qda_flag, prom_subrange.qda_flag) AS QDA_FLAG,
    COALESCE(prom_item.bonus_stock_flag, prom_subrange.bonus_stock_flag) AS BONUS_STOCK_FLAG,
    COALESCE(prom_item.consumer_buy_start_week, prom_subrange.consumer_buy_start_week) AS CONSUMER_BUY_START_WEEK,
    COALESCE(prom_item.consumer_buy_end_week, prom_subrange.consumer_buy_end_week) AS CONSUMER_BUY_END_WEEK,
    COALESCE(prom_item.customer_buy_start_date, prom_subrange.customer_buy_start_date) AS CUSTOMER_BUY_START_DATE,
    COALESCE(prom_item.customer_buy_end_date, prom_subrange.customer_buy_end_date) AS CUSTOMER_BUY_END_DATE,
    COALESCE(prom_item.consumer_buy_start_date, prom_subrange.consumer_buy_start_date) AS CONSUMER_BUY_START_DATE,
    COALESCE(prom_item.consumer_buy_end_date, prom_subrange.consumer_buy_end_date) AS CONSUMER_BUY_END_DATE,
    COALESCE(prom_item.promo_plan_header_message, prom_subrange.promo_plan_header_message) AS PROMO_PLAN_HEADER_MESSAGE,
    COALESCE(prom_item.customer_allowance_per_case, prom_subrange.customer_allowance_per_case) AS CUSTOMER_ALLOWANCE_PER_CASE,
    COALESCE(prom_item.customer_dollar_or_percent, prom_subrange.customer_dollar_or_percent) AS CUSTOMER_DOLLAROR_PERCENT,
    COALESCE(prom_item.customer_net_or_gross_flag, prom_subrange.customer_net_or_gross_flag) AS CUSTOMER_NETOR_GROSSFLAG,
    COALESCE(prom_item.promotion_profile_matrix_code, prom_subrange.promotion_profile_matrix_code) AS PROMOTION_PROFILE_MATRIX_COD,
    COALESCE(prom_item.vendor_promo_flag, prom_subrange.vendor_promo_flag) AS VENDORPROMOFLAG,
    COALESCE(prom_item.vendor_allowance_per_case, prom_subrange.vendor_allowance_per_case) AS VENDOR_ALLOWANCE_PER_CASE,
    COALESCE(prom_item.vendor_allow_per_case_breakdown_1, prom_subrange.vendor_allow_per_case_breakdown_1) AS VEND_ALLOW_PER_CASE_BREAKDOWN1,
    COALESCE(prom_item.vendor_allow_per_case_breakdown_2, prom_subrange.vendor_allow_per_case_breakdown_2) AS VEND_ALLOW_PER_CASE_BREAKDOWN2,
    COALESCE(prom_item.vendor_allow_per_case_breakdown_3, prom_subrange.vendor_allow_per_case_breakdown_3) AS VEND_ALLOW_PER_CASE_BREAKDOWN3,
    COALESCE(prom_item.vendor_allow_per_case_breakdown_4, prom_subrange.vendor_allow_per_case_breakdown_4) AS VEND_ALLOW_PER_CASE_BREAKDOWN4,
    COALESCE(prom_item.vendor_allow_per_case_breakdown_5, prom_subrange.vendor_allow_per_case_breakdown_5) AS VEND_ALLOW_PER_CASE_BREAKDOWN5,
    COALESCE(prom_item.vendor_allow_per_case_breakdown_6, prom_subrange.vendor_allow_per_case_breakdown_6) AS VEND_ALLOW_PER_CASE_BREAKDOWN6,
    COALESCE(prom_item.allow_type_code_breakdown_1, prom_subrange.allow_type_code_breakdown_1) AS ALLOW_TYPE_CODE_BREAKDOWN1,
    COALESCE(prom_item.allow_type_code_breakdown_2, prom_subrange.allow_type_code_breakdown_2) AS ALLOW_TYPE_CODE_BREAKDOWN2,
    COALESCE(prom_item.allow_type_code_breakdown_3, prom_subrange.allow_type_code_breakdown_3) AS ALLOW_TYPE_CODE_BREAKDOWN3,
    COALESCE(prom_item.allow_type_code_breakdown_4, prom_subrange.allow_type_code_breakdown_4) AS ALLOW_TYPE_CODE_BREAKDOWN4,
    COALESCE(prom_item.allow_type_code_breakdown_5, prom_subrange.allow_type_code_breakdown_5) AS ALLOW_TYPE_CODE_BREAKDOWN5,
    COALESCE(prom_item.allow_type_code_breakdown_6, prom_subrange.allow_type_code_breakdown_6) AS ALLOW_TYPE_CODE_BREAKDOWN6,
    COALESCE(prom_item.scan_deal_2, prom_subrange.scan_deal_2) AS SCAN_DEAL2,
    COALESCE(prom_item.scan_deal_3, prom_subrange.scan_deal_3) AS SCAN_DEAL3,
    COALESCE(prom_item.trade_show_number, prom_subrange.trade_show_number) AS TRADE_SHOW_NUMBER,
    COALESCE(prom_item.psrp_2, prom_subrange.psrp_2) AS PSRP2,
    COALESCE(prom_item.psrp_4, prom_subrange.psrp_4) AS PSRP4,
    COALESCE(prom_item.psrp_5, prom_subrange.psrp_5) AS PSRP5,
    COALESCE(prom_item.invoice_vendor, prom_subrange.invoice_vendor) AS INVOICE_VENDOR,
    COALESCE(prom_item.invoice_vendor_breakdown_1, prom_subrange.invoice_vendor_breakdown_1) AS INVOICE_VENDOR_BREAKDOWN1,
    COALESCE(prom_item.invoice_vendor_breakdown_2, prom_subrange.invoice_vendor_breakdown_2) AS INVOICE_VENDOR_BREAKDOWN2,
    COALESCE(prom_item.invoice_vendor_breakdown_3, prom_subrange.invoice_vendor_breakdown_3) AS INVOICE_VENDOR_BREAKDOWN3,
    COALESCE(prom_item.invoice_vendor_breakdown_4, prom_subrange.invoice_vendor_breakdown_4) AS INVOICE_VENDOR_BREAKDOWN4,
    COALESCE(prom_item.invoice_vendor_breakdown_5, prom_subrange.invoice_vendor_breakdown_5) AS INVOICE_VENDOR_BREAKDOWN5,
    COALESCE(prom_item.invoice_vendor_breakdown_6, prom_subrange.invoice_vendor_breakdown_6) AS INVOICE_VENDOR_BREAKDOWN6,
    COALESCE(prom_item.po_or_actual_cost_flag, prom_subrange.po_or_actual_cost_flag) AS P_OOR_ACTUAL_COST_FLAG0,

    ---ITERATION 2 (PENDING)---

    --NULL AS BONUS_ITEM_CODE,
    --NULL AS BONUS_STOCK_OVRRIDE,
    --NULL AS ORDER_PRICE_CODE,
    --NULL AS BUYER,
    --NULL AS DEAL_REFLECT_PSRP,
    --NULL AS PSRP_1_GP_PERCENTAGE,
    --NULL AS PSRP_3_GP_PERCENTAGE,
    --NULL AS GP_PERCENTAGE,
    --NULL AS `GP_$`,
    --NULL AS ADVERT,
    --NULL AS ADVERTISED,
    --NULL AS BASE_SRP,
    --NULL AS `EST_PROMO_SALES_$_VALUE`,
    --NULL AS `EST_PROMO_COST_$_VALUE`,
    --NULL AS CUST_BUY_START_DATE,
    --NULL AS CUST_BUY_END_DATE,
    --NULL AS INC_SALES_FOR_WHS_PERIOD,
    --NULL AS ALLOW_PER_CASE

    {{ var('source_system_cd_d365') }} AS SOURCE_SYSTEM_CD,
    {{ var('platform_created_by_default') }} as CREATED_BY,
    {{ var('platform_created_by_default') }} as UPDATED_BY,
    CURRENT_TIMESTAMP() as CREATED_DT,
    CURRENT_TIMESTAMP() AS UPDATED_DT,
    GREATEST(
        COALESCE(st.SinkModifiedOn, TIMESTAMP('1900-01-01')),
        COALESCE(sl.sinkmodifiedon, TIMESTAMP('1900-01-01')),
        COALESCE(cij.sinkmodifiedon, TIMESTAMP('1900-01-01')),
        COALESCE(cit.sinkmodifiedon, TIMESTAMP('1900-01-01')),
        COALESCE(mslpc.sinkmodifiedon, TIMESTAMP('1900-01-01')),
        COALESCE(mslpcd.sinkmodifiedon, TIMESTAMP('1900-01-01')),
        COALESCE(mcc.sinkmodifiedon, TIMESTAMP('1900-01-01')),
        COALESCE(ttrans.sinkmodifiedon, TIMESTAMP('1900-01-01')),
        COALESCE(tt.sinkmodifiedon, TIMESTAMP('1900-01-01'))
    ) AS sink_modified_on,
    (COALESCE(st.isdelete, false) OR COALESCE(sl.isdelete, false) OR COALESCE(cij.isdelete, false) OR COALESCE(cit.isdelete, false) 
        OR COALESCE(ttrans.isdelete, false) OR COALESCE(tt.isdelete, false)) AS is_deleted

FROM {{ source('lh_sc_d365', 'salestable') }} st
INNER JOIN {{ source('lh_sc_d365', 'salesline') }} sl 
     on sl.salesid = st.salesid 
    AND st.dataareaid = sl.dataareaid
INNER JOIN {{ source('lh_sc_d365', 'custinvoicejour') }} cij 
     on cij.salesid = st.salesid 
    AND st.dataareaid = cij.dataareaid
INNER JOIN {{ source('lh_sc_d365', 'custinvoicetrans') }} cit 
     on cit.inventtransid = sl.inventtransid 
    AND cij.invoiceid = cit.invoiceid
    AND st.dataareaid = cit.dataareaid

INNER JOIN {{ source('lh_sc_d365', 'metsaleslinepricecomponent') }} mslpc 
     ON mslpc.inventtransid = sl.inventtransid 
    AND st.dataareaid = mslpc.dataareaid
INNER JOIN {{ source('lh_sc_d365', 'metcomponentcode') }} mcc 
     ON mslpc.component = mcc.component
    and st.dataareaid = mcc.dataareaid
LEFT JOIN {{ source('lh_sc_d365', 'GlobalOptionsetMetadata') }} gom_1 
     on gom_1.EntityName = 'metcomponentcode' 
    AND gom_1.OptionSetName = 'cimponentinvoiceindicator' 
    AND gom_1.Option = mcc.cimponentinvoiceindicator
LEFT JOIN {{ source('lh_sc_d365', 'GlobalOptionsetMetadata') }} gom_2 
     on gom_2.EntityName = 'metcomponentcode' 
    AND gom_2.OptionSetName = 'pricecomponent' 
    AND gom_2.Option = mcc.pricecomponent

INNER JOIN metsaleslinepricecomponentdetail mslpcd 
     ON mslpcd.inventtransid = mslpc.inventtransid
    AND mslpcd.component = mslpc.component
    AND mslpcd.pricecoderef = mslpc.pricecoderef 
    AND st.dataareaid = mslpcd.dataareaid
    AND mslpcd.rownum = 1

LEFT JOIN {{ source('lh_sc_d365', 'taxtrans') }} ttrans 
     on ttrans.inventtransid = sl.inventtransid 
    AND ttrans.sourcerecid = sl.recid 
    AND ttrans.sourcetableid = sl.tableid 
    AND ttrans.dataareaid = sl.dataareaid
LEFT JOIN {{ source('lh_sc_d365', 'taxtable') }} tt 
     on ttrans.taxcode = tt.taxcode 
    AND ttrans.dataareaid = tt.dataareaid 

--------------------------------------------------------------------------------


-- dims
LEFT JOIN dim_location cdl_l 
     on cdl_l.BRANCH_NUM = st.inventlocationid
LEFT JOIN dim_customer cdl_c 
     on st.custaccount = cdl_c.CUSTOMER_CD 
       AND cdl_c.bus_pillar_cd = cdl_l.bus_pillar_cd
LEFT JOIN dim_item cdl_i 
     on cij.inventlocationid = cdl_i.BRCH_NUM 
    and cit.itemid = cdl_i.PRODUCT_CD
    AND cdl_i.source_system_cd IN (1, 20)
LEFT JOIN dim_date cdl_d 
     on cdl_d.GREG_DATE = cij.invoicedate
LEFT JOIN dim_vendor cdl_v 
     on cdl_v.SUPPLIER_CD = sl.sourcingvendaccount
    AND cdl_v.assigned_wh = st.inventlocationid

-- Product
LEFT JOIN {{ ref('src_pe_prom_ref') }} prom_item
    ON st.inventlocationid = prom_item.location_id
    AND mslpc.pricecoderef = prom_item.allowance_code
    AND sl.itemid = prom_item.item_attach_code
    AND prom_item.item_attach_type = 'I'

--Subrange
LEFT JOIN {{ ref('src_pe_prom_ref') }} prom_subrange 
    ON st.inventlocationid = prom_subrange.location_id  --Workspace(FCP_INBOUND_DEV_001), Lakehouse(LH_MDATA_RAW_PEREP)
    AND mslpc.pricecoderef = prom_subrange.allowance_code
    AND cdl_i.sub_range_cd = prom_subrange.item_attach_code  --This is joining to the DIM for subrange. Is this correct?
    AND prom_subrange.item_attach_type = 'S'

WHERE st.salesstatus = 3   --Only filter on Invoiced Orders 
  AND st.metsalesordertype IS NOT NULL
  AND st.metsalesordertype NOT IN ('CHARGE THROUGH','') 
  AND COALESCE(prom_item.allowance_code, prom_subrange.allowance_code) IS NOT NULL
)
select 
    ic.PK_HASH_SK AS pk_hash_sk,
    ic.DATE_SK AS date_sk,
    ic.LOCATION_SK AS location_sk,
    ic.CUSTOMER_SK AS customer_sk,
    ic.ITEM_SK AS item_sk,
    ic.VENDOR_SK AS vendor_sk,
    ic.DATA_AREA_ID AS data_area_id,
    ic.SALES_ID AS sales_id,
    ic.ORDER_LINE_NUMBER AS order_line_number,
    ic.INVOICE_ID AS invoice_id,
    ic.INVOICE_DATE AS invoice_date,
    ic.EXTENDED_GROSS_SALES AS extended_gross_sales,
    ic.INVOICE_AMOUNT AS invoice_amount,
    ic.ORDER_LINE_AMOUNT AS order_line_amount,
    ic.GST_RATE AS gst_rate,
    ic.SALES_CREATED_DATE_TIME AS sales_created_date_time,
    ic.BROKEN_CASE_FLG AS broken_case_flg,
    ic.LINE_GST AS line_gst,
    ic.QTY_SHIPPED AS qty_shipped,
    ic.CATEGORY_CODE AS category_code,
    ic.INVOICE_ACCOUNT AS invoice_account,
    ic.COMPONENT_INVOICE_INDICATOR AS component_invoice_indicator,
    ic.ALLOWANCE_OVERRIDE AS allowance_override,
    ic.PRICE_COMPONENT_CODE AS price_component_code,
    ic.PAD_CODE AS pad_code,
    ic.ALLOWANCE_AMOUNT AS allowance_amount,
    ic.VENDOR_ALLOWANCE_AMOUNT AS vendor_allowance_amount,
    ic.VENDOR_FUNDED_FLAG AS vendor_funded_flag,
    ic.COMPONENT_CODE AS component_code,
    ic.ALLOWANCE_TYPE_CODE AS allowance_type_code,
    ic.ALLOWANCE_DESCRIPTION AS allowance_description,
    ic.ITEM_SUBRANGE_FLAG AS item_subrange_flag,
    ic.PROMOTION_PLAN_CODE AS promotion_plan_code,
    --ic.DESCRIPTION AS description,
    ic.DEAL_TYPE_CODE AS deal_type_code,
    ic.PROMOTION_TYPE_CODE AS promotion_type_code,
    ic.PROMOTION_NUMBER AS promotion_number,
    ic.ALLOCATION_DEAL AS allocation_deal,
    ic.SCAN_DEAL AS scan_deal,
    ic.PSRP1 AS psrp1,
    ic.SRP_AMOUNT AS srp_amount,
    ic.DEDUCT_ALLOWANCE_FROM_SRP AS deduct_allowance_from_srp,
    ic.MEDIA_PLACEMENT_CODE AS media_placement_code,
    ic.ALLOCATION_DEAL_FLAG AS allocation_deal_flag,
    ic.PSRP3 AS psrp3,
    ic.STYLE_CODE AS style_code,
    TO_TIMESTAMP(ic.WHS_BUY_START_DATE, 'yyyyMMdd') AS whs_buy_start_date,
    TO_TIMESTAMP(ic.WHS_BUY_END_DATE, 'yyyyMMdd') AS whs_buy_end_date,
    ic.PAD_CLAIM_REVIEW_FLAG AS pad_claim_review_flag,
    ic.ITEM_SUBRANGE_CODE AS item_subrange_code,
    ic.QDA_FLAG AS qda_flag,
    ic.BONUS_STOCK_FLAG AS bonus_stock_flag,
    ic.CONSUMER_BUY_START_WEEK AS consumer_buy_start_week,
    ic.CONSUMER_BUY_END_WEEK AS consumer_buy_end_week,
    TO_TIMESTAMP(ic.CUSTOMER_BUY_START_DATE, 'yyyyMMdd') AS customer_buy_start_date,
    TO_TIMESTAMP(ic.CUSTOMER_BUY_END_DATE, 'yyyyMMdd') AS customer_buy_end_date,
    TO_TIMESTAMP(ic.CONSUMER_BUY_START_DATE, 'yyyyMMdd') AS consumer_buy_start_date,
    TO_TIMESTAMP(ic.CONSUMER_BUY_END_DATE, 'yyyyMMdd') AS consumer_buy_end_date,
    ic.PROMO_PLAN_HEADER_MESSAGE AS promo_plan_header_message,
    ic.CUSTOMER_ALLOWANCE_PER_CASE AS customer_allowance_per_case,
    ic.CUSTOMER_DOLLAROR_PERCENT AS customer_dollaror_percent,
    ic.CUSTOMER_NETOR_GROSSFLAG AS customer_netor_grossflag,
    ic.PROMOTION_PROFILE_MATRIX_COD AS promotion_profile_matrix_cod,
    ic.VENDORPROMOFLAG AS vendorpromoflag,
    ic.VENDOR_ALLOWANCE_PER_CASE AS vendor_allowance_per_case,
    ic.VEND_ALLOW_PER_CASE_BREAKDOWN1 AS vend_allow_per_case_breakdown1,
    ic.VEND_ALLOW_PER_CASE_BREAKDOWN2 AS vend_allow_per_case_breakdown2,
    ic.VEND_ALLOW_PER_CASE_BREAKDOWN3 AS vend_allow_per_case_breakdown3,
    ic.VEND_ALLOW_PER_CASE_BREAKDOWN4 AS vend_allow_per_case_breakdown4,
    ic.VEND_ALLOW_PER_CASE_BREAKDOWN5 AS vend_allow_per_case_breakdown5,
    ic.VEND_ALLOW_PER_CASE_BREAKDOWN6 AS vend_allow_per_case_breakdown6,
    ic.ALLOW_TYPE_CODE_BREAKDOWN1 AS allow_type_code_breakdown1,
    ic.ALLOW_TYPE_CODE_BREAKDOWN2 AS allow_type_code_breakdown2,
    ic.ALLOW_TYPE_CODE_BREAKDOWN3 AS allow_type_code_breakdown3,
    ic.ALLOW_TYPE_CODE_BREAKDOWN4 AS allow_type_code_breakdown4,
    ic.ALLOW_TYPE_CODE_BREAKDOWN5 AS allow_type_code_breakdown5,
    ic.ALLOW_TYPE_CODE_BREAKDOWN6 AS allow_type_code_breakdown6,
    ic.SCAN_DEAL2 AS scan_deal2,
    ic.SCAN_DEAL3 AS scan_deal3,
    ic.TRADE_SHOW_NUMBER AS trade_show_number,
    ic.PSRP2 AS psrp2,
    ic.PSRP4 AS psrp4,
    ic.PSRP5 AS psrp5,
    ic.INVOICE_VENDOR AS invoice_vendor,
    ic.INVOICE_VENDOR_BREAKDOWN1 AS invoice_vendor_breakdown1,
    ic.INVOICE_VENDOR_BREAKDOWN2 AS invoice_vendor_breakdown2,
    ic.INVOICE_VENDOR_BREAKDOWN3 AS invoice_vendor_breakdown3,
    ic.INVOICE_VENDOR_BREAKDOWN4 AS invoice_vendor_breakdown4,
    ic.INVOICE_VENDOR_BREAKDOWN5 AS invoice_vendor_breakdown5,
    ic.INVOICE_VENDOR_BREAKDOWN6 AS invoice_vendor_breakdown6,
    ic.P_OOR_ACTUAL_COST_FLAG0 AS p_oor_actual_cost_flag0,
    ic.sink_modified_on AS sink_modified_on,
    ic.CREATED_BY AS created_by,
    ic.UPDATED_BY AS updated_by,
    ic.CREATED_DT AS created_dt,
    ic.UPDATED_DT AS updated_dt,
    TRY_CAST(ic.SOURCE_SYSTEM_CD AS INT) AS source_system_cd,
    ic.is_deleted AS is_deleted
FROM cte_final ic
where sink_modified_on >= COALESCE((SELECT DATE_SUB(MAX(sink_modified_on), 1) FROM {{ this }}), '1900-01-01')