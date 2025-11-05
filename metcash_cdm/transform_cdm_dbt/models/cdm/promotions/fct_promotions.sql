{{
    config(
        materialized='incremental',
        unique_key='pk_hash_sk',
        incremental_strategy='merge',
        merge_exclude_columns=['created_dt', 'created_by']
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

    COALESCE(prom_item.AllowanceDescription, prom_subrange.AllowanceDescription) AS ALLOWANCE_DESCRIPTION,
    COALESCE(prom_item.itemsubrangeflag, prom_subrange.itemsubrangeflag) AS ITEM_SUBRANGE_FLAG,
    COALESCE(prom_item.promotionplancode, prom_subrange.promotionplancode) AS PROMOTION_PLAN_CODE,
    --COALESCE(prom_item.description, prom_subrange.description) AS DESCRIPTION, --excluded
    COALESCE(prom_item.dealtypecode, prom_subrange.dealtypecode) AS DEAL_TYPE_CODE,
    COALESCE(prom_item.promotiontypecode, prom_subrange.promotiontypecode) AS PROMOTION_TYPE_CODE,
    COALESCE(prom_item.promotionnumber, prom_subrange.promotionnumber) AS PROMOTION_NUMBER,
    COALESCE(prom_item.allocationdeal, prom_subrange.allocationdeal) AS ALLOCATION_DEAL,
    COALESCE(prom_item.scandeal, prom_subrange.scandeal) AS SCAN_DEAL,
    COALESCE(prom_item.psrp1, prom_subrange.psrp1) AS PSRP1,
    COALESCE(prom_item.srpamount, prom_subrange.srpamount) AS SRP_AMOUNT,
    COALESCE(prom_item.deductallowancefromsrp, prom_subrange.deductallowancefromsrp) AS DEDUCT_ALLOWANCE_FROM_SRP,
    COALESCE(prom_item.mediaplacementcode, prom_subrange.mediaplacementcode) AS MEDIA_PLACEMENT_CODE,
    COALESCE(prom_item.allocationdealflag, prom_subrange.allocationdealflag) AS ALLOCATION_DEAL_FLAG,
    COALESCE(prom_item.psrp3, prom_subrange.psrp3) AS PSRP3,
    COALESCE(prom_item.stylecode, prom_subrange.stylecode) AS STYLE_CODE,
    COALESCE(prom_item.whsbuystartdate, prom_subrange.whsbuystartdate) AS WHS_BUY_START_DATE,
    COALESCE(prom_item.whsbuyenddate, prom_subrange.whsbuyenddate) AS WHS_BUY_END_DATE,
    COALESCE(prom_item.padclaimreviewflag, prom_subrange.padclaimreviewflag) AS PAD_CLAIM_REVIEW_FLAG,
    COALESCE(prom_item.itemsubrangecode, prom_subrange.itemsubrangecode) AS ITEM_SUBRANGE_CODE,
    COALESCE(prom_item.qdaflag, prom_subrange.qdaflag) AS QDA_FLAG,
    COALESCE(prom_item.bonusstockflag, prom_subrange.bonusstockflag) AS BONUS_STOCK_FLAG,
    COALESCE(prom_item.consumerbuystartweek, prom_subrange.consumerbuystartweek) AS CONSUMER_BUY_START_WEEK,
    COALESCE(prom_item.consumerbuyendweek, prom_subrange.consumerbuyendweek) AS CONSUMER_BUY_END_WEEK,
    COALESCE(prom_item.customerbuystartdate, prom_subrange.customerbuystartdate) AS CUSTOMER_BUY_START_DATE,
    COALESCE(prom_item.customerbuyenddate, prom_subrange.customerbuyenddate) AS CUSTOMER_BUY_END_DATE,
    COALESCE(prom_item.consumerbuystartdate, prom_subrange.consumerbuystartdate) AS CONSUMER_BUY_START_DATE,
    COALESCE(prom_item.consumerbuyenddate, prom_subrange.consumerbuyenddate) AS CONSUMER_BUY_END_DATE,
    COALESCE(prom_item.promoplanheadermessage, prom_subrange.promoplanheadermessage) AS PROMO_PLAN_HEADER_MESSAGE,
    COALESCE(prom_item.customerallowancepercase, prom_subrange.customerallowancepercase) AS CUSTOMER_ALLOWANCE_PER_CASE,
    COALESCE(prom_item.customerdollarorpercent, prom_subrange.customerdollarorpercent) AS CUSTOMER_DOLLAROR_PERCENT,
    COALESCE(prom_item.customernetorgrossflag, prom_subrange.customernetorgrossflag) AS CUSTOMER_NETOR_GROSSFLAG,
    COALESCE(prom_item.promotionprofilematrixcod, prom_subrange.promotionprofilematrixcod) AS PROMOTION_PROFILE_MATRIX_COD,
    COALESCE(prom_item.vendorpromoflag, prom_subrange.vendorpromoflag) AS VENDORPROMOFLAG,
    COALESCE(prom_item.vendorallowancepercase, prom_subrange.vendorallowancepercase) AS VENDOR_ALLOWANCE_PER_CASE,
    COALESCE(prom_item.vendallowpercasebreakdown1, prom_subrange.vendallowpercasebreakdown1) AS VEND_ALLOW_PER_CASE_BREAKDOWN1,
    COALESCE(prom_item.vendallowpercasebreakdown2, prom_subrange.vendallowpercasebreakdown2) AS VEND_ALLOW_PER_CASE_BREAKDOWN2,
    COALESCE(prom_item.vendallowpercasebreakdown3, prom_subrange.vendallowpercasebreakdown3) AS VEND_ALLOW_PER_CASE_BREAKDOWN3,
    COALESCE(prom_item.vendallowpercasebreakdown4, prom_subrange.vendallowpercasebreakdown4) AS VEND_ALLOW_PER_CASE_BREAKDOWN4,
    COALESCE(prom_item.vendallowpercasebreakdown5, prom_subrange.vendallowpercasebreakdown5) AS VEND_ALLOW_PER_CASE_BREAKDOWN5,
    COALESCE(prom_item.vendallowpercasebreakdown6, prom_subrange.vendallowpercasebreakdown6) AS VEND_ALLOW_PER_CASE_BREAKDOWN6,
    COALESCE(prom_item.allowtypecodebreakdown1, prom_subrange.allowtypecodebreakdown1) AS ALLOW_TYPE_CODE_BREAKDOWN1,
    COALESCE(prom_item.allowtypecodebreakdown2, prom_subrange.allowtypecodebreakdown2) AS ALLOW_TYPE_CODE_BREAKDOWN2,
    COALESCE(prom_item.allowtypecodebreakdown3, prom_subrange.allowtypecodebreakdown3) AS ALLOW_TYPE_CODE_BREAKDOWN3,
    COALESCE(prom_item.allowtypecodebreakdown4, prom_subrange.allowtypecodebreakdown4) AS ALLOW_TYPE_CODE_BREAKDOWN4,
    COALESCE(prom_item.allowtypecodebreakdown5, prom_subrange.allowtypecodebreakdown5) AS ALLOW_TYPE_CODE_BREAKDOWN5,
    COALESCE(prom_item.allowtypecodebreakdown6, prom_subrange.allowtypecodebreakdown6) AS ALLOW_TYPE_CODE_BREAKDOWN6,
    COALESCE(prom_item.scandeal2, prom_subrange.scandeal2) AS SCAN_DEAL2,
    COALESCE(prom_item.scandeal3, prom_subrange.scandeal3) AS SCAN_DEAL3,
    COALESCE(prom_item.tradeshownumber, prom_subrange.tradeshownumber) AS TRADE_SHOW_NUMBER,
    COALESCE(prom_item.psrp2, prom_subrange.psrp2) AS PSRP2,
    COALESCE(prom_item.psrp4, prom_subrange.psrp4) AS PSRP4,
    COALESCE(prom_item.psrp5, prom_subrange.psrp5) AS PSRP5,
    COALESCE(prom_item.invoicevendor, prom_subrange.invoicevendor) AS INVOICE_VENDOR,
    COALESCE(prom_item.invoicevendorbreakdown1, prom_subrange.invoicevendorbreakdown1) AS INVOICE_VENDOR_BREAKDOWN1,
    COALESCE(prom_item.invoicevendorbreakdown2, prom_subrange.invoicevendorbreakdown2) AS INVOICE_VENDOR_BREAKDOWN2,
    COALESCE(prom_item.invoicevendorbreakdown3, prom_subrange.invoicevendorbreakdown3) AS INVOICE_VENDOR_BREAKDOWN3,
    COALESCE(prom_item.invoicevendorbreakdown4, prom_subrange.invoicevendorbreakdown4) AS INVOICE_VENDOR_BREAKDOWN4,
    COALESCE(prom_item.invoicevendorbreakdown5, prom_subrange.invoicevendorbreakdown5) AS INVOICE_VENDOR_BREAKDOWN5,
    COALESCE(prom_item.invoicevendorbreakdown6, prom_subrange.invoicevendorbreakdown6) AS INVOICE_VENDOR_BREAKDOWN6,
    COALESCE(prom_item.pooractualcostflag, prom_subrange.pooractualcostflag) AS P_OOR_ACTUAL_COST_FLAG0,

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
LEFT JOIN dim_customer cdl_c 
     on st.custaccount = cdl_c.CUSTOMER_CD 
    and st.inventlocationid = cdl_c.WAREHOUSE
    AND cdl_c.dataareaid = st.dataareaid
LEFT JOIN dim_item cdl_i 
     on cij.inventlocationid = cdl_i.BRCH_NUM 
    and cit.itemid = cdl_i.PRODUCT_CD
    AND cdl_i.source_system_cd IN (1, 20)
LEFT JOIN dim_location cdl_l 
     on cdl_l.BRANCH_NUM = st.inventlocationid
    AND cdl_l.dataarea_id = st.dataareaid
LEFT JOIN dim_date cdl_d 
     on cdl_d.GREG_DATE = cij.invoicedate
LEFT JOIN dim_vendor cdl_v 
     on cdl_v.SUPPLIER_CD = sl.sourcingvendaccount
    AND cdl_v.assigned_wh = st.inventlocationid

-- Product
LEFT JOIN {{ source('lh_sc_perep', 'PE_PROM_REF') }} prom_item ON st.inventlocationid = prom_item.LocationID
    AND mslpc.pricecoderef = prom_item.AllowanceCode
    AND sl.itemid = prom_item.ItemSubrangeCode
    AND prom_item.ItemSubrangeFlag = 'I'

--Subrange
LEFT JOIN {{ source('lh_sc_perep', 'PE_PROM_REF') }} prom_subrange ON st.inventlocationid = prom_subrange.LocationID  --Workspace(FCP_INBOUND_DEV_001), Lakehouse(LH_MDATA_RAW_PEREP)
    AND mslpc.pricecoderef = prom_subrange.AllowanceCode
    AND cdl_i.sub_range_cd = prom_subrange.ItemSubrangeCode  --This is joining to the DIM for subrange. Is this correct?
    AND prom_subrange.ItemSubrangeFlag = 'S'

WHERE st.salesstatus = 3   --Only filter on Invoiced Orders 
  AND st.metsalesordertype IS NOT NULL
  AND st.metsalesordertype NOT IN ('CHARGE THROUGH','') 
  AND COALESCE(prom_item.AllowanceCode, prom_subrange.AllowanceCode) IS NOT NULL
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
    ic.SOURCE_SYSTEM_CD AS source_system_cd,
    ic.is_deleted AS is_deleted
FROM cte_final ic
where sink_modified_on >= COALESCE((SELECT DATE_SUB(MAX(sink_modified_on), 1) FROM {{ this }}), '1900-01-01')