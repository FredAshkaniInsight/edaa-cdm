{{
    config(
        materialized='incremental',
        incremental_strategy='append'
    )
}}


with cte_final AS
(
select
    {{ generate_hash_key([
            'salestable.salesid',
            'salesline.linenum',
            'metsaleslinepricecomponentdetail.code',
            'cij.invoiceid'
        ]) }} AS PK_HASH_SK,
    NULL AS DATE_SK,
    NULL AS LOCATION_SK,
    NULL AS CUSTOMER_SK,
    NULL AS VENDOR_SK,
    NULL AS ITEM_SK,

    -- grain (provided by mapping team), some attributes required are not present in original CDL
    salestable.dataareaid AS DATA_AREA_ID,

    /*
    Rondell:
    HANA_FCT_ALLOWANCE_TYPE.ORDER_NUM = salestable.salesid,
    prefer salestable source
    */
    salestable.salesid AS ORDER_NUM, -- NEW-055 in "CDL Sales Order & Invoice.xlsx"

    salesline.linenum AS ORDER_NUMBER_LINE, -- 11018 in "CDL Sales Order & Invoice.xlsx"

    metsaleslinepricecomponentdetail.code AS ALLOWANCE_TYPE_CODE, -- 10921
    metsaleslinepricecomponentdetail.component as COMPONENT_CODE, -- ALW-002
    metsaleslinepricecomponentdetail.inventtransid as INVENT_TRANS_ID,
    metsaleslinepricecomponentdetail.pricecoderef as DISCOUNT_CODE, -- 12501
    metsaleslinepricecomponentdetail.reference as DEAL_TYPE_CODE, -- 10930
    -- end grain

    cij.invoiceid as INVOICE_ID, -- ALW-010, cdl_Sales_Header.InvoiceNumber, NEW-045 in "CDL Sales Order & Invoice.xlsx"

    NULL as ALLOWANCE_CD, -- ALW-011, mapping pending, iteration 2
    NULL as ALLOWANCE_DSC, -- ALW-012, mapping pending, iteration 2
    NULL as ALLOWANCE_AMOUNT,

    --metsaleslinepricecomponentdetail.value as CUSTOMER_ALLOWANCE_XMT, -- 10922
    metsaleslinepricecomponentdetail.vendorvalue as VENDOR_ALLOWANCE_AMOUNT, -- ALW-003

    cij.custgroup as INTERNAL_SALES_FLAG, -- ALW-013, cdl_Sales_Header.InternalSalesFlag, NEW-035 in "CDL Sales Order & Invoice.xlsx"

    {{ var('source_system_cd_d365') }} AS SOURCE_SYSTEM,

    metcomponentcode.cimponentinvoiceindicator as COMPONENT_INVOICE_INDICATOR, -- ALW-001

    case metcomponentcode.cimponentinvoiceindicator
        when 3 then 'O'
      else cast(metcomponentcode.cimponentinvoiceindicator as varchar(10))
    end as ALLOWANCE_OVERRIDE, -- 11108

    metcomponentcode.pricecomponent as PRICE_COMPONENT_CODE, -- ALW-004

    NULL AS INVOICE_VENDOR_FLAG, -- 10932, iteration 2
    NULL AS ALLOWANCE_PER_CASE, -- 12500, iteration 2
    NULL AS ALLOWANCE_PER_CASE_PASSED, -- 12505, iteration 2
    NULL AS EXTENDED_ITEM_ALLOWANCE_AMOUNT -- 12507, iteration 2

from {{ source('lh_sc_d365', 'salestable') }}
left join {{ source('lh_sc_d365', 'salesline') }} on salesline.salesid = salestable.salesid
left join {{ source('lh_sc_d365', 'metsaleslinepricecomponent') }} on metsaleslinepricecomponent.inventtransid = salesline.inventtransid
left join {{ source('lh_sc_d365', 'metsaleslinepricecomponentdetail') }}
  on metsaleslinepricecomponentdetail.inventtransid = metsaleslinepricecomponent.inventtransid
 and metsaleslinepricecomponentdetail.component      = metsaleslinepricecomponent.component
 and metsaleslinepricecomponentdetail.pricecoderef   = metsaleslinepricecomponent.pricecoderef
left join {{ source('lh_sc_d365', 'metcomponentcode') }} on metsaleslinepricecomponent.component = metcomponentcode.component

left join {{ source('lh_sc_d365', 'custinvoicejour') }} cij on cij.salesid = salestable.salesid
left join {{ source('lh_sc_d365', 'custinvoicetrans') }} cit on cit.inventtransid = salesline.inventtransid

--LEFT JOIN CDM.DIM_CUSTOMER cdl_c on salestable.custaccount = cdl_c.CUSTOMER_CD and
--          salestable.inventlocationid = cdl_c.WAREHOUSE
--LEFT JOIN CDL_ITEM cdl_i on cij.inventlocationid = cdl_i.BRCH_NUM and
--          cit.itemid = cdl_i.PRODUCT_CD
--LEFT JOIN CDM_LOCATION cdl_l on cdl_l.BRANCH_NUM = salesline.inventlocationid
--LEFT JOIN CDM_DATE cdl_d on cdl_d.GREG_DATE = cij.invoicedate
--LEFT JOIN CDM_VENDOR cdl_v.SUPPLIER_CD = salesline.sourcingvendaccount

where
    salestable.salesstatus = 3 AND
    salestable.metsalesordertype IS NOT NULL AND
    salestable.metsalesordertype NOT IN ('CHARGE THROUGH','')
)
select 
    PK_HASH_SK as pk_hash_sk,
    DATE_SK as date_sk,
    LOCATION_SK as location_sk,
    CUSTOMER_SK as customer_sk,
    VENDOR_SK as vendor_sk,
    ITEM_SK as item_sk,
    DATA_AREA_ID as data_area_id,
    ORDER_NUM as order_num,
    ORDER_NUMBER_LINE as order_number_line,
    ALLOWANCE_TYPE_CODE as allowance_type_code,
    COMPONENT_CODE as component_code,
    INVENT_TRANS_ID as invent_trans_id,
    DISCOUNT_CODE as discount_code,
    DEAL_TYPE_CODE as deal_type_code,
    INVOICE_ID as invoice_id,
    ALLOWANCE_CD as allowance_cd,
    ALLOWANCE_DSC as allowance_dsc,
    ALLOWANCE_AMOUNT as allowance_amount,
    --CUSTOMER_ALLOWANCE_XMT as customer_allowance_xmt,
    VENDOR_ALLOWANCE_AMOUNT as vendor_allowance_amount,
    INTERNAL_SALES_FLAG as internal_sales_flag,
    SOURCE_SYSTEM as source_system,
    COMPONENT_INVOICE_INDICATOR as component_invoice_indicator,
    ALLOWANCE_OVERRIDE as allowance_override,
    PRICE_COMPONENT_CODE as price_component_code,
    INVOICE_VENDOR_FLAG as invoice_vendor_flag,
    ALLOWANCE_PER_CASE as allowance_per_case,
    ALLOWANCE_PER_CASE_PASSED as allowance_per_case_passed,
    EXTENDED_ITEM_ALLOWANCE_AMOUNT as extended_item_allowance_amount