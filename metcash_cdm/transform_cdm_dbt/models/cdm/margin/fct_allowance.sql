{{
    config(
        materialized='incremental',
        incremental_strategy='append'
    )
}}

WITH wm AS (
    SELECT
        --COALESCE(
        --    MAX(CASE WHEN source_system <> {{ var('source_system_cd_d365') }} THEN created_dt END),
        --    TIMESTAMP('1900-01-01')
        --) AS wm_hana_created_dt,
        COALESCE(
            MAX(CASE WHEN source_system = {{ var('source_system_cd_d365') }} THEN sink_modified_on END),
            TIMESTAMP('1900-01-01')
        ) AS wm_d365_sink_mod
    FROM {{ this }}
),


cte_final AS
(
select distinct
    {{ generate_hash_key([
            'metsaleslinepricecomponentdetail.pricecoderef',
            'metsaleslinepricecomponentdetail.code',
            'metsaleslinepricecomponentdetail.reference',
            'cij.invoicedate',
            'inventdim.inventlocationid',
            'salestable.custaccount',
            'salesline.itemid',
            'cij.invoiceid',
            'metsaleslinepricecomponentdetail.inventtransid'
        ]) }} AS PK_HASH_SK,
    NULL AS DATE_SK,
    NULL AS LOCATION_SK,
    NULL AS CUSTOMER_SK,
    NULL AS VENDOR_SK,
    NULL AS ITEM_SK,

    -- grain (provided by mapping team), some attributes required are not present in original CDL
    salestable.dataareaid AS DATA_AREA_ID,
    
    cij.invoicedate AS INVOICE_DATE,
    
    salestable.custaccount as CUSTOMER_ACCOUNT,
    
    inventdim.inventlocationid AS WAREHOUSE_ID,

    /*
    Rondell:
    HANA_FCT_ALLOWANCE_TYPE.ORDER_NUM = salestable.salesid,
    prefer salestable source
    */
    salestable.salesid AS ORDER_NUM, -- NEW-055 in "CDL Sales Order & Invoice.xlsx"
    salesline.linenum AS ORDER_NUMBER_LINE, -- 11018 in "CDL Sales Order & Invoice.xlsx"
    cij.invoiceid as INVOICE_ID, -- ALW-010, cdl_Sales_Header.InvoiceNumber, NEW-045 in "CDL Sales Order & Invoice.xlsx"

    salesline.itemid as ITEM_ID,

    salesline.sourcingvendaccount as VENDOR_ID,
    metsaleslinepricecomponentdetail.inventtransid as INVENT_TRANS_ID,
    metsaleslinepricecomponentdetail.component as COMPONENT_CODE, -- ALW-002
    metsaleslinepricecomponentdetail.code AS ALLOWANCE_TYPE_CODE, -- 10921
    metsaleslinepricecomponentdetail.pricecoderef as DISCOUNT_CODE, -- 12501
    metsaleslinepricecomponentdetail.reference as DEAL_TYPE_CODE, -- 10930
    -- end grain

    NULL as ALLOWANCE_CD, -- ALW-011, mapping pending, iteration 2
    NULL as ALLOWANCE_DSC, -- ALW-012, mapping pending, iteration 2

    metsaleslinepricecomponentdetail.value as ALLOWANCE_AMOUNT, -- 10922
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
    NULL AS EXTENDED_ITEM_ALLOWANCE_AMOUNT, -- 12507, iteration 2
    salestable.SinkModifiedOn as sink_modified_on

from {{ source('lh_sc_d365', 'salestable') }}
left join {{ source('lh_sc_d365', 'salesline') }} 
     on salesline.salesid = salestable.salesid
left join {{ source('lh_sc_d365', 'metsaleslinepricecomponent') }} 
     on metsaleslinepricecomponent.inventtransid = salesline.inventtransid
left join {{ source('lh_sc_d365', 'metsaleslinepricecomponentdetail') }}
  on metsaleslinepricecomponentdetail.inventtransid = metsaleslinepricecomponent.inventtransid
 and metsaleslinepricecomponentdetail.component      = metsaleslinepricecomponent.component
 and metsaleslinepricecomponentdetail.pricecoderef   = metsaleslinepricecomponent.pricecoderef
left join {{ source('lh_sc_d365', 'metcomponentcode') }} 
     on metsaleslinepricecomponent.component = metcomponentcode.component
    and metsaleslinepricecomponent.dataareaid = metcomponentcode.dataareaid

left join {{ source('lh_sc_d365', 'custinvoicejour') }} cij 
     on cij.salesid = salestable.salesid
left join {{ source('lh_sc_d365', 'custinvoicetrans') }} cit 
     on cit.inventtransid = salesline.inventtransid

left join {{ source('lh_sc_d365', 'inventdim') }}
    on inventdim.inventdimid = salesline.inventdimid

--LEFT JOIN CDM.DIM_CUSTOMER cdl_c on salestable.custaccount = cdl_c.CUSTOMER_CD and
--          salestable.inventlocationid = cdl_c.WAREHOUSE
--LEFT JOIN CDL_ITEM cdl_i on cij.inventlocationid = cdl_i.BRCH_NUM and
--          cit.itemid = cdl_i.PRODUCT_CD
--LEFT JOIN CDM_LOCATION cdl_l on cdl_l.BRANCH_NUM = salesline.inventlocationid
--LEFT JOIN CDM_DATE cdl_d on cdl_d.GREG_DATE = cij.invoicedate
--LEFT JOIN CDM_VENDOR cdl_v.SUPPLIER_CD = salesline.sourcingvendaccount

where
    salestable.salesstatus = 3
    and salestable.metsalesordertype is not null
    and salestable.metsalesordertype NOT IN ('CHARGE THROUGH','')
    and metsaleslinepricecomponentdetail.component is not null
    and salestable.SinkModifiedOn > (select wm_d365_sink_mod from wm)
)
select 
    ic.PK_HASH_SK as pk_hash_sk,
    ic.DATE_SK as date_sk,
    ic.LOCATION_SK as location_sk,
    ic.CUSTOMER_SK as customer_sk,
    ic.VENDOR_SK as vendor_sk,
    ic.ITEM_SK as item_sk,
    ic.DATA_AREA_ID as data_area_id,
    ic.INVOICE_DATE as invoice_date,
    ic.CUSTOMER_ACCOUNT as customer_account,
    ic.WAREHOUSE_ID as warehouse_id,
    ic.ORDER_NUM as order_num,
    ic.ORDER_NUMBER_LINE as order_number_line,
    ic.INVOICE_ID as invoice_id,
    ic.ITEM_ID as item_id,
    ic.VENDOR_ID as vendor_id,
    ic.INVENT_TRANS_ID as invent_trans_id,
    ic.COMPONENT_CODE as component_code,
    ic.ALLOWANCE_TYPE_CODE as allowance_type_code,
    ic.DISCOUNT_CODE as discount_code,
    ic.DEAL_TYPE_CODE as deal_type_code,
    ic.ALLOWANCE_CD as allowance_cd,
    ic.ALLOWANCE_DSC as allowance_dsc,
    ic.ALLOWANCE_AMOUNT as allowance_amount,
    ic.VENDOR_ALLOWANCE_AMOUNT as vendor_allowance_amount,
    ic.INTERNAL_SALES_FLAG as internal_sales_flag,
    ic.SOURCE_SYSTEM as source_system,
    ic.COMPONENT_INVOICE_INDICATOR as component_invoice_indicator,
    ic.ALLOWANCE_OVERRIDE as allowance_override,
    ic.PRICE_COMPONENT_CODE as price_component_code,
    ic.INVOICE_VENDOR_FLAG as invoice_vendor_flag,
    ic.ALLOWANCE_PER_CASE as allowance_per_case,
    ic.ALLOWANCE_PER_CASE_PASSED as allowance_per_case_passed,
    ic.EXTENDED_ITEM_ALLOWANCE_AMOUNT as extended_item_allowance_amount,
    ic.sink_modified_on
from cte_final ic