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
    coalesce(cdl_d.date_sk, -1) AS DATE_SK,
    coalesce(cdl_l.location_sk, -1) AS LOCATION_SK,
    coalesce(cdl_c.customer_sk, -1) AS CUSTOMER_SK,
    coalesce(cdl_v.vendor_sk, -1) AS VENDOR_SK,
    coalesce(cdl_i.item_sk, -1) AS ITEM_SK,

    -- grain (provided by mapping team), some attributes required are not present in original CDL
    salestable.dataareaid AS DATA_AREA_ID,
    
    salestable.salesid AS ORDER_NUM, -- NEW-055 in "CDL Sales Order & Invoice.xlsx"
    salesline.linenum AS ORDER_NUMBER_LINE, -- 11018 in "CDL Sales Order & Invoice.xlsx"
    cij.invoiceid as INVOICE_ID, -- ALW-010, cdl_Sales_Header.InvoiceNumber, NEW-045 in "CDL Sales Order & Invoice.xlsx"

    metsaleslinepricecomponentdetail.inventtransid as INVENT_TRANS_ID,
    metsaleslinepricecomponentdetail.component as COMPONENT_CODE, -- ALW-002
    metsaleslinepricecomponentdetail.code AS ALLOWANCE_TYPE_CODE, -- 10921
    metsaleslinepricecomponentdetail.pricecoderef as DISCOUNT_CODE, -- 12501
    metsaleslinepricecomponentdetail.reference as DEAL_TYPE_CODE, -- 10930
    -- end grain

    metsaleslinepricecomponentdetail.value as ALLOWANCE_AMOUNT, -- 10922
    metsaleslinepricecomponentdetail.vendorvalue as VENDOR_ALLOWANCE_AMOUNT, -- ALW-003

    cij.custgroup as INTERNAL_SALES_FLAG, -- ALW-013, cdl_Sales_Header.InternalSalesFlag, NEW-035 in "CDL Sales Order & Invoice.xlsx"

    {{ var('source_system_cd_d365') }} AS SOURCE_SYSTEM,
    NULL as CREATED_BY,
    NULL as CREATED_DT,
    NULL as CREATED_BATCH_NO,

    metcomponentcode.cimponentinvoiceindicator as COMPONENT_INVOICE_INDICATOR, -- ALW-001

    case metcomponentcode.cimponentinvoiceindicator
        when 3 then 'O'
      else cast(metcomponentcode.cimponentinvoiceindicator as varchar(10))
    end as ALLOWANCE_OVERRIDE, -- 11108

    metcomponentcode.pricecomponent as PRICE_COMPONENT_CODE, -- ALW-004
    salestable.SinkModifiedOn as sink_modified_on,
    (COALESCE(salestable.isdelete, false) OR COALESCE(salesline.isdelete, false) OR COALESCE(cij.isdelete, false) OR COALESCE(cit.isdelete, false)) AS is_deleted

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

LEFT JOIN dim_customer cdl_c on salestable.custaccount = cdl_c.CUSTOMER_CD
          AND cdl_c.dataareaid = salestable.dataareaid
          AND cdl_c.source_system_cd IN (1, 20)
LEFT JOIN dim_item cdl_i on cij.inventlocationid = cdl_i.BRCH_NUM and
          salesline.itemid = cdl_i.PRODUCT_CD
LEFT JOIN dim_location cdl_l on cdl_l.BRANCH_NUM = cij.inventlocationid
LEFT JOIN dim_date cdl_d on cdl_d.GREG_DATE = cij.invoicedate
LEFT JOIN dim_vendor cdl_v on cdl_v.SUPPLIER_CD = salesline.sourcingvendaccount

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
    ic.ORDER_NUM as order_num,
    ic.ORDER_NUMBER_LINE as order_number_line,
    ic.INVOICE_ID as invoice_id,
    ic.INVENT_TRANS_ID as invent_trans_id,
    ic.COMPONENT_CODE as component_code,
    ic.ALLOWANCE_TYPE_CODE as allowance_type_code,
    ic.DISCOUNT_CODE as discount_code,
    ic.DEAL_TYPE_CODE as deal_type_code,
    ic.ALLOWANCE_AMOUNT as allowance_amount,
    ic.VENDOR_ALLOWANCE_AMOUNT as vendor_allowance_amount,
    ic.INTERNAL_SALES_FLAG as internal_sales_flag,
    ic.SOURCE_SYSTEM as source_system,
    ic.CREATED_BY as created_by,
    ic.CREATED_DT as created_dt,
    ic.CREATED_BATCH_NO as created_batch_no,
    ic.COMPONENT_INVOICE_INDICATOR as component_invoice_indicator,
    ic.ALLOWANCE_OVERRIDE as allowance_override,
    ic.PRICE_COMPONENT_CODE as price_component_code,
    ic.sink_modified_on,
    ic.is_deleted
from cte_final ic