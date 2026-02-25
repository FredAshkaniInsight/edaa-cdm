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

WITH 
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

metsaleslinepricecomponentdetail AS (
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
 ),

pe_prom_ref AS (
    SELECT 
        allowance_code,
        allowance_description
    FROM {{ ref('src_pe_prom_ref') }}
 ),


cte_final AS
(
select 
    {{ generate_hash_key([
            'metsaleslinepricecomponentdetail.pricecoderef',
            'metsaleslinepricecomponentdetail.code',
            'metsaleslinepricecomponentdetail.reference',
            'cij.invoicedate',
            'inventdim.inventlocationid',
            'salestable.custaccount',
            'salesline.itemid',
            'salesline.linenum',
            'cij.invoiceid',
            'metsaleslinepricecomponentdetail.inventtransid',
            'metcomponentcodedetail.code'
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

    CASE WHEN metcomponentcodedetail.component IN ('Bonus','Deal','Override','Promotion','QDA') THEN metcomponentcodedetail.code END as ALLOWANCE_CD,
    pepr.allowance_description as ALLOWANCE_DSC, -- part of PE

        -----ITERATION 2------

    CASE WHEN metsaleslinepricecomponentdetail.component IN ('Bonus','Deal','Override','Promotion','Deal') THEN metsaleslinepricecomponentdetail.vendorvalue END AS ALLOWANCE_PER_CASE,
    CASE WHEN metsaleslinepricecomponentdetail.component IN ('Bonus','Deal','Override','Promotion','Deal') THEN metsaleslinepricecomponentdetail.value END AS ALLOWANCE_PER_CASE_PASSED,

    {{ var('source_system_cd_d365') }} AS SOURCE_SYSTEM_CD,
    {{ var('platform_created_by_default') }} as CREATED_BY,
    {{ var('platform_created_by_default') }} as UPDATED_BY,
    CURRENT_TIMESTAMP() as CREATED_DT,
    CURRENT_TIMESTAMP() AS UPDATED_DT,
    NULL as CREATED_BATCH_NO,

    metcomponentcode.cimponentinvoiceindicator as COMPONENT_INVOICE_INDICATOR, -- ALW-001

    case metcomponentcode.cimponentinvoiceindicator
        when 3 then 'O'
      else cast(metcomponentcode.cimponentinvoiceindicator as varchar(10))
    end as ALLOWANCE_OVERRIDE, -- 11108

    metcomponentcode.pricecomponent as PRICE_COMPONENT_CODE, -- ALW-004
    --GREATEST(
        COALESCE(salestable.SinkModifiedOn, TIMESTAMP('1900-01-01'))--,
        --COALESCE(salesline.sinkmodifiedon, TIMESTAMP('1900-01-01')),
        --COALESCE(metsaleslinepricecomponent.sinkmodifiedon, TIMESTAMP('1900-01-01')),
        --COALESCE(metsaleslinepricecomponentdetail.sinkmodifiedon, TIMESTAMP('1900-01-01')),
        --COALESCE(metcomponentcode.sinkmodifiedon, TIMESTAMP('1900-01-01')),
        --COALESCE(cij.sinkmodifiedon, TIMESTAMP('1900-01-01')),
        --COALESCE(cit.sinkmodifiedon, TIMESTAMP('1900-01-01')),
        --COALESCE(inventdim.sinkmodifiedon, TIMESTAMP('1900-01-01'))
    --) 
    AS sink_modified_on,
    (COALESCE(salestable.isdelete, false) OR COALESCE(salesline.isdelete, false) OR COALESCE(cij.isdelete, false)/* OR COALESCE(cit.isdelete, false)*/) AS is_deleted

from {{ source('lh_sc_d365', 'salestable') }}
left join {{ source('lh_sc_d365', 'salesline') }} 
     on salesline.salesid = salestable.salesid
    and salesline.dataareaid = salestable.dataareaid
left join {{ source('lh_sc_d365', 'custinvoicejour') }} cij 
     on cij.salesid = salestable.salesid
    and cij.dataareaid = salestable.dataareaid
left join {{ source('lh_sc_d365', 'metsaleslinepricecomponent') }} 
     on metsaleslinepricecomponent.inventtransid = salesline.inventtransid
    and metsaleslinepricecomponent.dataareaid = salesline.dataareaid
left join metsaleslinepricecomponentdetail
     on metsaleslinepricecomponentdetail.inventtransid = metsaleslinepricecomponent.inventtransid
    and metsaleslinepricecomponentdetail.component      = metsaleslinepricecomponent.component
    and metsaleslinepricecomponentdetail.pricecoderef   = metsaleslinepricecomponent.pricecoderef
    and metsaleslinepricecomponentdetail.dataareaid = metsaleslinepricecomponent.dataareaid
    and cij.invoicedate between metsaleslinepricecomponentdetail.fromdate and metsaleslinepricecomponentdetail.todate
    and metsaleslinepricecomponentdetail.rownum = 1
left join {{ source('lh_sc_d365', 'metcomponentcode') }} 
     on metsaleslinepricecomponent.component = metcomponentcode.component
    and metsaleslinepricecomponent.dataareaid = metcomponentcode.dataareaid
--left join {{ source('lh_sc_d365', 'custinvoicetrans') }} cit 
--     on cit.inventtransid = salesline.inventtransid
--    and cit.dataareaid = salesline.dataareaid
left join {{ source('lh_sc_d365', 'inventdim') }}
     on inventdim.inventdimid = salesline.inventdimid
    and inventdim.dataareaid = salesline.dataareaid
left join {{ source('lh_sc_d365', 'metcomponentcodedetail') }} 
    on metcomponentcodedetail.Component = metcomponentcode.Component
    and metcomponentcodedetail.dataareaid = metcomponentcode.dataareaid

-- PE Join
LEFT JOIN pe_prom_ref pepr
    ON pepr.allowance_code = metcomponentcodedetail.code
-- dim joins
--Commented out dataareaid join on request from data engineering team
LEFT JOIN dim_item cdl_i 
     ON cij.inventlocationid = cdl_i.BRCH_NUM 
    AND salesline.itemid = cdl_i.PRODUCT_CD
    AND cdl_i.source_system_cd IN (1, 20)
LEFT JOIN dim_location cdl_l 
     ON cdl_l.BRANCH_NUM = cij.inventlocationid
LEFT JOIN dim_customer cdl_c 
     ON salestable.custaccount = cdl_c.CUSTOMER_CD
    AND cdl_c.bus_pillar_cd = cdl_l.bus_pillar_cd
LEFT JOIN dim_date cdl_d 
     ON cdl_d.GREG_DATE = cij.invoicedate
LEFT JOIN dim_vendor cdl_v 
     ON cdl_v.SUPPLIER_CD = cdl_i.buyfrom_vendor
    AND cdl_v.assigned_wh = salestable.inventlocationid

where
    salestable.salesstatus = 3
    and salestable.metsalesordertype is not null
    and salestable.metsalesordertype NOT IN ('CHARGE THROUGH','')
    and metsaleslinepricecomponentdetail.component is not null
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
    ic.COMPONENT_INVOICE_INDICATOR as component_invoice_indicator,
    ic.ALLOWANCE_OVERRIDE as allowance_override,
    ic.PRICE_COMPONENT_CODE as price_component_code,
    ic.ALLOWANCE_CD as allowance_cd,
    ic.ALLOWANCE_DSC as allowance_dsc,
    ic.ALLOWANCE_PER_CASE as allowance_per_case,
    ic.ALLOWANCE_PER_CASE_PASSED as allowance_per_case_passed,
    ic.CREATED_BATCH_NO as created_batch_no,
    ic.sink_modified_on,
    ic.CREATED_BY as created_by,
    ic.UPDATED_BY as updated_by,
    ic.CREATED_DT as created_dt,
    ic.UPDATED_DT as updated_dt,
    TRY_CAST(ic.SOURCE_SYSTEM_CD AS INT) as source_system_cd,
    ic.is_deleted
from cte_final ic
where sink_modified_on >= COALESCE((SELECT DATE_SUB(MAX(sink_modified_on), 1) FROM {{ this }}), '1900-01-01')
