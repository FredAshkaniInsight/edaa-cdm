{{
    config(
        materialized='incremental',
        incremental_strategy='append'
    )
}}

WITH salestable_cte AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'salestable') }}
),
salesline_cte AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'salesline') }}
),
custinvoicejour_cte AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'custinvoicejour') }}
),
custinvoicetrans_cte AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'custinvoicetrans') }}
),
markuptrans_cte AS (
    SELECT *
     FROM {{ source('lh_sc_d365', 'markuptrans') }} 
),
metsaleslinepricecomponent_cte AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'metsaleslinepricecomponent') }}
),
pe_fee_ref_cte AS (
    SELECT *
    FROM {{ source('lh_sc_perep', 'PE_FEE_REF') }}
),
globaloptionsetmetadata_cte AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'GlobalOptionsetMetadata') }}
),
dim_customer_cte AS (
    SELECT *
    FROM {{ ref('dim_customer') }}
    WHERE active_flag = 'Y'
),
dim_item_cte AS (
    SELECT *
    FROM {{ ref('dim_item') }}
    WHERE active_flag = 'Y'
),
dim_location_cte AS (
    SELECT *
    FROM {{ ref('dim_location') }}
    WHERE active_flag = 'Y'
),
dim_date_cte AS (
    SELECT *
    FROM {{ ref('dim_date') }}
),
dim_vendor_cte AS (
    SELECT *
    FROM {{ ref('dim_vendor') }}
    WHERE active_flag = 'Y'
),
final AS(
SELECT
    NULL                                        AS pk_hash_sk, -- Granularity not confirmed my modellers
    COALESCE(cdl_d.date_sk , -1)                AS date_sk,
    COALESCE(cdl_l.location_sk , -1)            AS location_sk,
    COALESCE(cdl_c.customer_sk , -1)            AS customer_sk,
    COALESCE(cdl_v.vendor_sk  , -1)             AS vendor_sk,
    sl.itemid                                   AS item_sk,
    st.dataareaid                               AS data_area_id,
    st.salesid                                  AS sales_id,
    sl.linenum                                  AS sales_line_number,
    cij.invoiceid                               AS invoice_id,
    cit.linenum                                 AS invoice_line_number,
    CASE WHEN st.metcreditchecksalesorder = 1 THEN 'Yes'
         WHEN st.metcreditchecksalesorder = 0 THEN 'No'
    END                                         AS credit_ord_flag,
    'FEE'                                       AS fee_or_allowance_flag,
    pfr.Code_Type_Flag                          AS code_type_flag,
    pfr.Rate_Code                               AS rate_code,
    pfr.Rate_Code_Description                   AS rate_code_description,      
    mt.value                                    AS fee_amount,
    pfr.Fee_Code                                AS fee_code,
    pfr.Fee_Code_Description                    AS fee_code_description,
    cdl_i.item_type_cd                          AS item_type,
    st.custgroup                                AS customer_group_code,
    CASE WHEN mt.modulecategory = 0 THEN 'Heading'
         WHEN mt.modulecategory = 1 THEN 'Line'
    END                                         AS module_category,
    st.salestype                                AS order_type,
    mt.markupcode                               AS markup_code,
    mt.linenum                                  AS fee_line_num,
    mt.txt                                      AS markup_text,
    mt.taxamount                                AS tax_amount,
    mt.taxgroup                                 AS tax_group,
    mt.taxitemgroup                             AS item_tax_group,
    mt.mcroriginalmiscchargevalue               AS original_charge,
    mt.previousoverriddenfieldvalue             AS original_value,
    mt.previousvalue                            AS charges_value,
    mt.isadvancedlineprorated                   AS is_advanced_line_prorated,
    CASE WHEN mt.isautocharge = 1 THEN 'Yes'
         WHEN mt.isautocharge = 0 THEN 'No'
    END                                         AS auto_charge,
    CASE WHEN mt.mcrbrokercontractfee = 1 THEN 'Yes'
         WHEN mt.mcrbrokercontractfee = 0 THEN 'No'
    END                                         AS broker_contract_fee,
    CASE WHEN mt.isoverriddenline = 1 THEN 'Yes'
         WHEN mt.isoverriddenline = 0 THEN 'No'
    END                                         AS is_overridden_line,
    CASE WHEN mt.mcrmiscchargeoverride = 1 THEN 'Yes'
         WHEN mt.mcrmiscchargeoverride = 0 THEN 'No'
    END                                         AS override_flag,
    gom_cm.localizedlabel                       AS charges_method,
    gom_ds.localizedlabel                       AS document_status,
    gom_mc.localizedlabel                       AS markup_category,
    pfr.Code_Type_Flag_Master                   AS code_type_flag_master,
    pfr.Distribution_Fee_Type                   AS distribution_fee_type,
    pfr.Fee_Rate                                AS fee_rate,
    pfr.Include_in_Sales_Flag                   AS include_in_sales_flag,
    pfr.Include_in_Price_Flag                   AS include_in_price_flag,
    pfr.Gross_Net_Weight_Flag                   AS gross_net_weight_flag,
    pfr.GST_Code                                AS gst_code,
    pfr.Price_Match_Fee_Flag                    AS price_match_fee_flag,
    pfr.Exclude_From_Min_Del_Fee_Calc           AS exclude_from_min_del_fee_calc,
    pfr.Variable_Rate_Flag                      AS variable_rate_flag,
    pfr.Fee_Ratable_Flag                        AS fee_ratable_flag,
    pfr.Fee_Taxable_Flag                        AS fee_taxable_flag,
    pfr.Code_Type_Flag_Description              AS code_type_flag_description,
    mt.createddatetime                          AS erp_created_dt,
    mt.createdby                                AS erp_created_by,
    GREATEST(
         COALESCE(st.sinkmodifiedon, TIMESTAMP('1900-01-01')),
         COALESCE(sl.sinkmodifiedon, TIMESTAMP('1900-01-01')),
         COALESCE(cij.sinkmodifiedon, TIMESTAMP('1900-01-01')),  
         COALESCE(cit.sinkmodifiedon, TIMESTAMP('1900-01-01')),              
         COALESCE(mt.sinkmodifiedon, TIMESTAMP('1900-01-01'))        
        )                                       AS sink_modified_on,
    CURRENT_TIMESTAMP()                         AS created_dt,
    CURRENT_TIMESTAMP()                         AS updated_dt,
    {{ var('platform_created_by_default')}}     AS created_by,
    {{ var('platform_created_by_default') }}    AS updated_by,
    {{ var('source_system_cd_d365') }}          AS source_system_cd,
    (COALESCE(st.isdelete, false) 
     OR COALESCE(sl.isdelete, false)
     OR COALESCE(mt.isdelete, false))           AS is_deleted
FROM salestable_cte st
LEFT JOIN salesline_cte sl
       ON st.salesid = sl.salesid
      AND st.dataareaid = sl.dataareaid
LEFT JOIN custinvoicejour_cte cij
       ON cij.salesid = st.salesid
      AND cij.dataareaid = st.dataareaid
LEFT JOIN custinvoicetrans_cte cit
       ON cit.inventtransid = sl.inventtransid
      AND cit.dataareaid = sl.dataareaid
LEFT JOIN markuptrans_cte mt
       ON mt.transtableid = sl.tableid
      AND mt.transrecid = sl.recid
      AND mt.linenum IS NOT NULL
LEFT JOIN metsaleslinepricecomponent_cte mslpc
       ON sl.inventtransid = mslpc.inventtransid
      AND sl.dataareaid = mslpc.dataareaid
LEFT JOIN pe_fee_ref_cte pfr
       ON st.inventlocationid = pfr.Location_ID
      AND mslpc.pricecoderef = pfr.Rate_Code
      AND mslpc.feecode = pfr.Fee_Code
LEFT JOIN globaloptionsetmetadata_cte gom_cm
       ON gom_cm.entityname = 'markuptrans'
      AND gom_cm.optionsetname = 'metchargesmethod'
      AND gom_cm.option = mt.metchargesmethod
LEFT JOIN globaloptionsetmetadata_cte gom_ds
       ON gom_ds.entityname = 'markuptrans'
      AND gom_ds.optionsetname = 'documentstatus'
      AND gom_ds.option = mt.documentstatus
LEFT JOIN globaloptionsetmetadata_cte gom_mc
       ON gom_mc.entityname = 'markuptrans'
      AND gom_mc.optionsetname = 'markupcategory'
      AND gom_mc.option = mt.markupcategory
LEFT JOIN dim_customer_cte cdl_c
       ON st.custaccount = cdl_c.customer_cd
      AND cdl_c.dataareaid = st.dataareaid
      AND cdl_c.source_system_cd IN (1, 20)
LEFT JOIN dim_item_cte cdl_i
       ON cij.inventlocationid = cdl_i.brch_num
      AND cit.itemid = cdl_i.product_cd
      AND cdl_i.dataareaid = cij.dataareaid
      AND cdl_i.dataareaid = cit.dataareaid
LEFT JOIN dim_location_cte cdl_l
       ON cdl_l.branch_num = st.inventlocationid
      AND cdl_l.dataarea_id = st.dataareaid
LEFT JOIN dim_date_cte cdl_d
       ON cdl_d.greg_date = cij.invoicedate
LEFT JOIN dim_vendor_cte cdl_v
       ON cdl_v.supplier_cd = sl.sourcingvendaccount
      AND cdl_v.assigned_wh = st.inventlocationid
      AND cdl_v.dataarea_id = sl.dataareaid
      AND cdl_v.dataarea_id = st.dataareaid
WHERE st.salesstatus = 3
  AND st.metsalesordertype IS NOT NULL
  AND st.metsalesordertype NOT IN ('CHARGE THROUGH', '')
  )
SELECT *
  FROM final
 WHERE sink_modified_on > COALESCE((SELECT MAX(sink_modified_on) FROM {{ this }}), '1900-01-01')
