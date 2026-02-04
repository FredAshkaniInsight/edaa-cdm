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
metcomponentcode_cte AS (
    SELECT *
     FROM {{ source('lh_sc_d365', 'metcomponentcode') }} 
),
metsaleslinepricecomponent_cte AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'metsaleslinepricecomponent') }}
),
metsalestable_cte AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'metsalestable') }}
),
metsalesline_cte AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'metsalesline') }}
),
pe_fee_ref_cte AS (
    SELECT *
    FROM {{ ref('src_pe_fee_ref') }}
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
    {{ generate_hash_key([
            'st.dataareaid',
            'cij.invoiceid',
            'cit.linenum',
            'sl.itemid',
            'st.inventlocationid',
            'mslpc.pricecoderef',
            'COALESCE(mslpc.feecode, "FF000")'
        ]) }}                                   AS pk_hash_sk,
    COALESCE(cdl_d.date_sk , -1)                AS date_sk,
    COALESCE(cdl_l.location_sk , -1)            AS location_sk,
    COALESCE(cdl_c.customer_sk , -1)            AS customer_sk,
    COALESCE(cdl_v.vendor_sk  , -1)             AS vendor_sk,
    COALESCE(cdl_i.item_sk  , -1)               AS item_sk,
    sl.itemid                                   AS item_id,
    st.dataareaid                               AS data_area_id,
    st.salesid                                  AS sales_id,
    sl.linenum                                  AS sales_line_number,
    cij.invoiceid                               AS invoice_id,
    cit.linenum                                 AS invoice_line_number,
    st.inventlocationid                         AS location_id,
    CASE WHEN st.metcreditchecksalesorder = 1 THEN 'Yes'
         WHEN st.metcreditchecksalesorder = 0 THEN 'No'
    END                                         AS credit_ord_flag,
    'FEE'                                       AS fee_or_allowance_flag,
    pfr.Code_Type_Flag                          AS code_type_flag,
    mslpc.pricecoderef                          AS rate_code,
    pfr.Rate_Code_Description                   AS rate_code_description,  
    mslpc.value                                 AS fee_amount,    
    COALESCE (mslpc.feecode, 'FF000')           AS fee_code,    -- New field added to D365 , Default Fee Code needs to be revisited and a proper feecode to be used than "FF000"                    
    pfr.Fee_Code_Description                    AS fee_code_description,
    mc.pricecomponent                           AS price_component_code,
    cdl_i.item_type_cd                          AS item_type,
    st.custgroup                                AS customer_group_code,
    st.salestype                                AS order_type,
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
    'N'                                         AS header_fee_indicator,
    -----Iteration 2-----

     CASE WHEN st.salestype = 4 THEN 'Y' ELSE 'N' 
     END                                        AS claim_ind,
     CASE WHEN st.salesoriginid = 'PHONE' AND msl.turninlinetype = '3' AND msl.bonustype = '1' THEN st.metsalesordertype 
     END                                        AS org_cl_ord,
     sl.salesprice                              AS itm_price_bef_dfee,
     mst.internalcrossdockorder                 AS inter_branch_cd,
     msl.substitutioncode                       AS add_sub_flg,
        -----------------
    GREATEST(
         COALESCE(st.sinkmodifiedon, TIMESTAMP('1900-01-01')),
         COALESCE(sl.sinkmodifiedon, TIMESTAMP('1900-01-01')),
         COALESCE(cij.sinkmodifiedon, TIMESTAMP('1900-01-01')),  
         COALESCE(cit.sinkmodifiedon, TIMESTAMP('1900-01-01')),              
         COALESCE(mslpc.sinkmodifiedon, TIMESTAMP('1900-01-01'))        
        )                                       AS sink_modified_on,
    CURRENT_TIMESTAMP()                         AS created_dt,
    CURRENT_TIMESTAMP()                         AS updated_dt,
    {{ var('platform_created_by_default')}}     AS created_by,
    {{ var('platform_created_by_default') }}    AS updated_by,
    {{ var('source_system_cd_d365') }}          AS source_system_cd,
    (COALESCE(st.isdelete, false) 
     OR COALESCE(sl.isdelete, false)
     OR COALESCE(mslpc.isdelete, false))           AS is_deleted
 FROM salestable_cte st
     JOIN salesline_cte sl
       ON st.salesid = sl.salesid
      AND st.dataareaid = sl.dataareaid
     JOIN custinvoicejour_cte cij
       ON cij.salesid = st.salesid
      AND cij.dataareaid = st.dataareaid
     JOIN custinvoicetrans_cte cit
       ON cit.invoiceid = cij.invoiceid
      AND cit.salesid = cij.salesid
      AND cit.dataareaid = cij.dataareaid
      AND cit.inventtransid = sl.inventtransid
     JOIN metsaleslinepricecomponent_cte mslpc
       ON sl.inventtransid = mslpc.inventtransid
      AND sl.dataareaid = mslpc.dataareaid
LEFT JOIN metcomponentcode_cte mc
       ON mslpc.component = mc.component
      AND mslpc.dataareaid = mc.dataareaid
LEFT JOIN pe_fee_ref_cte pfr
       ON st.inventlocationid = pfr.Location_ID
      AND mslpc.pricecoderef = pfr.Rate_Code
      AND COALESCE (mslpc.feecode, 'FF000') = pfr.Fee_Code
        -----Iteration 2-----

LEFT JOIN metsalestable_cte mst ON mst.salestable = st.recid AND st.dataareaid = mst.dataareaid
LEFT JOIN metsalesline_cte msl ON msl.salesline = sl.recid AND msl.dataareaid = sl.dataareaid
        -----------------
--Commented out dataareaid join on request from data engineering team
LEFT JOIN dim_item_cte cdl_i
       ON cij.inventlocationid = cdl_i.brch_num
      AND cit.itemid = cdl_i.product_cd
      AND cdl_i.source_system_cd IN (1, 20)
LEFT JOIN dim_location_cte cdl_l
       ON cdl_l.branch_num = st.inventlocationid
LEFT JOIN dim_customer_cte cdl_c
       ON st.custaccount = cdl_c.customer_cd
      AND cdl_c.bus_pillar_cd = cdl_l.bus_pillar_cd
LEFT JOIN dim_date_cte cdl_d
       ON cdl_d.greg_date = cij.invoicedate
LEFT JOIN dim_vendor_cte cdl_v
       ON cdl_v.supplier_cd = cdl_i.buyfrom_vendor
      AND cdl_v.assigned_wh = st.inventlocationid
WHERE st.salesstatus = 3
  AND st.metsalesordertype IS NOT NULL
  AND st.metsalesordertype NOT IN ('CHARGE THROUGH', '')
  AND mc.pricecomponent = 3 
  )
SELECT *
  FROM final
WHERE sink_modified_on >= COALESCE((SELECT DATE_SUB(MAX(sink_modified_on), 1) FROM {{ this }}), '1900-01-01')
