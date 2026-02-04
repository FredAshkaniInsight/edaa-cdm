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
                "`lh_cdm_cmn`.`dim_customer`",
                id_column="customer_sk",
                id_value=-1,
                columns_list=["customer_cd", "created_dt", "updated_dt"],
                values_list=["\'unknown\'", "current_timestamp()", "current_timestamp()"]
            ) }}'


        ]    
    )
}}

WITH salestable_cte AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'salestable') }}
),
custinvoicejour_cte AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'custinvoicejour') }}
),
markuptrans_cte AS (
    SELECT *
     FROM {{ source('lh_sc_d365', 'markuptrans') }} 
),
globaloptionsetmetadata_cte AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'GlobalOptionsetMetadata') }}
),
metsalestable_cte AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'metsalestable') }}
),
dim_customer_cte AS (
    SELECT *
    FROM {{ ref('dim_customer') }}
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
final AS(
SELECT
    {{ generate_hash_key([
            'st.dataareaid',
            'st.salesid',
            'cij.invoiceid',
            'mt.linenum'
        ]) }}                                   AS pk_hash_sk,
    COALESCE(cdl_d.date_sk , -1)                AS date_sk,
    COALESCE(cdl_l.location_sk , -1)            AS location_sk,
    COALESCE(cdl_c.customer_sk , -1)            AS customer_sk,
    st.dataareaid                               AS data_area_id,
    st.salesid                                  AS sales_id,
    cij.invoiceid                               AS invoice_id,
    CASE WHEN st.metcreditchecksalesorder = 1 THEN 'Yes'
         WHEN st.metcreditchecksalesorder = 0 THEN 'No'
    END                                         AS credit_ord_flag,
    'FEE'                                       AS fee_or_allowance_flag,   
    mt.value                                    AS fee_amount,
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
    ---Iteration 2---
    CASE WHEN st.salestype = 4 THEN 'Y' 
    ELSE 'N' 
    END                                         AS claim_ind,
    mst.internalcrossdockorder                  AS inter_branch_cd, 
    -----------------     
    mt.createddatetime                          AS erp_created_dt,
    mt.createdby                                AS erp_created_by,
    GREATEST(
         COALESCE(st.sinkmodifiedon, TIMESTAMP('1900-01-01')),
         COALESCE(cij.sinkmodifiedon, TIMESTAMP('1900-01-01')),        
         COALESCE(mt.sinkmodifiedon, TIMESTAMP('1900-01-01'))        
        )                                       AS sink_modified_on,
    CURRENT_TIMESTAMP()                         AS created_dt,
    CURRENT_TIMESTAMP()                         AS updated_dt,
    {{ var('platform_created_by_default')}}     AS created_by,
    {{ var('platform_created_by_default') }}    AS updated_by,
    {{ var('source_system_cd_d365') }}          AS source_system_cd,
    (COALESCE(st.isdelete, false) 
     OR COALESCE(mt.isdelete, false))           AS is_deleted
     FROM salestable_cte st
     JOIN custinvoicejour_cte cij
       ON cij.salesid = st.salesid
      AND cij.dataareaid = st.dataareaid
     JOIN markuptrans_cte mt
       ON mt.transtableid = st.tableid
      AND mt.transrecid = st.recid
      AND mt.linenum IS NOT NULL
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
    ---Iteration 2---
LEFT JOIN metsalestable_cte mst on mst.salestable = st.recid AND st.dataareaid = mst.dataareaid
    -----------------
--Commented out dataareaid join on request from data engineering team
LEFT JOIN dim_location_cte cdl_l
       ON cdl_l.branch_num = st.inventlocationid
LEFT JOIN dim_customer_cte cdl_c
       ON st.custaccount = cdl_c.customer_cd
      AND cdl_c.bus_pillar_cd = cdl_l.bus_pillar_cd
LEFT JOIN dim_date_cte cdl_d
       ON cdl_d.greg_date = cij.invoicedate
WHERE st.salesstatus = 3
  AND st.metsalesordertype IS NOT NULL
  AND st.metsalesordertype NOT IN ('CHARGE THROUGH', '')
  )
SELECT *
  FROM final
WHERE sink_modified_on >= COALESCE((SELECT DATE_SUB(MAX(sink_modified_on), 1) FROM {{ this }}), '1900-01-01')
