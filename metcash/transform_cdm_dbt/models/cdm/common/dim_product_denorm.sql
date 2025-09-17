{{
    config(
        materialized = 'table',
    )
}}

WITH hana_dim_product AS (
    SELECT *
    FROM {{ source('lh_cdm_stg', 'HANA_DIM_PRODUCT')}}
),

hana_dim_corporate_brand AS (
    SELECT *
    FROM {{ source('lh_cdm_stg', 'HANA_DIM_CORPORATE_BRAND')}}
),

hana_dim_product_manager AS (
    SELECT *
    FROM {{ source('lh_cdm_stg', 'HANA_DIM_PRODUCT_MANAGER')}}
),

hana_dim_pmg_cd AS (
    SELECT *
    FROM {{ source('lh_cdm_stg', 'HANA_DIM_PMG_CD')}}
),

dim_product AS (
    SELECT *
    FROM hana_dim_product
),

dim_corporate_brand AS (
    SELECT *
    FROM hana_dim_corporate_brand
),

dim_category_manager AS (
    SELECT 
        dpm.product_manager_sk,
        CASE WHEN (dpc.fresh_flag IS NULL OR dpc.fresh_flag = '') THEN 'Non Fresh' ELSE dpc.fresh_flag END AS fresh_flag,
        CASE WHEN (dpc.tobacco_flag IS NULL OR dpc.tobacco_flag = '') THEN 'Non Tobacco' ELSE dpc.tobacco_flag END AS tobacco_flag,
        dpm.product_manager_nm AS category_manager,
        dpm.product_manager_group_cd AS category_manager_cd,
        dpc.segment_gm,
        dpc.segment_hom,
        dpm.general_manager_nm,
        dpm.head_of_merchandise_nm
    FROM hana_dim_product_manager dpm
    LEFT OUTER JOIN hana_dim_pmg_cd dpc
        ON dpm.product_manager_group_cd = dpc.product_manager_group_cd
),

dim_pdm AS (
    SELECT 
        dpm.product_manager_sk,
        dpm.general_manager_nm AS private_label_gm,
        dpm.product_manager_nm AS private_label_pdm,
        dpm.product_manager_group_cd AS pdm_code,
        LPAD(dpm.product_manager_group_cd, 10, '0') AS pdm_code01
    FROM hana_dim_product_manager dpm
    LEFT OUTER JOIN hana_dim_pmg_cd dpc
        ON dpm.product_manager_group_cd = dpc.product_manager_group_cd
)

SELECT 
        dp.product_sk AS product_sk,
        dp.product_cd AS product_cd,
        dp.product_desc AS product_desc,
        dp.active_flag AS active_flag,
        TRIM(dp.item_type_cd) AS item_type_cd,
        dp.item_type_desc AS item_type_desc,
        CASE WHEN (dcb.corporate_brand_cd = '-' OR dcb.corporate_brand_cd IS NULL OR dcb.corporate_brand_cd = '') THEN 'Unknown' ELSE dcb.corporate_brand_cd END AS corporate_brand_cd,
        CASE WHEN (dp.corporate_brand_dsc = '-' OR dp.corporate_brand_dsc IS NULL OR dp.corporate_brand_dsc = '') THEN 'Unknown' ELSE dp.corporate_brand_dsc END AS corporate_brand_dsc,
        dp.msc_sub_comm_cd AS msc_sub_comm_cd,
        dp.msc_sub_comm_nm AS msc_sub_comm_nm,
        dp.msc_commodity_cd AS msc_commodity_cd,
        dp.msc_commodity_nm AS msc_commodity_nm,
        dp.msc_category_cd AS msc_category_cd,
        dp.msc_category_nm AS msc_category_nm,
        dp.msc_section_cd AS msc_section_cd,
        dp.msc_section_nm AS msc_section_nm,
        dp.sub_range_cd AS sub_range_cd,
        dp.sub_range_nm AS sub_range_nm,
        dp.msc_dept_cd AS msc_dept_cd_orig,
        dp.msc_dept_nm AS msc_dept_nm_orig,
        dp.retail_department_cd AS retail_department_cd,
        dp.retail_department_nm AS retail_department_nm,
        dp.fp_retail_product_category_cd AS fp_retail_product_category_cd,
        CASE
               WHEN dp.retail_department_cd = '05'
                    AND dp.brch_num LIKE 'S0%%' THEN
                   'Tobacco'
               WHEN UPPER(dp.msc_section_nm) = 'TOBACCO' THEN
                   'Tobacco'
               ELSE
                   'Non Tobacco'
           END AS tobacco_flag,
        CASE
               WHEN dp.retail_department_cd = '06'
                    AND dp.brch_num LIKE 'S0%%' THEN
                   'Liquor'
               WHEN UPPER(dp.msc_section_nm) = 'LIQUOR' THEN
                   'Liquor'
               ELSE
                   'Non Liquor'
           END AS liquor_flag,
        1 AS count,
        CASE WHEN (dcb.mso_brand = '' OR dcb.mso_brand = '-' OR dcb.mso_brand IS NULL) THEN 'Unknown' ELSE dcb.mso_brand END AS mso_brand,
        CASE WHEN (dcb.corporate_brand_cd = '' OR dcb.corporate_brand_cd = '-' OR dcb.corporate_brand_cd IS NULL) THEN 'Proprietary' ELSE 'Corporate' END AS corporate_brand_type,
        CASE WHEN (dcb.corporate_brand_cd IS NULL OR dcb.corporate_brand_cd = '') THEN 'Proprietary' ELSE dcb.corporate_brand_type END AS private_label_type,
        dcm.category_manager AS category_manager,
        dcm.category_manager_cd AS category_manager_code,
        CASE WHEN (dcm.segment_gm = '' OR dcm.segment_gm = '-' OR dcm.segment_gm IS NULL) THEN 'Unknown' ELSE dcm.segment_gm END AS segment_gm,
        CASE WHEN (dcm.segment_hom = '' OR dcm.segment_hom = '-' OR dcm.segment_hom IS NULL) THEN 'Unknown' ELSE dcm.segment_hom END AS segment_hom,
        CASE 
            WHEN (dpc.private_label_gm = '' OR dpc.private_label_gm = '-' OR dpc.private_label_gm IS NULL) THEN 'Unknown' 
            ELSE dpc.private_label_gm 
        END AS private_label_gm,
        CASE 
            WHEN (dpc.private_label_pdm = '' OR dpc.private_label_pdm = '-' OR dpc.private_label_pdm IS NULL) THEN 'Unknown' 
            ELSE dpc.private_label_pdm 
        END AS private_label_pdm,
        CASE 
            WHEN (dpc.pdm_code = '' OR dpc.pdm_code = '-' OR dpc.pdm_code IS NULL) THEN 'Unknown' 
            ELSE dpc.pdm_code 
        END AS pdm_code,
        CASE WHEN (dcm.category_manager_cd = '-' OR dcm.category_manager_cd IS NULL OR dcm.category_manager_cd = '') THEN 'Unknown' ELSE dcm.category_manager_cd END AS category_manager_code01,
        CASE WHEN (dcm.segment_gm = '-' OR dcm.segment_gm = '' OR dcm.segment_gm IS NULL) THEN 'Unknown' ELSE dcm.segment_gm END AS segment_gm01,
        CASE WHEN (dcm.segment_hom = '-' OR dcm.segment_hom = '' OR dcm.segment_hom IS NULL) THEN 'Unknown' ELSE dcm.segment_hom END AS segment_hom01,
        CASE WHEN (dcm.general_manager_nm = '-' OR dcm.general_manager_nm = '' OR dcm.general_manager_nm IS NULL) THEN 'Unknown' ELSE dcm.general_manager_nm END AS general_manager_nm01,
        CASE WHEN (dcm.head_of_merchandise_nm = '-' OR dcm.head_of_merchandise_nm = '' OR dcm.head_of_merchandise_nm IS NULL) THEN 'Unknown' ELSE dcm.head_of_merchandise_nm END AS hom_nm01,
        CASE WHEN (dcm.fresh_flag = '-' OR dcm.fresh_flag = '' OR dcm.fresh_flag IS NULL) THEN 'Non Fresh' ELSE dcm.fresh_flag END AS fresh_flag,
        dp.cds_item_ind AS cds_item_ind,
        dp.prod_mat_cd AS prod_mat_cd,
        dp.prod_mat_nm AS prod_mat_nm,
        dp.consumer_unit_qty AS consumer_unit_qty,
        CASE WHEN (dp.slot_area = '-' OR dp.slot_area IS NULL) THEN 'Unknown' ELSE dp.slot_area END AS slot_area,
        CASE WHEN (dp.product_storage_typ = '-' OR dp.product_storage_typ IS NULL) THEN 'Unknown' ELSE dp.product_storage_typ END AS product_storage_typ,
        CASE WHEN (dp.order_split_category_cd = '-' OR dp.order_split_category_cd IS NULL) THEN 'Unknown' ELSE dp.order_split_category_cd END AS order_split_category_cd,
        dp.bus_pillar_cd AS bus_pillar_cd,
        dp.pillar_state_cd AS pillar_state_cd,
        dp.brch_num AS brch_num,
        dp.contract_bottler_flg AS contract_bottler_flg,
        dp.supplier_cds_levy_amt AS supplier_cds_levy_amt,
        CASE WHEN (TRIM(dp.catch_weight_ind) = '' OR dp.catch_weight_ind IS NULL) THEN 'N' ELSE dp.catch_weight_ind END AS catch_weight_ind,
        CASE WHEN (TRIM(dp.random_weight_ind) = '' OR dp.random_weight_ind IS NULL) THEN 'N' ELSE dp.random_weight_ind END AS random_weight_ind,
        dp.basunit_p_itu_qty AS basunit_p_itu_qty,
        TRIM(dp.product_status_flg) AS product_status_flg,
        dp.mb_grade_cd AS product_grade,
        TRIM(dp.tax_cd) AS tax_cd,
        dp.tax_cd_nm AS tax_cd_nm,
        dp.gst_rate AS gst_rate,
        dp.wet_rate AS wet_rate,
        dp.unit_of_measure AS unit_of_measure,
        dp.supplier_ti AS supplier_ti,
        dp.supplier_hi AS supplier_hi,
        dp.deletion_date AS deletion_date,
        dp.discontinued_date AS discontinued_date,
        dp.code_dated_flag AS code_dated_flag,
        dp.cool_code AS cool_code,
        dp.cool_code_level AS cool_code_level,
        dp.australian_made_and_grown_flag AS australian_made_and_grown_flag,
        dp.food_non_food_flag AS food_non_food_flag,
        dp.despatch_limit_days AS despatch_limit_days,
        dp.receiving_limit_days AS receiving_limit_days,
        dp.market_cost_per_retailer_case AS market_cost_per_retailer_case,
        dp.standard_cost_per_retailer_case AS standard_cost_per_retailer_case,
        dp.new_line_base_srp AS new_line_base_srp,
        dp.strata_amount AS strata_amount,
        dp.temporary_product_code AS temporary_product_code,
        dp.final_product_code AS final_product_code,
        dp.temporary_product_flag AS temporary_product_flag,
        dp.common_srp AS common_srp,
        dp.units_per_pallet AS units_per_pallet,
        dp.min_sell_qty AS min_sell_qty,
        dp.shipping_qty AS shipping_qty,
        dp.layers_per_pallet_qty AS layers_per_pallet_qty,
        dp.outers_per_layer_qty AS outers_per_layer_qty,
        dp.product_pack_qty AS product_pack_qty,
        dp.basunit_p_otu_qty AS basunit_p_otu_qty,
        dp.wet_applicable_ind AS wet_applicable_ind,
        dp.max_order_qty AS max_order_qty,
        dp.package_type AS package_type,
        dp.pharmacy_item_ind AS pharmacy_item_ind,
        dp.pay_to_supp_cd AS pay_to_supp_cd,
        dp.gti_num AS gti_num,
        dp.trade_gti_num AS trade_gti_num,
        dp.inner_gtin AS inner_gtin,
        dp.outer_gtin AS outer_gtin
FROM dim_product dp
LEFT OUTER JOIN dim_corporate_brand dcb
    ON dp.corporate_brand_cd = dcb.corporate_brand_cd
LEFT OUTER JOIN dim_category_manager dcm
    ON dp.national_category_manager_sk = dcm.product_manager_sk
LEFT OUTER JOIN dim_pdm dpc
    ON dp.pdm_category_manager_sk = dpc.product_manager_sk