{{
    config(
        materialized = 'table'
    )
}}

WITH dim_product_denorm_cds_audit AS (
    SELECT *
    FROM {{ source('lh_cdm_stg', 'DIM_PRODUCT_DENORM_CDS_AUDIT')}}
)

SELECT
    product_sk,
    product_cd,
    product_desc,
    active_flag,
    item_type_cd,
    item_type_desc,
    corporate_brand_cd,
    corporate_brand_dsc,
    msc_sub_comm_cd,
    msc_sub_comm_nm,
    msc_commodity_cd,
    msc_commodity_nm,
    msc_category_cd,
    msc_category_nm,
    msc_section_cd,
    msc_section_nm,
    sub_range_cd,
    sub_range_nm,
    msc_dept_cd_orig,
    msc_dept_nm_orig,
    finance_department_cd,
    finance_department_nm,
    fp_retail_product_category_cd,
    tobacco_flag,
    liquor_flag,
    count,
    mso_brand,
    corporate_brand_type,
    private_label_type,
    category_manager,
    category_manager_code,
    segment_gm,
    segment_hom,
    private_label_gm,
    private_label_pdm,
    pdm_code,
    category_manager_code01,
    segment_gm01,
    segment_hom01,
    general_manager_nm01,
    hom_nm01,
    fresh_flag,
    cds_item_ind,
    prod_mat_cd,
    prod_mat_nm,
    consumer_unit_qty,
    slot_area,
    product_storage_typ,
    order_split_category_cd,
    bus_pillar_cd,
    pillar_state_cd,
    branch_num,
    contract_bottler_flg,
    supplier_cds_levy_amt,
    natfin_year_num,
    extract_day_num,
    created_dt
FROM dim_product_denorm_cds_audit