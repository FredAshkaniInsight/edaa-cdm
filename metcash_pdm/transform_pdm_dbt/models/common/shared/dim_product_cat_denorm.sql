{{
    config(
        materialized = 'table',
    )
}}

SELECT 
    msc_category_cd,
    msc_category_nm,
    msc_sub_comm_cd,
    msc_sub_comm_nm,
    msc_commodity_cd,
    msc_commodity_nm,
    msc_section_cd,
    msc_section_nm,
    category_manager_code,
    category_manager,
    segment_gm,
    segment_hom,
    tobacco_flag,
    private_label_gm,
    pdm_code,
    private_label_pdm
FROM {{ source('lh_cdm_cmn', 'dim_product_cat_denorm') }}