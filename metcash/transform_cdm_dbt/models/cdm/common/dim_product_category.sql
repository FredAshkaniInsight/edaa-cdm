{{
    config(
        materialized = 'table'
    )
}}

WITH dim_product_category AS (
    SELECT *
    FROM {{ source('lh_cdm_stg', 'DIM_PRODUCT_CATEGORY')}}
)

SELECT
    source,
    cp_key_category,
    cp_key_manager,
    cp_key_pdm,
    cp_key_pdm_manager,
    business_pillar,
    msc_category_code,
    msc_category_name,
    msc_commodity_code,
    msc_commodity_name,
    msc_sub_commodity_code,
    msc_sub_commodity_name,
    msc_section_code,
    msc_section_name,
    msc_dept_code,
    msc_dept_name,
    category_manager_code,
    pdm_manager_code,
    segment_hot,
    segment_tm
FROM dim_product_category