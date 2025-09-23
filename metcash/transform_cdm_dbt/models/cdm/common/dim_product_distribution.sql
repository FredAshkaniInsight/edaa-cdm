{{
    config(
        materialized = 'table'
    )
}}

WITH hana_dim_product_distribution AS (
    SELECT *
    FROM {{ source('lh_cdm_stg', 'HANA_DIM_PRODUCT_DISTRIBUTION')}}
)

SELECT
    product_sk,
    product_code,
    product_description,
    segment_head_of_trade,
    segment_trading_manager,
    category_manager,
    category_manager_name,
    msc_section_code,
    msc_section_name,
    msc_dept_code,
    msc_dept_name,
    msc_category_code,
    msc_category_name,
    msc_commodity_code,
    msc_commodity_name,
    msc_sub_commodity_code,
    msc_sub_commodity_name,
    pillar_state_code,
    subrange_cd,
    subrange_name,
    tobacco_flag,
    corporate_brand_type
FROM hana_dim_product_distribution