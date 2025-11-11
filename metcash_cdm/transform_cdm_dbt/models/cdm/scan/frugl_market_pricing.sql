{{
    config(
        materialized = 'table',
    )
}}


select
    product_sk,
    date_sk,
    id,
    department,
    postcode,
    competitor,
    capture_date,
    comp_item_code,
    gtin,
    product_name,
    is_new,
    is_available,
    is_on_edlp,
    is_on_promo,
    is_loyalty_offer,
    is_on_multibuy,
    loyalty_multiplier,
    multibuy_multiplier,
    price,
    edlp_price,
    loyalty_price,
    multibuy_price,
    was_price,
    savings_amount,
    hist_was_price,
    unit,
    package_size,
    unit_weight,
    brand,
    category,
    unit_price,
    pack_format,
    product_url,
    catalogue_name,
    total_pages,
    page_number,
    catalogue_state,
    catalogue_start_date,
    catalogue_edition,
    savings_percent,
    createddt,
    updateddt

from {{ source('lh_cdm_stg', 'FRUGL_Market_Pricing') }}
