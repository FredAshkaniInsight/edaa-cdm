{{
    config(
        materialized = 'table'
    )
}}

WITH PE_FEE_DIAMOND AS (
    SELECT *
    FROM {{ source('lh_sc_raw_pe', 'pe_fee_diamond') }}
)

SELECT
    HDRDPTN AS location_id,
    HDRDFAC AS rate_code,
    HDRDICD AS fee_code,
    HDRITMN AS item_id,
    HDRDIAN AS diamond_book_id,
    HDRBASN AS base_book_id,
    HDRDIAP AS diamond_srp,
    HDRBASP AS base_srp,
    HDRPCKI AS sales_item_pack,
    HDRDFAD AS rate_code_description,
    HDRDTEF AS fee_start_date,
    HDRDETT AS fee_end_date,
    HDRCDTE AS create_date
FROM PE_FEE_DIAMOND