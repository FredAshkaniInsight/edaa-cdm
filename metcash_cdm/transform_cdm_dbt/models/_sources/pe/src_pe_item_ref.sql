{{
    config(
        materialized = 'table'
    )
}}

WITH PE_ITEM_REF AS (
    SELECT *
    FROM {{ source('lh_sc_raw_pe', 'PE_ITEM_REF') }}
)

SELECT
    FFJDPTN AS location_id,
    FFJITMN AS item_id,
    FFJPCKI AS sales_item_pack,
    FFJCSTM AS market_cost,
    FFJCSTZ AS actual_cost,
    FFJCSPF AS proforma_cost,
    FFJCSPX AS last_po_cost,
    FFJCSTS AS sales_rep_cost,
    ZZBCMRT AS comp_retail_srp,
    FFJAMSC AS actual_market_spread_calc_code,
    FFJAMSA AS actual_market_spread_calc_rate,
    ZZBPRGR AS product_grade,
    FIRSTDATE AS date_first_available_for_sale,
    FFJCSRP AS common_srp,
    ZZAAMAG AS australian_made_and_grown,
    FFJCOOL AS cool_code,
    FFJCLVL AS cool_code_level,
    FFJARCD AS active_record_flag
FROM PE_ITEM_REF