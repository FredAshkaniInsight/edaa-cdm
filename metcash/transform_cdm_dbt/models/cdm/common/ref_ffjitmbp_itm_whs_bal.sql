{{
    config(
        materialized = 'table'
    )
}}

WITH src_pe_ffjitmbp_itm_whs_bal AS (
    SELECT *
    FROM {{ source('lh_cdm_stg', 'SRC_PE_FFJITMBP_ITM_WHS_BAL')}}
)

SELECT
    ffjcmpn,
    ffjdivn,
    ffjdptn,
    ffjitmn,
    ffjwhsn,
    ffjdtem,
    ffjdsdt,
    ffjdadc,
    ffjcdte,
    ffjzhhd,
    ffjsupi,
    ffjqohh,
    ffjqobc,
    ffjcstz,
    ffjduta,
    ffjpcki,
    ffjwtiw,
    ffjvndn,
    ffjbuyn,
    ffjarcd,
    source_extract_dtm,
    is_delete_flag,
    is_current_flag
FROM src_pe_ffjitmbp_itm_whs_bal