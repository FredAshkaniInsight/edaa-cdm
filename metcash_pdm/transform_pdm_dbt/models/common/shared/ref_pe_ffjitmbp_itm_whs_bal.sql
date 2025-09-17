{{
    config(
        materialized = 'table',
    )
}}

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
FROM {{ source('lh_cdm_cmn', 'ref_pe_ffjitmbp_itm_whs_bal') }}