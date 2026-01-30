{{
    config(
        materialized = 'table'
    )
}}


WITH PE_CUST_CHANNEL AS (
    SELECT *
    FROM {{ source('lh_sc_raw_pe', 'pe_cust_channel') }}
)

SELECT
    CHNCODE    AS channel_code,
    CHNDESC    AS channel_description,
    SUPCHNCODE AS super_channel_code,
    SUPCHNDESC AS super_channel_description,
    MEGCHNCODE AS mega_channel_code,
    MEGCHNDESC AS mega_channel_description
FROM pe_cust_channel