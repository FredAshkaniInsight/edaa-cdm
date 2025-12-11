{{
    config(
        materialized = 'table'
    )
}}

WITH PE_CUST_REF AS (
    SELECT *
    FROM {{ source('lh_sc_raw_pe', 'pe_cust_ref') }}
)

SELECT
    LOCATIONID AS location_id,
    CUSTNUM AS customer_id,
    ORDGUIDE AS order_guide_number,
    TRANSBRNCH AS transfer_branch_code,
    HOSTFLAG AS host_flag,
    DIVISION AS division_id,
    INVENTSITE AS invent_site_id
FROM PE_CUST_REF