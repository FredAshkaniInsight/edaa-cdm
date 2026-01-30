{{
    config(
        materialized = 'table'
    )
}}


WITH pe_cust_reportinggroup AS (
    SELECT *
    FROM {{ source('lh_sc_raw_pe', 'pe_cust_reportinggroup') }}
)

SELECT 
    DIVISION AS division,
	GRPCODE  AS group_channel_code,
	ATTTYPE  AS item_attach_type_code,
	ATTCODE  AS item_attach_code,
	GRPDESC  AS group_channel_description
FROM pe_cust_reportinggroup