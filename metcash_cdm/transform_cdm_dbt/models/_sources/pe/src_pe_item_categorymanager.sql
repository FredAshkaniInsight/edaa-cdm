{{
    config(
        materialized = 'table'
    )
}}

WITH PE_ITEM_CATEGORYMANAGER AS (
    SELECT *
    FROM {{ source('lh_sc_raw_pe', 'pe_item_categorymanager') }}
)

SELECT
    DIVISION AS division_id,
    STATE AS state,
    ITEMID AS item_id,
	LOCATIONID AS location_id,
	BUYERCODE as buyer_code,
	BUYERNAME as buyer_name,
	STEMANCODE as state_category_manager_code,
	STEMANAGER as state_category_manager_name,
	STECATCODE as state_category_code,
	STECATDESC as state_category_code_description,
	NATMANCODE as national_category_manager_code,
	NATMANAGER as national_category_manager_name,
	NATCATCODE as national_category_code,
	NATCATDESC as national_category_code_description
FROM PE_ITEM_CATEGORYMANAGER