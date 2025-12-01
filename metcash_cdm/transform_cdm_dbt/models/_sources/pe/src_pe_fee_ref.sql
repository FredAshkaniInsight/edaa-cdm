{{
    config(
        materialized = 'table'
    )
}}

WITH PE_FEE_REF AS (
    SELECT *
    FROM {{ source('lh_sc_raw_pe', 'pe_fee_ref') }}
)

SELECT
    FDDDPTN AS location_id,
    FDFDFAC AS rate_code,
    FDDDICD AS fee_code,
    FDQCTYM AS code_type_flag_master,
    FDDCTYF AS code_type_flag,
    FDDDITY AS distribution_fee_type,
    FDDDRAT AS fee_rate,
    FDDDINS AS include_in_sales_flag,
    FDDIIPR AS include_in_price_flag,
    FDDGNWF AS gross_net_weight_flag,
    FDDGTXC AS gst_code,
    FDQPMFF AS price_match_fee_flag,
    FDQXMFC AS exclude_from_min_del_fee_calc,
    FFDDVRFL AS variable_rate_flag,
    FDDDFRF AS fee_ratable_flag,
    FDDFTYN AS fee_taxable_flag,
    FDBDFAD AS rate_code_description,
    FDDFDSC AS fee_code_description,
    FDQFDSC AS code_type_flag_description,
    FDBDFSQ AS fee_sequence_number
FROM PE_FEE_REF