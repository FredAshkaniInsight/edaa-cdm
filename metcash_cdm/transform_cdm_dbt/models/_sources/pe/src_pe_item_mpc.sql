{{
    config(
        materialized = 'table'
    )
}}

WITH PE_ITEM_MPC AS (
    SELECT *
    FROM {{ source('lh_sc_raw_pe', 'pe_item_mpc') }}
)

SELECT
    DIVISION AS division_id,
    STATE AS state,
    MPC_CODE AS mpc_code,
    MPC_DESC AS mpc_code_description,
    MPC_TYPE AS mpc_type,
    MPCTYPDESC AS mpc_type_description,
    PRICEMATCH AS price_match_flag,
    ITEMID AS item_id
FROM PE_ITEM_MPC