{{
    config(
        materialized = 'table'
    )
}}

WITH hana_dim_supplier_stock_controller AS (
    SELECT *
    FROM {{ source('lh_cdm_stg', 'HANA_DIM_SUPPLIER_STOCK_CONTROLLER')}}
)

SELECT 
  stock_controller_supplier_sk,
  stock_controller_branch_num,
  stock_controller_cd,
  stock_controller_nm,
  created_dt,
  source_system_cd
FROM hana_dim_supplier_stock_controller