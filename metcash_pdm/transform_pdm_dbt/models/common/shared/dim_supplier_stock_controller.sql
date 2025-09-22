SELECT 
  stock_controller_supplier_sk,
  stock_controller_branch_num,
  stock_controller_cd,
  stock_controller_nm,
  created_dt,
  source_system_cd
FROM {{ source('lh_cdm_cmn', 'dim_supplier_stock_controller') }} 