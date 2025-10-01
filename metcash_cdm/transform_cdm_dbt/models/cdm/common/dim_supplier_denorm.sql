{{
    config(
        materialized = 'table'
    )
}}

WITH hana_dim_supplier_denorm AS (
    SELECT *
    FROM {{ source('lh_cdm_stg', 'HANA_DIM_SUPPLIER_DENORM')}}
)
SELECT 
  supplier_sk,
  supplier_cd,
  bus_pillar_cd,
  pillar_state_cd,
  supplier_nm,
  sa_cd,
  sa_nm,
  super_vendor_cd,
  super_vendor_nm,
  royal_supp_ind,
  edi_cd,
  edi_optn_ind,
  outbnd_po_ind,
  po_func_ack_ind,
  inbnd_po_ack_ind,
  adv_shp_ind,
  inbnd_inv_ind,
  etrade_ind,
  expr_rcpt_ind,
  cds_sup_reg_num,
  buyer_num,
  parent_company_nm,
  payment_days
FROM hana_dim_supplier_denorm