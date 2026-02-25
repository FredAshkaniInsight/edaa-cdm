{{ config(
    materialized = 'incremental',
    incremental_strategy = 'merge',
    unique_key = ['pk_hash_sk'],
    merge_exclude_columns=['created_dt', 'created_by'],
    pre_hook = [
       "SET spark.sql.legacy.parquet.datetimeRebaseModeInWrite = LEGACY",
       "SET spark.sql.legacy.parquet.datetimeRebaseModeInRead = LEGACY"
     ]
) }}

SELECT
    transaction_line_num,
    transaction_num,
    date_sk,
    product_sk,
    store_sk,
    retail_location_sk,
    branch_sk,
    retail_product_sk,
    supplier_sk,
    time_sk,
    sales_qty,
    retail_price_incl_gst_amt,
    sales_gst_xmt,
    sales_excl_gst_xmt,
    sales_incl_gst_xmt,
    unit_cost_incl_gst_amt,
    cost_incl_gst_xmt,
    cost_excl_gst_xmt,
    pack_qty,
    litres_unit_qty,
    litres_qty,
    sales_rounding_amt,
    sales_discount_amt,
    extract_dtm,
    receipt_dt,
    transaction_tim,
    retail_location_cd,
    promotional_ind,
    TRY_CAST(source_system_cd AS INT) AS source_system_cd,
    created_batch_no,
    updated_batch_no,
    created_by,
    updated_by,
    created_dt,
    updated_dt,
    pk_hash_sk,
    fisc_year,
    rec_hash_sk
FROM {{ source('lh_cdm_stg', 'HANA_FCT_RETAIL_SALES_ALM')}}
WHERE updated_dt > COALESCE((SELECT MAX(updated_dt) FROM {{ this }}), '1900-01-01')
