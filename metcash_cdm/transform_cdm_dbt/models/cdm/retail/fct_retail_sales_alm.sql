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

WITH incoming_data AS (
    SELECT *
    FROM {{ source('lh_cdm_stg', 'HANA_FCT_RETAIL_SALES_ALM')}}
),

existing_data AS (
    SELECT *
    FROM {{ this }}
)

SELECT
    id.transaction_line_num,
    id.transaction_num,
    id.date_sk,
    id.product_sk,
    id.store_sk,
    id.retail_location_sk,
    id.branch_sk,
    id.retail_product_sk,
    id.supplier_sk,
    id.time_sk,
    id.sales_qty,
    id.retail_price_incl_gst_amt,
    id.sales_gst_xmt,
    id.sales_excl_gst_xmt,
    id.sales_incl_gst_xmt,
    id.unit_cost_incl_gst_amt,
    id.cost_incl_gst_xmt,
    id.cost_excl_gst_xmt,
    id.pack_qty,
    id.litres_unit_qty,
    id.litres_qty,
    id.sales_rounding_amt,
    id.sales_discount_amt,
    id.extract_dtm,
    id.receipt_dt,
    id.transaction_tim,
    id.retail_location_cd,
    id.promotional_ind,
    id.source_system_cd,
    id.created_batch_no,
    id.updated_batch_no,
    id.created_by,
    id.updated_by,
    id.created_dt,
    id.updated_dt,
    id.pk_hash_sk,
    id.fisc_year,
    id.rec_hash_sk
FROM incoming_data as id
LEFT JOIN existing_data as ed
    ON ed.pk_hash_sk = id.pk_hash_sk
WHERE IFNULL(ed.rec_hash_sk, '') != IFNULL(id.rec_hash_sk, '')