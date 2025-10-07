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
    FROM {{ source('lh_cdm_stg', 'HANA_FCT_RETAIL_SALES_ITEM')}}
),

existing_data AS (
    SELECT *
    FROM {{ this }}
)

SELECT
    id.pk_hash_sk,
    id.date_sk,
    id.transaction_dt,
    id.store_sk,
    id.basket_number,
    id.till_number,
    id.item_seq_num,
    id.loyalty_card_no,
    id.gtin_cd,
    id.product_sk,
    id.store_item_cd,
    id.store_item_dsc,
    id.sales_qty,
    id.sales_excl_gst_xmt,
    id.retail_price_excl_gst_amt,
    id.sales_incl_gst_xmt,
    id.cost_excl_gst_xmt,
    id.cost_incl_gst_xmt,
    id.gross_profit_excl_gst,
    id.gross_profit_incl_gst,
    id.cost_excl_gst_normalized,
    id.promotion_ind,
    id.rec_hash_key,
    id.created_dt,
    id.created_batch_no,
    id.created_by,
    id.updated_dt,
    id.updated_batch_no,
    id.updated_by,
    id.source_system_cd,
    id.fisc_yearperiod,
    id.price_match_sk,
    id.pm_programe_sk,
    id.retail_price_incl_gst_amt,
    id.gst_rate,
    id.dq_flg,
    id.price_compliance_flg,
    id.store_department_cd,
    id.store_department_nm,
    id.pm_retail_price,
    id.disc_amt_excl_gst,
    id.earn_points,
    id.store_extract_id
FROM incoming_data as id
LEFT JOIN existing_data as ed
    ON ed.pk_hash_sk = id.pk_hash_sk
WHERE IFNULL(ed.rec_hash_key, '') != IFNULL(id.rec_hash_key, '')
