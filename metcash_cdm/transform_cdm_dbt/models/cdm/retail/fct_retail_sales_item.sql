{{ config(
    materialized = 'incremental',
    incremental_strategy = 'merge',
    unique_key = ['pk_hash_sk'],
    pre_hook = [
       "SET spark.sql.legacy.parquet.datetimeRebaseModeInWrite = LEGACY",
       "SET spark.sql.legacy.parquet.datetimeRebaseModeInRead = LEGACY"
     ]
) }}

WITH source_deduped AS(
    SELECT *,
           ROW_NUMBER() OVER (PARTITION BY pk_hash_sk ORDER BY updated_dt DESC) AS row_num
    FROM {{ source('lh_cdm_stg', 'HANA_FCT_RETAIL_SALES_ITEM')}}
    {% if is_incremental() %}
    WHERE updated_dt > (SELECT COALESCE(MAX(updated_dt), '1900-01-01') FROM {{ this }})
    {% endif %}
)

SELECT
    pk_hash_sk,
    date_sk,
    transaction_dt,
    store_sk,
    basket_number,
    till_number,
    item_seq_num,
    loyalty_card_no,
    gtin_cd,
    product_sk,
    store_item_cd,
    store_item_dsc,
    sales_qty,
    sales_excl_gst_xmt,
    retail_price_excl_gst_amt,
    sales_incl_gst_xmt,
    cost_excl_gst_xmt,
    cost_incl_gst_xmt,
    gross_profit_excl_gst,
    gross_profit_incl_gst,
    cost_excl_gst_normalized,
    promotion_ind,
    rec_hash_key,
    created_dt,
    created_batch_no,
    created_by,
    updated_dt,
    updated_batch_no,
    updated_by,
    source_system_cd,
    fisc_yearperiod,
    price_match_sk,
    pm_programe_sk,
    retail_price_incl_gst_amt,
    gst_rate,
    dq_flg,
    price_compliance_flg,
    store_department_cd,
    store_department_nm,
    pm_retail_price,
    disc_amt_excl_gst,
    earn_points,
    store_extract_id
FROM source_deduped
WHERE row_num = 1
