{{ config(
    materialized = 'incremental',
    incremental_strategy = 'insert_overwrite', 
    partition_by = ['p_year', 'p_month', 'p_day'],
    use_replace_on_for_insert_overwrite=true,
         
    pre_hook = [
      "SET spark.sql.legacy.parquet.datetimeRebaseModeInWrite = LEGACY",
      "SET spark.sql.legacy.parquet.datetimeRebaseModeInRead = LEGACY",
      "SET spark.sql.sources.partitionOverwriteMode = dynamic",
      "SET spark.sql.optimizer.dynamicPartitionPruning.enabled = true",
      "SET spark.sql.adaptive.enabled = true",
      "SET spark.sql.adaptive.skewJoin.enabled = true",
      "SET spark.sql.parquet.filterPushdown = true",
      "SET spark.sql.parquet.enableVectorizedReader = true",
      "SET spark.sql.parquet.recordLevelFilter.enabled = true"
    ]
) }}

WITH src AS (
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
      store_extract_id,
      P_YEAR   AS p_year,
      P_MONTH  AS p_month,
      P_DATE   AS p_day
  FROM {{ source('lh_cdm_stg', 'HANA_FCT_RETAIL_SALES_ITEM') }} s
  WHERE s.updated_dt > (
      SELECT coalesce(max(t.updated_dt), timestamp('1900-01-01 00:00:00'))
      FROM {{ this }} t
  )   
),


SELECT
*
FROM src  
 
