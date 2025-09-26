WITH fct_sales_beer_direct AS (
    SELECT *
    FROM {{ source('lh_cdm_margin', 'fct_sales_beer_direct') }}
),

dim_date AS (
    SELECT *
    FROM {{ source('lh_cdm_cmn', 'dim_date') }}
)

SELECT
      fct.brew_id AS brew_id,
      fct.customer_sk AS customer_sk,
      fct.branch_sk AS branch_sk,
      fct.product_sk AS product_sk,
      fct.supplier_sk AS supplier_sk,
      fct.invoice_date_sk AS invoice_date_sk,
      fct.pk_hash_sk AS pk_hash_sk,
      fct.customer_cd AS customer_cd,
      fct.product_cd AS product_cd,
      fct.branch_num AS branch_num,
      fct.supplier_cd AS supplier_cd,
      fct.bnr_group_cd AS bnr_group_cd,
      fct.state_cd AS state_cd,
      fct.store_id AS store_id,
      fct.sku_num AS sku_num,
      fct.sku_nm AS sku_nm,
      fct.product_strength_cd AS product_strength_cd,
      fct.product_strength_nm AS product_strength_nm,
      fct.product_category AS product_category,
      fct.product_sub_category AS product_sub_category,
      fct.apn AS apn,
      fct.litres_per_unit AS litres_per_unit,
      fct.container_pack_nm AS container_pack_nm,
      fct.license_num AS license_num,
      fct.customer_id AS customer_id,
      fct.store_account AS store_account,
      fct.customer_sort_nm AS customer_sort_nm,
      fct.delivery_address_line_1 AS delivery_address_line_1,
      fct.delivery_address_line_2 AS delivery_address_line_2,
      fct.delivery_suburb AS delivery_suburb,
      fct.delivery_post_cd AS delivery_post_cd,
      fct.delivery_state AS delivery_state,
      fct.buying_group_nm AS buying_group_nm,
      fct.invoice_num AS invoice_num,
      fct.invoice_line AS invoice_line,
      fct.calendar_dt AS calendar_dt,
      fct.invoice_units AS invoice_units,
      fct.invoice_litres AS invoice_litres,
      fct.line_value_excl_gst AS line_value_excl_gst,
      fct.wine_equalisation_tax AS wine_equalisation_tax,
      fct.line_value_excl_gst_wet AS line_value_excl_gst_wet,
      fct.created_batch_no AS created_batch_no,
      fct.updated_batch_no AS updated_batch_no,
      fct.created_dt AS created_dt,
      DATEADD(HOUR, -10, fct.updated_dt) AS updated_dt,
      fct.created_by AS created_by,
      fct.updated_by AS updated_by,
      fct.source_system_cd AS source_system_cd
FROM fct_sales_beer_direct fct
LEFT JOIN dim_date d_date
       ON fct.invoice_date_sk = d_date.date_sk
WHERE d_date.fisc_year_num >= (
          SELECT TOP 1 fisc_year_num - 2
          FROM dim_date
          WHERE greg_date = CAST(CONVERT(DATETIME, CONVERT(DATETIMEOFFSET, GETDATE()) AT TIME ZONE 'AUS Eastern Standard Time') AS DATE)
          ORDER BY greg_date DESC
)