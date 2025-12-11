{{
    config(
        materialized='incremental',
        unique_key= ['customer_recurring_fee_sk'],
        incremental_strategy='merge',
        merge_exclude_columns=['created_dt', 'created_by']
    )
}}
WITH dim_customer AS (
    SELECT *
    FROM {{ ref('dim_customer') }}
    WHERE active_flag = 'Y'
),
dim_customer_recurring_fee_d365 AS (
    SELECT
        *       
    from {{ ref('dim_customer_recurring_fee_d365') }} 
),
final AS(
SELECT
       r.customer_recurring_fee_sk,
       COALESCE(c.customer_sk, -1) AS customer_sk,  -- Surrogate Key from dim_customer
       r.customer_cd,
       r.bus_pillar_cd, 
       r.fee_code,                          -- (PDM - Fee Code)
       r.fee_code_description,              -- (PDM - Fee Code Description)
       r.acc_number_misc_billing,           -- (PDM - Account Number Misc Billiing)
       r.sub_acc_number_misc_billing,       -- (PDM - Sub-Account Number Misc Billiing)
       r.minor_sub_acc_number_misc_billing, -- (PDM - Minor Sub-Account Number Misc Billing)
       r.fee_amount,                        -- (PDM - Fee Amount)
       -- Audit Fields
       r.sink_modified_on,
       r.created_dt,
       r.updated_dt,
       r.created_by,
       r.updated_by,
       r.source_system_cd,
       r.is_deleted
  FROM dim_customer_recurring_fee_d365 r
  LEFT JOIN dim_customer c
    ON r.customer_cd = c.customer_cd
   AND r.bus_pillar_cd = c.bus_pillar_cd
    )
SELECT *
  FROM final
WHERE sink_modified_on >= COALESCE((SELECT DATE_SUB(MAX(sink_modified_on), 1) FROM {{ this }}), '1900-01-01')