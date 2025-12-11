{{
    config(
        materialized='incremental',
        unique_key= ['customer_logistics_route_sk'],
        incremental_strategy='merge',
        merge_exclude_columns=['created_dt', 'created_by']
    )
}}
WITH dim_customer AS (
    SELECT *
    FROM {{ ref('dim_customer') }}
    WHERE active_flag = 'Y'
),
dim_customer_logistics_route_d365 AS (
    SELECT
        *       
    from {{ ref('dim_customer_logistics_route_d365') }} 
),
final AS(
SELECT
       l.customer_logistics_route_sk,
       COALESCE(c.customer_sk, -1)    AS customer_sk,  
       l.customer_cd,
       l.bus_pillar_cd, 
       l.carrier_id,                                                                      -- (PDM - Carrier ID)
       l.special_instructions,                                                            -- (PDM - Special Instructions)
       l.route_number_mon,                                                                -- (PDM - Route Numbers Mon)
       l.route_number_tue,                                                                -- (PDM - Route Numbers Tue)
       l.route_number_wed,                                                                -- (PDM - Route Numbers Wed)
       l.route_number_thu,                                                                -- (PDM - Route Numbers Thu)
       l.route_number_fri,                                                                -- (PDM - Route Numbers Fri)
       l.route_number_sat,                                                                -- (PDM - Route Numbers Sat)
       l.route_number_sun,
       -- Audit Fields
       l.sink_modified_on,
       l.created_dt,
       l.updated_dt,
       l.created_by,
       l.updated_by,
       l.source_system_cd,
       l.is_deleted
  FROM dim_customer_logistics_route_d365 l
  LEFT JOIN dim_customer c
    ON l.customer_cd = c.customer_cd
   AND l.bus_pillar_cd = c.bus_pillar_cd
    )
SELECT *
  FROM final
WHERE sink_modified_on >= COALESCE((SELECT DATE_SUB(MAX(sink_modified_on), 1) FROM {{ this }}), '1900-01-01')