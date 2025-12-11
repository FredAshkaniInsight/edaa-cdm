{{
    config(
        materialized='incremental',
        unique_key= ['customer_reg_entity_sk'],
        incremental_strategy='merge',
        merge_exclude_columns=['created_dt', 'created_by']
    )
}}
WITH dim_customer AS (
    SELECT *
    FROM {{ ref('dim_customer') }}
    WHERE active_flag = 'Y'
),
dim_customer_registered_entity_d365 AS (
    SELECT
        *       
    from {{ ref('dim_customer_registered_entity_d365') }} 
),
final AS(
SELECT
       e.customer_reg_entity_sk,
       COALESCE(c.customer_sk, -1)        AS customer_sk,  
       e.registration_id,
       e.id_type,                                
       e.entity_name,                             
       e.id_business_structure,                   
       e.id_verified_date,                        
       e.id_status,    
       e.dir_party_location,
       e.valid_from,
       e.valid_to,
       e.registration_type,
       -- Audit Fields
       e.sink_modified_on,
       e.created_dt,
       e.updated_dt,
       e.created_by,
       e.updated_by,
       e.source_system_cd,
       e.is_deleted
  FROM dim_customer_registered_entity_d365 e
  LEFT JOIN dim_customer c
    ON e.customer_cd = c.customer_cd
   AND e.bus_pillar_cd = c.bus_pillar_cd
    )
SELECT *
  FROM final
WHERE sink_modified_on >= COALESCE((SELECT DATE_SUB(MAX(sink_modified_on), 1) FROM {{ this }}), '1900-01-01')
