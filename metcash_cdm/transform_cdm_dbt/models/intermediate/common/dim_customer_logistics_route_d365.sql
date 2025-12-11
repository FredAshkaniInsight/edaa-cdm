{{
    config(
        materialized = 'table'
    )
}}
WITH 
custtable AS
(
    SELECT *
    FROM {{ source('lh_sc_d365', 'custtable')}}
),
dirpartytable AS
(
    SELECT *
    FROM {{ source('lh_sc_d365', 'dirpartytable')}}
),
met_warehousecarriercustomer AS (
    SELECT
        mwcc.*,
        ROW_NUMBER() OVER (
            PARTITION BY mwcc.met_customername, mwcc.met_warehousecarriername
            ORDER BY mwcc.modifiedon desc 
        ) AS rn
    FROM {{ source('lh_sc_d365', 'met_warehousecarriercustomer')}} mwcc
),
met_routestop AS (
    SELECT
        mrs.*,
        ROW_NUMBER() OVER (
            PARTITION BY mrs.met_customername
            ORDER BY mrs.modifiedon desc   
        ) AS rn
    FROM {{ source('lh_sc_d365', 'met_routestop')}} mrs
),
metcusttable AS
(
    SELECT *
    FROM {{ source('lh_sc_d365', 'metcusttable')}}
),
met_industrykeysetup AS
(
    SELECT *
    FROM {{ source('lh_sc_d365', 'met_industrykeysetup')}}
)
SELECT 
    {{ generate_hash_key([
            'ct.accountnum',
            'miks.met_businesspillar',
            'mwcc.met_warehousecarriername'
        ]) }}                                                        AS customer_logistics_route_sk,
    ct.accountnum                                                    AS customer_cd,
    miks.met_businesspillar                                          AS bus_pillar_cd, 
    mwcc.met_warehousecarriername                                    AS carrier_id,            -- (PDM - Carrier ID)
    mwcc.met_customerinstructions                                    AS special_instructions,  -- (PDM - Special Instructions)
    CASE WHEN mrs.met_transmitday = '1' THEN mrs.met_transmitday END AS route_number_mon, -- (PDM - Route Numbers Mon)
    CASE WHEN mrs.met_transmitday = '2' THEN mrs.met_transmitday END AS route_number_tue, -- (PDM - Route Numbers Tue)
    CASE WHEN mrs.met_transmitday = '3' THEN mrs.met_transmitday END AS route_number_wed, -- (PDM - Route Numbers Wed)
    CASE WHEN mrs.met_transmitday = '4' THEN mrs.met_transmitday END AS route_number_thu, -- (PDM - Route Numbers Thu)
    CASE WHEN mrs.met_transmitday = '5' THEN mrs.met_transmitday END AS route_number_fri, -- (PDM - Route Numbers Fri)
    CASE WHEN mrs.met_transmitday = '6' THEN mrs.met_transmitday END AS route_number_sat, -- (PDM - Route Numbers Sat)
    CASE WHEN mrs.met_transmitday = '7' THEN mrs.met_transmitday END AS route_number_sun, -- (PDM - Route Numbers Sun)
    -- Audit Fields
    GREATEST(
         COALESCE(ct.sinkmodifiedon, TIMESTAMP('1900-01-01')),
         COALESCE(dpt.sinkmodifiedon, TIMESTAMP('1900-01-01')),
         COALESCE(mwcc.sinkmodifiedon, TIMESTAMP('1900-01-01')),  
         COALESCE(mct.sinkmodifiedon, TIMESTAMP('1900-01-01')),              
         COALESCE(miks.sinkmodifiedon, TIMESTAMP('1900-01-01'))        
    )                                                                AS sink_modified_on,
    CURRENT_TIMESTAMP()                                              AS created_dt,
    CURRENT_TIMESTAMP()                                              AS updated_dt,
    {{ var('platform_created_by_default')}}                          AS created_by,
    {{ var('platform_created_by_default') }}                         AS updated_by,
    {{ var('source_system_cd_d365') }}                               AS source_system_cd,
    (COALESCE(ct.isdelete, false) OR COALESCE(dpt.isdelete, false)
    OR COALESCE(mwcc.isdelete, false) OR COALESCE(mct.isdelete, false)
    OR COALESCE(miks.isdelete, false) )                              AS is_deleted
FROM custtable ct
JOIN dirpartytable dpt 
  ON ct.party = dpt.recid
JOIN met_warehousecarriercustomer mwcc
  ON mwcc.met_customername = dpt.name AND mwcc.rn = 1
JOIN metcusttable mct
  ON ct.accountnum = mct.accountnum AND ct.dataareaid = mct.dataareaid 
JOIN met_industrykeysetup miks 
  ON miks.met_industrykey = mct.industrykey AND miks.met_companyname = mct.dataareaid
LEFT JOIN met_routestop mrs 
  ON mrs.met_customername = dpt.name AND mrs.rn = 1
WHERE ct.dataareaid IN ('1000','2000')