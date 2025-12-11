{{
    config(
        materialized = 'table'
    )
}}

WITH taxregistration AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'taxregistration')}}
),
taxregistrationtype AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'taxregistrationtype')}}
),
custtable AS
(
    SELECT *
    FROM {{ source('lh_sc_d365', 'custtable')}}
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
),
dirpartylocation AS
(
    SELECT *
    FROM {{ source('lh_sc_d365', 'dirpartylocation')}}
)
SELECT 
    {{ generate_hash_key([
            'ct.accountnum ',
            'miks.met_businesspillar',
            'tr.dirpartylocation',
            'tr.taxregistrationtypeapplicabilityrule',
            'tr.validfrom',
            'tr.validto'
        ]) }}                                   AS customer_reg_entity_sk,
       ct.accountnum                            AS customer_cd,
       miks.met_businesspillar                  AS bus_pillar_cd,
       tr.registrationnumber                    AS registration_id,
       tr.taxregistrationtypeapplicabilityrule  AS id_type,               -- (PDM - Tax Registration Type)
       tr.description                           AS entity_name,           -- (PDM - Tax Registration Entity Name)
       tr.section                               AS id_business_structure, -- (PDM - Tax Registration Business Structure)
       tr.metverifieddate                       AS id_verified_date,      -- (PDM - Tax Registration Verified Date)
       tr.metstatus                             AS id_status,             -- (PDM - Tax Registration Status)
       tr.dirpartylocation                      AS dir_party_location,
       tr.validfrom                             AS valid_from,
       tr.validto                               AS valid_to,
       trt.taxregstrationtype                   AS registration_type,
       -- Audit Fields
       GREATEST(
         COALESCE(ct.sinkmodifiedon, TIMESTAMP('1900-01-01')),
         COALESCE(mct.sinkmodifiedon, TIMESTAMP('1900-01-01')),
         COALESCE(miks.sinkmodifiedon, TIMESTAMP('1900-01-01')),  
         COALESCE(dpl.sinkmodifiedon, TIMESTAMP('1900-01-01')),              
         COALESCE(tr.sinkmodifiedon, TIMESTAMP('1900-01-01'))        
        )                                           AS sink_modified_on,
        CURRENT_TIMESTAMP()                         AS created_dt,
        CURRENT_TIMESTAMP()                         AS updated_dt,
        {{ var('platform_created_by_default')}}     AS created_by,
        {{ var('platform_created_by_default') }}    AS updated_by,
        {{ var('source_system_cd_d365') }}          AS source_system_cd,
        (COALESCE(ct.isdelete, false) OR COALESCE(tr.isdelete, false)
        OR COALESCE(mct.isdelete, false) OR COALESCE(miks.isdelete, false)
        OR COALESCE(dpl.isdelete, false) )          AS is_deleted
  FROM custtable ct
  JOIN metcusttable mct
    ON ct.accountnum = mct.accountnum
   AND ct.dataareaid = mct.dataareaid 
  JOIN met_industrykeysetup miks
    ON miks.met_industrykey= mct.industrykey
   AND miks.met_companyname=mct.dataareaid
  JOIN dirpartylocation dpl
    ON ct.party = dpl.party
   AND dpl.isprimary=1
  JOIN taxregistration  tr
    ON dpl.recid = tr.dirpartylocation
   --AND ct.dataareaid = tr.dataareaid         -- Data issue
  LEFT JOIN taxregistrationtype trt
    ON tr.taxregistrationtypeapplicabilityrule = trt.recid
 WHERE ct.dataareaid in ('1000','2000')
   AND  COALESCE(ct.accountnum, '') <> ''          -- exclude records with null/empty customer_cd
   AND COALESCE(miks.met_businesspillar, '') <> '' -- exclude records with null/empty bus_pillar_cd
    