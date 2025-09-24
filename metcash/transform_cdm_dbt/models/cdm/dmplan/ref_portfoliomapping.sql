{{
    config(
        materialized = 'table',
    )
}}


SELECT
    REF_SK                           AS ref_sk,
    MSC_SECTION_CD                   AS msc_section_cd,
    MSC_CATEGORY_CD                  AS msc_category_cd,
    Portfolio                        AS portfolio,
    CreatedDT                        AS createddt



FROM {{ source('lh_cdm_stg', 'BY_PortfolioMapping')}}  
