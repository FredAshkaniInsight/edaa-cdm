{{
    config(
        materialized = 'table',
    )
}}


SELECT
    REF_SK                           AS REF_SK,
    MSC_SECTION_CD                   AS MSC_SECTION_CD,
    MSC_CATEGORY_CD                  AS MSC_CATEGORY_CD,
    Portfolio                        AS Portfolio,
    CreatedDT                        AS CreatedDT



FROM {{ source('lh_cdm_stg', 'BY_PortfolioMapping')}}  
