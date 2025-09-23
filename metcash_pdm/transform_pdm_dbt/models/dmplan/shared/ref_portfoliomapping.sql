SELECT
    ref_sk                           AS REF_SK,
    msc_section_cd                   AS MSC_SECTION_CD,
    msc_category_cd                  AS MSC_CATEGORY_CD,
    portfolio                        AS Portfolio,
    createddt                        AS CreatedDT



FROM {{ source('lh_cdm_dmplan', 'ref_portfoliomapping')}}  
