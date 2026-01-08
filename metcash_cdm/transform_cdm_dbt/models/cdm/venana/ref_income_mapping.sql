{{
    config(
        materialized='table'
    )
}}

SELECT
    INCOME_GROUP AS income_group,
    TERMS_CONSTRUCT AS terms_construct,
    TERMS_DESCRIPTION AS terms_description,
    SOURCE_SYSTEM AS source_system,
    SYSTEM_CODE AS system_code,
    PL_LINE AS pl_line,
    SAP_GL AS sap_gl,
    PE_GL AS pe_gl,
    BS_OR_PL AS bs_or_pl,
    REPORT_GROUP AS report_group,
    REPORT_INDEX AS report_index,
    DISCOUNT_TYPE AS discount_type,
    SUMMARY_GROUP AS summary_group,
    MIR_INCOME_TYPE AS mir_income_type,
    MIR_INCOME_STREAM_SUBTYPE AS mir_income_stream_subtype,
    MIR_CODE_DESCRIPTION AS mir_code_description,
    CREATED_DT AS created_dt,
    CREATED_BY AS created_by,
    UPDATED_DT AS updated_dt,
    UPDATED_BY AS updated_by
FROM {{ source('lh_cdm_stg', 'MAN_INCOME_MAPPING') }}