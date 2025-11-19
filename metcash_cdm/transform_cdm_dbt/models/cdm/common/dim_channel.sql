{{
    config(
        materialized = 'table'
    )
}}

WITH HANA_DIM_CHANNEL AS (
    SELECT *
    FROM {{ source('lh_cdm_stg', 'HANA_DIM_CHANNEL')}}
)
SELECT
    CHANNEL_CD AS channel_cd,
    CHANNEL_TYPE_CD AS channel_type_cd,
    CHAIN_CD AS chain_cd,
    SUPPLIER_CD AS supplier_cd,
    MAP_INFO_STYLE AS map_info_style,
    CHANNEL_REF_NUM AS channel_ref_num,
    CHANNEL_REF_STORE_COUNT AS channel_ref_store_count,
    CHANNEL_REPORT_GRP_CD AS channel_report_grp_cd,
    METCASH_IND AS metcash_ind,
    CREATED_BATCH_NO AS created_batch_no,
    UPDATED_BATCH_NO AS updated_batch_no,
    CREATED_DT AS created_dt,
    UPDATED_DT AS updated_dt,
    CREATED_BY AS created_by,
    UPDATED_BY AS updated_by,
    SOURCE_SYSTEM AS source_system,
    IRI_IND AS iri_ind
FROM HANA_DIM_CHANNEL