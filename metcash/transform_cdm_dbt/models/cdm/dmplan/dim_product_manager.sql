{{
    config(
        materialized = 'table',
    )
}}


SELECT
    PRODUCT_MANAGER_SK                                      AS PRODUCT_MANAGER_SK,
    PRODUCT_MANAGER_GROUP_CD                                AS PRODUCT_MANAGER_GROUP_CD,
    PRODUCT_MANAGER_CD                                      AS PRODUCT_MANAGER_CD,
    PRODUCT_MANAGER_NM                                      AS PRODUCT_MANAGER_NM,
    HEAD_OF_MERCHANDISE_CD                                  AS HEAD_OF_MERCHANDISE_CD,
    HEAD_OF_MERCHANDISE_NM                                  AS HEAD_OF_MERCHANDISE_NM,
    GENERAL_MANAGER_CD                                      AS GENERAL_MANAGER_CD,
    GENERAL_MANAGER_NM                                      AS GENERAL_MANAGER_NM,
    MANAGER_TYP                                             AS MANAGER_TYP,
    EXTRACT_DAY_NUM                                         AS EXTRACT_DAY_NUM,
    CREATED_BATCH_NO                                        AS CREATED_BATCH_NO,
    UPDATED_BATCH_NO                                        AS UPDATED_BATCH_NO,
    CREATED_DT                                              AS CREATED_DT,
    UPLOADED_DT                                             AS UPLOADED_DT,
    CREATED_BY                                              AS CREATED_BY,
    UPLOADED_BY                                             AS UPLOADED_BY,

FROM {{ source('lh_cdm_stg', 'HANA_DIM_PRODUCT_MANAGER')}}  
