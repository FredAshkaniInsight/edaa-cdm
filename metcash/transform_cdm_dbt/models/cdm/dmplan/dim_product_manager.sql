{{
    config(
        materialized = 'table',
    )
}}


SELECT
    PRODUCT_MANAGER_SK                                      AS product_manager_sk,
    PRODUCT_MANAGER_GROUP_CD                                AS product_manager_group_cd,
    PRODUCT_MANAGER_CD                                      AS product_manager_cd,
    PRODUCT_MANAGER_NM                                      AS product_manager_nm,
    HEAD_OF_MERCHANDISE_CD                                  AS head_of_merchandise_cd,
    HEAD_OF_MERCHANDISE_NM                                  AS head_of_merchandise_nm,
    GENERAL_MANAGER_CD                                      AS general_manager_cd,
    GENERAL_MANAGER_NM                                      AS general_manager_nm,
    MANAGER_TYP                                             AS manager_typ,
    EXTRACT_DAY_NUM                                         AS extract_day_num,
    CREATED_BATCH_NO                                        AS created_batch_no,
    UPDATED_BATCH_NO                                        AS updated_batch_no,
    CREATED_DT                                              AS creted_dt,
    UPLOADED_DT                                             AS uploaded_dt,
    CREATED_BY                                              AS created_by,
    UPLOADED_BY                                             AS uploaded_by

FROM {{ source('lh_cdm_stg', 'HANA_DIM_PRODUCT_MANAGER')}}  
