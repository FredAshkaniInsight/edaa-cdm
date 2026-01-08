{{
    config(
        materialized='table'
    )
}}

SELECT
    CATEGORY AS category,
    PRODUCT_CD AS product_cd,
    TYPE_OF_PRODUCT AS type_of_product,
    PRODUCT_DESC AS product_desc,
    MANUFACTURER AS manufacturer,
    PACKSIZE AS packsize,
    STICKS AS sticks,
    SRC_FILE_NM AS src_file_nm,
    CREATED_DT AS created_dt,
    CREATED_BY as created_by
FROM {{ source('lh_cdm_stg', 'MAN_STICKS_RETAIL_MAPPING') }}