{{
    config(
        materialized='table',
        alias = 'ref_category_split',
        pre_hook = [
            '{{ handle_unknown_dimension(
             "`lh_cdm_cmn`.`dim_vendor`",
             id_column="vendor_sk",
             id_value=-1,
             columns_list=["supplier_nm", "created_dt", "updated_dt"],
             values_list=["\'unknown\'", "current_timestamp()", "current_timestamp()"]    
            ) }}'

        ]
    )
}}

/* The source contains duplicate records that are valid. Adding a row number to each record to allow for differentiation. */
WITH hana_ref_category_split AS (
    SELECT ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS row_num, * FROM {{ source('lh_cdm_stg', 'HANA_REF_CATEGORY_SPLIT') }}
),

dim_vendor AS (
    SELECT ROW_NUMBER() OVER (PARTITION BY SUBSTRING(supplier_cd, 3) ORDER BY updated_dt DESC) AS row_num, * FROM {{ ref('dim_vendor') }}
    WHERE active_flag = 'Y'
)

SELECT
    hrcs.row_num AS row_num,
    COALESCE(dv.vendor_sk, -1) AS vendor_sk,
    hrcs.VENDOR_NO AS vendor_no,
    hrcs.CATEGORY_MANAGER_CD AS category_manager_cd,
    hrcs.CATEGORY_MANAGER_TYPE AS category_manager_type, 
    hrcs.CATEGORY_SPLIT_PERCENTAGE AS category_split_percentage,
    hrcs.VENDOR_TYPE AS vendor_type
FROM hana_ref_category_split as hrcs
LEFT JOIN dim_vendor AS dv
    ON SUBSTRING(dv.supplier_cd, 3) = SUBSTRING(hrcs.VENDOR_NO, 3)
    AND dv.row_num = 1 --any vendor will suffice for this model