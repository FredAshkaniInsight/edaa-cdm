{{
    config(
        materialized = 'table'
    )
}}

SELECT
    DATE_SK                                         AS date_sk,
    BRANCH_SK                                       AS branch_sk,
    SUPPLIER_SK                                     AS supplier_sk,
    CHECKLIST_SK                                    AS checklist_sk,
    EMPLOYEE_SK                                     AS employee_sk,
    APPOINTMENT_NUM                                 AS appointment_num,
    PO_NUM                                          AS po_num,
    UPC_CD                                          AS upc_cd,
    SSCC_CD                                         AS sscc_cd,
    FREE_TXT                                        AS free_txt,
    UDF1                                            AS udf1, 
    UDF2                                            AS udf2, 
    UDF3                                            AS udf3,
    UDF4                                            AS udf4, 
    UDF5                                            AS udf5, 
    UDF6                                            AS udf6, 
    UDF7                                            AS udf7

FROM {{ ref('stg_temp3') }}
WHERE 
    udf1 IS NOT NULL 
    AND checklist_sk = 83