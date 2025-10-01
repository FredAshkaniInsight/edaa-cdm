{{
    config(
        materialized = 'table'
    )
}}

-- row granularity from operational event
WITH source_keys AS (
    SELECT 
        date_format(RECEIPT_DT, 'yyyyMMdd')                             AS date_sk,
        BRANCH_SK                                                       AS branch_sk,
        SUPPLIER_SK                                                     AS supplier_sk,
        APPOINTMENT_NUM                                                 AS appointment_num,
        PURCHASE_ORDER_NUM                                              AS po_num,
        NULL                                                            AS upc_cd,
        NULL                                                            AS sscc_cd,
        NULL                                                            AS free_txt,
        NULL                                                            AS udf1,
        NULL                                                            AS udf2,
        NULL                                                            AS udf3,
        NULL                                                            AS udf4,
        NULL                                                            AS udf5,
        NULL                                                            AS udf6,
        NULL                                                            AS udf7,
        NULL                                                            AS udf8
    FROM {{ source('lh_cdm_stg','HANA_FCT_OPERATIONAL_EVENT') }}
    GROUP BY
        RECEIPT_DT,
        BRANCH_SK,
        SUPPLIER_SK,
        APPOINTMENT_NUM,
        PURCHASE_ORDER_NUM
),
-- rows that match
lgis_matched AS (
    SELECT
        sk.date_sk,
        sk.branch_sk,
        sk.supplier_sk,
        sk.appointment_num,
        sk.po_num,
        t4.employee_sk,
        t4.upc_cd,
        t4.sscc_cd,
        t4.free_txt,
        t4.udf1,
        t4.udf2,
        t4.udf3,
        t4.udf4,
        t4.udf5,
        t4.udf6,
        t4.udf7
    FROM source_keys sk
    JOIN {{ ref('stg_temp4') }} t4 
        ON sk.branch_sk = t4.branch_sk
        AND sk.appointment_num = t4.appointment_num
        AND sk.date_sk = t4.date_sk
        AND sk.supplier_sk = t4.supplier_sk
        AND sk.po_num = t4.po_num
)
SELECT 
    sks.date_sk                                                     AS date_sk,
    sks.branch_sk                                                   AS branch_sk,
    sks.supplier_sk                                                 AS supplier_sk,
    sks.appointment_num                                             AS appointment_num,
    sks.po_num                                                      AS po_num,
    lg.employee_sk                                                  AS employee_sk,
    COALESCE(lg.upc_cd, sks.upc_cd)                                 AS upc_cd,
    COALESCE(lg.sscc_cd, sks.sscc_cd)                               AS sscc_cd,
    COALESCE(lg.free_txt, sks.free_txt)                             AS free_txt,
    COALESCE(lg.udf1, sks.udf1)                                     AS udf1,
    COALESCE(lg.udf2, sks.udf2)                                     AS udf2,
    COALESCE(lg.udf3, sks.udf3)                                     AS udf3,
    COALESCE(lg.udf4, sks.udf4)                                     AS udf4,
    COALESCE(lg.udf5, sks.udf5)                                     AS udf5,
    COALESCE(lg.udf6, sks.udf6)                                     AS udf6,
    COALESCE(lg.udf7, sks.udf7)                                     AS udf7
FROM source_keys AS sks
JOIN lgis_matched AS lg
    ON sks.date_sk = lg.date_sk
    AND sks.branch_sk = lg.branch_sk
    AND sks.supplier_sk = lg.supplier_sk
    AND sks.appointment_num = lg.appointment_num
    AND sks.po_num = lg.po_num