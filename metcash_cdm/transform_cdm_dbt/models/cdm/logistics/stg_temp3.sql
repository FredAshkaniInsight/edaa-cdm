{{
    config(
        materialized = 'table'
    )
}}

WITH base AS (
    SELECT
        C.DATE_SK                                                                               AS date_sk,
        C.BRANCH_SK                                                                             AS branch_sk,
        C.CHECKLIST_SK                                                                          AS checklist_sk,
        C.EMPLOYEE_SK                                                                           AS employee_sk,
        C.SUPPLIER_SK                                                                           AS supplier_sk,
        C.APPOINTMENT_NUM                                                                       AS appointment_num,
        C.PO_NUM                                                                                AS po_num,
        C.LINE_SEQ_NUM                                                                          AS line_seq_num,
        C.UPC_CD                                                                                AS upc_cd,
        C.SSCC_CD                                                                               AS sscc_cd,
        C.FREE_TXT                                                                              AS free_txt,
        C.UDF1                                                                                  AS udf1, 
        C.UDF2                                                                                  AS udf2, 
        C.UDF3                                                                                  AS udf3, 
        C.UDF4                                                                                  AS udf4, 
        C.UDF5                                                                                  AS udf5, 
        C.UDF6                                                                                  AS udf6, 
        C.UDF7                                                                                  AS udf7,
        CASE 
            WHEN (C.UDF8 IS NOT NULL) AND (C.CHECKLIST_SK NOT IN (71,74,76,81)) THEN 1 
            ELSE 0 
        END                                                                                     AS compliance_check,
        CASE 
            WHEN (C.UDF8 IS NOT NULL) AND (C.CHECKLIST_SK     IN (71,74,76,81)) THEN 1 
            ELSE 0 
        END                                                                                     AS accept_reject_check,
        CASE 
            WHEN (C.UDF8 IS NULL) THEN 1 
            ELSE 0 
        END                                                                                     AS reading_check,
        CASE 
            WHEN (C.UDF8 IS NOT NULL) AND (C.CHECKLIST_SK IN (29,30,70,75,79,82)) THEN 1 
            ELSE 0 
        END                                                                                     AS truck_check,
        CASE 
            WHEN (C.UDF8 = 'Y') AND (C.CHECKLIST_SK IN (29,30,70,75,79,82))       THEN 1 
            ELSE 0 
        END                                                                                     AS truck_check_fail,
        CASE 
            WHEN (C.UDF8 IS NOT NULL) AND (C.CHECKLIST_SK NOT IN (29,30,70,75,79,82,71,74,76,81)) THEN 1 
            ELSE 0 
        END                                                                                     AS non_truck_check,
        CASE 
            WHEN (C.UDF8 = 'Y')      AND (C.CHECKLIST_SK NOT IN (29,30,70,75,79,82,71,74,76,81)) THEN 1 
            ELSE 0 
        END                                                                                     AS non_truck_check_fail,
        CASE 
            WHEN (C.CHECKLIST_SK = 81) AND (C.UDF8='Y') THEN 1 
            ELSE 0 
        END                                                                                     AS gis1_full_load_rej,
        CASE 
            WHEN (C.CHECKLIST_SK = 74) AND (C.UDF8='Y') THEN 1 
            ELSE 0 
        END                                                                                     AS gis2_sel_prod_rej,
        CASE 
            WHEN (C.CHECKLIST_SK = 76) AND (C.UDF8='Y') THEN 1 
            ELSE 0 
        END                                                                                     AS gis3_export_rej,
        CASE 
            WHEN (C.CHECKLIST_SK = 71) AND (C.UDF8='Y') THEN 1 
            ELSE 0 
        END                                                                                     AS gis4_sel_prod_qrnd,
        CASE 
            WHEN (C.CHECKLIST_SK = 30) AND (C.UDF8='Y') THEN 1 
            ELSE 0 
        END                                                                                     AS pal12_damaged,
        CASE 
            WHEN (C.CHECKLIST_SK = 29) AND (C.UDF8='Y') THEN 1 
            ELSE 0 
        END                                                                                     AS pal14_load_stability,
        CASE 
            WHEN (C.CHECKLIST_SK = 75) AND (C.UDF8='Y') THEN 1 
            ELSE 0 
        END                                                                                     AS qlty1_short_shlflif,
        CASE 
            WHEN (C.CHECKLIST_SK = 70) AND (C.UDF8='Y') THEN 1 
            ELSE 0 
        END                                                                                     AS veh16_dirty_odour,
        CASE 
            WHEN (C.CHECKLIST_SK = 82) AND (C.UDF8='Y') THEN 1 
            ELSE 0 
        END                                                                                     AS veh17_pest_evidence,
        CASE 
            WHEN (C.CHECKLIST_SK = 79) AND (C.UDF8='Y') THEN 1 
            ELSE 0 
        END                                                                                     AS veh18_chemical_spoil
    FROM {{ source('lh_cdm_stg','HANA_FCT_RECEIPT_COMPLIANCE') }} C
    INNER JOIN {{ source('lh_cdm_stg','HANA_DIM_CHECKLIST') }} CKL
        ON C.CHECKLIST_SK = CKL.CHECKLIST_SK
),
dedup AS (
    SELECT
        b.*,
        ROW_NUMBER() OVER (
            PARTITION BY
                DATE_SK,
                BRANCH_SK,
                CHECKLIST_SK,
                EMPLOYEE_SK,
                SUPPLIER_SK,
                APPOINTMENT_NUM,
                PO_NUM
            ORDER BY
                CAST(b.LINE_SEQ_NUM AS INT) DESC
        ) AS rn 
    FROM base b
)
SELECT *
FROM dedup
WHERE rn = 1;


