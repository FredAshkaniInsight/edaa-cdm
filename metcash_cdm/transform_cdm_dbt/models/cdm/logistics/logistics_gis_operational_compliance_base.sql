{{
    config(
        materialized = 'table'
    )
}}
--- whole query is port of 'dbo.CTAS_LOGISTICS_GIS_SNAPSHOT_DAILY' stored proc from Synapse
--- dbt model is tagged as "modelling_table" as this was required for easy identification at a later date

---------- TEMP3 ----------

WITH base AS (
    SELECT
        C.date_sk                                                                               AS date_sk,
        C.branch_sk                                                                             AS branch_sk,
        C.checklist_sk                                                                          AS checklist_sk,
        C.employee_sk                                                                           AS employee_sk,
        C.supplier_sk                                                                           AS supplier_sk,
        C.appointment_num                                                                       AS appointment_num,
        C.po_num                                                                                AS po_num,
        C.line_seq_num                                                                          AS line_seq_num,
        C.upc_cd                                                                                AS upc_cd,
        C.sscc_cd                                                                               AS sscc_cd,
        C.free_txt                                                                              AS free_txt,
        C.udf1                                                                                  AS udf1, 
        C.udf2                                                                                  AS udf2, 
        C.udf3                                                                                  AS udf3, 
        C.udf4                                                                                  AS udf4, 
        C.udf5                                                                                  AS udf5, 
        C.udf6                                                                                  AS udf6, 
        C.udf7                                                                                  AS udf7,
        CASE 
            WHEN (C.udf8 IS NOT NULL) AND (C.checklist_sk NOT IN (71,74,76,81)) THEN 1 
            ELSE 0 
        END                                                                                     AS compliance_check,
        CASE 
            WHEN (C.udf8 IS NOT NULL) AND (C.checklist_sk     IN (71,74,76,81)) THEN 1 
            ELSE 0 
        END                                                                                     AS accept_reject_check,
        CASE 
            WHEN (C.udf8 IS NULL) THEN 1 
            ELSE 0 
        END                                                                                     AS reading_check,
        CASE 
            WHEN (C.udf8 IS NOT NULL) AND (C.checklist_sk IN (29,30,70,75,79,82)) THEN 1 
            ELSE 0 
        END                                                                                     AS truck_check,
        CASE 
            WHEN (C.udf8 = 'Y') AND (C.checklist_sk IN (29,30,70,75,79,82))       THEN 1 
            ELSE 0 
        END                                                                                     AS truck_check_fail,
        CASE 
            WHEN (C.udf8 IS NOT NULL) AND (C.checklist_sk NOT IN (29,30,70,75,79,82,71,74,76,81)) THEN 1 
            ELSE 0 
        END                                                                                     AS non_truck_check,
        CASE 
            WHEN (C.udf8 = 'Y')      AND (C.checklist_sk NOT IN (29,30,70,75,79,82,71,74,76,81)) THEN 1 
            ELSE 0 
        END                                                                                     AS non_truck_check_fail,
        CASE 
            WHEN (C.checklist_sk = 81) AND (C.udf8='Y') THEN 1 
            ELSE 0 
        END                                                                                     AS gis1_full_load_rej,
        CASE 
            WHEN (C.checklist_sk = 74) AND (C.udf8='Y') THEN 1 
            ELSE 0 
        END                                                                                     AS gis2_sel_prod_rej,
        CASE 
            WHEN (C.checklist_sk = 76) AND (C.udf8='Y') THEN 1 
            ELSE 0 
        END                                                                                     AS gis3_export_rej,
        CASE 
            WHEN (C.checklist_sk = 71) AND (C.udf8='Y') THEN 1 
            ELSE 0 
        END                                                                                     AS gis4_sel_prod_qrnd,
        CASE 
            WHEN (C.checklist_sk = 30) AND (C.udf8='Y') THEN 1 
            ELSE 0 
        END                                                                                     AS pal12_damaged,
        CASE 
            WHEN (C.checklist_sk = 29) AND (C.udf8='Y') THEN 1 
            ELSE 0 
        END                                                                                     AS pal14_load_stability,
        CASE 
            WHEN (C.checklist_sk = 75) AND (C.udf8='Y') THEN 1 
            ELSE 0 
        END                                                                                     AS qlty1_short_shlflif,
        CASE 
            WHEN (C.checklist_sk = 70) AND (C.udf8='Y') THEN 1 
            ELSE 0 
        END                                                                                     AS veh16_dirty_odour,
        CASE 
            WHEN (C.checklist_sk = 82) AND (C.udf8='Y') THEN 1 
            ELSE 0 
        END                                                                                     AS veh17_pest_evidence,
        CASE 
            WHEN (C.checklist_sk = 79) AND (C.udf8='Y') THEN 1 
            ELSE 0 
        END                                                                                     AS veh18_chemical_spoil
    FROM {{ ref('fct_receipt_compliance') }} C
    INNER JOIN {{ ref('dim_checklist') }} CKL
        ON C.checklist_sk = CKL.checklist_sk
),
dedup AS (
    SELECT
        b.*,
        ROW_NUMBER() OVER (
            PARTITION BY
                date_sk,
                branch_sk,
                checklist_sk,
                employee_sk,
                supplier_sk,
                appointment_num,
                po_num
            ORDER BY
                CAST(b.line_seq_num AS INT) DESC
        ) AS rn 
    FROM base b
),
temp3 AS (
    SELECT *
    FROM dedup
    WHERE rn = 1
),



---------- TEMP4 ----------

temp4 AS (
    SELECT
        date_sk                                         AS date_sk,
        branch_sk                                       AS branch_sk,
        supplier_sk                                     AS supplier_sk,
        checklist_sk                                    AS checklist_sk,
        employee_sk                                     AS employee_sk,
        appointment_num                                 AS appointment_num,
        po_num                                          AS po_num,
        upc_cd                                          AS upc_cd,
        sscc_cd                                         AS sscc_cd,
        free_txt                                        AS free_txt,
        udf1                                            AS udf1, 
        udf2                                            AS udf2, 
        udf3                                            AS udf3,
        udf4                                            AS udf4, 
        udf5                                            AS udf5, 
        udf6                                            AS udf6, 
        udf7                                            AS udf7
    FROM temp3
    WHERE 
        udf1 IS NOT NULL 
        AND checklist_sk = 83
),



---------- LOGISTICS_GIS_OPERATIONAL_COMPLIANCE ----------

--- granularity derived from operational_event, mimicking the insert
source_keys AS (
    SELECT 
        date_format(receipt_dt, 'yyyyMMdd')                             AS date_sk,
        branch_sk                                                       AS branch_sk,
        supplier_sk                                                     AS supplier_sk,
        appointment_num                                                 AS appointment_num,
        purchase_order_num                                              AS po_num,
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
    FROM {{ ref('fct_operational_event') }}
    GROUP BY
        receipt_dt,
        branch_sk,
        supplier_sk,
        appointment_num,
        purchase_order_num
),
--- 'update' rows that suffice the join condition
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
    JOIN temp4 t4 
        ON sk.branch_sk = t4.branch_sk
        AND sk.appointment_num = t4.appointment_num
        AND sk.date_sk = t4.date_sk
        AND sk.supplier_sk = t4.supplier_sk
        AND sk.po_num = t4.po_num
),
--- combining the above two steps
lgis AS (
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
)



---------- LOGISTICS_GIS_OPERATIONAL_COMPLIANCE_BASE ----------

SELECT 
    A.date_sk                                                                                       AS date_sk,
    date_format(to_date(A.date_sk, 'yyyyMMdd'), 'dd-MM-yyyy')                                       AS formatted_date_sk,
    A.branch_sk                                                                                     AS branch_sk,
    B.employee_sk                                                                                   AS employee_sk,
    CONCAT(A.branch_sk ,'_',A.appointment_num,'_',A.po_num)                                         AS appointment_branch_po,
    A.supplier_sk                                                                                   AS supplier_sk,
    A.appointment_num                                                                               AS appointment_num,
    A.po_num                                                                                        AS po_num,
    A.upc_cd                                                                                        AS upc_cd,
    A.sscc_cd                                                                                       AS sscc_cd,
    A.free_txt                                                                                      AS free_txt,
    A.udf1                                                                                          AS udf1,
    A.udf2                                                                                          AS udf2,
    A.udf3                                                                                          AS udf3,
    A.udf4                                                                                          AS udf4,
    A.udf5                                                                                          AS udf5,
    A.udf6                                                                                          AS udf6,
    A.udf7                                                                                          AS udf7,
    CASE 
        WHEN A.udf1 IS NOT NULL THEN A.udf1 
        ELSE NULL 
    END                                                                                             AS temp_check_1,
    CASE 
        WHEN A.udf2 IS NOT NULL THEN A.udf2 
        ELSE NULL 
    END                                                                                             AS temp_check_2,
    CASE 
        WHEN A.udf3 IS NOT NULL THEN A.udf3 
        ELSE NULL 
    END                                                                                             AS temp_check_3,
    CASE 
        WHEN A.udf4 IS NOT NULL THEN A.udf4 
        ELSE NULL 
    END                                                                                             AS temp_check_4,
    CASE 
        WHEN A.udf5 IS NOT NULL THEN A.udf5 
        ELSE NULL 
    END                                                                                             AS temp_check_5,
    CASE 
        WHEN A.udf6 IS NOT NULL THEN A.udf6 
        ELSE NULL 
    END                                                                                             AS temp_check_6,
    CASE 
        WHEN A.udf7 IS NOT NULL THEN A.udf7 
        ELSE NULL 
    END                                                                                             AS temp_check_7,
    CASE 
        WHEN MAX(B.accept_reject_check) = '1' THEN 'Y' 
        ELSE 'N' 
    END                                                                                             AS accept_reject_check,
    CASE 
        WHEN MAX(B.reading_check) = '1' THEN 'Y' 
        ELSE 'N' 
    END                                                                                             AS reading_check,
    CASE 
        WHEN MAX(B.truck_check) = '1' THEN 'Y' 
        ELSE 'N' 
    END                                                                                             AS truck_check,
    CASE 
        WHEN MAX(B.truck_check_fail) = '1' THEN 'Y' 
        ELSE 'N' 
    END                                                                                             AS truck_check_fail,
    CASE 
        WHEN MAX(B.non_truck_check) = '1' THEN 'Y' 
        ELSE 'N' 
    END                                                                                             AS non_truck_check,
    CASE 
        WHEN MAX(B.non_truck_check_fail) = '1' THEN 'Y' 
        ELSE 'N' 
    END                                                                                             AS non_truck_check_fail,
    CASE 
        WHEN MAX(B.gis1_full_load_rej) = '1' THEN 'Y' 
        ELSE 'N' 
    END                                                                                             AS gis1_full_load_rej,
    CASE 
        WHEN MAX(B.gis2_sel_prod_rej) = '1' THEN 'Y' 
        ELSE 'N' 
    END                                                                                             AS gis2_sel_prod_rej,
    CASE 
        WHEN MAX(B.gis3_export_rej) = '1' THEN 'Y' 
        ELSE 'N' 
    END                                                                                             AS gis3_export_rej,
    CASE 
        WHEN MAX(B.gis4_sel_prod_qrnd) = '1' THEN 'Y' 
        ELSE 'N' 
    END                                                                                             AS gis4_sel_prod_qrnd,
    CASE 
        WHEN MAX(B.pal12_damaged) = '1' THEN 'Y' 
        ELSE 'N' 
    END                                                                                             AS pal12_damaged,
    CASE 
        WHEN MAX(B.pal14_load_stability) = '1' THEN 'Y' 
        ELSE 'N' 
    END                                                                                             AS pal14_load_stability,
    CASE 
        WHEN MAX(B.qlty1_short_shlflif) = '1' THEN 'Y' 
        ELSE 'N' 
    END                                                                                             AS qlty1_short_shlflif,
    CASE 
        WHEN MAX(B.veh16_dirty_odour) = '1' THEN 'Y' 
        ELSE 'N' 
    END                                                                                             AS veh16_dirty_odour,
    CASE 
        WHEN MAX(B.veh17_pest_evidence) = '1' THEN 'Y' 
        ELSE 'N' 
    END                                                                                             AS veh17_pest_evidence,
    CASE 
        WHEN MAX(B.veh18_chemical_spoil) = '1' THEN 'Y' 
        ELSE 'N' 
    END                                                                                             AS veh18_chemical_spoil,
    CASE 
        WHEN   MAX(B.pal12_damaged) = '1' 
            OR MAX(B.qlty1_short_shlflif)='1' 
            OR MAX(B.veh18_chemical_spoil) = '1' 
            OR MAX(B.veh16_dirty_odour) = '1' 
            OR MAX(B.veh17_pest_evidence) = '1' 
            THEN 'Y' 
        ELSE 'N' 
    END                                                                                             AS haccp_issues


FROM lgis A
INNER JOIN temp3 B
    ON  A.date_sk = B.date_sk
    AND A.branch_sk = B.branch_sk
    AND A.supplier_sk = B.supplier_sk
    AND A.appointment_num = B.appointment_num
    AND A.po_num = B.po_num
    AND A.employee_sk = B.employee_sk

GROUP BY
    A.date_sk,
    A.branch_sk,
    B.employee_sk,
    A.supplier_sk,
    A.appointment_num,
    A.po_num,
    A.upc_cd,
    A.sscc_cd,
    A.free_txt,
    A.udf1,
    A.udf2,
    A.udf3,
    A.udf4,
    A.udf5,
    A.udf6,
    A.udf7