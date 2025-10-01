{{
    config(
        materialized = 'table'
    )
}}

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


FROM {{ ref('logistics_gis_operational_compliance') }} A
INNER JOIN {{ ref('stg_temp3') }} B 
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