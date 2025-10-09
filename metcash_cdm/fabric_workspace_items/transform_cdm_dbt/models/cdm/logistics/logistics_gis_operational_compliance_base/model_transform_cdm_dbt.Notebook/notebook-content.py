# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   }
# META }

# MARKDOWN ********************

# [comment]: # (Attach Default Lakehouse Markdown Cell)
# # 📌 Attach Default Lakehouse
# ❗**Note the code in the cell that follows is required to programatically attach the lakehouse and enable the running of spark.sql(). If this cell fails simply restart your session as this cell MUST be the first command executed on session start.**

# CELL ********************

# MAGIC %%configure
# MAGIC {
# MAGIC     "defaultLakehouse": {  
# MAGIC         "name": "lh_cdm_cmn",
# MAGIC     }
# MAGIC }

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# # 📦 Pip
# Pip installs reqired specifically for this template should occur here

# CELL ********************

# No pip installs needed for this notebook

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# # 🔗 Imports

# CELL ********************

from notebookutils import mssparkutils # type: ignore

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# # #️⃣ Functions

# CELL ********************

def pre_execute_notebook(notebook_file):

    try:
        mssparkutils.notebook.run(notebook_file, {{ notebook_timeout }})
        status = 'PreExecute Notebook Executed'
        error = None
    except Exception as e:
        status = 'No PreExecute Notebook Found'
        error = str(e)

    return status

def post_execute_notebook(notebook_file):

    try:
        mssparkutils.notebook.run(notebook_file, {{ notebook_timeout }})
        status = 'PostExecute Notebook Executed'
        error = None
    except Exception as e:
        status = 'No PostExecute Notebook Found'
        error = str(e)

    return status

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# # Pre-Execution Python Script

# MARKDOWN ********************

# # Declare and Execute Pre-Execution Notebook

# CELL ********************

#Read the context of the notebook
notebook_info = mssparkutils.runtime.context

# Extract the currentNotebookName from the dictionary
current_notebook_name = notebook_info.get("currentNotebookName")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Execute Pre-Execute Notebook
preexecute_notebook_name  = current_notebook_name+ ".preexecute"
pre_execute_notebook(preexecute_notebook_name)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# # Declare and Execute SQL Statements

# CELL ********************


sql = '''
        create or replace table lh_cdm_logstc.logistics_gis_operational_compliance_base
      as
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
    FROM lh_cdm_logstc.fct_receipt_compliance C
    INNER JOIN lh_cdm_logstc.dim_checklist CKL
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
    FROM lh_cdm_logstc.fct_operational_event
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
    A.udf7'''

for s in sql.split(';\n'):
    spark.sql(s)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# # 🛑 Execution Stop

# CELL ********************

# Execute Post-Execute Notebook
postexecute_notebook_name  = current_notebook_name + ".postexecute"
post_execute_notebook(postexecute_notebook_name)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

#Exit to prevent spark sql debug cell running 
mssparkutils.notebook.exit("value string")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# # SPARK SQL Cells for Debugging

# CELL ********************

# MAGIC %%sql
# MAGIC         create or replace table lh_cdm_logstc.logistics_gis_operational_compliance_base
# MAGIC       as
# MAGIC --- whole query is port of 'dbo.CTAS_LOGISTICS_GIS_SNAPSHOT_DAILY' stored proc from Synapse
# MAGIC --- dbt model is tagged as "modelling_table" as this was required for easy identification at a later date
# MAGIC ---------- TEMP3 ----------
# MAGIC WITH base AS (
# MAGIC     SELECT
# MAGIC         C.date_sk                                                                               AS date_sk,
# MAGIC         C.branch_sk                                                                             AS branch_sk,
# MAGIC         C.checklist_sk                                                                          AS checklist_sk,
# MAGIC         C.employee_sk                                                                           AS employee_sk,
# MAGIC         C.supplier_sk                                                                           AS supplier_sk,
# MAGIC         C.appointment_num                                                                       AS appointment_num,
# MAGIC         C.po_num                                                                                AS po_num,
# MAGIC         C.line_seq_num                                                                          AS line_seq_num,
# MAGIC         C.upc_cd                                                                                AS upc_cd,
# MAGIC         C.sscc_cd                                                                               AS sscc_cd,
# MAGIC         C.free_txt                                                                              AS free_txt,
# MAGIC         C.udf1                                                                                  AS udf1, 
# MAGIC         C.udf2                                                                                  AS udf2, 
# MAGIC         C.udf3                                                                                  AS udf3, 
# MAGIC         C.udf4                                                                                  AS udf4, 
# MAGIC         C.udf5                                                                                  AS udf5, 
# MAGIC         C.udf6                                                                                  AS udf6, 
# MAGIC         C.udf7                                                                                  AS udf7,
# MAGIC         CASE 
# MAGIC             WHEN (C.udf8 IS NOT NULL) AND (C.checklist_sk NOT IN (71,74,76,81)) THEN 1 
# MAGIC             ELSE 0 
# MAGIC         END                                                                                     AS compliance_check,
# MAGIC         CASE 
# MAGIC             WHEN (C.udf8 IS NOT NULL) AND (C.checklist_sk     IN (71,74,76,81)) THEN 1 
# MAGIC             ELSE 0 
# MAGIC         END                                                                                     AS accept_reject_check,
# MAGIC         CASE 
# MAGIC             WHEN (C.udf8 IS NULL) THEN 1 
# MAGIC             ELSE 0 
# MAGIC         END                                                                                     AS reading_check,
# MAGIC         CASE 
# MAGIC             WHEN (C.udf8 IS NOT NULL) AND (C.checklist_sk IN (29,30,70,75,79,82)) THEN 1 
# MAGIC             ELSE 0 
# MAGIC         END                                                                                     AS truck_check,
# MAGIC         CASE 
# MAGIC             WHEN (C.udf8 = 'Y') AND (C.checklist_sk IN (29,30,70,75,79,82))       THEN 1 
# MAGIC             ELSE 0 
# MAGIC         END                                                                                     AS truck_check_fail,
# MAGIC         CASE 
# MAGIC             WHEN (C.udf8 IS NOT NULL) AND (C.checklist_sk NOT IN (29,30,70,75,79,82,71,74,76,81)) THEN 1 
# MAGIC             ELSE 0 
# MAGIC         END                                                                                     AS non_truck_check,
# MAGIC         CASE 
# MAGIC             WHEN (C.udf8 = 'Y')      AND (C.checklist_sk NOT IN (29,30,70,75,79,82,71,74,76,81)) THEN 1 
# MAGIC             ELSE 0 
# MAGIC         END                                                                                     AS non_truck_check_fail,
# MAGIC         CASE 
# MAGIC             WHEN (C.checklist_sk = 81) AND (C.udf8='Y') THEN 1 
# MAGIC             ELSE 0 
# MAGIC         END                                                                                     AS gis1_full_load_rej,
# MAGIC         CASE 
# MAGIC             WHEN (C.checklist_sk = 74) AND (C.udf8='Y') THEN 1 
# MAGIC             ELSE 0 
# MAGIC         END                                                                                     AS gis2_sel_prod_rej,
# MAGIC         CASE 
# MAGIC             WHEN (C.checklist_sk = 76) AND (C.udf8='Y') THEN 1 
# MAGIC             ELSE 0 
# MAGIC         END                                                                                     AS gis3_export_rej,
# MAGIC         CASE 
# MAGIC             WHEN (C.checklist_sk = 71) AND (C.udf8='Y') THEN 1 
# MAGIC             ELSE 0 
# MAGIC         END                                                                                     AS gis4_sel_prod_qrnd,
# MAGIC         CASE 
# MAGIC             WHEN (C.checklist_sk = 30) AND (C.udf8='Y') THEN 1 
# MAGIC             ELSE 0 
# MAGIC         END                                                                                     AS pal12_damaged,
# MAGIC         CASE 
# MAGIC             WHEN (C.checklist_sk = 29) AND (C.udf8='Y') THEN 1 
# MAGIC             ELSE 0 
# MAGIC         END                                                                                     AS pal14_load_stability,
# MAGIC         CASE 
# MAGIC             WHEN (C.checklist_sk = 75) AND (C.udf8='Y') THEN 1 
# MAGIC             ELSE 0 
# MAGIC         END                                                                                     AS qlty1_short_shlflif,
# MAGIC         CASE 
# MAGIC             WHEN (C.checklist_sk = 70) AND (C.udf8='Y') THEN 1 
# MAGIC             ELSE 0 
# MAGIC         END                                                                                     AS veh16_dirty_odour,
# MAGIC         CASE 
# MAGIC             WHEN (C.checklist_sk = 82) AND (C.udf8='Y') THEN 1 
# MAGIC             ELSE 0 
# MAGIC         END                                                                                     AS veh17_pest_evidence,
# MAGIC         CASE 
# MAGIC             WHEN (C.checklist_sk = 79) AND (C.udf8='Y') THEN 1 
# MAGIC             ELSE 0 
# MAGIC         END                                                                                     AS veh18_chemical_spoil
# MAGIC     FROM lh_cdm_logstc.fct_receipt_compliance C
# MAGIC     INNER JOIN lh_cdm_logstc.dim_checklist CKL
# MAGIC         ON C.checklist_sk = CKL.checklist_sk
# MAGIC ),
# MAGIC dedup AS (
# MAGIC     SELECT
# MAGIC         b.*,
# MAGIC         ROW_NUMBER() OVER (
# MAGIC             PARTITION BY
# MAGIC                 date_sk,
# MAGIC                 branch_sk,
# MAGIC                 checklist_sk,
# MAGIC                 employee_sk,
# MAGIC                 supplier_sk,
# MAGIC                 appointment_num,
# MAGIC                 po_num
# MAGIC             ORDER BY
# MAGIC                 CAST(b.line_seq_num AS INT) DESC
# MAGIC         ) AS rn 
# MAGIC     FROM base b
# MAGIC ),
# MAGIC temp3 AS (
# MAGIC     SELECT *
# MAGIC     FROM dedup
# MAGIC     WHERE rn = 1
# MAGIC ),
# MAGIC ---------- TEMP4 ----------
# MAGIC temp4 AS (
# MAGIC     SELECT
# MAGIC         date_sk                                         AS date_sk,
# MAGIC         branch_sk                                       AS branch_sk,
# MAGIC         supplier_sk                                     AS supplier_sk,
# MAGIC         checklist_sk                                    AS checklist_sk,
# MAGIC         employee_sk                                     AS employee_sk,
# MAGIC         appointment_num                                 AS appointment_num,
# MAGIC         po_num                                          AS po_num,
# MAGIC         upc_cd                                          AS upc_cd,
# MAGIC         sscc_cd                                         AS sscc_cd,
# MAGIC         free_txt                                        AS free_txt,
# MAGIC         udf1                                            AS udf1, 
# MAGIC         udf2                                            AS udf2, 
# MAGIC         udf3                                            AS udf3,
# MAGIC         udf4                                            AS udf4, 
# MAGIC         udf5                                            AS udf5, 
# MAGIC         udf6                                            AS udf6, 
# MAGIC         udf7                                            AS udf7
# MAGIC     FROM temp3
# MAGIC     WHERE 
# MAGIC         udf1 IS NOT NULL 
# MAGIC         AND checklist_sk = 83
# MAGIC ),
# MAGIC ---------- LOGISTICS_GIS_OPERATIONAL_COMPLIANCE ----------
# MAGIC --- granularity derived from operational_event, mimicking the insert
# MAGIC source_keys AS (
# MAGIC     SELECT 
# MAGIC         date_format(receipt_dt, 'yyyyMMdd')                             AS date_sk,
# MAGIC         branch_sk                                                       AS branch_sk,
# MAGIC         supplier_sk                                                     AS supplier_sk,
# MAGIC         appointment_num                                                 AS appointment_num,
# MAGIC         purchase_order_num                                              AS po_num,
# MAGIC         NULL                                                            AS upc_cd,
# MAGIC         NULL                                                            AS sscc_cd,
# MAGIC         NULL                                                            AS free_txt,
# MAGIC         NULL                                                            AS udf1,
# MAGIC         NULL                                                            AS udf2,
# MAGIC         NULL                                                            AS udf3,
# MAGIC         NULL                                                            AS udf4,
# MAGIC         NULL                                                            AS udf5,
# MAGIC         NULL                                                            AS udf6,
# MAGIC         NULL                                                            AS udf7,
# MAGIC         NULL                                                            AS udf8
# MAGIC     FROM lh_cdm_logstc.fct_operational_event
# MAGIC     GROUP BY
# MAGIC         receipt_dt,
# MAGIC         branch_sk,
# MAGIC         supplier_sk,
# MAGIC         appointment_num,
# MAGIC         purchase_order_num
# MAGIC ),
# MAGIC --- 'update' rows that suffice the join condition
# MAGIC lgis_matched AS (
# MAGIC     SELECT
# MAGIC         sk.date_sk,
# MAGIC         sk.branch_sk,
# MAGIC         sk.supplier_sk,
# MAGIC         sk.appointment_num,
# MAGIC         sk.po_num,
# MAGIC         t4.employee_sk,
# MAGIC         t4.upc_cd,
# MAGIC         t4.sscc_cd,
# MAGIC         t4.free_txt,
# MAGIC         t4.udf1,
# MAGIC         t4.udf2,
# MAGIC         t4.udf3,
# MAGIC         t4.udf4,
# MAGIC         t4.udf5,
# MAGIC         t4.udf6,
# MAGIC         t4.udf7
# MAGIC     FROM source_keys sk
# MAGIC     JOIN temp4 t4 
# MAGIC         ON sk.branch_sk = t4.branch_sk
# MAGIC         AND sk.appointment_num = t4.appointment_num
# MAGIC         AND sk.date_sk = t4.date_sk
# MAGIC         AND sk.supplier_sk = t4.supplier_sk
# MAGIC         AND sk.po_num = t4.po_num
# MAGIC ),
# MAGIC --- combining the above two steps
# MAGIC lgis AS (
# MAGIC     SELECT 
# MAGIC         sks.date_sk                                                     AS date_sk,
# MAGIC         sks.branch_sk                                                   AS branch_sk,
# MAGIC         sks.supplier_sk                                                 AS supplier_sk,
# MAGIC         sks.appointment_num                                             AS appointment_num,
# MAGIC         sks.po_num                                                      AS po_num,
# MAGIC         lg.employee_sk                                                  AS employee_sk,
# MAGIC         COALESCE(lg.upc_cd, sks.upc_cd)                                 AS upc_cd,
# MAGIC         COALESCE(lg.sscc_cd, sks.sscc_cd)                               AS sscc_cd,
# MAGIC         COALESCE(lg.free_txt, sks.free_txt)                             AS free_txt,
# MAGIC         COALESCE(lg.udf1, sks.udf1)                                     AS udf1,
# MAGIC         COALESCE(lg.udf2, sks.udf2)                                     AS udf2,
# MAGIC         COALESCE(lg.udf3, sks.udf3)                                     AS udf3,
# MAGIC         COALESCE(lg.udf4, sks.udf4)                                     AS udf4,
# MAGIC         COALESCE(lg.udf5, sks.udf5)                                     AS udf5,
# MAGIC         COALESCE(lg.udf6, sks.udf6)                                     AS udf6,
# MAGIC         COALESCE(lg.udf7, sks.udf7)                                     AS udf7
# MAGIC     FROM source_keys AS sks
# MAGIC     JOIN lgis_matched AS lg
# MAGIC         ON sks.date_sk = lg.date_sk
# MAGIC         AND sks.branch_sk = lg.branch_sk
# MAGIC         AND sks.supplier_sk = lg.supplier_sk
# MAGIC         AND sks.appointment_num = lg.appointment_num
# MAGIC         AND sks.po_num = lg.po_num
# MAGIC )
# MAGIC ---------- LOGISTICS_GIS_OPERATIONAL_COMPLIANCE_BASE ----------
# MAGIC SELECT 
# MAGIC     A.date_sk                                                                                       AS date_sk,
# MAGIC     date_format(to_date(A.date_sk, 'yyyyMMdd'), 'dd-MM-yyyy')                                       AS formatted_date_sk,
# MAGIC     A.branch_sk                                                                                     AS branch_sk,
# MAGIC     B.employee_sk                                                                                   AS employee_sk,
# MAGIC     CONCAT(A.branch_sk ,'_',A.appointment_num,'_',A.po_num)                                         AS appointment_branch_po,
# MAGIC     A.supplier_sk                                                                                   AS supplier_sk,
# MAGIC     A.appointment_num                                                                               AS appointment_num,
# MAGIC     A.po_num                                                                                        AS po_num,
# MAGIC     A.upc_cd                                                                                        AS upc_cd,
# MAGIC     A.sscc_cd                                                                                       AS sscc_cd,
# MAGIC     A.free_txt                                                                                      AS free_txt,
# MAGIC     A.udf1                                                                                          AS udf1,
# MAGIC     A.udf2                                                                                          AS udf2,
# MAGIC     A.udf3                                                                                          AS udf3,
# MAGIC     A.udf4                                                                                          AS udf4,
# MAGIC     A.udf5                                                                                          AS udf5,
# MAGIC     A.udf6                                                                                          AS udf6,
# MAGIC     A.udf7                                                                                          AS udf7,
# MAGIC     CASE 
# MAGIC         WHEN A.udf1 IS NOT NULL THEN A.udf1 
# MAGIC         ELSE NULL 
# MAGIC     END                                                                                             AS temp_check_1,
# MAGIC     CASE 
# MAGIC         WHEN A.udf2 IS NOT NULL THEN A.udf2 
# MAGIC         ELSE NULL 
# MAGIC     END                                                                                             AS temp_check_2,
# MAGIC     CASE 
# MAGIC         WHEN A.udf3 IS NOT NULL THEN A.udf3 
# MAGIC         ELSE NULL 
# MAGIC     END                                                                                             AS temp_check_3,
# MAGIC     CASE 
# MAGIC         WHEN A.udf4 IS NOT NULL THEN A.udf4 
# MAGIC         ELSE NULL 
# MAGIC     END                                                                                             AS temp_check_4,
# MAGIC     CASE 
# MAGIC         WHEN A.udf5 IS NOT NULL THEN A.udf5 
# MAGIC         ELSE NULL 
# MAGIC     END                                                                                             AS temp_check_5,
# MAGIC     CASE 
# MAGIC         WHEN A.udf6 IS NOT NULL THEN A.udf6 
# MAGIC         ELSE NULL 
# MAGIC     END                                                                                             AS temp_check_6,
# MAGIC     CASE 
# MAGIC         WHEN A.udf7 IS NOT NULL THEN A.udf7 
# MAGIC         ELSE NULL 
# MAGIC     END                                                                                             AS temp_check_7,
# MAGIC     CASE 
# MAGIC         WHEN MAX(B.accept_reject_check) = '1' THEN 'Y' 
# MAGIC         ELSE 'N' 
# MAGIC     END                                                                                             AS accept_reject_check,
# MAGIC     CASE 
# MAGIC         WHEN MAX(B.reading_check) = '1' THEN 'Y' 
# MAGIC         ELSE 'N' 
# MAGIC     END                                                                                             AS reading_check,
# MAGIC     CASE 
# MAGIC         WHEN MAX(B.truck_check) = '1' THEN 'Y' 
# MAGIC         ELSE 'N' 
# MAGIC     END                                                                                             AS truck_check,
# MAGIC     CASE 
# MAGIC         WHEN MAX(B.truck_check_fail) = '1' THEN 'Y' 
# MAGIC         ELSE 'N' 
# MAGIC     END                                                                                             AS truck_check_fail,
# MAGIC     CASE 
# MAGIC         WHEN MAX(B.non_truck_check) = '1' THEN 'Y' 
# MAGIC         ELSE 'N' 
# MAGIC     END                                                                                             AS non_truck_check,
# MAGIC     CASE 
# MAGIC         WHEN MAX(B.non_truck_check_fail) = '1' THEN 'Y' 
# MAGIC         ELSE 'N' 
# MAGIC     END                                                                                             AS non_truck_check_fail,
# MAGIC     CASE 
# MAGIC         WHEN MAX(B.gis1_full_load_rej) = '1' THEN 'Y' 
# MAGIC         ELSE 'N' 
# MAGIC     END                                                                                             AS gis1_full_load_rej,
# MAGIC     CASE 
# MAGIC         WHEN MAX(B.gis2_sel_prod_rej) = '1' THEN 'Y' 
# MAGIC         ELSE 'N' 
# MAGIC     END                                                                                             AS gis2_sel_prod_rej,
# MAGIC     CASE 
# MAGIC         WHEN MAX(B.gis3_export_rej) = '1' THEN 'Y' 
# MAGIC         ELSE 'N' 
# MAGIC     END                                                                                             AS gis3_export_rej,
# MAGIC     CASE 
# MAGIC         WHEN MAX(B.gis4_sel_prod_qrnd) = '1' THEN 'Y' 
# MAGIC         ELSE 'N' 
# MAGIC     END                                                                                             AS gis4_sel_prod_qrnd,
# MAGIC     CASE 
# MAGIC         WHEN MAX(B.pal12_damaged) = '1' THEN 'Y' 
# MAGIC         ELSE 'N' 
# MAGIC     END                                                                                             AS pal12_damaged,
# MAGIC     CASE 
# MAGIC         WHEN MAX(B.pal14_load_stability) = '1' THEN 'Y' 
# MAGIC         ELSE 'N' 
# MAGIC     END                                                                                             AS pal14_load_stability,
# MAGIC     CASE 
# MAGIC         WHEN MAX(B.qlty1_short_shlflif) = '1' THEN 'Y' 
# MAGIC         ELSE 'N' 
# MAGIC     END                                                                                             AS qlty1_short_shlflif,
# MAGIC     CASE 
# MAGIC         WHEN MAX(B.veh16_dirty_odour) = '1' THEN 'Y' 
# MAGIC         ELSE 'N' 
# MAGIC     END                                                                                             AS veh16_dirty_odour,
# MAGIC     CASE 
# MAGIC         WHEN MAX(B.veh17_pest_evidence) = '1' THEN 'Y' 
# MAGIC         ELSE 'N' 
# MAGIC     END                                                                                             AS veh17_pest_evidence,
# MAGIC     CASE 
# MAGIC         WHEN MAX(B.veh18_chemical_spoil) = '1' THEN 'Y' 
# MAGIC         ELSE 'N' 
# MAGIC     END                                                                                             AS veh18_chemical_spoil,
# MAGIC     CASE 
# MAGIC         WHEN   MAX(B.pal12_damaged) = '1' 
# MAGIC             OR MAX(B.qlty1_short_shlflif)='1' 
# MAGIC             OR MAX(B.veh18_chemical_spoil) = '1' 
# MAGIC             OR MAX(B.veh16_dirty_odour) = '1' 
# MAGIC             OR MAX(B.veh17_pest_evidence) = '1' 
# MAGIC             THEN 'Y' 
# MAGIC         ELSE 'N' 
# MAGIC     END                                                                                             AS haccp_issues
# MAGIC FROM lgis A
# MAGIC INNER JOIN temp3 B
# MAGIC     ON  A.date_sk = B.date_sk
# MAGIC     AND A.branch_sk = B.branch_sk
# MAGIC     AND A.supplier_sk = B.supplier_sk
# MAGIC     AND A.appointment_num = B.appointment_num
# MAGIC     AND A.po_num = B.po_num
# MAGIC     AND A.employee_sk = B.employee_sk
# MAGIC GROUP BY
# MAGIC     A.date_sk,
# MAGIC     A.branch_sk,
# MAGIC     B.employee_sk,
# MAGIC     A.supplier_sk,
# MAGIC     A.appointment_num,
# MAGIC     A.po_num,
# MAGIC     A.upc_cd,
# MAGIC     A.sscc_cd,
# MAGIC     A.free_txt,
# MAGIC     A.udf1,
# MAGIC     A.udf2,
# MAGIC     A.udf3,
# MAGIC     A.udf4,
# MAGIC     A.udf5,
# MAGIC     A.udf6,
# MAGIC     A.udf7

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }
