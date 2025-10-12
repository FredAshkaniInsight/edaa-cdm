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
CREATE TABLE IF NOT EXISTS lh_cdm_logstc.fct_operational_event (
          pk_hash_sk VARCHAR(40),
          fct_rec_hash_key VARCHAR(40),
          reporting_date_sk BIGINT,
          warehouse_branch_sk BIGINT,
          branch_sk BIGINT,
          job_sk BIGINT,
          employee_sk BIGINT,
          customer_sk BIGINT,
          product_sk BIGINT,
          supplier_sk BIGINT,
          reporting_date TIMESTAMP,
          dc_id INT,
          employee_cd VARCHAR(30),
          branch_cd VARCHAR(3),
          bus_pillar_cd VARCHAR(8),
          pillar_state_cd VARCHAR(8),
          division_cd VARCHAR(8),
          customer_cd VARCHAR(8),
          product_cd VARCHAR(18),
          supplier_cd VARCHAR(8),
          assignment_num BIGINT,
          assignment_start_dt TIMESTAMP,
          assignment_end_dt TIMESTAMP,
          assignment_elapsed_tim INT,
          assignment_suspend_tim INT,
          assignment_typ VARCHAR(1),
          assignment_status_cd VARCHAR(1),
          warehouse_work_schedule_cd VARCHAR(2),
          warehouse_reporting_group_cd VARCHAR(1),
          job_cd VARCHAR(10),
          work_unit_num BIGINT,
          work_unit_typ VARCHAR(1),
          work_unit_status_cd VARCHAR(3),
          work_unit_priority_num BIGINT,
          work_unit_start_dt TIMESTAMP,
          work_unit_completed_dt TIMESTAMP,
          work_unit_standard_unadjusted_tim INT,
          work_unit_standard_adj_tim FLOAT,
          work_unit_elapsed_tim INT,
          break_tim INT,
          lunch_tim INT,
          warmup_tim INT,
          delay_tim INT,
          case_cnt FLOAT,
          skip_cnt INT,
          from_location_cd VARCHAR(8),
          to_location_cd VARCHAR(8),
          current_pallet_num BIGINT,
          product_qty INT,
          pick_unit_qty INT,
          case_unit_qty INT,
          selector_out_qty INT,
          replenishment_qty INT,
          return_qty INT,
          actual_pick_qty INT,
          shift_start INT,
          shift_cd INT,
          residue_location_cd VARCHAR(8),
          selection_location_cd VARCHAR(8),
          storage_hi_cnt INT,
          storage_ti_cnt INT,
          catch_weight_control_ind VARCHAR(1),
          trip_num INT,
          trip_sequence_num INT,
          invoice_num VARCHAR(20),
          order_num VARCHAR(20),
          order_typ VARCHAR(8),
          segment_num INT,
          order_detail_num INT,
          purchase_order_num VARCHAR(18),
          po_create_dt TIMESTAMP,
          purchase_order_detail_num INT,
          product_wgt FLOAT,
          job_type_cd VARCHAR(1),
          job_work_type_cd VARCHAR(2),
          job_sub_function_cd VARCHAR(2),
          license_plate_num VARCHAR(24),
          warehouse_event_cd VARCHAR(8),
          replenishment_method VARCHAR(2),
          product_pack_qty INT,
          receipt_dt TIMESTAMP,
          receipt_verify_dt TIMESTAMP,
          appointment_num INT,
          overlap_unprod_sum_wu_elap_time INT,
          work_unit_pallet_cnt INT,
          orig_wu_actual_incl_walk_tim INT,
          adj_wu_actual_incl_walk_tim INT,
          other_tim INT,
          pick_type VARCHAR(30),
          pick_uom VARCHAR(30),
          outer_qty FLOAT,
          trans_orig_job_cd VARCHAR(10),
          trans_source_tbl VARCHAR(10),
          aassg_date_sk INT,
          stg_rec_hash_key VARCHAR(32),
          created_batch_no INT,
          updated_batch_no INT,
          created_dt TIMESTAMP,
          updated_dt TIMESTAMP,
          created_by VARCHAR(255),
          updated_by VARCHAR(255),
          source_system_cd INT,
          orig_work_unit_start_dt TIMESTAMP,
          orig_work_unit_elapsed_tim INT,
          whse_id INT,
          warehouse_branch VARCHAR(8),
          sup_employee_cd VARCHAR(30),
          delay_cd VARCHAR(10),
          supervisor_sk BIGINT,
          work_unit_created_by VARCHAR(10),
          pick_count FLOAT,
          fisc_year INT,
          assignment_std_tim INT,
          atr_emp_cd INT,
          atr_emp_sk BIGINT
      )'''

for s in sql.split(';\n'):
    spark.sql(s)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


sql = '''
    create or replace temporary view fct_operational_event__dbt_tmp as
SELECT
    PK_HASH_SK                       AS pk_hash_sk,
    FCT_REC_HASH_KEY                 AS fct_rec_hash_key,
    REPORTING_DATE_SK                AS reporting_date_sk,
    WAREHOUSE_BRANCH_SK              AS warehouse_branch_sk,
    BRANCH_SK                        AS branch_sk,
    JOB_SK                           AS job_sk,
    EMPLOYEE_SK                      AS employee_sk,
    CUSTOMER_SK                      AS customer_sk,
    PRODUCT_SK                       AS product_sk,
    SUPPLIER_SK                      AS supplier_sk,
    REPORTING_DATE                   AS reporting_date,
    DC_ID                            AS dc_id,
    EMPLOYEE_CD                      AS employee_cd,
    BRANCH_CD                        AS branch_cd,
    BUS_PILLAR_CD                    AS bus_pillar_cd,
    PILLAR_STATE_CD                  AS pillar_state_cd,
    DIVISION_CD                      AS division_cd,
    CUSTOMER_CD                      AS customer_cd,
    PRODUCT_CD                       AS product_cd,
    SUPPLIER_CD                      AS supplier_cd,
    ASSIGNMENT_NUM                   AS assignment_num,
    ASSIGNMENT_START_DT              AS assignment_start_dt,
    ASSIGNMENT_END_DT                AS assignment_end_dt,
    ASSIGNMENT_ELAPSED_TIM           AS assignment_elapsed_tim,
    ASSIGNMENT_SUSPEND_TIM           AS assignment_suspend_tim,
    ASSIGNMENT_TYP                   AS assignment_typ,
    ASSIGNMENT_STATUS_CD             AS assignment_status_cd,
    WAREHOUSE_WORK_SCHEDULE_CD       AS warehouse_work_schedule_cd,
    WAREHOUSE_REPORTING_GROUP_CD     AS warehouse_reporting_group_cd,
    JOB_CD                           AS job_cd,
    WORK_UNIT_NUM                    AS work_unit_num,
    WORK_UNIT_TYP                    AS work_unit_typ,
    WORK_UNIT_STATUS_CD              AS work_unit_status_cd,
    WORK_UNIT_PRIORITY_NUM           AS work_unit_priority_num,
    WORK_UNIT_START_DT               AS work_unit_start_dt,
    WORK_UNIT_COMPLETED_DT           AS work_unit_completed_dt,
    WORK_UNIT_STANDARD_UNADJUSTED_TIM AS work_unit_standard_unadjusted_tim,
    WORK_UNIT_STANDARD_ADJ_TIM       AS work_unit_standard_adj_tim,
    WORK_UNIT_ELAPSED_TIM            AS work_unit_elapsed_tim,
    BREAK_TIM                        AS break_tim,
    LUNCH_TIM                        AS lunch_tim,
    WARMUP_TIM                       AS warmup_tim,
    DELAY_TIM                        AS delay_tim,
    CASE_CNT                         AS case_cnt,
    SKIP_CNT                         AS skip_cnt,
    FROM_LOCATION_CD                 AS from_location_cd,
    TO_LOCATION_CD                   AS to_location_cd,
    CURRENT_PALLET_NUM               AS current_pallet_num,
    PRODUCT_QTY                      AS product_qty,
    PICK_UNIT_QTY                    AS pick_unit_qty,
    CASE_UNIT_QTY                    AS case_unit_qty,
    SELECTOR_OUT_QTY                 AS selector_out_qty,
    REPLENISHMENT_QTY                AS replenishment_qty,
    RETURN_QTY                       AS return_qty,
    ACTUAL_PICK_QTY                  AS actual_pick_qty,
    SHIFT_START                      AS shift_start,
    SHIFT_CD                         AS shift_cd,
    RESIDUE_LOCATION_CD              AS residue_location_cd,
    SELECTION_LOCATION_CD            AS selection_location_cd,
    STORAGE_HI_CNT                   AS storage_hi_cnt,
    STORAGE_TI_CNT                   AS storage_ti_cnt,
    CATCH_WEIGHT_CONTROL_IND         AS catch_weight_control_ind,
    TRIP_NUM                         AS trip_num,
    TRIP_SEQUENCE_NUM                AS trip_sequence_num,
    INVOICE_NUM                      AS invoice_num,
    ORDER_NUM                        AS order_num,
    ORDER_TYP                        AS order_typ,
    SEGMENT_NUM                      AS segment_num,
    ORDER_DETAIL_NUM                 AS order_detail_num,
    PURCHASE_ORDER_NUM               AS purchase_order_num,
    PO_CREATE_DT                     AS po_create_dt,
    PURCHASE_ORDER_DETAIL_NUM        AS purchase_order_detail_num,
    PRODUCT_WGT                      AS product_wgt,
    JOB_TYPE_CD                      AS job_type_cd,
    JOB_WORK_TYPE_CD                 AS job_work_type_cd,
    JOB_SUB_FUNCTION_CD              AS job_sub_function_cd,
    LICENSE_PLATE_NUM                AS license_plate_num,
    WAREHOUSE_EVENT_CD               AS warehouse_event_cd,
    REPLENISHMENT_METHOD             AS replenishment_method,
    PRODUCT_PACK_QTY                 AS product_pack_qty,
    RECEIPT_DT                       AS receipt_dt,
    RECEIPT_VERIFY_DT                AS receipt_verify_dt,
    APPOINTMENT_NUM                  AS appointment_num,
    OVERLAP_UNPROD_SUM_WU_ELAP_TIME  AS overlap_unprod_sum_wu_elap_time,
    WORK_UNIT_PALLET_CNT             AS work_unit_pallet_cnt,
    ORIG_WU_ACTUAL_INCL_WALK_TIM     AS orig_wu_actual_incl_walk_tim,
    ADJ_WU_ACTUAL_INCL_WALK_TIM      AS adj_wu_actual_incl_walk_tim,
    OTHER_TIM                        AS other_tim,
    PICK_TYPE                        AS pick_type,
    PICK_UOM                         AS pick_uom,
    OUTER_QTY                        AS outer_qty,
    TRANS_ORIG_JOB_CD                AS trans_orig_job_cd,
    TRANS_SOURCE_TBL                 AS trans_source_tbl,
    AASSG_DATE_SK                    AS aassg_date_sk,
    STG_REC_HASH_KEY                 AS stg_rec_hash_key,
    CREATED_BATCH_NO                 AS created_batch_no,
    UPDATED_BATCH_NO                 AS updated_batch_no,
    CREATED_DT                       AS created_dt,
    UPDATED_DT                       AS updated_dt,
    CREATED_BY                       AS created_by,
    UPDATED_BY                       AS updated_by,
    SOURCE_SYSTEM_CD                 AS source_system_cd,
    ORIG_WORK_UNIT_START_DT          AS orig_work_unit_start_dt,
    ORIG_WORK_UNIT_ELAPSED_TIM       AS orig_work_unit_elapsed_tim,
    WHSE_ID                          AS whse_id,
    WAREHOUSE_BRANCH                 AS warehouse_branch,
    SUP_EMPLOYEE_CD                  AS sup_employee_cd,
    DELAY_CD                         AS delay_cd,
    SUPERVISOR_SK                    AS supervisor_sk,
    WORK_UNIT_CREATED_BY             AS work_unit_created_by,
    PICK_COUNT                       AS pick_count,
    FISC_YEAR                        AS fisc_year,
    ASSIGNMENT_STD_TIM               AS assignment_std_tim,
    ATR_EMP_CD                       AS atr_emp_cd,
    ATR_EMP_SK                       AS atr_emp_sk
FROM lh_cdm_stg.HANA_FCT_OPERATIONAL_EVENT
WHERE UPDATED_DT > (SELECT COALESCE(MAX(updated_dt), '1900-01-01') FROM lh_cdm_logstc.fct_operational_event)'''

for s in sql.split(';\n'):
    spark.sql(s)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


sql = '''
  merge into lh_cdm_logstc.fct_operational_event as DBT_INTERNAL_DEST
      using fct_operational_event__dbt_tmp as DBT_INTERNAL_SOURCE
      on 
                  DBT_INTERNAL_SOURCE.pk_hash_sk = DBT_INTERNAL_DEST.pk_hash_sk
               and 
                  DBT_INTERNAL_SOURCE.fisc_year = DBT_INTERNAL_DEST.fisc_year
      when matched then update set
            pk_hash_sk = DBT_INTERNAL_SOURCE.pk_hash_sk,
            fct_rec_hash_key = DBT_INTERNAL_SOURCE.fct_rec_hash_key,
            reporting_date_sk = DBT_INTERNAL_SOURCE.reporting_date_sk,
            warehouse_branch_sk = DBT_INTERNAL_SOURCE.warehouse_branch_sk,
            branch_sk = DBT_INTERNAL_SOURCE.branch_sk,
            job_sk = DBT_INTERNAL_SOURCE.job_sk,
            employee_sk = DBT_INTERNAL_SOURCE.employee_sk,
            customer_sk = DBT_INTERNAL_SOURCE.customer_sk,
            product_sk = DBT_INTERNAL_SOURCE.product_sk,
            supplier_sk = DBT_INTERNAL_SOURCE.supplier_sk,
            reporting_date = DBT_INTERNAL_SOURCE.reporting_date,
            dc_id = DBT_INTERNAL_SOURCE.dc_id,
            employee_cd = DBT_INTERNAL_SOURCE.employee_cd,
            branch_cd = DBT_INTERNAL_SOURCE.branch_cd,
            bus_pillar_cd = DBT_INTERNAL_SOURCE.bus_pillar_cd,
            pillar_state_cd = DBT_INTERNAL_SOURCE.pillar_state_cd,
            division_cd = DBT_INTERNAL_SOURCE.division_cd,
            customer_cd = DBT_INTERNAL_SOURCE.customer_cd,
            product_cd = DBT_INTERNAL_SOURCE.product_cd,
            supplier_cd = DBT_INTERNAL_SOURCE.supplier_cd,
            assignment_num = DBT_INTERNAL_SOURCE.assignment_num,
            assignment_start_dt = DBT_INTERNAL_SOURCE.assignment_start_dt,
            assignment_end_dt = DBT_INTERNAL_SOURCE.assignment_end_dt,
            assignment_elapsed_tim = DBT_INTERNAL_SOURCE.assignment_elapsed_tim,
            assignment_suspend_tim = DBT_INTERNAL_SOURCE.assignment_suspend_tim,
            assignment_typ = DBT_INTERNAL_SOURCE.assignment_typ,
            assignment_status_cd = DBT_INTERNAL_SOURCE.assignment_status_cd,
            warehouse_work_schedule_cd = DBT_INTERNAL_SOURCE.warehouse_work_schedule_cd,
            warehouse_reporting_group_cd = DBT_INTERNAL_SOURCE.warehouse_reporting_group_cd,
            job_cd = DBT_INTERNAL_SOURCE.job_cd,
            work_unit_num = DBT_INTERNAL_SOURCE.work_unit_num,
            work_unit_typ = DBT_INTERNAL_SOURCE.work_unit_typ,
            work_unit_status_cd = DBT_INTERNAL_SOURCE.work_unit_status_cd,
            work_unit_priority_num = DBT_INTERNAL_SOURCE.work_unit_priority_num,
            work_unit_start_dt = DBT_INTERNAL_SOURCE.work_unit_start_dt,
            work_unit_completed_dt = DBT_INTERNAL_SOURCE.work_unit_completed_dt,
            work_unit_standard_unadjusted_tim = DBT_INTERNAL_SOURCE.work_unit_standard_unadjusted_tim,
            work_unit_standard_adj_tim = DBT_INTERNAL_SOURCE.work_unit_standard_adj_tim,
            work_unit_elapsed_tim = DBT_INTERNAL_SOURCE.work_unit_elapsed_tim,
            break_tim = DBT_INTERNAL_SOURCE.break_tim,
            lunch_tim = DBT_INTERNAL_SOURCE.lunch_tim,
            warmup_tim = DBT_INTERNAL_SOURCE.warmup_tim,
            delay_tim = DBT_INTERNAL_SOURCE.delay_tim,
            case_cnt = DBT_INTERNAL_SOURCE.case_cnt,
            skip_cnt = DBT_INTERNAL_SOURCE.skip_cnt,
            from_location_cd = DBT_INTERNAL_SOURCE.from_location_cd,
            to_location_cd = DBT_INTERNAL_SOURCE.to_location_cd,
            current_pallet_num = DBT_INTERNAL_SOURCE.current_pallet_num,
            product_qty = DBT_INTERNAL_SOURCE.product_qty,
            pick_unit_qty = DBT_INTERNAL_SOURCE.pick_unit_qty,
            case_unit_qty = DBT_INTERNAL_SOURCE.case_unit_qty,
            selector_out_qty = DBT_INTERNAL_SOURCE.selector_out_qty,
            replenishment_qty = DBT_INTERNAL_SOURCE.replenishment_qty,
            return_qty = DBT_INTERNAL_SOURCE.return_qty,
            actual_pick_qty = DBT_INTERNAL_SOURCE.actual_pick_qty,
            shift_start = DBT_INTERNAL_SOURCE.shift_start,
            shift_cd = DBT_INTERNAL_SOURCE.shift_cd,
            residue_location_cd = DBT_INTERNAL_SOURCE.residue_location_cd,
            selection_location_cd = DBT_INTERNAL_SOURCE.selection_location_cd,
            storage_hi_cnt = DBT_INTERNAL_SOURCE.storage_hi_cnt,
            storage_ti_cnt = DBT_INTERNAL_SOURCE.storage_ti_cnt,
            catch_weight_control_ind = DBT_INTERNAL_SOURCE.catch_weight_control_ind,
            trip_num = DBT_INTERNAL_SOURCE.trip_num,
            trip_sequence_num = DBT_INTERNAL_SOURCE.trip_sequence_num,
            invoice_num = DBT_INTERNAL_SOURCE.invoice_num,
            order_num = DBT_INTERNAL_SOURCE.order_num,
            order_typ = DBT_INTERNAL_SOURCE.order_typ,
            segment_num = DBT_INTERNAL_SOURCE.segment_num,
            order_detail_num = DBT_INTERNAL_SOURCE.order_detail_num,
            purchase_order_num = DBT_INTERNAL_SOURCE.purchase_order_num,
            po_create_dt = DBT_INTERNAL_SOURCE.po_create_dt,
            purchase_order_detail_num = DBT_INTERNAL_SOURCE.purchase_order_detail_num,
            product_wgt = DBT_INTERNAL_SOURCE.product_wgt,
            job_type_cd = DBT_INTERNAL_SOURCE.job_type_cd,
            job_work_type_cd = DBT_INTERNAL_SOURCE.job_work_type_cd,
            job_sub_function_cd = DBT_INTERNAL_SOURCE.job_sub_function_cd,
            license_plate_num = DBT_INTERNAL_SOURCE.license_plate_num,
            warehouse_event_cd = DBT_INTERNAL_SOURCE.warehouse_event_cd,
            replenishment_method = DBT_INTERNAL_SOURCE.replenishment_method,
            product_pack_qty = DBT_INTERNAL_SOURCE.product_pack_qty,
            receipt_dt = DBT_INTERNAL_SOURCE.receipt_dt,
            receipt_verify_dt = DBT_INTERNAL_SOURCE.receipt_verify_dt,
            appointment_num = DBT_INTERNAL_SOURCE.appointment_num,
            overlap_unprod_sum_wu_elap_time = DBT_INTERNAL_SOURCE.overlap_unprod_sum_wu_elap_time,
            work_unit_pallet_cnt = DBT_INTERNAL_SOURCE.work_unit_pallet_cnt,
            orig_wu_actual_incl_walk_tim = DBT_INTERNAL_SOURCE.orig_wu_actual_incl_walk_tim,
            adj_wu_actual_incl_walk_tim = DBT_INTERNAL_SOURCE.adj_wu_actual_incl_walk_tim,
            other_tim = DBT_INTERNAL_SOURCE.other_tim,
            pick_type = DBT_INTERNAL_SOURCE.pick_type,
            pick_uom = DBT_INTERNAL_SOURCE.pick_uom,
            outer_qty = DBT_INTERNAL_SOURCE.outer_qty,
            trans_orig_job_cd = DBT_INTERNAL_SOURCE.trans_orig_job_cd,
            trans_source_tbl = DBT_INTERNAL_SOURCE.trans_source_tbl,
            aassg_date_sk = DBT_INTERNAL_SOURCE.aassg_date_sk,
            stg_rec_hash_key = DBT_INTERNAL_SOURCE.stg_rec_hash_key,
            created_batch_no = DBT_INTERNAL_SOURCE.created_batch_no,
            updated_batch_no = DBT_INTERNAL_SOURCE.updated_batch_no,
            created_dt = DBT_INTERNAL_SOURCE.created_dt,
            updated_dt = DBT_INTERNAL_SOURCE.updated_dt,
            created_by = DBT_INTERNAL_SOURCE.created_by,
            updated_by = DBT_INTERNAL_SOURCE.updated_by,
            source_system_cd = DBT_INTERNAL_SOURCE.source_system_cd,
            orig_work_unit_start_dt = DBT_INTERNAL_SOURCE.orig_work_unit_start_dt,
            orig_work_unit_elapsed_tim = DBT_INTERNAL_SOURCE.orig_work_unit_elapsed_tim,
            whse_id = DBT_INTERNAL_SOURCE.whse_id,
            warehouse_branch = DBT_INTERNAL_SOURCE.warehouse_branch,
            sup_employee_cd = DBT_INTERNAL_SOURCE.sup_employee_cd,
            delay_cd = DBT_INTERNAL_SOURCE.delay_cd,
            supervisor_sk = DBT_INTERNAL_SOURCE.supervisor_sk,
            work_unit_created_by = DBT_INTERNAL_SOURCE.work_unit_created_by,
            pick_count = DBT_INTERNAL_SOURCE.pick_count,
            fisc_year = DBT_INTERNAL_SOURCE.fisc_year,
            assignment_std_tim = DBT_INTERNAL_SOURCE.assignment_std_tim,
            atr_emp_cd = DBT_INTERNAL_SOURCE.atr_emp_cd,
            atr_emp_sk = DBT_INTERNAL_SOURCE.atr_emp_sk
      when not matched then insert (pk_hash_sk, fct_rec_hash_key, reporting_date_sk, warehouse_branch_sk, branch_sk, job_sk, employee_sk, customer_sk, product_sk, supplier_sk, reporting_date, dc_id, employee_cd, branch_cd, bus_pillar_cd, pillar_state_cd, division_cd, customer_cd, product_cd, supplier_cd, assignment_num, assignment_start_dt, assignment_end_dt, assignment_elapsed_tim, assignment_suspend_tim, assignment_typ, assignment_status_cd, warehouse_work_schedule_cd, warehouse_reporting_group_cd, job_cd, work_unit_num, work_unit_typ, work_unit_status_cd, work_unit_priority_num, work_unit_start_dt, work_unit_completed_dt, work_unit_standard_unadjusted_tim, work_unit_standard_adj_tim, work_unit_elapsed_tim, break_tim, lunch_tim, warmup_tim, delay_tim, case_cnt, skip_cnt, from_location_cd, to_location_cd, current_pallet_num, product_qty, pick_unit_qty, case_unit_qty, selector_out_qty, replenishment_qty, return_qty, actual_pick_qty, shift_start, shift_cd, residue_location_cd, selection_location_cd, storage_hi_cnt, storage_ti_cnt, catch_weight_control_ind, trip_num, trip_sequence_num, invoice_num, order_num, order_typ, segment_num, order_detail_num, purchase_order_num, po_create_dt, purchase_order_detail_num, product_wgt, job_type_cd, job_work_type_cd, job_sub_function_cd, license_plate_num, warehouse_event_cd, replenishment_method, product_pack_qty, receipt_dt, receipt_verify_dt, appointment_num, overlap_unprod_sum_wu_elap_time, work_unit_pallet_cnt, orig_wu_actual_incl_walk_tim, adj_wu_actual_incl_walk_tim, other_tim, pick_type, pick_uom, outer_qty, trans_orig_job_cd, trans_source_tbl, aassg_date_sk, stg_rec_hash_key, created_batch_no, updated_batch_no, created_dt, updated_dt, created_by, updated_by, source_system_cd, orig_work_unit_start_dt, orig_work_unit_elapsed_tim, whse_id, warehouse_branch, sup_employee_cd, delay_cd, supervisor_sk, work_unit_created_by, pick_count, fisc_year, assignment_std_tim, atr_emp_cd, atr_emp_sk)
      values (DBT_INTERNAL_SOURCE.pk_hash_sk, DBT_INTERNAL_SOURCE.fct_rec_hash_key, DBT_INTERNAL_SOURCE.reporting_date_sk, DBT_INTERNAL_SOURCE.warehouse_branch_sk, DBT_INTERNAL_SOURCE.branch_sk, DBT_INTERNAL_SOURCE.job_sk, DBT_INTERNAL_SOURCE.employee_sk, DBT_INTERNAL_SOURCE.customer_sk, DBT_INTERNAL_SOURCE.product_sk, DBT_INTERNAL_SOURCE.supplier_sk, DBT_INTERNAL_SOURCE.reporting_date, DBT_INTERNAL_SOURCE.dc_id, DBT_INTERNAL_SOURCE.employee_cd, DBT_INTERNAL_SOURCE.branch_cd, DBT_INTERNAL_SOURCE.bus_pillar_cd, DBT_INTERNAL_SOURCE.pillar_state_cd, DBT_INTERNAL_SOURCE.division_cd, DBT_INTERNAL_SOURCE.customer_cd, DBT_INTERNAL_SOURCE.product_cd, DBT_INTERNAL_SOURCE.supplier_cd, DBT_INTERNAL_SOURCE.assignment_num, DBT_INTERNAL_SOURCE.assignment_start_dt, DBT_INTERNAL_SOURCE.assignment_end_dt, DBT_INTERNAL_SOURCE.assignment_elapsed_tim, DBT_INTERNAL_SOURCE.assignment_suspend_tim, DBT_INTERNAL_SOURCE.assignment_typ, DBT_INTERNAL_SOURCE.assignment_status_cd, DBT_INTERNAL_SOURCE.warehouse_work_schedule_cd, DBT_INTERNAL_SOURCE.warehouse_reporting_group_cd, DBT_INTERNAL_SOURCE.job_cd, DBT_INTERNAL_SOURCE.work_unit_num, DBT_INTERNAL_SOURCE.work_unit_typ, DBT_INTERNAL_SOURCE.work_unit_status_cd, DBT_INTERNAL_SOURCE.work_unit_priority_num, DBT_INTERNAL_SOURCE.work_unit_start_dt, DBT_INTERNAL_SOURCE.work_unit_completed_dt, DBT_INTERNAL_SOURCE.work_unit_standard_unadjusted_tim, DBT_INTERNAL_SOURCE.work_unit_standard_adj_tim, DBT_INTERNAL_SOURCE.work_unit_elapsed_tim, DBT_INTERNAL_SOURCE.break_tim, DBT_INTERNAL_SOURCE.lunch_tim, DBT_INTERNAL_SOURCE.warmup_tim, DBT_INTERNAL_SOURCE.delay_tim, DBT_INTERNAL_SOURCE.case_cnt, DBT_INTERNAL_SOURCE.skip_cnt, DBT_INTERNAL_SOURCE.from_location_cd, DBT_INTERNAL_SOURCE.to_location_cd, DBT_INTERNAL_SOURCE.current_pallet_num, DBT_INTERNAL_SOURCE.product_qty, DBT_INTERNAL_SOURCE.pick_unit_qty, DBT_INTERNAL_SOURCE.case_unit_qty, DBT_INTERNAL_SOURCE.selector_out_qty, DBT_INTERNAL_SOURCE.replenishment_qty, DBT_INTERNAL_SOURCE.return_qty, DBT_INTERNAL_SOURCE.actual_pick_qty, DBT_INTERNAL_SOURCE.shift_start, DBT_INTERNAL_SOURCE.shift_cd, DBT_INTERNAL_SOURCE.residue_location_cd, DBT_INTERNAL_SOURCE.selection_location_cd, DBT_INTERNAL_SOURCE.storage_hi_cnt, DBT_INTERNAL_SOURCE.storage_ti_cnt, DBT_INTERNAL_SOURCE.catch_weight_control_ind, DBT_INTERNAL_SOURCE.trip_num, DBT_INTERNAL_SOURCE.trip_sequence_num, DBT_INTERNAL_SOURCE.invoice_num, DBT_INTERNAL_SOURCE.order_num, DBT_INTERNAL_SOURCE.order_typ, DBT_INTERNAL_SOURCE.segment_num, DBT_INTERNAL_SOURCE.order_detail_num, DBT_INTERNAL_SOURCE.purchase_order_num, DBT_INTERNAL_SOURCE.po_create_dt, DBT_INTERNAL_SOURCE.purchase_order_detail_num, DBT_INTERNAL_SOURCE.product_wgt, DBT_INTERNAL_SOURCE.job_type_cd, DBT_INTERNAL_SOURCE.job_work_type_cd, DBT_INTERNAL_SOURCE.job_sub_function_cd, DBT_INTERNAL_SOURCE.license_plate_num, DBT_INTERNAL_SOURCE.warehouse_event_cd, DBT_INTERNAL_SOURCE.replenishment_method, DBT_INTERNAL_SOURCE.product_pack_qty, DBT_INTERNAL_SOURCE.receipt_dt, DBT_INTERNAL_SOURCE.receipt_verify_dt, DBT_INTERNAL_SOURCE.appointment_num, DBT_INTERNAL_SOURCE.overlap_unprod_sum_wu_elap_time, DBT_INTERNAL_SOURCE.work_unit_pallet_cnt, DBT_INTERNAL_SOURCE.orig_wu_actual_incl_walk_tim, DBT_INTERNAL_SOURCE.adj_wu_actual_incl_walk_tim, DBT_INTERNAL_SOURCE.other_tim, DBT_INTERNAL_SOURCE.pick_type, DBT_INTERNAL_SOURCE.pick_uom, DBT_INTERNAL_SOURCE.outer_qty, DBT_INTERNAL_SOURCE.trans_orig_job_cd, DBT_INTERNAL_SOURCE.trans_source_tbl, DBT_INTERNAL_SOURCE.aassg_date_sk, DBT_INTERNAL_SOURCE.stg_rec_hash_key, DBT_INTERNAL_SOURCE.created_batch_no, DBT_INTERNAL_SOURCE.updated_batch_no, DBT_INTERNAL_SOURCE.created_dt, DBT_INTERNAL_SOURCE.updated_dt, DBT_INTERNAL_SOURCE.created_by, DBT_INTERNAL_SOURCE.updated_by, DBT_INTERNAL_SOURCE.source_system_cd, DBT_INTERNAL_SOURCE.orig_work_unit_start_dt, DBT_INTERNAL_SOURCE.orig_work_unit_elapsed_tim, DBT_INTERNAL_SOURCE.whse_id, DBT_INTERNAL_SOURCE.warehouse_branch, DBT_INTERNAL_SOURCE.sup_employee_cd, DBT_INTERNAL_SOURCE.delay_cd, DBT_INTERNAL_SOURCE.supervisor_sk, DBT_INTERNAL_SOURCE.work_unit_created_by, DBT_INTERNAL_SOURCE.pick_count, DBT_INTERNAL_SOURCE.fisc_year, DBT_INTERNAL_SOURCE.assignment_std_tim, DBT_INTERNAL_SOURCE.atr_emp_cd, DBT_INTERNAL_SOURCE.atr_emp_sk)'''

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
# MAGIC CREATE TABLE IF NOT EXISTS lh_cdm_logstc.fct_operational_event (
# MAGIC           pk_hash_sk VARCHAR(40),
# MAGIC           fct_rec_hash_key VARCHAR(40),
# MAGIC           reporting_date_sk BIGINT,
# MAGIC           warehouse_branch_sk BIGINT,
# MAGIC           branch_sk BIGINT,
# MAGIC           job_sk BIGINT,
# MAGIC           employee_sk BIGINT,
# MAGIC           customer_sk BIGINT,
# MAGIC           product_sk BIGINT,
# MAGIC           supplier_sk BIGINT,
# MAGIC           reporting_date TIMESTAMP,
# MAGIC           dc_id INT,
# MAGIC           employee_cd VARCHAR(30),
# MAGIC           branch_cd VARCHAR(3),
# MAGIC           bus_pillar_cd VARCHAR(8),
# MAGIC           pillar_state_cd VARCHAR(8),
# MAGIC           division_cd VARCHAR(8),
# MAGIC           customer_cd VARCHAR(8),
# MAGIC           product_cd VARCHAR(18),
# MAGIC           supplier_cd VARCHAR(8),
# MAGIC           assignment_num BIGINT,
# MAGIC           assignment_start_dt TIMESTAMP,
# MAGIC           assignment_end_dt TIMESTAMP,
# MAGIC           assignment_elapsed_tim INT,
# MAGIC           assignment_suspend_tim INT,
# MAGIC           assignment_typ VARCHAR(1),
# MAGIC           assignment_status_cd VARCHAR(1),
# MAGIC           warehouse_work_schedule_cd VARCHAR(2),
# MAGIC           warehouse_reporting_group_cd VARCHAR(1),
# MAGIC           job_cd VARCHAR(10),
# MAGIC           work_unit_num BIGINT,
# MAGIC           work_unit_typ VARCHAR(1),
# MAGIC           work_unit_status_cd VARCHAR(3),
# MAGIC           work_unit_priority_num BIGINT,
# MAGIC           work_unit_start_dt TIMESTAMP,
# MAGIC           work_unit_completed_dt TIMESTAMP,
# MAGIC           work_unit_standard_unadjusted_tim INT,
# MAGIC           work_unit_standard_adj_tim FLOAT,
# MAGIC           work_unit_elapsed_tim INT,
# MAGIC           break_tim INT,
# MAGIC           lunch_tim INT,
# MAGIC           warmup_tim INT,
# MAGIC           delay_tim INT,
# MAGIC           case_cnt FLOAT,
# MAGIC           skip_cnt INT,
# MAGIC           from_location_cd VARCHAR(8),
# MAGIC           to_location_cd VARCHAR(8),
# MAGIC           current_pallet_num BIGINT,
# MAGIC           product_qty INT,
# MAGIC           pick_unit_qty INT,
# MAGIC           case_unit_qty INT,
# MAGIC           selector_out_qty INT,
# MAGIC           replenishment_qty INT,
# MAGIC           return_qty INT,
# MAGIC           actual_pick_qty INT,
# MAGIC           shift_start INT,
# MAGIC           shift_cd INT,
# MAGIC           residue_location_cd VARCHAR(8),
# MAGIC           selection_location_cd VARCHAR(8),
# MAGIC           storage_hi_cnt INT,
# MAGIC           storage_ti_cnt INT,
# MAGIC           catch_weight_control_ind VARCHAR(1),
# MAGIC           trip_num INT,
# MAGIC           trip_sequence_num INT,
# MAGIC           invoice_num VARCHAR(20),
# MAGIC           order_num VARCHAR(20),
# MAGIC           order_typ VARCHAR(8),
# MAGIC           segment_num INT,
# MAGIC           order_detail_num INT,
# MAGIC           purchase_order_num VARCHAR(18),
# MAGIC           po_create_dt TIMESTAMP,
# MAGIC           purchase_order_detail_num INT,
# MAGIC           product_wgt FLOAT,
# MAGIC           job_type_cd VARCHAR(1),
# MAGIC           job_work_type_cd VARCHAR(2),
# MAGIC           job_sub_function_cd VARCHAR(2),
# MAGIC           license_plate_num VARCHAR(24),
# MAGIC           warehouse_event_cd VARCHAR(8),
# MAGIC           replenishment_method VARCHAR(2),
# MAGIC           product_pack_qty INT,
# MAGIC           receipt_dt TIMESTAMP,
# MAGIC           receipt_verify_dt TIMESTAMP,
# MAGIC           appointment_num INT,
# MAGIC           overlap_unprod_sum_wu_elap_time INT,
# MAGIC           work_unit_pallet_cnt INT,
# MAGIC           orig_wu_actual_incl_walk_tim INT,
# MAGIC           adj_wu_actual_incl_walk_tim INT,
# MAGIC           other_tim INT,
# MAGIC           pick_type VARCHAR(30),
# MAGIC           pick_uom VARCHAR(30),
# MAGIC           outer_qty FLOAT,
# MAGIC           trans_orig_job_cd VARCHAR(10),
# MAGIC           trans_source_tbl VARCHAR(10),
# MAGIC           aassg_date_sk INT,
# MAGIC           stg_rec_hash_key VARCHAR(32),
# MAGIC           created_batch_no INT,
# MAGIC           updated_batch_no INT,
# MAGIC           created_dt TIMESTAMP,
# MAGIC           updated_dt TIMESTAMP,
# MAGIC           created_by VARCHAR(255),
# MAGIC           updated_by VARCHAR(255),
# MAGIC           source_system_cd INT,
# MAGIC           orig_work_unit_start_dt TIMESTAMP,
# MAGIC           orig_work_unit_elapsed_tim INT,
# MAGIC           whse_id INT,
# MAGIC           warehouse_branch VARCHAR(8),
# MAGIC           sup_employee_cd VARCHAR(30),
# MAGIC           delay_cd VARCHAR(10),
# MAGIC           supervisor_sk BIGINT,
# MAGIC           work_unit_created_by VARCHAR(10),
# MAGIC           pick_count FLOAT,
# MAGIC           fisc_year INT,
# MAGIC           assignment_std_tim INT,
# MAGIC           atr_emp_cd INT,
# MAGIC           atr_emp_sk BIGINT
# MAGIC       )

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC     create or replace temporary view fct_operational_event__dbt_tmp as
# MAGIC SELECT
# MAGIC     PK_HASH_SK                       AS pk_hash_sk,
# MAGIC     FCT_REC_HASH_KEY                 AS fct_rec_hash_key,
# MAGIC     REPORTING_DATE_SK                AS reporting_date_sk,
# MAGIC     WAREHOUSE_BRANCH_SK              AS warehouse_branch_sk,
# MAGIC     BRANCH_SK                        AS branch_sk,
# MAGIC     JOB_SK                           AS job_sk,
# MAGIC     EMPLOYEE_SK                      AS employee_sk,
# MAGIC     CUSTOMER_SK                      AS customer_sk,
# MAGIC     PRODUCT_SK                       AS product_sk,
# MAGIC     SUPPLIER_SK                      AS supplier_sk,
# MAGIC     REPORTING_DATE                   AS reporting_date,
# MAGIC     DC_ID                            AS dc_id,
# MAGIC     EMPLOYEE_CD                      AS employee_cd,
# MAGIC     BRANCH_CD                        AS branch_cd,
# MAGIC     BUS_PILLAR_CD                    AS bus_pillar_cd,
# MAGIC     PILLAR_STATE_CD                  AS pillar_state_cd,
# MAGIC     DIVISION_CD                      AS division_cd,
# MAGIC     CUSTOMER_CD                      AS customer_cd,
# MAGIC     PRODUCT_CD                       AS product_cd,
# MAGIC     SUPPLIER_CD                      AS supplier_cd,
# MAGIC     ASSIGNMENT_NUM                   AS assignment_num,
# MAGIC     ASSIGNMENT_START_DT              AS assignment_start_dt,
# MAGIC     ASSIGNMENT_END_DT                AS assignment_end_dt,
# MAGIC     ASSIGNMENT_ELAPSED_TIM           AS assignment_elapsed_tim,
# MAGIC     ASSIGNMENT_SUSPEND_TIM           AS assignment_suspend_tim,
# MAGIC     ASSIGNMENT_TYP                   AS assignment_typ,
# MAGIC     ASSIGNMENT_STATUS_CD             AS assignment_status_cd,
# MAGIC     WAREHOUSE_WORK_SCHEDULE_CD       AS warehouse_work_schedule_cd,
# MAGIC     WAREHOUSE_REPORTING_GROUP_CD     AS warehouse_reporting_group_cd,
# MAGIC     JOB_CD                           AS job_cd,
# MAGIC     WORK_UNIT_NUM                    AS work_unit_num,
# MAGIC     WORK_UNIT_TYP                    AS work_unit_typ,
# MAGIC     WORK_UNIT_STATUS_CD              AS work_unit_status_cd,
# MAGIC     WORK_UNIT_PRIORITY_NUM           AS work_unit_priority_num,
# MAGIC     WORK_UNIT_START_DT               AS work_unit_start_dt,
# MAGIC     WORK_UNIT_COMPLETED_DT           AS work_unit_completed_dt,
# MAGIC     WORK_UNIT_STANDARD_UNADJUSTED_TIM AS work_unit_standard_unadjusted_tim,
# MAGIC     WORK_UNIT_STANDARD_ADJ_TIM       AS work_unit_standard_adj_tim,
# MAGIC     WORK_UNIT_ELAPSED_TIM            AS work_unit_elapsed_tim,
# MAGIC     BREAK_TIM                        AS break_tim,
# MAGIC     LUNCH_TIM                        AS lunch_tim,
# MAGIC     WARMUP_TIM                       AS warmup_tim,
# MAGIC     DELAY_TIM                        AS delay_tim,
# MAGIC     CASE_CNT                         AS case_cnt,
# MAGIC     SKIP_CNT                         AS skip_cnt,
# MAGIC     FROM_LOCATION_CD                 AS from_location_cd,
# MAGIC     TO_LOCATION_CD                   AS to_location_cd,
# MAGIC     CURRENT_PALLET_NUM               AS current_pallet_num,
# MAGIC     PRODUCT_QTY                      AS product_qty,
# MAGIC     PICK_UNIT_QTY                    AS pick_unit_qty,
# MAGIC     CASE_UNIT_QTY                    AS case_unit_qty,
# MAGIC     SELECTOR_OUT_QTY                 AS selector_out_qty,
# MAGIC     REPLENISHMENT_QTY                AS replenishment_qty,
# MAGIC     RETURN_QTY                       AS return_qty,
# MAGIC     ACTUAL_PICK_QTY                  AS actual_pick_qty,
# MAGIC     SHIFT_START                      AS shift_start,
# MAGIC     SHIFT_CD                         AS shift_cd,
# MAGIC     RESIDUE_LOCATION_CD              AS residue_location_cd,
# MAGIC     SELECTION_LOCATION_CD            AS selection_location_cd,
# MAGIC     STORAGE_HI_CNT                   AS storage_hi_cnt,
# MAGIC     STORAGE_TI_CNT                   AS storage_ti_cnt,
# MAGIC     CATCH_WEIGHT_CONTROL_IND         AS catch_weight_control_ind,
# MAGIC     TRIP_NUM                         AS trip_num,
# MAGIC     TRIP_SEQUENCE_NUM                AS trip_sequence_num,
# MAGIC     INVOICE_NUM                      AS invoice_num,
# MAGIC     ORDER_NUM                        AS order_num,
# MAGIC     ORDER_TYP                        AS order_typ,
# MAGIC     SEGMENT_NUM                      AS segment_num,
# MAGIC     ORDER_DETAIL_NUM                 AS order_detail_num,
# MAGIC     PURCHASE_ORDER_NUM               AS purchase_order_num,
# MAGIC     PO_CREATE_DT                     AS po_create_dt,
# MAGIC     PURCHASE_ORDER_DETAIL_NUM        AS purchase_order_detail_num,
# MAGIC     PRODUCT_WGT                      AS product_wgt,
# MAGIC     JOB_TYPE_CD                      AS job_type_cd,
# MAGIC     JOB_WORK_TYPE_CD                 AS job_work_type_cd,
# MAGIC     JOB_SUB_FUNCTION_CD              AS job_sub_function_cd,
# MAGIC     LICENSE_PLATE_NUM                AS license_plate_num,
# MAGIC     WAREHOUSE_EVENT_CD               AS warehouse_event_cd,
# MAGIC     REPLENISHMENT_METHOD             AS replenishment_method,
# MAGIC     PRODUCT_PACK_QTY                 AS product_pack_qty,
# MAGIC     RECEIPT_DT                       AS receipt_dt,
# MAGIC     RECEIPT_VERIFY_DT                AS receipt_verify_dt,
# MAGIC     APPOINTMENT_NUM                  AS appointment_num,
# MAGIC     OVERLAP_UNPROD_SUM_WU_ELAP_TIME  AS overlap_unprod_sum_wu_elap_time,
# MAGIC     WORK_UNIT_PALLET_CNT             AS work_unit_pallet_cnt,
# MAGIC     ORIG_WU_ACTUAL_INCL_WALK_TIM     AS orig_wu_actual_incl_walk_tim,
# MAGIC     ADJ_WU_ACTUAL_INCL_WALK_TIM      AS adj_wu_actual_incl_walk_tim,
# MAGIC     OTHER_TIM                        AS other_tim,
# MAGIC     PICK_TYPE                        AS pick_type,
# MAGIC     PICK_UOM                         AS pick_uom,
# MAGIC     OUTER_QTY                        AS outer_qty,
# MAGIC     TRANS_ORIG_JOB_CD                AS trans_orig_job_cd,
# MAGIC     TRANS_SOURCE_TBL                 AS trans_source_tbl,
# MAGIC     AASSG_DATE_SK                    AS aassg_date_sk,
# MAGIC     STG_REC_HASH_KEY                 AS stg_rec_hash_key,
# MAGIC     CREATED_BATCH_NO                 AS created_batch_no,
# MAGIC     UPDATED_BATCH_NO                 AS updated_batch_no,
# MAGIC     CREATED_DT                       AS created_dt,
# MAGIC     UPDATED_DT                       AS updated_dt,
# MAGIC     CREATED_BY                       AS created_by,
# MAGIC     UPDATED_BY                       AS updated_by,
# MAGIC     SOURCE_SYSTEM_CD                 AS source_system_cd,
# MAGIC     ORIG_WORK_UNIT_START_DT          AS orig_work_unit_start_dt,
# MAGIC     ORIG_WORK_UNIT_ELAPSED_TIM       AS orig_work_unit_elapsed_tim,
# MAGIC     WHSE_ID                          AS whse_id,
# MAGIC     WAREHOUSE_BRANCH                 AS warehouse_branch,
# MAGIC     SUP_EMPLOYEE_CD                  AS sup_employee_cd,
# MAGIC     DELAY_CD                         AS delay_cd,
# MAGIC     SUPERVISOR_SK                    AS supervisor_sk,
# MAGIC     WORK_UNIT_CREATED_BY             AS work_unit_created_by,
# MAGIC     PICK_COUNT                       AS pick_count,
# MAGIC     FISC_YEAR                        AS fisc_year,
# MAGIC     ASSIGNMENT_STD_TIM               AS assignment_std_tim,
# MAGIC     ATR_EMP_CD                       AS atr_emp_cd,
# MAGIC     ATR_EMP_SK                       AS atr_emp_sk
# MAGIC FROM lh_cdm_stg.HANA_FCT_OPERATIONAL_EVENT
# MAGIC WHERE UPDATED_DT > (SELECT COALESCE(MAX(updated_dt), '1900-01-01') FROM lh_cdm_logstc.fct_operational_event)

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC   merge into lh_cdm_logstc.fct_operational_event as DBT_INTERNAL_DEST
# MAGIC       using fct_operational_event__dbt_tmp as DBT_INTERNAL_SOURCE
# MAGIC       on 
# MAGIC                   DBT_INTERNAL_SOURCE.pk_hash_sk = DBT_INTERNAL_DEST.pk_hash_sk
# MAGIC                and 
# MAGIC                   DBT_INTERNAL_SOURCE.fisc_year = DBT_INTERNAL_DEST.fisc_year
# MAGIC       when matched then update set
# MAGIC             pk_hash_sk = DBT_INTERNAL_SOURCE.pk_hash_sk,
# MAGIC             fct_rec_hash_key = DBT_INTERNAL_SOURCE.fct_rec_hash_key,
# MAGIC             reporting_date_sk = DBT_INTERNAL_SOURCE.reporting_date_sk,
# MAGIC             warehouse_branch_sk = DBT_INTERNAL_SOURCE.warehouse_branch_sk,
# MAGIC             branch_sk = DBT_INTERNAL_SOURCE.branch_sk,
# MAGIC             job_sk = DBT_INTERNAL_SOURCE.job_sk,
# MAGIC             employee_sk = DBT_INTERNAL_SOURCE.employee_sk,
# MAGIC             customer_sk = DBT_INTERNAL_SOURCE.customer_sk,
# MAGIC             product_sk = DBT_INTERNAL_SOURCE.product_sk,
# MAGIC             supplier_sk = DBT_INTERNAL_SOURCE.supplier_sk,
# MAGIC             reporting_date = DBT_INTERNAL_SOURCE.reporting_date,
# MAGIC             dc_id = DBT_INTERNAL_SOURCE.dc_id,
# MAGIC             employee_cd = DBT_INTERNAL_SOURCE.employee_cd,
# MAGIC             branch_cd = DBT_INTERNAL_SOURCE.branch_cd,
# MAGIC             bus_pillar_cd = DBT_INTERNAL_SOURCE.bus_pillar_cd,
# MAGIC             pillar_state_cd = DBT_INTERNAL_SOURCE.pillar_state_cd,
# MAGIC             division_cd = DBT_INTERNAL_SOURCE.division_cd,
# MAGIC             customer_cd = DBT_INTERNAL_SOURCE.customer_cd,
# MAGIC             product_cd = DBT_INTERNAL_SOURCE.product_cd,
# MAGIC             supplier_cd = DBT_INTERNAL_SOURCE.supplier_cd,
# MAGIC             assignment_num = DBT_INTERNAL_SOURCE.assignment_num,
# MAGIC             assignment_start_dt = DBT_INTERNAL_SOURCE.assignment_start_dt,
# MAGIC             assignment_end_dt = DBT_INTERNAL_SOURCE.assignment_end_dt,
# MAGIC             assignment_elapsed_tim = DBT_INTERNAL_SOURCE.assignment_elapsed_tim,
# MAGIC             assignment_suspend_tim = DBT_INTERNAL_SOURCE.assignment_suspend_tim,
# MAGIC             assignment_typ = DBT_INTERNAL_SOURCE.assignment_typ,
# MAGIC             assignment_status_cd = DBT_INTERNAL_SOURCE.assignment_status_cd,
# MAGIC             warehouse_work_schedule_cd = DBT_INTERNAL_SOURCE.warehouse_work_schedule_cd,
# MAGIC             warehouse_reporting_group_cd = DBT_INTERNAL_SOURCE.warehouse_reporting_group_cd,
# MAGIC             job_cd = DBT_INTERNAL_SOURCE.job_cd,
# MAGIC             work_unit_num = DBT_INTERNAL_SOURCE.work_unit_num,
# MAGIC             work_unit_typ = DBT_INTERNAL_SOURCE.work_unit_typ,
# MAGIC             work_unit_status_cd = DBT_INTERNAL_SOURCE.work_unit_status_cd,
# MAGIC             work_unit_priority_num = DBT_INTERNAL_SOURCE.work_unit_priority_num,
# MAGIC             work_unit_start_dt = DBT_INTERNAL_SOURCE.work_unit_start_dt,
# MAGIC             work_unit_completed_dt = DBT_INTERNAL_SOURCE.work_unit_completed_dt,
# MAGIC             work_unit_standard_unadjusted_tim = DBT_INTERNAL_SOURCE.work_unit_standard_unadjusted_tim,
# MAGIC             work_unit_standard_adj_tim = DBT_INTERNAL_SOURCE.work_unit_standard_adj_tim,
# MAGIC             work_unit_elapsed_tim = DBT_INTERNAL_SOURCE.work_unit_elapsed_tim,
# MAGIC             break_tim = DBT_INTERNAL_SOURCE.break_tim,
# MAGIC             lunch_tim = DBT_INTERNAL_SOURCE.lunch_tim,
# MAGIC             warmup_tim = DBT_INTERNAL_SOURCE.warmup_tim,
# MAGIC             delay_tim = DBT_INTERNAL_SOURCE.delay_tim,
# MAGIC             case_cnt = DBT_INTERNAL_SOURCE.case_cnt,
# MAGIC             skip_cnt = DBT_INTERNAL_SOURCE.skip_cnt,
# MAGIC             from_location_cd = DBT_INTERNAL_SOURCE.from_location_cd,
# MAGIC             to_location_cd = DBT_INTERNAL_SOURCE.to_location_cd,
# MAGIC             current_pallet_num = DBT_INTERNAL_SOURCE.current_pallet_num,
# MAGIC             product_qty = DBT_INTERNAL_SOURCE.product_qty,
# MAGIC             pick_unit_qty = DBT_INTERNAL_SOURCE.pick_unit_qty,
# MAGIC             case_unit_qty = DBT_INTERNAL_SOURCE.case_unit_qty,
# MAGIC             selector_out_qty = DBT_INTERNAL_SOURCE.selector_out_qty,
# MAGIC             replenishment_qty = DBT_INTERNAL_SOURCE.replenishment_qty,
# MAGIC             return_qty = DBT_INTERNAL_SOURCE.return_qty,
# MAGIC             actual_pick_qty = DBT_INTERNAL_SOURCE.actual_pick_qty,
# MAGIC             shift_start = DBT_INTERNAL_SOURCE.shift_start,
# MAGIC             shift_cd = DBT_INTERNAL_SOURCE.shift_cd,
# MAGIC             residue_location_cd = DBT_INTERNAL_SOURCE.residue_location_cd,
# MAGIC             selection_location_cd = DBT_INTERNAL_SOURCE.selection_location_cd,
# MAGIC             storage_hi_cnt = DBT_INTERNAL_SOURCE.storage_hi_cnt,
# MAGIC             storage_ti_cnt = DBT_INTERNAL_SOURCE.storage_ti_cnt,
# MAGIC             catch_weight_control_ind = DBT_INTERNAL_SOURCE.catch_weight_control_ind,
# MAGIC             trip_num = DBT_INTERNAL_SOURCE.trip_num,
# MAGIC             trip_sequence_num = DBT_INTERNAL_SOURCE.trip_sequence_num,
# MAGIC             invoice_num = DBT_INTERNAL_SOURCE.invoice_num,
# MAGIC             order_num = DBT_INTERNAL_SOURCE.order_num,
# MAGIC             order_typ = DBT_INTERNAL_SOURCE.order_typ,
# MAGIC             segment_num = DBT_INTERNAL_SOURCE.segment_num,
# MAGIC             order_detail_num = DBT_INTERNAL_SOURCE.order_detail_num,
# MAGIC             purchase_order_num = DBT_INTERNAL_SOURCE.purchase_order_num,
# MAGIC             po_create_dt = DBT_INTERNAL_SOURCE.po_create_dt,
# MAGIC             purchase_order_detail_num = DBT_INTERNAL_SOURCE.purchase_order_detail_num,
# MAGIC             product_wgt = DBT_INTERNAL_SOURCE.product_wgt,
# MAGIC             job_type_cd = DBT_INTERNAL_SOURCE.job_type_cd,
# MAGIC             job_work_type_cd = DBT_INTERNAL_SOURCE.job_work_type_cd,
# MAGIC             job_sub_function_cd = DBT_INTERNAL_SOURCE.job_sub_function_cd,
# MAGIC             license_plate_num = DBT_INTERNAL_SOURCE.license_plate_num,
# MAGIC             warehouse_event_cd = DBT_INTERNAL_SOURCE.warehouse_event_cd,
# MAGIC             replenishment_method = DBT_INTERNAL_SOURCE.replenishment_method,
# MAGIC             product_pack_qty = DBT_INTERNAL_SOURCE.product_pack_qty,
# MAGIC             receipt_dt = DBT_INTERNAL_SOURCE.receipt_dt,
# MAGIC             receipt_verify_dt = DBT_INTERNAL_SOURCE.receipt_verify_dt,
# MAGIC             appointment_num = DBT_INTERNAL_SOURCE.appointment_num,
# MAGIC             overlap_unprod_sum_wu_elap_time = DBT_INTERNAL_SOURCE.overlap_unprod_sum_wu_elap_time,
# MAGIC             work_unit_pallet_cnt = DBT_INTERNAL_SOURCE.work_unit_pallet_cnt,
# MAGIC             orig_wu_actual_incl_walk_tim = DBT_INTERNAL_SOURCE.orig_wu_actual_incl_walk_tim,
# MAGIC             adj_wu_actual_incl_walk_tim = DBT_INTERNAL_SOURCE.adj_wu_actual_incl_walk_tim,
# MAGIC             other_tim = DBT_INTERNAL_SOURCE.other_tim,
# MAGIC             pick_type = DBT_INTERNAL_SOURCE.pick_type,
# MAGIC             pick_uom = DBT_INTERNAL_SOURCE.pick_uom,
# MAGIC             outer_qty = DBT_INTERNAL_SOURCE.outer_qty,
# MAGIC             trans_orig_job_cd = DBT_INTERNAL_SOURCE.trans_orig_job_cd,
# MAGIC             trans_source_tbl = DBT_INTERNAL_SOURCE.trans_source_tbl,
# MAGIC             aassg_date_sk = DBT_INTERNAL_SOURCE.aassg_date_sk,
# MAGIC             stg_rec_hash_key = DBT_INTERNAL_SOURCE.stg_rec_hash_key,
# MAGIC             created_batch_no = DBT_INTERNAL_SOURCE.created_batch_no,
# MAGIC             updated_batch_no = DBT_INTERNAL_SOURCE.updated_batch_no,
# MAGIC             created_dt = DBT_INTERNAL_SOURCE.created_dt,
# MAGIC             updated_dt = DBT_INTERNAL_SOURCE.updated_dt,
# MAGIC             created_by = DBT_INTERNAL_SOURCE.created_by,
# MAGIC             updated_by = DBT_INTERNAL_SOURCE.updated_by,
# MAGIC             source_system_cd = DBT_INTERNAL_SOURCE.source_system_cd,
# MAGIC             orig_work_unit_start_dt = DBT_INTERNAL_SOURCE.orig_work_unit_start_dt,
# MAGIC             orig_work_unit_elapsed_tim = DBT_INTERNAL_SOURCE.orig_work_unit_elapsed_tim,
# MAGIC             whse_id = DBT_INTERNAL_SOURCE.whse_id,
# MAGIC             warehouse_branch = DBT_INTERNAL_SOURCE.warehouse_branch,
# MAGIC             sup_employee_cd = DBT_INTERNAL_SOURCE.sup_employee_cd,
# MAGIC             delay_cd = DBT_INTERNAL_SOURCE.delay_cd,
# MAGIC             supervisor_sk = DBT_INTERNAL_SOURCE.supervisor_sk,
# MAGIC             work_unit_created_by = DBT_INTERNAL_SOURCE.work_unit_created_by,
# MAGIC             pick_count = DBT_INTERNAL_SOURCE.pick_count,
# MAGIC             fisc_year = DBT_INTERNAL_SOURCE.fisc_year,
# MAGIC             assignment_std_tim = DBT_INTERNAL_SOURCE.assignment_std_tim,
# MAGIC             atr_emp_cd = DBT_INTERNAL_SOURCE.atr_emp_cd,
# MAGIC             atr_emp_sk = DBT_INTERNAL_SOURCE.atr_emp_sk
# MAGIC       when not matched then insert (pk_hash_sk, fct_rec_hash_key, reporting_date_sk, warehouse_branch_sk, branch_sk, job_sk, employee_sk, customer_sk, product_sk, supplier_sk, reporting_date, dc_id, employee_cd, branch_cd, bus_pillar_cd, pillar_state_cd, division_cd, customer_cd, product_cd, supplier_cd, assignment_num, assignment_start_dt, assignment_end_dt, assignment_elapsed_tim, assignment_suspend_tim, assignment_typ, assignment_status_cd, warehouse_work_schedule_cd, warehouse_reporting_group_cd, job_cd, work_unit_num, work_unit_typ, work_unit_status_cd, work_unit_priority_num, work_unit_start_dt, work_unit_completed_dt, work_unit_standard_unadjusted_tim, work_unit_standard_adj_tim, work_unit_elapsed_tim, break_tim, lunch_tim, warmup_tim, delay_tim, case_cnt, skip_cnt, from_location_cd, to_location_cd, current_pallet_num, product_qty, pick_unit_qty, case_unit_qty, selector_out_qty, replenishment_qty, return_qty, actual_pick_qty, shift_start, shift_cd, residue_location_cd, selection_location_cd, storage_hi_cnt, storage_ti_cnt, catch_weight_control_ind, trip_num, trip_sequence_num, invoice_num, order_num, order_typ, segment_num, order_detail_num, purchase_order_num, po_create_dt, purchase_order_detail_num, product_wgt, job_type_cd, job_work_type_cd, job_sub_function_cd, license_plate_num, warehouse_event_cd, replenishment_method, product_pack_qty, receipt_dt, receipt_verify_dt, appointment_num, overlap_unprod_sum_wu_elap_time, work_unit_pallet_cnt, orig_wu_actual_incl_walk_tim, adj_wu_actual_incl_walk_tim, other_tim, pick_type, pick_uom, outer_qty, trans_orig_job_cd, trans_source_tbl, aassg_date_sk, stg_rec_hash_key, created_batch_no, updated_batch_no, created_dt, updated_dt, created_by, updated_by, source_system_cd, orig_work_unit_start_dt, orig_work_unit_elapsed_tim, whse_id, warehouse_branch, sup_employee_cd, delay_cd, supervisor_sk, work_unit_created_by, pick_count, fisc_year, assignment_std_tim, atr_emp_cd, atr_emp_sk)
# MAGIC       values (DBT_INTERNAL_SOURCE.pk_hash_sk, DBT_INTERNAL_SOURCE.fct_rec_hash_key, DBT_INTERNAL_SOURCE.reporting_date_sk, DBT_INTERNAL_SOURCE.warehouse_branch_sk, DBT_INTERNAL_SOURCE.branch_sk, DBT_INTERNAL_SOURCE.job_sk, DBT_INTERNAL_SOURCE.employee_sk, DBT_INTERNAL_SOURCE.customer_sk, DBT_INTERNAL_SOURCE.product_sk, DBT_INTERNAL_SOURCE.supplier_sk, DBT_INTERNAL_SOURCE.reporting_date, DBT_INTERNAL_SOURCE.dc_id, DBT_INTERNAL_SOURCE.employee_cd, DBT_INTERNAL_SOURCE.branch_cd, DBT_INTERNAL_SOURCE.bus_pillar_cd, DBT_INTERNAL_SOURCE.pillar_state_cd, DBT_INTERNAL_SOURCE.division_cd, DBT_INTERNAL_SOURCE.customer_cd, DBT_INTERNAL_SOURCE.product_cd, DBT_INTERNAL_SOURCE.supplier_cd, DBT_INTERNAL_SOURCE.assignment_num, DBT_INTERNAL_SOURCE.assignment_start_dt, DBT_INTERNAL_SOURCE.assignment_end_dt, DBT_INTERNAL_SOURCE.assignment_elapsed_tim, DBT_INTERNAL_SOURCE.assignment_suspend_tim, DBT_INTERNAL_SOURCE.assignment_typ, DBT_INTERNAL_SOURCE.assignment_status_cd, DBT_INTERNAL_SOURCE.warehouse_work_schedule_cd, DBT_INTERNAL_SOURCE.warehouse_reporting_group_cd, DBT_INTERNAL_SOURCE.job_cd, DBT_INTERNAL_SOURCE.work_unit_num, DBT_INTERNAL_SOURCE.work_unit_typ, DBT_INTERNAL_SOURCE.work_unit_status_cd, DBT_INTERNAL_SOURCE.work_unit_priority_num, DBT_INTERNAL_SOURCE.work_unit_start_dt, DBT_INTERNAL_SOURCE.work_unit_completed_dt, DBT_INTERNAL_SOURCE.work_unit_standard_unadjusted_tim, DBT_INTERNAL_SOURCE.work_unit_standard_adj_tim, DBT_INTERNAL_SOURCE.work_unit_elapsed_tim, DBT_INTERNAL_SOURCE.break_tim, DBT_INTERNAL_SOURCE.lunch_tim, DBT_INTERNAL_SOURCE.warmup_tim, DBT_INTERNAL_SOURCE.delay_tim, DBT_INTERNAL_SOURCE.case_cnt, DBT_INTERNAL_SOURCE.skip_cnt, DBT_INTERNAL_SOURCE.from_location_cd, DBT_INTERNAL_SOURCE.to_location_cd, DBT_INTERNAL_SOURCE.current_pallet_num, DBT_INTERNAL_SOURCE.product_qty, DBT_INTERNAL_SOURCE.pick_unit_qty, DBT_INTERNAL_SOURCE.case_unit_qty, DBT_INTERNAL_SOURCE.selector_out_qty, DBT_INTERNAL_SOURCE.replenishment_qty, DBT_INTERNAL_SOURCE.return_qty, DBT_INTERNAL_SOURCE.actual_pick_qty, DBT_INTERNAL_SOURCE.shift_start, DBT_INTERNAL_SOURCE.shift_cd, DBT_INTERNAL_SOURCE.residue_location_cd, DBT_INTERNAL_SOURCE.selection_location_cd, DBT_INTERNAL_SOURCE.storage_hi_cnt, DBT_INTERNAL_SOURCE.storage_ti_cnt, DBT_INTERNAL_SOURCE.catch_weight_control_ind, DBT_INTERNAL_SOURCE.trip_num, DBT_INTERNAL_SOURCE.trip_sequence_num, DBT_INTERNAL_SOURCE.invoice_num, DBT_INTERNAL_SOURCE.order_num, DBT_INTERNAL_SOURCE.order_typ, DBT_INTERNAL_SOURCE.segment_num, DBT_INTERNAL_SOURCE.order_detail_num, DBT_INTERNAL_SOURCE.purchase_order_num, DBT_INTERNAL_SOURCE.po_create_dt, DBT_INTERNAL_SOURCE.purchase_order_detail_num, DBT_INTERNAL_SOURCE.product_wgt, DBT_INTERNAL_SOURCE.job_type_cd, DBT_INTERNAL_SOURCE.job_work_type_cd, DBT_INTERNAL_SOURCE.job_sub_function_cd, DBT_INTERNAL_SOURCE.license_plate_num, DBT_INTERNAL_SOURCE.warehouse_event_cd, DBT_INTERNAL_SOURCE.replenishment_method, DBT_INTERNAL_SOURCE.product_pack_qty, DBT_INTERNAL_SOURCE.receipt_dt, DBT_INTERNAL_SOURCE.receipt_verify_dt, DBT_INTERNAL_SOURCE.appointment_num, DBT_INTERNAL_SOURCE.overlap_unprod_sum_wu_elap_time, DBT_INTERNAL_SOURCE.work_unit_pallet_cnt, DBT_INTERNAL_SOURCE.orig_wu_actual_incl_walk_tim, DBT_INTERNAL_SOURCE.adj_wu_actual_incl_walk_tim, DBT_INTERNAL_SOURCE.other_tim, DBT_INTERNAL_SOURCE.pick_type, DBT_INTERNAL_SOURCE.pick_uom, DBT_INTERNAL_SOURCE.outer_qty, DBT_INTERNAL_SOURCE.trans_orig_job_cd, DBT_INTERNAL_SOURCE.trans_source_tbl, DBT_INTERNAL_SOURCE.aassg_date_sk, DBT_INTERNAL_SOURCE.stg_rec_hash_key, DBT_INTERNAL_SOURCE.created_batch_no, DBT_INTERNAL_SOURCE.updated_batch_no, DBT_INTERNAL_SOURCE.created_dt, DBT_INTERNAL_SOURCE.updated_dt, DBT_INTERNAL_SOURCE.created_by, DBT_INTERNAL_SOURCE.updated_by, DBT_INTERNAL_SOURCE.source_system_cd, DBT_INTERNAL_SOURCE.orig_work_unit_start_dt, DBT_INTERNAL_SOURCE.orig_work_unit_elapsed_tim, DBT_INTERNAL_SOURCE.whse_id, DBT_INTERNAL_SOURCE.warehouse_branch, DBT_INTERNAL_SOURCE.sup_employee_cd, DBT_INTERNAL_SOURCE.delay_cd, DBT_INTERNAL_SOURCE.supervisor_sk, DBT_INTERNAL_SOURCE.work_unit_created_by, DBT_INTERNAL_SOURCE.pick_count, DBT_INTERNAL_SOURCE.fisc_year, DBT_INTERNAL_SOURCE.assignment_std_tim, DBT_INTERNAL_SOURCE.atr_emp_cd, DBT_INTERNAL_SOURCE.atr_emp_sk)

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }
