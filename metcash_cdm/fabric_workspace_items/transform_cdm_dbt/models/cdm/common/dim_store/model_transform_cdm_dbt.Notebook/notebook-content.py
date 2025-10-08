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
        SET spark.sql.legacy.parquet.datetimeRebaseModeInWrite = LEGACY'''

for s in sql.split(';\n'):
    spark.sql(s)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


sql = '''
        SET spark.sql.legacy.parquet.datetimeRebaseModeInRead = LEGACY'''

for s in sql.split(';\n'):
    spark.sql(s)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


sql = '''
CREATE TABLE IF NOT EXISTS lh_cdm_cmn.dim_store (
          store_sk BIGINT,
          store_id BIGINT,
          recent_store_nm STRING,
          main_address_line STRING,
          main_address_suburb STRING,
          main_address_post_cd STRING,
          main_address_state_cd STRING,
          main_address_country_cd STRING,
          account_typ STRING,
          address_id DECIMAL(10,0),
          administration_state_cd STRING,
          advantage_amex_ind STRING,
          advantage_atm_ind STRING,
          advantage_eft_ind STRING,
          advantage_oem_ind STRING,
          advantage_telstra_ind STRING,
          bakery_department_flg STRING,
          banner_typ STRING,
          mso_cd STRING,
          mso_nm STRING,
          bpmg_business_plan_ind STRING,
          bpmg_signed_ind STRING,
          bpmg_trained_ind STRING,
          call_cycle STRING,
          car_park_spaces_cd STRING,
          car_park_spaces_dsc STRING,
          car_park_spaces_flg STRING,
          centre_id DECIMAL(10,0),
          chain_cd STRING,
          channel_ref_num DECIMAL(1,0),
          channel_ref_store_count DECIMAL(10,0),
          channel_report_grp_cd STRING,
          channel_type_cd STRING,
          columbus_additional_wh_week DECIMAL(10,0),
          columbus_gm_ind STRING,
          columbus_likelihood STRING,
          columbus_recommendation_dsc STRING,
          columbus_recommendation_mths DECIMAL(3,0),
          columbus_recommendation_nm STRING,
          columbus_recommendation_ref STRING,
          columbus_recommendation_typ STRING,
          columbus_red_flg_ind STRING,
          columbus_region_nm STRING,
          columbus_region_ref STRING,
          columbus_report_dt TIMESTAMP,
          columbus_report_part DECIMAL(1,0),
          columbus_responsibility STRING,
          columbus_state_response_dsc STRING,
          columbus_state_response_dt TIMESTAMP,
          company_nm STRING,
          competition_cd STRING,
          competition_dsc STRING,
          competition_list_nm STRING,
          condition_cd STRING,
          condition_dsc STRING,
          contact_email STRING,
          contact_fax_num STRING,
          contact_mobile_num STRING,
          contact_nm STRING,
          contact_phone_num STRING,
          core_range_cd STRING,
          core_range_dsc STRING,
          deli_department_flg STRING,
          dsa_commencement TIMESTAMP,
          dsa_exit_dt TIMESTAMP,
          entry_access_cd STRING,
          entry_access_dsc STRING,
          exception_type STRING,
          external_grocery_cd STRING,
          external_liquor_cd STRING,
          fruit_and_veg_department_flg STRING,
          grading_score DECIMAL(10,0),
          last_call_dt TIMESTAMP,
          lenards_chicken_department_flg STRING,
          liquor_department_flg STRING,
          location_typ STRING,
          main_or_local_cd STRING,
          main_or_local_dsc STRING,
          map_info_style STRING,
          meat_department_flg STRING,
          mega_banner_group_cd STRING,
          mega_banner_group_nm STRING,
          offer_cd STRING,
          offer_dsc STRING,
          petrol_ind STRING,
          previous_banner_group_cd STRING,
          previous_banner_group_nm STRING,
          previous_customer_state_cd STRING,
          previous_store_channel_cd STRING,
          previous_store_channel_dt TIMESTAMP,
          product_range_type STRING,
          program_type STRING,
          public_store_id STRING,
          rebate_type STRING,
          recent_banner_group_cd STRING,
          recent_banner_group_nm STRING,
          recent_customer_state_cd STRING,
          reference_basket STRING,
          retail_banner_group_cd STRING,
          retail_banner_group_nm STRING,
          retail_data_depend_lease_ind STRING,
          retail_region_cd STRING,
          retail_region_nm STRING,
          retail_sales DECIMAL(17,5),
          retail_sales_1 DOUBLE,
          retail_sales_2 DOUBLE,
          retail_sales_3 DOUBLE,
          retail_sales_4 DOUBLE,
          retail_sales_5 DOUBLE,
          retail_sales_cd STRING,
          retail_sales_pre DOUBLE,
          retail_smtrs DECIMAL(17,5),
          retail_smtrs_cd STRING,
          retail_venue_cd STRING,
          retail_venue_nm STRING,
          rms_fee_pct DOUBLE,
          rms_participation_ind STRING,
          rms_service_provider_cd STRING,
          rms_service_provider_nm STRING,
          rms_service_typ STRING,
          rms_territory_cd STRING,
          rms_territory_nm STRING,
          scan_start_dt TIMESTAMP,
          scan_store_flg STRING,
          seafood_department_flg STRING,
          specific_recommendation_dsc STRING,
          specific_recommendation_typ STRING,
          store_benchmark_group_cd STRING,
          store_channel_cd STRING,
          store_closed_dt TIMESTAMP,
          store_location_cd STRING,
          store_open_dt TIMESTAMP,
          store_owner_nm STRING,
          store_smtrs DECIMAL(17,5),
          store_status_cd STRING,
          store_status_dsc STRING,
          store_type_cd STRING,
          super_banner_group_cd STRING,
          super_banner_group_nm STRING,
          supplier_cd STRING,
          tier_cd STRING,
          tier_nm STRING,
          trading_days DECIMAL(1,0),
          village_cd STRING,
          village_dsc STRING,
          village_nm STRING,
          village_state STRING,
          withdrawals_1 DOUBLE,
          withdrawals_2 DOUBLE,
          withdrawals_3 DOUBLE,
          withdrawals_4 DOUBLE,
          withdrawals_5 DOUBLE,
          withdrawals_pre DOUBLE,
          year_graded DECIMAL(5,0),
          retail_company_ind STRING,
          cpr_required_ind STRING,
          active_flag STRING,
          created_batch_no DECIMAL(10,0),
          updated_batch_no DECIMAL(10,0),
          created_dt TIMESTAMP,
          updated_dt TIMESTAMP,
          created_by STRING,
          updated_by STRING,
          source_system_cd INT,
          upsert_flag DECIMAL(10,0)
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
    create or replace temporary view dim_store__dbt_tmp as
SELECT
    STORE_SK                          AS store_sk,
    STORE_ID                          AS store_id,
    RECENT_STORE_NM                   AS recent_store_nm,
    MAIN_ADDRESS_LINE                 AS main_address_line,
    MAIN_ADDRESS_SUBURB               AS main_address_suburb,
    MAIN_ADDRESS_POST_CD              AS main_address_post_cd,
    MAIN_ADDRESS_STATE_CD             AS main_address_state_cd,
    MAIN_ADDRESS_COUNTRY_CD           AS main_address_country_cd,
    ACCOUNT_TYP                       AS account_typ,
    ADDRESS_ID                        AS address_id,
    ADMINISTRATION_STATE_CD           AS administration_state_cd,
    ADVANTAGE_AMEX_IND                AS advantage_amex_ind,
    ADVANTAGE_ATM_IND                 AS advantage_atm_ind,
    ADVANTAGE_EFT_IND                 AS advantage_eft_ind,
    ADVANTAGE_OEM_IND                 AS advantage_oem_ind,
    ADVANTAGE_TELSTRA_IND             AS advantage_telstra_ind,
    BAKERY_DEPARTMENT_FLG             AS bakery_department_flg,
    BANNER_TYP                        AS banner_typ,
    MSO_CD                            AS mso_cd,
    MSO_NM                            AS mso_nm,
    BPMG_BUSINESS_PLAN_IND            AS bpmg_business_plan_ind,
    BPMG_SIGNED_IND                   AS bpmg_signed_ind,
    BPMG_TRAINED_IND                  AS bpmg_trained_ind,
    CALL_CYCLE                        AS call_cycle,
    CAR_PARK_SPACES_CD                AS car_park_spaces_cd,
    CAR_PARK_SPACES_DSC               AS car_park_spaces_dsc,
    CAR_PARK_SPACES_FLG               AS car_park_spaces_flg,
    CENTRE_ID                         AS centre_id,
    CHAIN_CD                          AS chain_cd,
    CHANNEL_REF_NUM                   AS channel_ref_num,
    CHANNEL_REF_STORE_COUNT           AS channel_ref_store_count,
    CHANNEL_REPORT_GRP_CD             AS channel_report_grp_cd,
    CHANNEL_TYPE_CD                   AS channel_type_cd,
    COLUMBUS_ADDITIONAL_WH_WEEK       AS columbus_additional_wh_week,
    COLUMBUS_GM_IND                   AS columbus_gm_ind,
    COLUMBUS_LIKELIHOOD               AS columbus_likelihood,
    COLUMBUS_RECOMMENDATION_DSC       AS columbus_recommendation_dsc,
    COLUMBUS_RECOMMENDATION_MTHS      AS columbus_recommendation_mths,
    COLUMBUS_RECOMMENDATION_NM        AS columbus_recommendation_nm,
    COLUMBUS_RECOMMENDATION_REF       AS columbus_recommendation_ref,
    COLUMBUS_RECOMMENDATION_TYP       AS columbus_recommendation_typ,
    COLUMBUS_RED_FLG_IND              AS columbus_red_flg_ind,
    COLUMBUS_REGION_NM                AS columbus_region_nm,
    COLUMBUS_REGION_REF               AS columbus_region_ref,
    COLUMBUS_REPORT_DT                AS columbus_report_dt,
    COLUMBUS_REPORT_PART              AS columbus_report_part,
    COLUMBUS_RESPONSIBILITY           AS columbus_responsibility,
    COLUMBUS_STATE_RESPONSE_DSC       AS columbus_state_response_dsc,
    COLUMBUS_STATE_RESPONSE_DT        AS columbus_state_response_dt,
    COMPANY_NM                        AS company_nm,
    COMPETITION_CD                    AS competition_cd,
    COMPETITION_DSC                   AS competition_dsc,
    COMPETITION_LIST_NM               AS competition_list_nm,
    CONDITION_CD                      AS condition_cd,
    CONDITION_DSC                     AS condition_dsc,
    CONTACT_EMAIL                     AS contact_email,
    CONTACT_FAX_NUM                   AS contact_fax_num,
    CONTACT_MOBILE_NUM                AS contact_mobile_num,
    CONTACT_NM                        AS contact_nm,
    CONTACT_PHONE_NUM                 AS contact_phone_num,
    CORE_RANGE_CD                     AS core_range_cd,
    CORE_RANGE_DSC                    AS core_range_dsc,
    DELI_DEPARTMENT_FLG               AS deli_department_flg,
    DSA_COMMENCEMENT                  AS dsa_commencement,
    DSA_EXIT_DT                       AS dsa_exit_dt,
    ENTRY_ACCESS_CD                   AS entry_access_cd,
    ENTRY_ACCESS_DSC                  AS entry_access_dsc,
    EXCEPTION_TYPE                    AS exception_type,
    EXTERNAL_GROCERY_CD               AS external_grocery_cd,
    EXTERNAL_LIQUOR_CD                AS external_liquor_cd,
    FRUIT_AND_VEG_DEPARTMENT_FLG      AS fruit_and_veg_department_flg,
    GRADING_SCORE                     AS grading_score,
    LAST_CALL_DT                      AS last_call_dt,
    LENARDS_CHICKEN_DEPARTMENT_FLG    AS lenards_chicken_department_flg,
    LIQUOR_DEPARTMENT_FLG             AS liquor_department_flg,
    LOCATION_TYP                      AS location_typ,
    MAIN_OR_LOCAL_CD                  AS main_or_local_cd,
    MAIN_OR_LOCAL_DSC                 AS main_or_local_dsc,
    MAP_INFO_STYLE                    AS map_info_style,
    MEAT_DEPARTMENT_FLG               AS meat_department_flg,
    MEGA_BANNER_GROUP_CD              AS mega_banner_group_cd,
    MEGA_BANNER_GROUP_NM              AS mega_banner_group_nm,
    OFFER_CD                          AS offer_cd,
    OFFER_DSC                         AS offer_dsc,
    PETROL_IND                        AS petrol_ind,
    PREVIOUS_BANNER_GROUP_CD          AS previous_banner_group_cd,
    PREVIOUS_BANNER_GROUP_NM          AS previous_banner_group_nm,
    PREVIOUS_CUSTOMER_STATE_CD        AS previous_customer_state_cd,
    PREVIOUS_STORE_CHANNEL_CD         AS previous_store_channel_cd,
    PREVIOUS_STORE_CHANNEL_DT         AS previous_store_channel_dt,
    PRODUCT_RANGE_TYPE                AS product_range_type,
    PROGRAM_TYPE                      AS program_type,
    PUBLIC_STORE_ID                   AS public_store_id,
    REBATE_TYPE                       AS rebate_type,
    RECENT_BANNER_GROUP_CD            AS recent_banner_group_cd,
    RECENT_BANNER_GROUP_NM            AS recent_banner_group_nm,
    RECENT_CUSTOMER_STATE_CD          AS recent_customer_state_cd,
    REFERENCE_BASKET                  AS reference_basket,
    RETAIL_BANNER_GROUP_CD            AS retail_banner_group_cd,
    RETAIL_BANNER_GROUP_NM            AS retail_banner_group_nm,
    RETAIL_DATA_DEPEND_LEASE_IND      AS retail_data_depend_lease_ind,
    RETAIL_REGION_CD                  AS retail_region_cd,
    RETAIL_REGION_NM                  AS retail_region_nm,
    RETAIL_SALES                      AS retail_sales,
    RETAIL_SALES_1                    AS retail_sales_1,
    RETAIL_SALES_2                    AS retail_sales_2,
    RETAIL_SALES_3                    AS retail_sales_3,
    RETAIL_SALES_4                    AS retail_sales_4,
    RETAIL_SALES_5                    AS retail_sales_5,
    RETAIL_SALES_CD                   AS retail_sales_cd,
    RETAIL_SALES_PRE                  AS retail_sales_pre,
    RETAIL_SMTRS                      AS retail_smtrs,
    RETAIL_SMTRS_CD                   AS retail_smtrs_cd,
    RETAIL_VENUE_CD                   AS retail_venue_cd,
    RETAIL_VENUE_NM                   AS retail_venue_nm,
    RMS_FEE_PCT                       AS rms_fee_pct,
    RMS_PARTICIPATION_IND             AS rms_participation_ind,
    RMS_SERVICE_PROVIDER_CD           AS rms_service_provider_cd,
    RMS_SERVICE_PROVIDER_NM           AS rms_service_provider_nm,
    RMS_SERVICE_TYP                   AS rms_service_typ,
    RMS_TERRITORY_CD                  AS rms_territory_cd,
    RMS_TERRITORY_NM                  AS rms_territory_nm,
    SCAN_START_DT                     AS scan_start_dt,
    SCAN_STORE_FLG                    AS scan_store_flg,
    SEAFOOD_DEPARTMENT_FLG            AS seafood_department_flg,
    SPECIFIC_RECOMMENDATION_DSC       AS specific_recommendation_dsc,
    SPECIFIC_RECOMMENDATION_TYP       AS specific_recommendation_typ,
    STORE_BENCHMARK_GROUP_CD          AS store_benchmark_group_cd,
    STORE_CHANNEL_CD                  AS store_channel_cd,
    STORE_CLOSED_DT                   AS store_closed_dt,
    STORE_LOCATION_CD                 AS store_location_cd,
    STORE_OPEN_DT                     AS store_open_dt,
    STORE_OWNER_NM                    AS store_owner_nm,
    STORE_SMTRS                       AS store_smtrs,
    STORE_STATUS_CD                   AS store_status_cd,
    STORE_STATUS_DSC                  AS store_status_dsc,
    STORE_TYPE_CD                     AS store_type_cd,
    SUPER_BANNER_GROUP_CD             AS super_banner_group_cd,
    SUPER_BANNER_GROUP_NM             AS super_banner_group_nm,
    SUPPLIER_CD                       AS supplier_cd,
    TIER_CD                           AS tier_cd,
    TIER_NM                           AS tier_nm,
    TRADING_DAYS                      AS trading_days,
    VILLAGE_CD                        AS village_cd,
    VILLAGE_DSC                       AS village_dsc,
    VILLAGE_NM                        AS village_nm,
    VILLAGE_STATE                     AS village_state,
    WITHDRAWALS_1                     AS withdrawals_1,
    WITHDRAWALS_2                     AS withdrawals_2,
    WITHDRAWALS_3                     AS withdrawals_3,
    WITHDRAWALS_4                     AS withdrawals_4,
    WITHDRAWALS_5                     AS withdrawals_5,
    WITHDRAWALS_PRE                   AS withdrawals_pre,
    YEAR_GRADED                       AS year_graded,
    RETAIL_COMPANY_IND                AS retail_company_ind,
    CPR_REQUIRED_IND                  AS cpr_required_ind,
    ACTIVE_FLAG                       AS active_flag,
    CREATED_BATCH_NO                  AS created_batch_no,
    UPDATED_BATCH_NO                  AS updated_batch_no,
    CREATED_DT                        AS created_dt,
    UPDATED_DT                        AS updated_dt,
    CREATED_BY                        AS created_by,
    UPDATED_BY                        AS updated_by,
    SOURCE_SYSTEM                     AS source_system_cd,
    UPSERT_FLAG                       AS upsert_flag
FROM 
    lh_cdm_stg.HANA_DIM_STORE'''

for s in sql.split(';\n'):
    spark.sql(s)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


sql = '''
  merge into lh_cdm_cmn.dim_store as DBT_INTERNAL_DEST
      using dim_store__dbt_tmp as DBT_INTERNAL_SOURCE
      on 
                  DBT_INTERNAL_SOURCE.store_sk = DBT_INTERNAL_DEST.store_sk
      when matched then update set
            store_sk = DBT_INTERNAL_SOURCE.store_sk,
            store_id = DBT_INTERNAL_SOURCE.store_id,
            recent_store_nm = DBT_INTERNAL_SOURCE.recent_store_nm,
            main_address_line = DBT_INTERNAL_SOURCE.main_address_line,
            main_address_suburb = DBT_INTERNAL_SOURCE.main_address_suburb,
            main_address_post_cd = DBT_INTERNAL_SOURCE.main_address_post_cd,
            main_address_state_cd = DBT_INTERNAL_SOURCE.main_address_state_cd,
            main_address_country_cd = DBT_INTERNAL_SOURCE.main_address_country_cd,
            account_typ = DBT_INTERNAL_SOURCE.account_typ,
            address_id = DBT_INTERNAL_SOURCE.address_id,
            administration_state_cd = DBT_INTERNAL_SOURCE.administration_state_cd,
            advantage_amex_ind = DBT_INTERNAL_SOURCE.advantage_amex_ind,
            advantage_atm_ind = DBT_INTERNAL_SOURCE.advantage_atm_ind,
            advantage_eft_ind = DBT_INTERNAL_SOURCE.advantage_eft_ind,
            advantage_oem_ind = DBT_INTERNAL_SOURCE.advantage_oem_ind,
            advantage_telstra_ind = DBT_INTERNAL_SOURCE.advantage_telstra_ind,
            bakery_department_flg = DBT_INTERNAL_SOURCE.bakery_department_flg,
            banner_typ = DBT_INTERNAL_SOURCE.banner_typ,
            mso_cd = DBT_INTERNAL_SOURCE.mso_cd,
            mso_nm = DBT_INTERNAL_SOURCE.mso_nm,
            bpmg_business_plan_ind = DBT_INTERNAL_SOURCE.bpmg_business_plan_ind,
            bpmg_signed_ind = DBT_INTERNAL_SOURCE.bpmg_signed_ind,
            bpmg_trained_ind = DBT_INTERNAL_SOURCE.bpmg_trained_ind,
            call_cycle = DBT_INTERNAL_SOURCE.call_cycle,
            car_park_spaces_cd = DBT_INTERNAL_SOURCE.car_park_spaces_cd,
            car_park_spaces_dsc = DBT_INTERNAL_SOURCE.car_park_spaces_dsc,
            car_park_spaces_flg = DBT_INTERNAL_SOURCE.car_park_spaces_flg,
            centre_id = DBT_INTERNAL_SOURCE.centre_id,
            chain_cd = DBT_INTERNAL_SOURCE.chain_cd,
            channel_ref_num = DBT_INTERNAL_SOURCE.channel_ref_num,
            channel_ref_store_count = DBT_INTERNAL_SOURCE.channel_ref_store_count,
            channel_report_grp_cd = DBT_INTERNAL_SOURCE.channel_report_grp_cd,
            channel_type_cd = DBT_INTERNAL_SOURCE.channel_type_cd,
            columbus_additional_wh_week = DBT_INTERNAL_SOURCE.columbus_additional_wh_week,
            columbus_gm_ind = DBT_INTERNAL_SOURCE.columbus_gm_ind,
            columbus_likelihood = DBT_INTERNAL_SOURCE.columbus_likelihood,
            columbus_recommendation_dsc = DBT_INTERNAL_SOURCE.columbus_recommendation_dsc,
            columbus_recommendation_mths = DBT_INTERNAL_SOURCE.columbus_recommendation_mths,
            columbus_recommendation_nm = DBT_INTERNAL_SOURCE.columbus_recommendation_nm,
            columbus_recommendation_ref = DBT_INTERNAL_SOURCE.columbus_recommendation_ref,
            columbus_recommendation_typ = DBT_INTERNAL_SOURCE.columbus_recommendation_typ,
            columbus_red_flg_ind = DBT_INTERNAL_SOURCE.columbus_red_flg_ind,
            columbus_region_nm = DBT_INTERNAL_SOURCE.columbus_region_nm,
            columbus_region_ref = DBT_INTERNAL_SOURCE.columbus_region_ref,
            columbus_report_dt = DBT_INTERNAL_SOURCE.columbus_report_dt,
            columbus_report_part = DBT_INTERNAL_SOURCE.columbus_report_part,
            columbus_responsibility = DBT_INTERNAL_SOURCE.columbus_responsibility,
            columbus_state_response_dsc = DBT_INTERNAL_SOURCE.columbus_state_response_dsc,
            columbus_state_response_dt = DBT_INTERNAL_SOURCE.columbus_state_response_dt,
            company_nm = DBT_INTERNAL_SOURCE.company_nm,
            competition_cd = DBT_INTERNAL_SOURCE.competition_cd,
            competition_dsc = DBT_INTERNAL_SOURCE.competition_dsc,
            competition_list_nm = DBT_INTERNAL_SOURCE.competition_list_nm,
            condition_cd = DBT_INTERNAL_SOURCE.condition_cd,
            condition_dsc = DBT_INTERNAL_SOURCE.condition_dsc,
            contact_email = DBT_INTERNAL_SOURCE.contact_email,
            contact_fax_num = DBT_INTERNAL_SOURCE.contact_fax_num,
            contact_mobile_num = DBT_INTERNAL_SOURCE.contact_mobile_num,
            contact_nm = DBT_INTERNAL_SOURCE.contact_nm,
            contact_phone_num = DBT_INTERNAL_SOURCE.contact_phone_num,
            core_range_cd = DBT_INTERNAL_SOURCE.core_range_cd,
            core_range_dsc = DBT_INTERNAL_SOURCE.core_range_dsc,
            deli_department_flg = DBT_INTERNAL_SOURCE.deli_department_flg,
            dsa_commencement = DBT_INTERNAL_SOURCE.dsa_commencement,
            dsa_exit_dt = DBT_INTERNAL_SOURCE.dsa_exit_dt,
            entry_access_cd = DBT_INTERNAL_SOURCE.entry_access_cd,
            entry_access_dsc = DBT_INTERNAL_SOURCE.entry_access_dsc,
            exception_type = DBT_INTERNAL_SOURCE.exception_type,
            external_grocery_cd = DBT_INTERNAL_SOURCE.external_grocery_cd,
            external_liquor_cd = DBT_INTERNAL_SOURCE.external_liquor_cd,
            fruit_and_veg_department_flg = DBT_INTERNAL_SOURCE.fruit_and_veg_department_flg,
            grading_score = DBT_INTERNAL_SOURCE.grading_score,
            last_call_dt = DBT_INTERNAL_SOURCE.last_call_dt,
            lenards_chicken_department_flg = DBT_INTERNAL_SOURCE.lenards_chicken_department_flg,
            liquor_department_flg = DBT_INTERNAL_SOURCE.liquor_department_flg,
            location_typ = DBT_INTERNAL_SOURCE.location_typ,
            main_or_local_cd = DBT_INTERNAL_SOURCE.main_or_local_cd,
            main_or_local_dsc = DBT_INTERNAL_SOURCE.main_or_local_dsc,
            map_info_style = DBT_INTERNAL_SOURCE.map_info_style,
            meat_department_flg = DBT_INTERNAL_SOURCE.meat_department_flg,
            mega_banner_group_cd = DBT_INTERNAL_SOURCE.mega_banner_group_cd,
            mega_banner_group_nm = DBT_INTERNAL_SOURCE.mega_banner_group_nm,
            offer_cd = DBT_INTERNAL_SOURCE.offer_cd,
            offer_dsc = DBT_INTERNAL_SOURCE.offer_dsc,
            petrol_ind = DBT_INTERNAL_SOURCE.petrol_ind,
            previous_banner_group_cd = DBT_INTERNAL_SOURCE.previous_banner_group_cd,
            previous_banner_group_nm = DBT_INTERNAL_SOURCE.previous_banner_group_nm,
            previous_customer_state_cd = DBT_INTERNAL_SOURCE.previous_customer_state_cd,
            previous_store_channel_cd = DBT_INTERNAL_SOURCE.previous_store_channel_cd,
            previous_store_channel_dt = DBT_INTERNAL_SOURCE.previous_store_channel_dt,
            product_range_type = DBT_INTERNAL_SOURCE.product_range_type,
            program_type = DBT_INTERNAL_SOURCE.program_type,
            public_store_id = DBT_INTERNAL_SOURCE.public_store_id,
            rebate_type = DBT_INTERNAL_SOURCE.rebate_type,
            recent_banner_group_cd = DBT_INTERNAL_SOURCE.recent_banner_group_cd,
            recent_banner_group_nm = DBT_INTERNAL_SOURCE.recent_banner_group_nm,
            recent_customer_state_cd = DBT_INTERNAL_SOURCE.recent_customer_state_cd,
            reference_basket = DBT_INTERNAL_SOURCE.reference_basket,
            retail_banner_group_cd = DBT_INTERNAL_SOURCE.retail_banner_group_cd,
            retail_banner_group_nm = DBT_INTERNAL_SOURCE.retail_banner_group_nm,
            retail_data_depend_lease_ind = DBT_INTERNAL_SOURCE.retail_data_depend_lease_ind,
            retail_region_cd = DBT_INTERNAL_SOURCE.retail_region_cd,
            retail_region_nm = DBT_INTERNAL_SOURCE.retail_region_nm,
            retail_sales = DBT_INTERNAL_SOURCE.retail_sales,
            retail_sales_1 = DBT_INTERNAL_SOURCE.retail_sales_1,
            retail_sales_2 = DBT_INTERNAL_SOURCE.retail_sales_2,
            retail_sales_3 = DBT_INTERNAL_SOURCE.retail_sales_3,
            retail_sales_4 = DBT_INTERNAL_SOURCE.retail_sales_4,
            retail_sales_5 = DBT_INTERNAL_SOURCE.retail_sales_5,
            retail_sales_cd = DBT_INTERNAL_SOURCE.retail_sales_cd,
            retail_sales_pre = DBT_INTERNAL_SOURCE.retail_sales_pre,
            retail_smtrs = DBT_INTERNAL_SOURCE.retail_smtrs,
            retail_smtrs_cd = DBT_INTERNAL_SOURCE.retail_smtrs_cd,
            retail_venue_cd = DBT_INTERNAL_SOURCE.retail_venue_cd,
            retail_venue_nm = DBT_INTERNAL_SOURCE.retail_venue_nm,
            rms_fee_pct = DBT_INTERNAL_SOURCE.rms_fee_pct,
            rms_participation_ind = DBT_INTERNAL_SOURCE.rms_participation_ind,
            rms_service_provider_cd = DBT_INTERNAL_SOURCE.rms_service_provider_cd,
            rms_service_provider_nm = DBT_INTERNAL_SOURCE.rms_service_provider_nm,
            rms_service_typ = DBT_INTERNAL_SOURCE.rms_service_typ,
            rms_territory_cd = DBT_INTERNAL_SOURCE.rms_territory_cd,
            rms_territory_nm = DBT_INTERNAL_SOURCE.rms_territory_nm,
            scan_start_dt = DBT_INTERNAL_SOURCE.scan_start_dt,
            scan_store_flg = DBT_INTERNAL_SOURCE.scan_store_flg,
            seafood_department_flg = DBT_INTERNAL_SOURCE.seafood_department_flg,
            specific_recommendation_dsc = DBT_INTERNAL_SOURCE.specific_recommendation_dsc,
            specific_recommendation_typ = DBT_INTERNAL_SOURCE.specific_recommendation_typ,
            store_benchmark_group_cd = DBT_INTERNAL_SOURCE.store_benchmark_group_cd,
            store_channel_cd = DBT_INTERNAL_SOURCE.store_channel_cd,
            store_closed_dt = DBT_INTERNAL_SOURCE.store_closed_dt,
            store_location_cd = DBT_INTERNAL_SOURCE.store_location_cd,
            store_open_dt = DBT_INTERNAL_SOURCE.store_open_dt,
            store_owner_nm = DBT_INTERNAL_SOURCE.store_owner_nm,
            store_smtrs = DBT_INTERNAL_SOURCE.store_smtrs,
            store_status_cd = DBT_INTERNAL_SOURCE.store_status_cd,
            store_status_dsc = DBT_INTERNAL_SOURCE.store_status_dsc,
            store_type_cd = DBT_INTERNAL_SOURCE.store_type_cd,
            super_banner_group_cd = DBT_INTERNAL_SOURCE.super_banner_group_cd,
            super_banner_group_nm = DBT_INTERNAL_SOURCE.super_banner_group_nm,
            supplier_cd = DBT_INTERNAL_SOURCE.supplier_cd,
            tier_cd = DBT_INTERNAL_SOURCE.tier_cd,
            tier_nm = DBT_INTERNAL_SOURCE.tier_nm,
            trading_days = DBT_INTERNAL_SOURCE.trading_days,
            village_cd = DBT_INTERNAL_SOURCE.village_cd,
            village_dsc = DBT_INTERNAL_SOURCE.village_dsc,
            village_nm = DBT_INTERNAL_SOURCE.village_nm,
            village_state = DBT_INTERNAL_SOURCE.village_state,
            withdrawals_1 = DBT_INTERNAL_SOURCE.withdrawals_1,
            withdrawals_2 = DBT_INTERNAL_SOURCE.withdrawals_2,
            withdrawals_3 = DBT_INTERNAL_SOURCE.withdrawals_3,
            withdrawals_4 = DBT_INTERNAL_SOURCE.withdrawals_4,
            withdrawals_5 = DBT_INTERNAL_SOURCE.withdrawals_5,
            withdrawals_pre = DBT_INTERNAL_SOURCE.withdrawals_pre,
            year_graded = DBT_INTERNAL_SOURCE.year_graded,
            retail_company_ind = DBT_INTERNAL_SOURCE.retail_company_ind,
            cpr_required_ind = DBT_INTERNAL_SOURCE.cpr_required_ind,
            active_flag = DBT_INTERNAL_SOURCE.active_flag,
            created_batch_no = DBT_INTERNAL_SOURCE.created_batch_no,
            updated_batch_no = DBT_INTERNAL_SOURCE.updated_batch_no,
            created_dt = DBT_INTERNAL_SOURCE.created_dt,
            updated_dt = DBT_INTERNAL_SOURCE.updated_dt,
            created_by = DBT_INTERNAL_SOURCE.created_by,
            updated_by = DBT_INTERNAL_SOURCE.updated_by,
            source_system_cd = DBT_INTERNAL_SOURCE.source_system_cd,
            upsert_flag = DBT_INTERNAL_SOURCE.upsert_flag
      when not matched then insert (store_sk, store_id, recent_store_nm, main_address_line, main_address_suburb, main_address_post_cd, main_address_state_cd, main_address_country_cd, account_typ, address_id, administration_state_cd, advantage_amex_ind, advantage_atm_ind, advantage_eft_ind, advantage_oem_ind, advantage_telstra_ind, bakery_department_flg, banner_typ, mso_cd, mso_nm, bpmg_business_plan_ind, bpmg_signed_ind, bpmg_trained_ind, call_cycle, car_park_spaces_cd, car_park_spaces_dsc, car_park_spaces_flg, centre_id, chain_cd, channel_ref_num, channel_ref_store_count, channel_report_grp_cd, channel_type_cd, columbus_additional_wh_week, columbus_gm_ind, columbus_likelihood, columbus_recommendation_dsc, columbus_recommendation_mths, columbus_recommendation_nm, columbus_recommendation_ref, columbus_recommendation_typ, columbus_red_flg_ind, columbus_region_nm, columbus_region_ref, columbus_report_dt, columbus_report_part, columbus_responsibility, columbus_state_response_dsc, columbus_state_response_dt, company_nm, competition_cd, competition_dsc, competition_list_nm, condition_cd, condition_dsc, contact_email, contact_fax_num, contact_mobile_num, contact_nm, contact_phone_num, core_range_cd, core_range_dsc, deli_department_flg, dsa_commencement, dsa_exit_dt, entry_access_cd, entry_access_dsc, exception_type, external_grocery_cd, external_liquor_cd, fruit_and_veg_department_flg, grading_score, last_call_dt, lenards_chicken_department_flg, liquor_department_flg, location_typ, main_or_local_cd, main_or_local_dsc, map_info_style, meat_department_flg, mega_banner_group_cd, mega_banner_group_nm, offer_cd, offer_dsc, petrol_ind, previous_banner_group_cd, previous_banner_group_nm, previous_customer_state_cd, previous_store_channel_cd, previous_store_channel_dt, product_range_type, program_type, public_store_id, rebate_type, recent_banner_group_cd, recent_banner_group_nm, recent_customer_state_cd, reference_basket, retail_banner_group_cd, retail_banner_group_nm, retail_data_depend_lease_ind, retail_region_cd, retail_region_nm, retail_sales, retail_sales_1, retail_sales_2, retail_sales_3, retail_sales_4, retail_sales_5, retail_sales_cd, retail_sales_pre, retail_smtrs, retail_smtrs_cd, retail_venue_cd, retail_venue_nm, rms_fee_pct, rms_participation_ind, rms_service_provider_cd, rms_service_provider_nm, rms_service_typ, rms_territory_cd, rms_territory_nm, scan_start_dt, scan_store_flg, seafood_department_flg, specific_recommendation_dsc, specific_recommendation_typ, store_benchmark_group_cd, store_channel_cd, store_closed_dt, store_location_cd, store_open_dt, store_owner_nm, store_smtrs, store_status_cd, store_status_dsc, store_type_cd, super_banner_group_cd, super_banner_group_nm, supplier_cd, tier_cd, tier_nm, trading_days, village_cd, village_dsc, village_nm, village_state, withdrawals_1, withdrawals_2, withdrawals_3, withdrawals_4, withdrawals_5, withdrawals_pre, year_graded, retail_company_ind, cpr_required_ind, active_flag, created_batch_no, updated_batch_no, created_dt, updated_dt, created_by, updated_by, source_system_cd, upsert_flag)
      values (DBT_INTERNAL_SOURCE.store_sk, DBT_INTERNAL_SOURCE.store_id, DBT_INTERNAL_SOURCE.recent_store_nm, DBT_INTERNAL_SOURCE.main_address_line, DBT_INTERNAL_SOURCE.main_address_suburb, DBT_INTERNAL_SOURCE.main_address_post_cd, DBT_INTERNAL_SOURCE.main_address_state_cd, DBT_INTERNAL_SOURCE.main_address_country_cd, DBT_INTERNAL_SOURCE.account_typ, DBT_INTERNAL_SOURCE.address_id, DBT_INTERNAL_SOURCE.administration_state_cd, DBT_INTERNAL_SOURCE.advantage_amex_ind, DBT_INTERNAL_SOURCE.advantage_atm_ind, DBT_INTERNAL_SOURCE.advantage_eft_ind, DBT_INTERNAL_SOURCE.advantage_oem_ind, DBT_INTERNAL_SOURCE.advantage_telstra_ind, DBT_INTERNAL_SOURCE.bakery_department_flg, DBT_INTERNAL_SOURCE.banner_typ, DBT_INTERNAL_SOURCE.mso_cd, DBT_INTERNAL_SOURCE.mso_nm, DBT_INTERNAL_SOURCE.bpmg_business_plan_ind, DBT_INTERNAL_SOURCE.bpmg_signed_ind, DBT_INTERNAL_SOURCE.bpmg_trained_ind, DBT_INTERNAL_SOURCE.call_cycle, DBT_INTERNAL_SOURCE.car_park_spaces_cd, DBT_INTERNAL_SOURCE.car_park_spaces_dsc, DBT_INTERNAL_SOURCE.car_park_spaces_flg, DBT_INTERNAL_SOURCE.centre_id, DBT_INTERNAL_SOURCE.chain_cd, DBT_INTERNAL_SOURCE.channel_ref_num, DBT_INTERNAL_SOURCE.channel_ref_store_count, DBT_INTERNAL_SOURCE.channel_report_grp_cd, DBT_INTERNAL_SOURCE.channel_type_cd, DBT_INTERNAL_SOURCE.columbus_additional_wh_week, DBT_INTERNAL_SOURCE.columbus_gm_ind, DBT_INTERNAL_SOURCE.columbus_likelihood, DBT_INTERNAL_SOURCE.columbus_recommendation_dsc, DBT_INTERNAL_SOURCE.columbus_recommendation_mths, DBT_INTERNAL_SOURCE.columbus_recommendation_nm, DBT_INTERNAL_SOURCE.columbus_recommendation_ref, DBT_INTERNAL_SOURCE.columbus_recommendation_typ, DBT_INTERNAL_SOURCE.columbus_red_flg_ind, DBT_INTERNAL_SOURCE.columbus_region_nm, DBT_INTERNAL_SOURCE.columbus_region_ref, DBT_INTERNAL_SOURCE.columbus_report_dt, DBT_INTERNAL_SOURCE.columbus_report_part, DBT_INTERNAL_SOURCE.columbus_responsibility, DBT_INTERNAL_SOURCE.columbus_state_response_dsc, DBT_INTERNAL_SOURCE.columbus_state_response_dt, DBT_INTERNAL_SOURCE.company_nm, DBT_INTERNAL_SOURCE.competition_cd, DBT_INTERNAL_SOURCE.competition_dsc, DBT_INTERNAL_SOURCE.competition_list_nm, DBT_INTERNAL_SOURCE.condition_cd, DBT_INTERNAL_SOURCE.condition_dsc, DBT_INTERNAL_SOURCE.contact_email, DBT_INTERNAL_SOURCE.contact_fax_num, DBT_INTERNAL_SOURCE.contact_mobile_num, DBT_INTERNAL_SOURCE.contact_nm, DBT_INTERNAL_SOURCE.contact_phone_num, DBT_INTERNAL_SOURCE.core_range_cd, DBT_INTERNAL_SOURCE.core_range_dsc, DBT_INTERNAL_SOURCE.deli_department_flg, DBT_INTERNAL_SOURCE.dsa_commencement, DBT_INTERNAL_SOURCE.dsa_exit_dt, DBT_INTERNAL_SOURCE.entry_access_cd, DBT_INTERNAL_SOURCE.entry_access_dsc, DBT_INTERNAL_SOURCE.exception_type, DBT_INTERNAL_SOURCE.external_grocery_cd, DBT_INTERNAL_SOURCE.external_liquor_cd, DBT_INTERNAL_SOURCE.fruit_and_veg_department_flg, DBT_INTERNAL_SOURCE.grading_score, DBT_INTERNAL_SOURCE.last_call_dt, DBT_INTERNAL_SOURCE.lenards_chicken_department_flg, DBT_INTERNAL_SOURCE.liquor_department_flg, DBT_INTERNAL_SOURCE.location_typ, DBT_INTERNAL_SOURCE.main_or_local_cd, DBT_INTERNAL_SOURCE.main_or_local_dsc, DBT_INTERNAL_SOURCE.map_info_style, DBT_INTERNAL_SOURCE.meat_department_flg, DBT_INTERNAL_SOURCE.mega_banner_group_cd, DBT_INTERNAL_SOURCE.mega_banner_group_nm, DBT_INTERNAL_SOURCE.offer_cd, DBT_INTERNAL_SOURCE.offer_dsc, DBT_INTERNAL_SOURCE.petrol_ind, DBT_INTERNAL_SOURCE.previous_banner_group_cd, DBT_INTERNAL_SOURCE.previous_banner_group_nm, DBT_INTERNAL_SOURCE.previous_customer_state_cd, DBT_INTERNAL_SOURCE.previous_store_channel_cd, DBT_INTERNAL_SOURCE.previous_store_channel_dt, DBT_INTERNAL_SOURCE.product_range_type, DBT_INTERNAL_SOURCE.program_type, DBT_INTERNAL_SOURCE.public_store_id, DBT_INTERNAL_SOURCE.rebate_type, DBT_INTERNAL_SOURCE.recent_banner_group_cd, DBT_INTERNAL_SOURCE.recent_banner_group_nm, DBT_INTERNAL_SOURCE.recent_customer_state_cd, DBT_INTERNAL_SOURCE.reference_basket, DBT_INTERNAL_SOURCE.retail_banner_group_cd, DBT_INTERNAL_SOURCE.retail_banner_group_nm, DBT_INTERNAL_SOURCE.retail_data_depend_lease_ind, DBT_INTERNAL_SOURCE.retail_region_cd, DBT_INTERNAL_SOURCE.retail_region_nm, DBT_INTERNAL_SOURCE.retail_sales, DBT_INTERNAL_SOURCE.retail_sales_1, DBT_INTERNAL_SOURCE.retail_sales_2, DBT_INTERNAL_SOURCE.retail_sales_3, DBT_INTERNAL_SOURCE.retail_sales_4, DBT_INTERNAL_SOURCE.retail_sales_5, DBT_INTERNAL_SOURCE.retail_sales_cd, DBT_INTERNAL_SOURCE.retail_sales_pre, DBT_INTERNAL_SOURCE.retail_smtrs, DBT_INTERNAL_SOURCE.retail_smtrs_cd, DBT_INTERNAL_SOURCE.retail_venue_cd, DBT_INTERNAL_SOURCE.retail_venue_nm, DBT_INTERNAL_SOURCE.rms_fee_pct, DBT_INTERNAL_SOURCE.rms_participation_ind, DBT_INTERNAL_SOURCE.rms_service_provider_cd, DBT_INTERNAL_SOURCE.rms_service_provider_nm, DBT_INTERNAL_SOURCE.rms_service_typ, DBT_INTERNAL_SOURCE.rms_territory_cd, DBT_INTERNAL_SOURCE.rms_territory_nm, DBT_INTERNAL_SOURCE.scan_start_dt, DBT_INTERNAL_SOURCE.scan_store_flg, DBT_INTERNAL_SOURCE.seafood_department_flg, DBT_INTERNAL_SOURCE.specific_recommendation_dsc, DBT_INTERNAL_SOURCE.specific_recommendation_typ, DBT_INTERNAL_SOURCE.store_benchmark_group_cd, DBT_INTERNAL_SOURCE.store_channel_cd, DBT_INTERNAL_SOURCE.store_closed_dt, DBT_INTERNAL_SOURCE.store_location_cd, DBT_INTERNAL_SOURCE.store_open_dt, DBT_INTERNAL_SOURCE.store_owner_nm, DBT_INTERNAL_SOURCE.store_smtrs, DBT_INTERNAL_SOURCE.store_status_cd, DBT_INTERNAL_SOURCE.store_status_dsc, DBT_INTERNAL_SOURCE.store_type_cd, DBT_INTERNAL_SOURCE.super_banner_group_cd, DBT_INTERNAL_SOURCE.super_banner_group_nm, DBT_INTERNAL_SOURCE.supplier_cd, DBT_INTERNAL_SOURCE.tier_cd, DBT_INTERNAL_SOURCE.tier_nm, DBT_INTERNAL_SOURCE.trading_days, DBT_INTERNAL_SOURCE.village_cd, DBT_INTERNAL_SOURCE.village_dsc, DBT_INTERNAL_SOURCE.village_nm, DBT_INTERNAL_SOURCE.village_state, DBT_INTERNAL_SOURCE.withdrawals_1, DBT_INTERNAL_SOURCE.withdrawals_2, DBT_INTERNAL_SOURCE.withdrawals_3, DBT_INTERNAL_SOURCE.withdrawals_4, DBT_INTERNAL_SOURCE.withdrawals_5, DBT_INTERNAL_SOURCE.withdrawals_pre, DBT_INTERNAL_SOURCE.year_graded, DBT_INTERNAL_SOURCE.retail_company_ind, DBT_INTERNAL_SOURCE.cpr_required_ind, DBT_INTERNAL_SOURCE.active_flag, DBT_INTERNAL_SOURCE.created_batch_no, DBT_INTERNAL_SOURCE.updated_batch_no, DBT_INTERNAL_SOURCE.created_dt, DBT_INTERNAL_SOURCE.updated_dt, DBT_INTERNAL_SOURCE.created_by, DBT_INTERNAL_SOURCE.updated_by, DBT_INTERNAL_SOURCE.source_system_cd, DBT_INTERNAL_SOURCE.upsert_flag)'''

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
# MAGIC         SET spark.sql.legacy.parquet.datetimeRebaseModeInWrite = LEGACY

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC         SET spark.sql.legacy.parquet.datetimeRebaseModeInRead = LEGACY

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC CREATE TABLE IF NOT EXISTS lh_cdm_cmn.dim_store (
# MAGIC           store_sk BIGINT,
# MAGIC           store_id BIGINT,
# MAGIC           recent_store_nm STRING,
# MAGIC           main_address_line STRING,
# MAGIC           main_address_suburb STRING,
# MAGIC           main_address_post_cd STRING,
# MAGIC           main_address_state_cd STRING,
# MAGIC           main_address_country_cd STRING,
# MAGIC           account_typ STRING,
# MAGIC           address_id DECIMAL(10,0),
# MAGIC           administration_state_cd STRING,
# MAGIC           advantage_amex_ind STRING,
# MAGIC           advantage_atm_ind STRING,
# MAGIC           advantage_eft_ind STRING,
# MAGIC           advantage_oem_ind STRING,
# MAGIC           advantage_telstra_ind STRING,
# MAGIC           bakery_department_flg STRING,
# MAGIC           banner_typ STRING,
# MAGIC           mso_cd STRING,
# MAGIC           mso_nm STRING,
# MAGIC           bpmg_business_plan_ind STRING,
# MAGIC           bpmg_signed_ind STRING,
# MAGIC           bpmg_trained_ind STRING,
# MAGIC           call_cycle STRING,
# MAGIC           car_park_spaces_cd STRING,
# MAGIC           car_park_spaces_dsc STRING,
# MAGIC           car_park_spaces_flg STRING,
# MAGIC           centre_id DECIMAL(10,0),
# MAGIC           chain_cd STRING,
# MAGIC           channel_ref_num DECIMAL(1,0),
# MAGIC           channel_ref_store_count DECIMAL(10,0),
# MAGIC           channel_report_grp_cd STRING,
# MAGIC           channel_type_cd STRING,
# MAGIC           columbus_additional_wh_week DECIMAL(10,0),
# MAGIC           columbus_gm_ind STRING,
# MAGIC           columbus_likelihood STRING,
# MAGIC           columbus_recommendation_dsc STRING,
# MAGIC           columbus_recommendation_mths DECIMAL(3,0),
# MAGIC           columbus_recommendation_nm STRING,
# MAGIC           columbus_recommendation_ref STRING,
# MAGIC           columbus_recommendation_typ STRING,
# MAGIC           columbus_red_flg_ind STRING,
# MAGIC           columbus_region_nm STRING,
# MAGIC           columbus_region_ref STRING,
# MAGIC           columbus_report_dt TIMESTAMP,
# MAGIC           columbus_report_part DECIMAL(1,0),
# MAGIC           columbus_responsibility STRING,
# MAGIC           columbus_state_response_dsc STRING,
# MAGIC           columbus_state_response_dt TIMESTAMP,
# MAGIC           company_nm STRING,
# MAGIC           competition_cd STRING,
# MAGIC           competition_dsc STRING,
# MAGIC           competition_list_nm STRING,
# MAGIC           condition_cd STRING,
# MAGIC           condition_dsc STRING,
# MAGIC           contact_email STRING,
# MAGIC           contact_fax_num STRING,
# MAGIC           contact_mobile_num STRING,
# MAGIC           contact_nm STRING,
# MAGIC           contact_phone_num STRING,
# MAGIC           core_range_cd STRING,
# MAGIC           core_range_dsc STRING,
# MAGIC           deli_department_flg STRING,
# MAGIC           dsa_commencement TIMESTAMP,
# MAGIC           dsa_exit_dt TIMESTAMP,
# MAGIC           entry_access_cd STRING,
# MAGIC           entry_access_dsc STRING,
# MAGIC           exception_type STRING,
# MAGIC           external_grocery_cd STRING,
# MAGIC           external_liquor_cd STRING,
# MAGIC           fruit_and_veg_department_flg STRING,
# MAGIC           grading_score DECIMAL(10,0),
# MAGIC           last_call_dt TIMESTAMP,
# MAGIC           lenards_chicken_department_flg STRING,
# MAGIC           liquor_department_flg STRING,
# MAGIC           location_typ STRING,
# MAGIC           main_or_local_cd STRING,
# MAGIC           main_or_local_dsc STRING,
# MAGIC           map_info_style STRING,
# MAGIC           meat_department_flg STRING,
# MAGIC           mega_banner_group_cd STRING,
# MAGIC           mega_banner_group_nm STRING,
# MAGIC           offer_cd STRING,
# MAGIC           offer_dsc STRING,
# MAGIC           petrol_ind STRING,
# MAGIC           previous_banner_group_cd STRING,
# MAGIC           previous_banner_group_nm STRING,
# MAGIC           previous_customer_state_cd STRING,
# MAGIC           previous_store_channel_cd STRING,
# MAGIC           previous_store_channel_dt TIMESTAMP,
# MAGIC           product_range_type STRING,
# MAGIC           program_type STRING,
# MAGIC           public_store_id STRING,
# MAGIC           rebate_type STRING,
# MAGIC           recent_banner_group_cd STRING,
# MAGIC           recent_banner_group_nm STRING,
# MAGIC           recent_customer_state_cd STRING,
# MAGIC           reference_basket STRING,
# MAGIC           retail_banner_group_cd STRING,
# MAGIC           retail_banner_group_nm STRING,
# MAGIC           retail_data_depend_lease_ind STRING,
# MAGIC           retail_region_cd STRING,
# MAGIC           retail_region_nm STRING,
# MAGIC           retail_sales DECIMAL(17,5),
# MAGIC           retail_sales_1 DOUBLE,
# MAGIC           retail_sales_2 DOUBLE,
# MAGIC           retail_sales_3 DOUBLE,
# MAGIC           retail_sales_4 DOUBLE,
# MAGIC           retail_sales_5 DOUBLE,
# MAGIC           retail_sales_cd STRING,
# MAGIC           retail_sales_pre DOUBLE,
# MAGIC           retail_smtrs DECIMAL(17,5),
# MAGIC           retail_smtrs_cd STRING,
# MAGIC           retail_venue_cd STRING,
# MAGIC           retail_venue_nm STRING,
# MAGIC           rms_fee_pct DOUBLE,
# MAGIC           rms_participation_ind STRING,
# MAGIC           rms_service_provider_cd STRING,
# MAGIC           rms_service_provider_nm STRING,
# MAGIC           rms_service_typ STRING,
# MAGIC           rms_territory_cd STRING,
# MAGIC           rms_territory_nm STRING,
# MAGIC           scan_start_dt TIMESTAMP,
# MAGIC           scan_store_flg STRING,
# MAGIC           seafood_department_flg STRING,
# MAGIC           specific_recommendation_dsc STRING,
# MAGIC           specific_recommendation_typ STRING,
# MAGIC           store_benchmark_group_cd STRING,
# MAGIC           store_channel_cd STRING,
# MAGIC           store_closed_dt TIMESTAMP,
# MAGIC           store_location_cd STRING,
# MAGIC           store_open_dt TIMESTAMP,
# MAGIC           store_owner_nm STRING,
# MAGIC           store_smtrs DECIMAL(17,5),
# MAGIC           store_status_cd STRING,
# MAGIC           store_status_dsc STRING,
# MAGIC           store_type_cd STRING,
# MAGIC           super_banner_group_cd STRING,
# MAGIC           super_banner_group_nm STRING,
# MAGIC           supplier_cd STRING,
# MAGIC           tier_cd STRING,
# MAGIC           tier_nm STRING,
# MAGIC           trading_days DECIMAL(1,0),
# MAGIC           village_cd STRING,
# MAGIC           village_dsc STRING,
# MAGIC           village_nm STRING,
# MAGIC           village_state STRING,
# MAGIC           withdrawals_1 DOUBLE,
# MAGIC           withdrawals_2 DOUBLE,
# MAGIC           withdrawals_3 DOUBLE,
# MAGIC           withdrawals_4 DOUBLE,
# MAGIC           withdrawals_5 DOUBLE,
# MAGIC           withdrawals_pre DOUBLE,
# MAGIC           year_graded DECIMAL(5,0),
# MAGIC           retail_company_ind STRING,
# MAGIC           cpr_required_ind STRING,
# MAGIC           active_flag STRING,
# MAGIC           created_batch_no DECIMAL(10,0),
# MAGIC           updated_batch_no DECIMAL(10,0),
# MAGIC           created_dt TIMESTAMP,
# MAGIC           updated_dt TIMESTAMP,
# MAGIC           created_by STRING,
# MAGIC           updated_by STRING,
# MAGIC           source_system_cd INT,
# MAGIC           upsert_flag DECIMAL(10,0)
# MAGIC       )

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC     create or replace temporary view dim_store__dbt_tmp as
# MAGIC SELECT
# MAGIC     STORE_SK                          AS store_sk,
# MAGIC     STORE_ID                          AS store_id,
# MAGIC     RECENT_STORE_NM                   AS recent_store_nm,
# MAGIC     MAIN_ADDRESS_LINE                 AS main_address_line,
# MAGIC     MAIN_ADDRESS_SUBURB               AS main_address_suburb,
# MAGIC     MAIN_ADDRESS_POST_CD              AS main_address_post_cd,
# MAGIC     MAIN_ADDRESS_STATE_CD             AS main_address_state_cd,
# MAGIC     MAIN_ADDRESS_COUNTRY_CD           AS main_address_country_cd,
# MAGIC     ACCOUNT_TYP                       AS account_typ,
# MAGIC     ADDRESS_ID                        AS address_id,
# MAGIC     ADMINISTRATION_STATE_CD           AS administration_state_cd,
# MAGIC     ADVANTAGE_AMEX_IND                AS advantage_amex_ind,
# MAGIC     ADVANTAGE_ATM_IND                 AS advantage_atm_ind,
# MAGIC     ADVANTAGE_EFT_IND                 AS advantage_eft_ind,
# MAGIC     ADVANTAGE_OEM_IND                 AS advantage_oem_ind,
# MAGIC     ADVANTAGE_TELSTRA_IND             AS advantage_telstra_ind,
# MAGIC     BAKERY_DEPARTMENT_FLG             AS bakery_department_flg,
# MAGIC     BANNER_TYP                        AS banner_typ,
# MAGIC     MSO_CD                            AS mso_cd,
# MAGIC     MSO_NM                            AS mso_nm,
# MAGIC     BPMG_BUSINESS_PLAN_IND            AS bpmg_business_plan_ind,
# MAGIC     BPMG_SIGNED_IND                   AS bpmg_signed_ind,
# MAGIC     BPMG_TRAINED_IND                  AS bpmg_trained_ind,
# MAGIC     CALL_CYCLE                        AS call_cycle,
# MAGIC     CAR_PARK_SPACES_CD                AS car_park_spaces_cd,
# MAGIC     CAR_PARK_SPACES_DSC               AS car_park_spaces_dsc,
# MAGIC     CAR_PARK_SPACES_FLG               AS car_park_spaces_flg,
# MAGIC     CENTRE_ID                         AS centre_id,
# MAGIC     CHAIN_CD                          AS chain_cd,
# MAGIC     CHANNEL_REF_NUM                   AS channel_ref_num,
# MAGIC     CHANNEL_REF_STORE_COUNT           AS channel_ref_store_count,
# MAGIC     CHANNEL_REPORT_GRP_CD             AS channel_report_grp_cd,
# MAGIC     CHANNEL_TYPE_CD                   AS channel_type_cd,
# MAGIC     COLUMBUS_ADDITIONAL_WH_WEEK       AS columbus_additional_wh_week,
# MAGIC     COLUMBUS_GM_IND                   AS columbus_gm_ind,
# MAGIC     COLUMBUS_LIKELIHOOD               AS columbus_likelihood,
# MAGIC     COLUMBUS_RECOMMENDATION_DSC       AS columbus_recommendation_dsc,
# MAGIC     COLUMBUS_RECOMMENDATION_MTHS      AS columbus_recommendation_mths,
# MAGIC     COLUMBUS_RECOMMENDATION_NM        AS columbus_recommendation_nm,
# MAGIC     COLUMBUS_RECOMMENDATION_REF       AS columbus_recommendation_ref,
# MAGIC     COLUMBUS_RECOMMENDATION_TYP       AS columbus_recommendation_typ,
# MAGIC     COLUMBUS_RED_FLG_IND              AS columbus_red_flg_ind,
# MAGIC     COLUMBUS_REGION_NM                AS columbus_region_nm,
# MAGIC     COLUMBUS_REGION_REF               AS columbus_region_ref,
# MAGIC     COLUMBUS_REPORT_DT                AS columbus_report_dt,
# MAGIC     COLUMBUS_REPORT_PART              AS columbus_report_part,
# MAGIC     COLUMBUS_RESPONSIBILITY           AS columbus_responsibility,
# MAGIC     COLUMBUS_STATE_RESPONSE_DSC       AS columbus_state_response_dsc,
# MAGIC     COLUMBUS_STATE_RESPONSE_DT        AS columbus_state_response_dt,
# MAGIC     COMPANY_NM                        AS company_nm,
# MAGIC     COMPETITION_CD                    AS competition_cd,
# MAGIC     COMPETITION_DSC                   AS competition_dsc,
# MAGIC     COMPETITION_LIST_NM               AS competition_list_nm,
# MAGIC     CONDITION_CD                      AS condition_cd,
# MAGIC     CONDITION_DSC                     AS condition_dsc,
# MAGIC     CONTACT_EMAIL                     AS contact_email,
# MAGIC     CONTACT_FAX_NUM                   AS contact_fax_num,
# MAGIC     CONTACT_MOBILE_NUM                AS contact_mobile_num,
# MAGIC     CONTACT_NM                        AS contact_nm,
# MAGIC     CONTACT_PHONE_NUM                 AS contact_phone_num,
# MAGIC     CORE_RANGE_CD                     AS core_range_cd,
# MAGIC     CORE_RANGE_DSC                    AS core_range_dsc,
# MAGIC     DELI_DEPARTMENT_FLG               AS deli_department_flg,
# MAGIC     DSA_COMMENCEMENT                  AS dsa_commencement,
# MAGIC     DSA_EXIT_DT                       AS dsa_exit_dt,
# MAGIC     ENTRY_ACCESS_CD                   AS entry_access_cd,
# MAGIC     ENTRY_ACCESS_DSC                  AS entry_access_dsc,
# MAGIC     EXCEPTION_TYPE                    AS exception_type,
# MAGIC     EXTERNAL_GROCERY_CD               AS external_grocery_cd,
# MAGIC     EXTERNAL_LIQUOR_CD                AS external_liquor_cd,
# MAGIC     FRUIT_AND_VEG_DEPARTMENT_FLG      AS fruit_and_veg_department_flg,
# MAGIC     GRADING_SCORE                     AS grading_score,
# MAGIC     LAST_CALL_DT                      AS last_call_dt,
# MAGIC     LENARDS_CHICKEN_DEPARTMENT_FLG    AS lenards_chicken_department_flg,
# MAGIC     LIQUOR_DEPARTMENT_FLG             AS liquor_department_flg,
# MAGIC     LOCATION_TYP                      AS location_typ,
# MAGIC     MAIN_OR_LOCAL_CD                  AS main_or_local_cd,
# MAGIC     MAIN_OR_LOCAL_DSC                 AS main_or_local_dsc,
# MAGIC     MAP_INFO_STYLE                    AS map_info_style,
# MAGIC     MEAT_DEPARTMENT_FLG               AS meat_department_flg,
# MAGIC     MEGA_BANNER_GROUP_CD              AS mega_banner_group_cd,
# MAGIC     MEGA_BANNER_GROUP_NM              AS mega_banner_group_nm,
# MAGIC     OFFER_CD                          AS offer_cd,
# MAGIC     OFFER_DSC                         AS offer_dsc,
# MAGIC     PETROL_IND                        AS petrol_ind,
# MAGIC     PREVIOUS_BANNER_GROUP_CD          AS previous_banner_group_cd,
# MAGIC     PREVIOUS_BANNER_GROUP_NM          AS previous_banner_group_nm,
# MAGIC     PREVIOUS_CUSTOMER_STATE_CD        AS previous_customer_state_cd,
# MAGIC     PREVIOUS_STORE_CHANNEL_CD         AS previous_store_channel_cd,
# MAGIC     PREVIOUS_STORE_CHANNEL_DT         AS previous_store_channel_dt,
# MAGIC     PRODUCT_RANGE_TYPE                AS product_range_type,
# MAGIC     PROGRAM_TYPE                      AS program_type,
# MAGIC     PUBLIC_STORE_ID                   AS public_store_id,
# MAGIC     REBATE_TYPE                       AS rebate_type,
# MAGIC     RECENT_BANNER_GROUP_CD            AS recent_banner_group_cd,
# MAGIC     RECENT_BANNER_GROUP_NM            AS recent_banner_group_nm,
# MAGIC     RECENT_CUSTOMER_STATE_CD          AS recent_customer_state_cd,
# MAGIC     REFERENCE_BASKET                  AS reference_basket,
# MAGIC     RETAIL_BANNER_GROUP_CD            AS retail_banner_group_cd,
# MAGIC     RETAIL_BANNER_GROUP_NM            AS retail_banner_group_nm,
# MAGIC     RETAIL_DATA_DEPEND_LEASE_IND      AS retail_data_depend_lease_ind,
# MAGIC     RETAIL_REGION_CD                  AS retail_region_cd,
# MAGIC     RETAIL_REGION_NM                  AS retail_region_nm,
# MAGIC     RETAIL_SALES                      AS retail_sales,
# MAGIC     RETAIL_SALES_1                    AS retail_sales_1,
# MAGIC     RETAIL_SALES_2                    AS retail_sales_2,
# MAGIC     RETAIL_SALES_3                    AS retail_sales_3,
# MAGIC     RETAIL_SALES_4                    AS retail_sales_4,
# MAGIC     RETAIL_SALES_5                    AS retail_sales_5,
# MAGIC     RETAIL_SALES_CD                   AS retail_sales_cd,
# MAGIC     RETAIL_SALES_PRE                  AS retail_sales_pre,
# MAGIC     RETAIL_SMTRS                      AS retail_smtrs,
# MAGIC     RETAIL_SMTRS_CD                   AS retail_smtrs_cd,
# MAGIC     RETAIL_VENUE_CD                   AS retail_venue_cd,
# MAGIC     RETAIL_VENUE_NM                   AS retail_venue_nm,
# MAGIC     RMS_FEE_PCT                       AS rms_fee_pct,
# MAGIC     RMS_PARTICIPATION_IND             AS rms_participation_ind,
# MAGIC     RMS_SERVICE_PROVIDER_CD           AS rms_service_provider_cd,
# MAGIC     RMS_SERVICE_PROVIDER_NM           AS rms_service_provider_nm,
# MAGIC     RMS_SERVICE_TYP                   AS rms_service_typ,
# MAGIC     RMS_TERRITORY_CD                  AS rms_territory_cd,
# MAGIC     RMS_TERRITORY_NM                  AS rms_territory_nm,
# MAGIC     SCAN_START_DT                     AS scan_start_dt,
# MAGIC     SCAN_STORE_FLG                    AS scan_store_flg,
# MAGIC     SEAFOOD_DEPARTMENT_FLG            AS seafood_department_flg,
# MAGIC     SPECIFIC_RECOMMENDATION_DSC       AS specific_recommendation_dsc,
# MAGIC     SPECIFIC_RECOMMENDATION_TYP       AS specific_recommendation_typ,
# MAGIC     STORE_BENCHMARK_GROUP_CD          AS store_benchmark_group_cd,
# MAGIC     STORE_CHANNEL_CD                  AS store_channel_cd,
# MAGIC     STORE_CLOSED_DT                   AS store_closed_dt,
# MAGIC     STORE_LOCATION_CD                 AS store_location_cd,
# MAGIC     STORE_OPEN_DT                     AS store_open_dt,
# MAGIC     STORE_OWNER_NM                    AS store_owner_nm,
# MAGIC     STORE_SMTRS                       AS store_smtrs,
# MAGIC     STORE_STATUS_CD                   AS store_status_cd,
# MAGIC     STORE_STATUS_DSC                  AS store_status_dsc,
# MAGIC     STORE_TYPE_CD                     AS store_type_cd,
# MAGIC     SUPER_BANNER_GROUP_CD             AS super_banner_group_cd,
# MAGIC     SUPER_BANNER_GROUP_NM             AS super_banner_group_nm,
# MAGIC     SUPPLIER_CD                       AS supplier_cd,
# MAGIC     TIER_CD                           AS tier_cd,
# MAGIC     TIER_NM                           AS tier_nm,
# MAGIC     TRADING_DAYS                      AS trading_days,
# MAGIC     VILLAGE_CD                        AS village_cd,
# MAGIC     VILLAGE_DSC                       AS village_dsc,
# MAGIC     VILLAGE_NM                        AS village_nm,
# MAGIC     VILLAGE_STATE                     AS village_state,
# MAGIC     WITHDRAWALS_1                     AS withdrawals_1,
# MAGIC     WITHDRAWALS_2                     AS withdrawals_2,
# MAGIC     WITHDRAWALS_3                     AS withdrawals_3,
# MAGIC     WITHDRAWALS_4                     AS withdrawals_4,
# MAGIC     WITHDRAWALS_5                     AS withdrawals_5,
# MAGIC     WITHDRAWALS_PRE                   AS withdrawals_pre,
# MAGIC     YEAR_GRADED                       AS year_graded,
# MAGIC     RETAIL_COMPANY_IND                AS retail_company_ind,
# MAGIC     CPR_REQUIRED_IND                  AS cpr_required_ind,
# MAGIC     ACTIVE_FLAG                       AS active_flag,
# MAGIC     CREATED_BATCH_NO                  AS created_batch_no,
# MAGIC     UPDATED_BATCH_NO                  AS updated_batch_no,
# MAGIC     CREATED_DT                        AS created_dt,
# MAGIC     UPDATED_DT                        AS updated_dt,
# MAGIC     CREATED_BY                        AS created_by,
# MAGIC     UPDATED_BY                        AS updated_by,
# MAGIC     SOURCE_SYSTEM                     AS source_system_cd,
# MAGIC     UPSERT_FLAG                       AS upsert_flag
# MAGIC FROM 
# MAGIC     lh_cdm_stg.HANA_DIM_STORE

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC   merge into lh_cdm_cmn.dim_store as DBT_INTERNAL_DEST
# MAGIC       using dim_store__dbt_tmp as DBT_INTERNAL_SOURCE
# MAGIC       on 
# MAGIC                   DBT_INTERNAL_SOURCE.store_sk = DBT_INTERNAL_DEST.store_sk
# MAGIC       when matched then update set
# MAGIC             store_sk = DBT_INTERNAL_SOURCE.store_sk,
# MAGIC             store_id = DBT_INTERNAL_SOURCE.store_id,
# MAGIC             recent_store_nm = DBT_INTERNAL_SOURCE.recent_store_nm,
# MAGIC             main_address_line = DBT_INTERNAL_SOURCE.main_address_line,
# MAGIC             main_address_suburb = DBT_INTERNAL_SOURCE.main_address_suburb,
# MAGIC             main_address_post_cd = DBT_INTERNAL_SOURCE.main_address_post_cd,
# MAGIC             main_address_state_cd = DBT_INTERNAL_SOURCE.main_address_state_cd,
# MAGIC             main_address_country_cd = DBT_INTERNAL_SOURCE.main_address_country_cd,
# MAGIC             account_typ = DBT_INTERNAL_SOURCE.account_typ,
# MAGIC             address_id = DBT_INTERNAL_SOURCE.address_id,
# MAGIC             administration_state_cd = DBT_INTERNAL_SOURCE.administration_state_cd,
# MAGIC             advantage_amex_ind = DBT_INTERNAL_SOURCE.advantage_amex_ind,
# MAGIC             advantage_atm_ind = DBT_INTERNAL_SOURCE.advantage_atm_ind,
# MAGIC             advantage_eft_ind = DBT_INTERNAL_SOURCE.advantage_eft_ind,
# MAGIC             advantage_oem_ind = DBT_INTERNAL_SOURCE.advantage_oem_ind,
# MAGIC             advantage_telstra_ind = DBT_INTERNAL_SOURCE.advantage_telstra_ind,
# MAGIC             bakery_department_flg = DBT_INTERNAL_SOURCE.bakery_department_flg,
# MAGIC             banner_typ = DBT_INTERNAL_SOURCE.banner_typ,
# MAGIC             mso_cd = DBT_INTERNAL_SOURCE.mso_cd,
# MAGIC             mso_nm = DBT_INTERNAL_SOURCE.mso_nm,
# MAGIC             bpmg_business_plan_ind = DBT_INTERNAL_SOURCE.bpmg_business_plan_ind,
# MAGIC             bpmg_signed_ind = DBT_INTERNAL_SOURCE.bpmg_signed_ind,
# MAGIC             bpmg_trained_ind = DBT_INTERNAL_SOURCE.bpmg_trained_ind,
# MAGIC             call_cycle = DBT_INTERNAL_SOURCE.call_cycle,
# MAGIC             car_park_spaces_cd = DBT_INTERNAL_SOURCE.car_park_spaces_cd,
# MAGIC             car_park_spaces_dsc = DBT_INTERNAL_SOURCE.car_park_spaces_dsc,
# MAGIC             car_park_spaces_flg = DBT_INTERNAL_SOURCE.car_park_spaces_flg,
# MAGIC             centre_id = DBT_INTERNAL_SOURCE.centre_id,
# MAGIC             chain_cd = DBT_INTERNAL_SOURCE.chain_cd,
# MAGIC             channel_ref_num = DBT_INTERNAL_SOURCE.channel_ref_num,
# MAGIC             channel_ref_store_count = DBT_INTERNAL_SOURCE.channel_ref_store_count,
# MAGIC             channel_report_grp_cd = DBT_INTERNAL_SOURCE.channel_report_grp_cd,
# MAGIC             channel_type_cd = DBT_INTERNAL_SOURCE.channel_type_cd,
# MAGIC             columbus_additional_wh_week = DBT_INTERNAL_SOURCE.columbus_additional_wh_week,
# MAGIC             columbus_gm_ind = DBT_INTERNAL_SOURCE.columbus_gm_ind,
# MAGIC             columbus_likelihood = DBT_INTERNAL_SOURCE.columbus_likelihood,
# MAGIC             columbus_recommendation_dsc = DBT_INTERNAL_SOURCE.columbus_recommendation_dsc,
# MAGIC             columbus_recommendation_mths = DBT_INTERNAL_SOURCE.columbus_recommendation_mths,
# MAGIC             columbus_recommendation_nm = DBT_INTERNAL_SOURCE.columbus_recommendation_nm,
# MAGIC             columbus_recommendation_ref = DBT_INTERNAL_SOURCE.columbus_recommendation_ref,
# MAGIC             columbus_recommendation_typ = DBT_INTERNAL_SOURCE.columbus_recommendation_typ,
# MAGIC             columbus_red_flg_ind = DBT_INTERNAL_SOURCE.columbus_red_flg_ind,
# MAGIC             columbus_region_nm = DBT_INTERNAL_SOURCE.columbus_region_nm,
# MAGIC             columbus_region_ref = DBT_INTERNAL_SOURCE.columbus_region_ref,
# MAGIC             columbus_report_dt = DBT_INTERNAL_SOURCE.columbus_report_dt,
# MAGIC             columbus_report_part = DBT_INTERNAL_SOURCE.columbus_report_part,
# MAGIC             columbus_responsibility = DBT_INTERNAL_SOURCE.columbus_responsibility,
# MAGIC             columbus_state_response_dsc = DBT_INTERNAL_SOURCE.columbus_state_response_dsc,
# MAGIC             columbus_state_response_dt = DBT_INTERNAL_SOURCE.columbus_state_response_dt,
# MAGIC             company_nm = DBT_INTERNAL_SOURCE.company_nm,
# MAGIC             competition_cd = DBT_INTERNAL_SOURCE.competition_cd,
# MAGIC             competition_dsc = DBT_INTERNAL_SOURCE.competition_dsc,
# MAGIC             competition_list_nm = DBT_INTERNAL_SOURCE.competition_list_nm,
# MAGIC             condition_cd = DBT_INTERNAL_SOURCE.condition_cd,
# MAGIC             condition_dsc = DBT_INTERNAL_SOURCE.condition_dsc,
# MAGIC             contact_email = DBT_INTERNAL_SOURCE.contact_email,
# MAGIC             contact_fax_num = DBT_INTERNAL_SOURCE.contact_fax_num,
# MAGIC             contact_mobile_num = DBT_INTERNAL_SOURCE.contact_mobile_num,
# MAGIC             contact_nm = DBT_INTERNAL_SOURCE.contact_nm,
# MAGIC             contact_phone_num = DBT_INTERNAL_SOURCE.contact_phone_num,
# MAGIC             core_range_cd = DBT_INTERNAL_SOURCE.core_range_cd,
# MAGIC             core_range_dsc = DBT_INTERNAL_SOURCE.core_range_dsc,
# MAGIC             deli_department_flg = DBT_INTERNAL_SOURCE.deli_department_flg,
# MAGIC             dsa_commencement = DBT_INTERNAL_SOURCE.dsa_commencement,
# MAGIC             dsa_exit_dt = DBT_INTERNAL_SOURCE.dsa_exit_dt,
# MAGIC             entry_access_cd = DBT_INTERNAL_SOURCE.entry_access_cd,
# MAGIC             entry_access_dsc = DBT_INTERNAL_SOURCE.entry_access_dsc,
# MAGIC             exception_type = DBT_INTERNAL_SOURCE.exception_type,
# MAGIC             external_grocery_cd = DBT_INTERNAL_SOURCE.external_grocery_cd,
# MAGIC             external_liquor_cd = DBT_INTERNAL_SOURCE.external_liquor_cd,
# MAGIC             fruit_and_veg_department_flg = DBT_INTERNAL_SOURCE.fruit_and_veg_department_flg,
# MAGIC             grading_score = DBT_INTERNAL_SOURCE.grading_score,
# MAGIC             last_call_dt = DBT_INTERNAL_SOURCE.last_call_dt,
# MAGIC             lenards_chicken_department_flg = DBT_INTERNAL_SOURCE.lenards_chicken_department_flg,
# MAGIC             liquor_department_flg = DBT_INTERNAL_SOURCE.liquor_department_flg,
# MAGIC             location_typ = DBT_INTERNAL_SOURCE.location_typ,
# MAGIC             main_or_local_cd = DBT_INTERNAL_SOURCE.main_or_local_cd,
# MAGIC             main_or_local_dsc = DBT_INTERNAL_SOURCE.main_or_local_dsc,
# MAGIC             map_info_style = DBT_INTERNAL_SOURCE.map_info_style,
# MAGIC             meat_department_flg = DBT_INTERNAL_SOURCE.meat_department_flg,
# MAGIC             mega_banner_group_cd = DBT_INTERNAL_SOURCE.mega_banner_group_cd,
# MAGIC             mega_banner_group_nm = DBT_INTERNAL_SOURCE.mega_banner_group_nm,
# MAGIC             offer_cd = DBT_INTERNAL_SOURCE.offer_cd,
# MAGIC             offer_dsc = DBT_INTERNAL_SOURCE.offer_dsc,
# MAGIC             petrol_ind = DBT_INTERNAL_SOURCE.petrol_ind,
# MAGIC             previous_banner_group_cd = DBT_INTERNAL_SOURCE.previous_banner_group_cd,
# MAGIC             previous_banner_group_nm = DBT_INTERNAL_SOURCE.previous_banner_group_nm,
# MAGIC             previous_customer_state_cd = DBT_INTERNAL_SOURCE.previous_customer_state_cd,
# MAGIC             previous_store_channel_cd = DBT_INTERNAL_SOURCE.previous_store_channel_cd,
# MAGIC             previous_store_channel_dt = DBT_INTERNAL_SOURCE.previous_store_channel_dt,
# MAGIC             product_range_type = DBT_INTERNAL_SOURCE.product_range_type,
# MAGIC             program_type = DBT_INTERNAL_SOURCE.program_type,
# MAGIC             public_store_id = DBT_INTERNAL_SOURCE.public_store_id,
# MAGIC             rebate_type = DBT_INTERNAL_SOURCE.rebate_type,
# MAGIC             recent_banner_group_cd = DBT_INTERNAL_SOURCE.recent_banner_group_cd,
# MAGIC             recent_banner_group_nm = DBT_INTERNAL_SOURCE.recent_banner_group_nm,
# MAGIC             recent_customer_state_cd = DBT_INTERNAL_SOURCE.recent_customer_state_cd,
# MAGIC             reference_basket = DBT_INTERNAL_SOURCE.reference_basket,
# MAGIC             retail_banner_group_cd = DBT_INTERNAL_SOURCE.retail_banner_group_cd,
# MAGIC             retail_banner_group_nm = DBT_INTERNAL_SOURCE.retail_banner_group_nm,
# MAGIC             retail_data_depend_lease_ind = DBT_INTERNAL_SOURCE.retail_data_depend_lease_ind,
# MAGIC             retail_region_cd = DBT_INTERNAL_SOURCE.retail_region_cd,
# MAGIC             retail_region_nm = DBT_INTERNAL_SOURCE.retail_region_nm,
# MAGIC             retail_sales = DBT_INTERNAL_SOURCE.retail_sales,
# MAGIC             retail_sales_1 = DBT_INTERNAL_SOURCE.retail_sales_1,
# MAGIC             retail_sales_2 = DBT_INTERNAL_SOURCE.retail_sales_2,
# MAGIC             retail_sales_3 = DBT_INTERNAL_SOURCE.retail_sales_3,
# MAGIC             retail_sales_4 = DBT_INTERNAL_SOURCE.retail_sales_4,
# MAGIC             retail_sales_5 = DBT_INTERNAL_SOURCE.retail_sales_5,
# MAGIC             retail_sales_cd = DBT_INTERNAL_SOURCE.retail_sales_cd,
# MAGIC             retail_sales_pre = DBT_INTERNAL_SOURCE.retail_sales_pre,
# MAGIC             retail_smtrs = DBT_INTERNAL_SOURCE.retail_smtrs,
# MAGIC             retail_smtrs_cd = DBT_INTERNAL_SOURCE.retail_smtrs_cd,
# MAGIC             retail_venue_cd = DBT_INTERNAL_SOURCE.retail_venue_cd,
# MAGIC             retail_venue_nm = DBT_INTERNAL_SOURCE.retail_venue_nm,
# MAGIC             rms_fee_pct = DBT_INTERNAL_SOURCE.rms_fee_pct,
# MAGIC             rms_participation_ind = DBT_INTERNAL_SOURCE.rms_participation_ind,
# MAGIC             rms_service_provider_cd = DBT_INTERNAL_SOURCE.rms_service_provider_cd,
# MAGIC             rms_service_provider_nm = DBT_INTERNAL_SOURCE.rms_service_provider_nm,
# MAGIC             rms_service_typ = DBT_INTERNAL_SOURCE.rms_service_typ,
# MAGIC             rms_territory_cd = DBT_INTERNAL_SOURCE.rms_territory_cd,
# MAGIC             rms_territory_nm = DBT_INTERNAL_SOURCE.rms_territory_nm,
# MAGIC             scan_start_dt = DBT_INTERNAL_SOURCE.scan_start_dt,
# MAGIC             scan_store_flg = DBT_INTERNAL_SOURCE.scan_store_flg,
# MAGIC             seafood_department_flg = DBT_INTERNAL_SOURCE.seafood_department_flg,
# MAGIC             specific_recommendation_dsc = DBT_INTERNAL_SOURCE.specific_recommendation_dsc,
# MAGIC             specific_recommendation_typ = DBT_INTERNAL_SOURCE.specific_recommendation_typ,
# MAGIC             store_benchmark_group_cd = DBT_INTERNAL_SOURCE.store_benchmark_group_cd,
# MAGIC             store_channel_cd = DBT_INTERNAL_SOURCE.store_channel_cd,
# MAGIC             store_closed_dt = DBT_INTERNAL_SOURCE.store_closed_dt,
# MAGIC             store_location_cd = DBT_INTERNAL_SOURCE.store_location_cd,
# MAGIC             store_open_dt = DBT_INTERNAL_SOURCE.store_open_dt,
# MAGIC             store_owner_nm = DBT_INTERNAL_SOURCE.store_owner_nm,
# MAGIC             store_smtrs = DBT_INTERNAL_SOURCE.store_smtrs,
# MAGIC             store_status_cd = DBT_INTERNAL_SOURCE.store_status_cd,
# MAGIC             store_status_dsc = DBT_INTERNAL_SOURCE.store_status_dsc,
# MAGIC             store_type_cd = DBT_INTERNAL_SOURCE.store_type_cd,
# MAGIC             super_banner_group_cd = DBT_INTERNAL_SOURCE.super_banner_group_cd,
# MAGIC             super_banner_group_nm = DBT_INTERNAL_SOURCE.super_banner_group_nm,
# MAGIC             supplier_cd = DBT_INTERNAL_SOURCE.supplier_cd,
# MAGIC             tier_cd = DBT_INTERNAL_SOURCE.tier_cd,
# MAGIC             tier_nm = DBT_INTERNAL_SOURCE.tier_nm,
# MAGIC             trading_days = DBT_INTERNAL_SOURCE.trading_days,
# MAGIC             village_cd = DBT_INTERNAL_SOURCE.village_cd,
# MAGIC             village_dsc = DBT_INTERNAL_SOURCE.village_dsc,
# MAGIC             village_nm = DBT_INTERNAL_SOURCE.village_nm,
# MAGIC             village_state = DBT_INTERNAL_SOURCE.village_state,
# MAGIC             withdrawals_1 = DBT_INTERNAL_SOURCE.withdrawals_1,
# MAGIC             withdrawals_2 = DBT_INTERNAL_SOURCE.withdrawals_2,
# MAGIC             withdrawals_3 = DBT_INTERNAL_SOURCE.withdrawals_3,
# MAGIC             withdrawals_4 = DBT_INTERNAL_SOURCE.withdrawals_4,
# MAGIC             withdrawals_5 = DBT_INTERNAL_SOURCE.withdrawals_5,
# MAGIC             withdrawals_pre = DBT_INTERNAL_SOURCE.withdrawals_pre,
# MAGIC             year_graded = DBT_INTERNAL_SOURCE.year_graded,
# MAGIC             retail_company_ind = DBT_INTERNAL_SOURCE.retail_company_ind,
# MAGIC             cpr_required_ind = DBT_INTERNAL_SOURCE.cpr_required_ind,
# MAGIC             active_flag = DBT_INTERNAL_SOURCE.active_flag,
# MAGIC             created_batch_no = DBT_INTERNAL_SOURCE.created_batch_no,
# MAGIC             updated_batch_no = DBT_INTERNAL_SOURCE.updated_batch_no,
# MAGIC             created_dt = DBT_INTERNAL_SOURCE.created_dt,
# MAGIC             updated_dt = DBT_INTERNAL_SOURCE.updated_dt,
# MAGIC             created_by = DBT_INTERNAL_SOURCE.created_by,
# MAGIC             updated_by = DBT_INTERNAL_SOURCE.updated_by,
# MAGIC             source_system_cd = DBT_INTERNAL_SOURCE.source_system_cd,
# MAGIC             upsert_flag = DBT_INTERNAL_SOURCE.upsert_flag
# MAGIC       when not matched then insert (store_sk, store_id, recent_store_nm, main_address_line, main_address_suburb, main_address_post_cd, main_address_state_cd, main_address_country_cd, account_typ, address_id, administration_state_cd, advantage_amex_ind, advantage_atm_ind, advantage_eft_ind, advantage_oem_ind, advantage_telstra_ind, bakery_department_flg, banner_typ, mso_cd, mso_nm, bpmg_business_plan_ind, bpmg_signed_ind, bpmg_trained_ind, call_cycle, car_park_spaces_cd, car_park_spaces_dsc, car_park_spaces_flg, centre_id, chain_cd, channel_ref_num, channel_ref_store_count, channel_report_grp_cd, channel_type_cd, columbus_additional_wh_week, columbus_gm_ind, columbus_likelihood, columbus_recommendation_dsc, columbus_recommendation_mths, columbus_recommendation_nm, columbus_recommendation_ref, columbus_recommendation_typ, columbus_red_flg_ind, columbus_region_nm, columbus_region_ref, columbus_report_dt, columbus_report_part, columbus_responsibility, columbus_state_response_dsc, columbus_state_response_dt, company_nm, competition_cd, competition_dsc, competition_list_nm, condition_cd, condition_dsc, contact_email, contact_fax_num, contact_mobile_num, contact_nm, contact_phone_num, core_range_cd, core_range_dsc, deli_department_flg, dsa_commencement, dsa_exit_dt, entry_access_cd, entry_access_dsc, exception_type, external_grocery_cd, external_liquor_cd, fruit_and_veg_department_flg, grading_score, last_call_dt, lenards_chicken_department_flg, liquor_department_flg, location_typ, main_or_local_cd, main_or_local_dsc, map_info_style, meat_department_flg, mega_banner_group_cd, mega_banner_group_nm, offer_cd, offer_dsc, petrol_ind, previous_banner_group_cd, previous_banner_group_nm, previous_customer_state_cd, previous_store_channel_cd, previous_store_channel_dt, product_range_type, program_type, public_store_id, rebate_type, recent_banner_group_cd, recent_banner_group_nm, recent_customer_state_cd, reference_basket, retail_banner_group_cd, retail_banner_group_nm, retail_data_depend_lease_ind, retail_region_cd, retail_region_nm, retail_sales, retail_sales_1, retail_sales_2, retail_sales_3, retail_sales_4, retail_sales_5, retail_sales_cd, retail_sales_pre, retail_smtrs, retail_smtrs_cd, retail_venue_cd, retail_venue_nm, rms_fee_pct, rms_participation_ind, rms_service_provider_cd, rms_service_provider_nm, rms_service_typ, rms_territory_cd, rms_territory_nm, scan_start_dt, scan_store_flg, seafood_department_flg, specific_recommendation_dsc, specific_recommendation_typ, store_benchmark_group_cd, store_channel_cd, store_closed_dt, store_location_cd, store_open_dt, store_owner_nm, store_smtrs, store_status_cd, store_status_dsc, store_type_cd, super_banner_group_cd, super_banner_group_nm, supplier_cd, tier_cd, tier_nm, trading_days, village_cd, village_dsc, village_nm, village_state, withdrawals_1, withdrawals_2, withdrawals_3, withdrawals_4, withdrawals_5, withdrawals_pre, year_graded, retail_company_ind, cpr_required_ind, active_flag, created_batch_no, updated_batch_no, created_dt, updated_dt, created_by, updated_by, source_system_cd, upsert_flag)
# MAGIC       values (DBT_INTERNAL_SOURCE.store_sk, DBT_INTERNAL_SOURCE.store_id, DBT_INTERNAL_SOURCE.recent_store_nm, DBT_INTERNAL_SOURCE.main_address_line, DBT_INTERNAL_SOURCE.main_address_suburb, DBT_INTERNAL_SOURCE.main_address_post_cd, DBT_INTERNAL_SOURCE.main_address_state_cd, DBT_INTERNAL_SOURCE.main_address_country_cd, DBT_INTERNAL_SOURCE.account_typ, DBT_INTERNAL_SOURCE.address_id, DBT_INTERNAL_SOURCE.administration_state_cd, DBT_INTERNAL_SOURCE.advantage_amex_ind, DBT_INTERNAL_SOURCE.advantage_atm_ind, DBT_INTERNAL_SOURCE.advantage_eft_ind, DBT_INTERNAL_SOURCE.advantage_oem_ind, DBT_INTERNAL_SOURCE.advantage_telstra_ind, DBT_INTERNAL_SOURCE.bakery_department_flg, DBT_INTERNAL_SOURCE.banner_typ, DBT_INTERNAL_SOURCE.mso_cd, DBT_INTERNAL_SOURCE.mso_nm, DBT_INTERNAL_SOURCE.bpmg_business_plan_ind, DBT_INTERNAL_SOURCE.bpmg_signed_ind, DBT_INTERNAL_SOURCE.bpmg_trained_ind, DBT_INTERNAL_SOURCE.call_cycle, DBT_INTERNAL_SOURCE.car_park_spaces_cd, DBT_INTERNAL_SOURCE.car_park_spaces_dsc, DBT_INTERNAL_SOURCE.car_park_spaces_flg, DBT_INTERNAL_SOURCE.centre_id, DBT_INTERNAL_SOURCE.chain_cd, DBT_INTERNAL_SOURCE.channel_ref_num, DBT_INTERNAL_SOURCE.channel_ref_store_count, DBT_INTERNAL_SOURCE.channel_report_grp_cd, DBT_INTERNAL_SOURCE.channel_type_cd, DBT_INTERNAL_SOURCE.columbus_additional_wh_week, DBT_INTERNAL_SOURCE.columbus_gm_ind, DBT_INTERNAL_SOURCE.columbus_likelihood, DBT_INTERNAL_SOURCE.columbus_recommendation_dsc, DBT_INTERNAL_SOURCE.columbus_recommendation_mths, DBT_INTERNAL_SOURCE.columbus_recommendation_nm, DBT_INTERNAL_SOURCE.columbus_recommendation_ref, DBT_INTERNAL_SOURCE.columbus_recommendation_typ, DBT_INTERNAL_SOURCE.columbus_red_flg_ind, DBT_INTERNAL_SOURCE.columbus_region_nm, DBT_INTERNAL_SOURCE.columbus_region_ref, DBT_INTERNAL_SOURCE.columbus_report_dt, DBT_INTERNAL_SOURCE.columbus_report_part, DBT_INTERNAL_SOURCE.columbus_responsibility, DBT_INTERNAL_SOURCE.columbus_state_response_dsc, DBT_INTERNAL_SOURCE.columbus_state_response_dt, DBT_INTERNAL_SOURCE.company_nm, DBT_INTERNAL_SOURCE.competition_cd, DBT_INTERNAL_SOURCE.competition_dsc, DBT_INTERNAL_SOURCE.competition_list_nm, DBT_INTERNAL_SOURCE.condition_cd, DBT_INTERNAL_SOURCE.condition_dsc, DBT_INTERNAL_SOURCE.contact_email, DBT_INTERNAL_SOURCE.contact_fax_num, DBT_INTERNAL_SOURCE.contact_mobile_num, DBT_INTERNAL_SOURCE.contact_nm, DBT_INTERNAL_SOURCE.contact_phone_num, DBT_INTERNAL_SOURCE.core_range_cd, DBT_INTERNAL_SOURCE.core_range_dsc, DBT_INTERNAL_SOURCE.deli_department_flg, DBT_INTERNAL_SOURCE.dsa_commencement, DBT_INTERNAL_SOURCE.dsa_exit_dt, DBT_INTERNAL_SOURCE.entry_access_cd, DBT_INTERNAL_SOURCE.entry_access_dsc, DBT_INTERNAL_SOURCE.exception_type, DBT_INTERNAL_SOURCE.external_grocery_cd, DBT_INTERNAL_SOURCE.external_liquor_cd, DBT_INTERNAL_SOURCE.fruit_and_veg_department_flg, DBT_INTERNAL_SOURCE.grading_score, DBT_INTERNAL_SOURCE.last_call_dt, DBT_INTERNAL_SOURCE.lenards_chicken_department_flg, DBT_INTERNAL_SOURCE.liquor_department_flg, DBT_INTERNAL_SOURCE.location_typ, DBT_INTERNAL_SOURCE.main_or_local_cd, DBT_INTERNAL_SOURCE.main_or_local_dsc, DBT_INTERNAL_SOURCE.map_info_style, DBT_INTERNAL_SOURCE.meat_department_flg, DBT_INTERNAL_SOURCE.mega_banner_group_cd, DBT_INTERNAL_SOURCE.mega_banner_group_nm, DBT_INTERNAL_SOURCE.offer_cd, DBT_INTERNAL_SOURCE.offer_dsc, DBT_INTERNAL_SOURCE.petrol_ind, DBT_INTERNAL_SOURCE.previous_banner_group_cd, DBT_INTERNAL_SOURCE.previous_banner_group_nm, DBT_INTERNAL_SOURCE.previous_customer_state_cd, DBT_INTERNAL_SOURCE.previous_store_channel_cd, DBT_INTERNAL_SOURCE.previous_store_channel_dt, DBT_INTERNAL_SOURCE.product_range_type, DBT_INTERNAL_SOURCE.program_type, DBT_INTERNAL_SOURCE.public_store_id, DBT_INTERNAL_SOURCE.rebate_type, DBT_INTERNAL_SOURCE.recent_banner_group_cd, DBT_INTERNAL_SOURCE.recent_banner_group_nm, DBT_INTERNAL_SOURCE.recent_customer_state_cd, DBT_INTERNAL_SOURCE.reference_basket, DBT_INTERNAL_SOURCE.retail_banner_group_cd, DBT_INTERNAL_SOURCE.retail_banner_group_nm, DBT_INTERNAL_SOURCE.retail_data_depend_lease_ind, DBT_INTERNAL_SOURCE.retail_region_cd, DBT_INTERNAL_SOURCE.retail_region_nm, DBT_INTERNAL_SOURCE.retail_sales, DBT_INTERNAL_SOURCE.retail_sales_1, DBT_INTERNAL_SOURCE.retail_sales_2, DBT_INTERNAL_SOURCE.retail_sales_3, DBT_INTERNAL_SOURCE.retail_sales_4, DBT_INTERNAL_SOURCE.retail_sales_5, DBT_INTERNAL_SOURCE.retail_sales_cd, DBT_INTERNAL_SOURCE.retail_sales_pre, DBT_INTERNAL_SOURCE.retail_smtrs, DBT_INTERNAL_SOURCE.retail_smtrs_cd, DBT_INTERNAL_SOURCE.retail_venue_cd, DBT_INTERNAL_SOURCE.retail_venue_nm, DBT_INTERNAL_SOURCE.rms_fee_pct, DBT_INTERNAL_SOURCE.rms_participation_ind, DBT_INTERNAL_SOURCE.rms_service_provider_cd, DBT_INTERNAL_SOURCE.rms_service_provider_nm, DBT_INTERNAL_SOURCE.rms_service_typ, DBT_INTERNAL_SOURCE.rms_territory_cd, DBT_INTERNAL_SOURCE.rms_territory_nm, DBT_INTERNAL_SOURCE.scan_start_dt, DBT_INTERNAL_SOURCE.scan_store_flg, DBT_INTERNAL_SOURCE.seafood_department_flg, DBT_INTERNAL_SOURCE.specific_recommendation_dsc, DBT_INTERNAL_SOURCE.specific_recommendation_typ, DBT_INTERNAL_SOURCE.store_benchmark_group_cd, DBT_INTERNAL_SOURCE.store_channel_cd, DBT_INTERNAL_SOURCE.store_closed_dt, DBT_INTERNAL_SOURCE.store_location_cd, DBT_INTERNAL_SOURCE.store_open_dt, DBT_INTERNAL_SOURCE.store_owner_nm, DBT_INTERNAL_SOURCE.store_smtrs, DBT_INTERNAL_SOURCE.store_status_cd, DBT_INTERNAL_SOURCE.store_status_dsc, DBT_INTERNAL_SOURCE.store_type_cd, DBT_INTERNAL_SOURCE.super_banner_group_cd, DBT_INTERNAL_SOURCE.super_banner_group_nm, DBT_INTERNAL_SOURCE.supplier_cd, DBT_INTERNAL_SOURCE.tier_cd, DBT_INTERNAL_SOURCE.tier_nm, DBT_INTERNAL_SOURCE.trading_days, DBT_INTERNAL_SOURCE.village_cd, DBT_INTERNAL_SOURCE.village_dsc, DBT_INTERNAL_SOURCE.village_nm, DBT_INTERNAL_SOURCE.village_state, DBT_INTERNAL_SOURCE.withdrawals_1, DBT_INTERNAL_SOURCE.withdrawals_2, DBT_INTERNAL_SOURCE.withdrawals_3, DBT_INTERNAL_SOURCE.withdrawals_4, DBT_INTERNAL_SOURCE.withdrawals_5, DBT_INTERNAL_SOURCE.withdrawals_pre, DBT_INTERNAL_SOURCE.year_graded, DBT_INTERNAL_SOURCE.retail_company_ind, DBT_INTERNAL_SOURCE.cpr_required_ind, DBT_INTERNAL_SOURCE.active_flag, DBT_INTERNAL_SOURCE.created_batch_no, DBT_INTERNAL_SOURCE.updated_batch_no, DBT_INTERNAL_SOURCE.created_dt, DBT_INTERNAL_SOURCE.updated_dt, DBT_INTERNAL_SOURCE.created_by, DBT_INTERNAL_SOURCE.updated_by, DBT_INTERNAL_SOURCE.source_system_cd, DBT_INTERNAL_SOURCE.upsert_flag)

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }
