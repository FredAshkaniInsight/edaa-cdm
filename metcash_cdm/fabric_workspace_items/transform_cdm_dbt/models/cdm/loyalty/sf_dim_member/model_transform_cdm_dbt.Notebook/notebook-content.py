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
        create or replace table lh_cdm_loyprm.sf_dim_member
      as
SELECT
    MEMBER_SK                                                                   AS member_sk,
    MemberId                                                                    AS memberid,
    MembershipNumber                                                            AS membershipnumber,
    MemberType                                                                  AS membertype,
    MemberDeleted                                                               AS memberdeleted,
    EnrollmentChannel                                                           AS enrollmentchannel,
    StatementMethod                                                             AS statementmethod,
    StatementFrequency                                                          AS statementfrequency,
    CanReceivePromotions                                                        AS canreceivepromotions,
    CanReceivePartnerPromotions                                                 AS canreceivepartnerpromotions,
    EnrollmentDate                                                              AS enrollmentdate,
    MembershipEndDate                                                           AS membershipenddate,
    MembershipLastRenewalDate                                                   AS membershiplastrenewaldate,
    MemberStatus                                                                AS memberstatus,
    ProgramId                                                                   AS programid,
    ProgramName                                                                 AS programname,
    MemberCreatedDate_SK                                                        AS membercreateddate_sk,
    MemberLastModifiedDate_SK                                                   AS memberlastmodifieddate_sk,
    MemberSystemModDate_SK                                                      AS membersystemmoddate_sk,
    MemberLastActivityDate_SK                                                   AS memberlastactivitydate_sk,
    MemberLastViewedDate_SK                                                     AS memberlastvieweddate_sk,
    MemberStatementLastGeneratedDate_SK                                         AS memberstatementlastgenerateddate_sk,
    GroupName                                                                   AS groupname,
    MembershipAutonumber                                                        AS membershipautonumber,
    MemberEligibleForInactivation                                               AS membereligibleforinactivation,
    MemberReferralCode                                                          AS memberreferralcode,
    MemberHomeStoreCode                                                         AS memberhomestorecode,
    MEMBER_HOME_STORE_SK                                                        AS member_home_store_sk,
    MemberHomeStoreName                                                         AS memberhomestorename,
    MemberCBNHomeStorePreference                                                AS membercbnhomestorepreference,
    MemberCBNBeerPreference                                                     AS membercbnbeerpreference,
    MemberCBNCiderPreference                                                    AS membercbnciderpreference,
    MemberCBNPremixPreference                                                   AS membercbnpremixpreference,
    MemberCBNRedWinePreference                                                  AS membercbnredwinepreference,
    MemberCBNSparklingPreference                                                AS membercbnsparklingpreference,
    MemberCBNSpiritsPreference                                                  AS membercbnspiritspreference,
    MemberCBNWhiteWinePreference                                                AS membercbnwhitewinepreference,
    MemberTBOHomeStorePreference                                                AS membertbohomestorepreference,
    MemberTBOBeerPreference                                                     AS membertbobeerpreference,
    MemberTBOCiderPreference                                                    AS membertbociderpreference,
    MemberTBOOtherPreference                                                    AS membertbootherpreference,
    MemberTBOPremixPreference                                                   AS membertbopremixpreference,
    MemberTBORedWinePreference                                                  AS membertboredwinepreference,
    MemberTBOSparklingPreference                                                AS membertbosparklingpreference,
    MemberTBOSpiritsPreference                                                  AS membertbospiritspreference,
    MemberTBOWhiteWinePreference                                                AS membertbowhitewinepreference,
    Is_Deleted_Flag                                                             AS is_deleted_flag,
    CreatedDate                                                                 AS createddate,
    UpdatedDate                                                                 AS updateddate,
    Pipeline_Run_Id                                                             AS pipeline_run_id,
    Is_Current_Flag                                                             AS is_current_flag,
    Batch_Run_Datetime                                                          AS batch_run_datetime,
    Source_System_Valid_From_Datetime                                           AS source_system_valid_from_datetime,
    Source_System_Valid_To_Datetime                                             AS source_system_valid_to_datetime
FROM lh_cdm_stg.SF_DIM_Member'''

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
# MAGIC         create or replace table lh_cdm_loyprm.sf_dim_member
# MAGIC       as
# MAGIC SELECT
# MAGIC     MEMBER_SK                                                                   AS member_sk,
# MAGIC     MemberId                                                                    AS memberid,
# MAGIC     MembershipNumber                                                            AS membershipnumber,
# MAGIC     MemberType                                                                  AS membertype,
# MAGIC     MemberDeleted                                                               AS memberdeleted,
# MAGIC     EnrollmentChannel                                                           AS enrollmentchannel,
# MAGIC     StatementMethod                                                             AS statementmethod,
# MAGIC     StatementFrequency                                                          AS statementfrequency,
# MAGIC     CanReceivePromotions                                                        AS canreceivepromotions,
# MAGIC     CanReceivePartnerPromotions                                                 AS canreceivepartnerpromotions,
# MAGIC     EnrollmentDate                                                              AS enrollmentdate,
# MAGIC     MembershipEndDate                                                           AS membershipenddate,
# MAGIC     MembershipLastRenewalDate                                                   AS membershiplastrenewaldate,
# MAGIC     MemberStatus                                                                AS memberstatus,
# MAGIC     ProgramId                                                                   AS programid,
# MAGIC     ProgramName                                                                 AS programname,
# MAGIC     MemberCreatedDate_SK                                                        AS membercreateddate_sk,
# MAGIC     MemberLastModifiedDate_SK                                                   AS memberlastmodifieddate_sk,
# MAGIC     MemberSystemModDate_SK                                                      AS membersystemmoddate_sk,
# MAGIC     MemberLastActivityDate_SK                                                   AS memberlastactivitydate_sk,
# MAGIC     MemberLastViewedDate_SK                                                     AS memberlastvieweddate_sk,
# MAGIC     MemberStatementLastGeneratedDate_SK                                         AS memberstatementlastgenerateddate_sk,
# MAGIC     GroupName                                                                   AS groupname,
# MAGIC     MembershipAutonumber                                                        AS membershipautonumber,
# MAGIC     MemberEligibleForInactivation                                               AS membereligibleforinactivation,
# MAGIC     MemberReferralCode                                                          AS memberreferralcode,
# MAGIC     MemberHomeStoreCode                                                         AS memberhomestorecode,
# MAGIC     MEMBER_HOME_STORE_SK                                                        AS member_home_store_sk,
# MAGIC     MemberHomeStoreName                                                         AS memberhomestorename,
# MAGIC     MemberCBNHomeStorePreference                                                AS membercbnhomestorepreference,
# MAGIC     MemberCBNBeerPreference                                                     AS membercbnbeerpreference,
# MAGIC     MemberCBNCiderPreference                                                    AS membercbnciderpreference,
# MAGIC     MemberCBNPremixPreference                                                   AS membercbnpremixpreference,
# MAGIC     MemberCBNRedWinePreference                                                  AS membercbnredwinepreference,
# MAGIC     MemberCBNSparklingPreference                                                AS membercbnsparklingpreference,
# MAGIC     MemberCBNSpiritsPreference                                                  AS membercbnspiritspreference,
# MAGIC     MemberCBNWhiteWinePreference                                                AS membercbnwhitewinepreference,
# MAGIC     MemberTBOHomeStorePreference                                                AS membertbohomestorepreference,
# MAGIC     MemberTBOBeerPreference                                                     AS membertbobeerpreference,
# MAGIC     MemberTBOCiderPreference                                                    AS membertbociderpreference,
# MAGIC     MemberTBOOtherPreference                                                    AS membertbootherpreference,
# MAGIC     MemberTBOPremixPreference                                                   AS membertbopremixpreference,
# MAGIC     MemberTBORedWinePreference                                                  AS membertboredwinepreference,
# MAGIC     MemberTBOSparklingPreference                                                AS membertbosparklingpreference,
# MAGIC     MemberTBOSpiritsPreference                                                  AS membertbospiritspreference,
# MAGIC     MemberTBOWhiteWinePreference                                                AS membertbowhitewinepreference,
# MAGIC     Is_Deleted_Flag                                                             AS is_deleted_flag,
# MAGIC     CreatedDate                                                                 AS createddate,
# MAGIC     UpdatedDate                                                                 AS updateddate,
# MAGIC     Pipeline_Run_Id                                                             AS pipeline_run_id,
# MAGIC     Is_Current_Flag                                                             AS is_current_flag,
# MAGIC     Batch_Run_Datetime                                                          AS batch_run_datetime,
# MAGIC     Source_System_Valid_From_Datetime                                           AS source_system_valid_from_datetime,
# MAGIC     Source_System_Valid_To_Datetime                                             AS source_system_valid_to_datetime
# MAGIC FROM lh_cdm_stg.SF_DIM_Member

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }
