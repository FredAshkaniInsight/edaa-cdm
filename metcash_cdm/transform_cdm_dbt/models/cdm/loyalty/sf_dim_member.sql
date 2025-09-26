{{
    config(
        materialized = 'table'
    )
}}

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

FROM {{ source('lh_cdm_stg', 'SF_DIM_Member') }}



