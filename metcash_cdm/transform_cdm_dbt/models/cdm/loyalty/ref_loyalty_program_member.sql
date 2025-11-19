{{
    config(
        materialized = 'table'
    )
}}

WITH SF_LoyaltyProgramMember AS (
    SELECT *
    FROM {{ source('lh_cdm_stg', 'SF_LoyaltyProgramMember')}}
)

SELECT
    Id AS id,
    OwnerId AS ownerid,
    IsDeleted AS isdeleted,
    MembershipNumber AS membershipnumber,
    CreatedDate AS createddate,
    CreatedById AS createdbyid,
    LastModifiedDate AS lastmodifieddate,
    LastModifiedById AS lastmodifiedbyid,
    SystemModstamp AS systemmodstamp,
    LastViewedDate AS lastvieweddate,
    LastReferencedDate AS lastreferenceddate,
    ContactId AS contactid,
    ProgramId AS programid,
    MemberType AS membertype,
    EnrollmentChannel AS enrollmentchannel,
    StatementMethod AS statementmethod,
    StatementFrequency AS statementfrequency,
    CanReceivePromotions AS canreceivepromotions,
    CanReceivePartnerPromotions AS canreceivepartnerpromotions,
    ReferredById AS referredbyid,
    EnrollmentDate AS enrollmentdate,
    MembershipEndDate AS membershipenddate,
    MembershipLastRenewalDate AS membershiplastrenewaldate,
    MemberStatus AS memberstatus,
    LastActivityDate AS lastactivitydate,
    AccountId AS accountid,
    RelatedCorporateMembershipId AS relatedcorporatemembershipid,
    StatementLastGeneratedDate AS statementlastgenerateddate,
    GroupName AS groupname,
    GroupCreatedByMemberId AS groupcreatedbymemberid,
    Membership_Autonumber__c AS membership_autonumber__c,
    is_Eligible_for_Inactivation__c AS is_eligible_for_inactivation__c,
    NQP_Points__c AS nqp_points__c,
    QP_points__c AS qp_points__c,
    Today_is_Birthday__c AS today_is_birthday__c,
    Loyalty_Program_Name__c AS loyalty_program_name__c,
    Referral_Code__c AS referral_code__c,
    Home_Store__c AS home_store__c,
    DataLakeModified_DateTime AS datalakemodified_datetime,
    DML_Action AS dml_action,
    RECID AS recid,
    Pipeline_Run_Id AS pipeline_run_id,
    Is_Delete_Flag AS is_delete_flag,
    Is_Current_Flag AS is_current_flag,
    Batch_Run_Datetime AS batch_run_datetime,
    Source_System_Valid_From_Datetime AS source_system_valid_from_datetime,
    Source_System_Valid_To_Datetime AS source_system_valid_to_datetime
FROM SF_LoyaltyProgramMember