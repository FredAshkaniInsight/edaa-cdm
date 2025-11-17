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
    Id,
    OwnerId,
    IsDeleted,
    MembershipNumber,
    CreatedDate,
    CreatedById,
    LastModifiedDate,
    LastModifiedById,
    SystemModstamp,
    LastViewedDate,
    LastReferencedDate,
    ContactId,
    ProgramId,
    MemberType,
    EnrollmentChannel,
    StatementMethod,
    StatementFrequency,
    CanReceivePromotions,
    CanReceivePartnerPromotions,
    ReferredById,
    EnrollmentDate,
    MembershipEndDate,
    MembershipLastRenewalDate,
    MemberStatus,
    LastActivityDate,
    AccountId,
    RelatedCorporateMembershipId,
    StatementLastGeneratedDate,
    GroupName,
    GroupCreatedByMemberId,
    Membership_Autonumber__c,
    is_Eligible_for_Inactivation__c,
    NQP_Points__c,
    QP_points__c,
    Today_is_Birthday__c,
    Loyalty_Program_Name__c,
    Referral_Code__c,
    Home_Store__c,
    DataLakeModified_DateTime,
    DML_Action,
    RECID,
    Pipeline_Run_Id,
    Is_Delete_Flag,
    Is_Current_Flag,
    Batch_Run_Datetime,
    Source_System_Valid_From_Datetime,
    Source_System_Valid_To_Datetime
FROM SF_LoyaltyProgramMember