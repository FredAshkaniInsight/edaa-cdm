{{
    config(
        materialized = 'incremental',
        incremental_strategy = 'merge',
        unique_key = ['loyalty_id', 'orderitemsort']
    )
}}

SELECT

    Loyalty_ID                                                  AS loyalty_id,                   
    DATE_SK                                                     AS date_sk,                      
    STORE_SK                                                    AS store_sk,                     
    PRODUCT_SK                                                  AS product_sk,                   
    MEMBER_SK                                                   AS member_sk,                    
    LOYALTY_FUNDING_SUPPLIER_SK                                 AS loyalty_funding_supplier_sk,
    LoyaltyCreatedDate_SK                                       AS loyaltycreateddate_sk,        
    LoyaltyLastModifiedDate_SK                                  AS loyaltylastmodifieddate_sk,   
    LoyaltySystemModDate_SK                                     AS loyaltysystemmoddate_sk,      
    LoyaltyActivityDate_SK                                      AS loyaltyactivitydate_sk,  
    LoyaltyStatus                                               AS loyaltystatus,                
    MemberNumber                                                AS membernumber,                 
    LoyaltyJournalType                                          AS loyaltyjournaltype,           
    LoyaltyJournalSubType                                       AS loyaltyjournalsubtype,        
    LoyaltyQualifyingPoints                                     AS loyaltyqualifyingpoints,      
    LoyaltyNonQualifyingPoints                                  AS loyaltynonqualifyingpoints,   
    LoyaltyPointChange                                          AS loyaltypointchange,           
    LoyaltyBonusPointsFlag                                      AS loyaltybonuspointsflag,       
    LoyaltyProductTransaction                                   AS loyaltyproducttransaction,    
    LoyaltyFundedPoints                                         AS loyaltyfundedpoints,          
    OrderId                                                     AS orderid,                      
    OrderItemSort                                               AS orderitemsort,                
    PromotionalFlag                                             AS promotionalflag,              
    Is_Deleted_Flag                                             AS is_deleted_flag,              
    CreatedDate                                                 AS createddate,                  
    UpdatedDate                                                 AS updateddate     

FROM {{ source('lh_cdm_stg', 'SF_FCT_Loyalty') }}