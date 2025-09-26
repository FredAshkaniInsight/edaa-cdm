{{
    config(
        materialized = 'table'
    )
}}

SELECT

    PricebookEntry_SK                                                       AS pricebookentry_sk,                  
    PricebookEntryId                                                        AS pricebookentryid,                   
    PricebookEntryName                                                      AS pricebookentryname,                 
    PricebookId                                                             AS pricebookid,                        
    PricebookName                                                           AS pricebookname,                      
    ProductId                                                               AS productid,                          
    ProductCode                                                             AS productcode,                        
    ProductUnitPrice                                                        AS productunitprice,                   
    ProductJustArrived                                                      AS productjustarrived,                 
    ProductMemberPrice                                                      AS productmemberprice,                 
    ProductOnPromotion                                                      AS productonpromotion,                 
    PromotionStartDate_SK                                                   AS promotionstartdate_sk,              
    PromotionEndDate_SK                                                     AS promotionenddate_sk,                
    LoyaltyProgramId                                                        AS loyaltyprogramid,                   
    LoyaltyProgramName                                                      AS loyaltyprogramname,                 
    ExternalId                                                              AS externalid,                         
    PricebookEntryIsActive                                                  AS pricebookentryisactive,             
    PricebookEntryIsDeleted                                                 AS pricebookentryisdeleted,            
    PricebookEntryIsArchived                                                AS pricebookentryisarchived,           
    PricebookEntryCreatedDate_SK                                            AS pricebookentrycreateddate_sk,       
    PricebookEntryLastModifiedDate_SK                                       AS pricebookentrylastmodifieddate_sk,  
    Is_Deleted_Flag                                                         AS is_deleted_flag,                    
    CreatedDate                                                             AS createddate,                        
    UpdatedDate                                                             AS updateddate,                        
    Pipeline_Run_Id                                                         AS pipeline_run_id,                    
    Is_Current_Flag                                                         AS is_current_flag,                    
    Batch_Run_Datetime                                                      AS batch_run_datetime,                 
    Source_System_Valid_From_Datetime                                       AS source_system_valid_from_datetime,  
    Source_System_Valid_To_Datetime                                         AS source_system_valid_to_datetime  

FROM {{ source('lh_cdm_stg', 'SF_DIM_PricebookEntry') }}