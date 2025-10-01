{{
    config(
        materialized = 'table'
    )
}}

SELECT

    PRODUCT_SK                                                  AS product_sk,                         
    ProductId                                                   AS productid,                          
    ProductName                                                 AS productname,                        
    ProductCode                                                 AS productcode,                        
    ProductGTIN                                                 AS productgtin,                        
    ProductCategory                                             AS productcategory,                    
    ProductSubCategory                                          AS productsubcategory,                 
    ProductActiveFlag                                           AS productactiveflag,                  
    ProductCreatedDate_SK                                       AS productcreateddate_sk,              
    ProductLastModifiedDate_SK                                  AS productlastmodifieddate_sk,         
    ProductSystemModDate_SK                                     AS productsystemmoddate_sk,            
    LoyaltyProductFlag                                          AS loyaltyproductflag,                 
    LoyaltyProductFundingSource_SK                              AS loyaltyproductfundingsource_sk,     
    LoyaltyProductFundingSourceName                             AS loyaltyproductfundingsourcename,    
    LoyaltyProductFundingSourceType                             AS loyaltyproductfundingsourcetype,    
    Is_Deleted_Flag                                             AS is_deleted_flag,                    
    CreatedDate                                                 AS createddate,                        
    UpdatedDate                                                 AS updateddate,                        
    Pipeline_Run_Id                                             AS pipeline_run_id,                    
    Is_Current_Flag                                             AS is_current_flag,                    
    Batch_Run_Datetime                                          AS batch_run_datetime,                 
    Source_System_Valid_From_Datetime                           AS source_system_valid_from_datetime,  
    Source_System_Valid_To_Datetime                             AS source_system_valid_to_datetime    
    
FROM {{ source('lh_cdm_stg', 'SF_DIM_Product') }}



