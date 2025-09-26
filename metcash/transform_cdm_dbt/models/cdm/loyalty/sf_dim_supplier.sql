{{
    config(
        materialized = 'table'
    )
}}

SELECT

    SUPPLIER_SK                                                     AS supplier_sk,                        
    SupplierId                                                      AS supplierid,                         
    SupplierType                                                    AS suppliertype,                       
    SupplierName                                                    AS suppliername,                       
    SupplierParentName                                              AS supplierparentname,                 
    SupplierCreatedDate_SK                                          AS suppliercreateddate_sk,             
    SupplierLastModifiedDate_SK                                     AS supplierlastmodifieddate_sk,        
    SupplierSystemModDate_SK                                        AS suppliersystemmoddate_sk,           
    SupplierLastActivityDate_SK                                     AS supplierlastactivitydate_sk,        
    SupplierIsExcludedFromRealign                                   AS supplierisexcludedfromrealign,      
    SupplierIsPartner                                               AS supplierispartner,                  
    SupplierBuyFrom                                                 AS supplierbuyfrom,                    
    SupplierPayTo                                                   AS supplierpayto,                      
    SupplierIsCustomerPortal                                        AS supplieriscustomerportal,           
    SupplierAccountSource                                           AS supplieraccountsource,              
    SupplierTier                                                    AS suppliertier,                       
    SupplierBusPillarCode                                           AS supplierbuspillarcode,              
    SupplierPillarStateCode                                         AS supplierpillarstatecode,            
    SupplierEmailAddress                                            AS supplieremailaddress,               
    Is_Deleted_Flag                                                 AS is_deleted_flag,                    
    CreatedDate                                                     AS createddate,                        
    UpdatedDate                                                     AS updateddate,                        
    Pipeline_Run_Id                                                 AS pipeline_run_id,                    
    Is_Current_Flag                                                 AS is_current_flag,                    
    Batch_Run_Datetime                                              AS batch_run_datetime,                 
    Source_System_Valid_From_Datetime                               AS source_system_valid_from_datetime,  
    Source_System_Valid_To_Datetime                                 AS source_system_valid_to_datetime  
    
FROM {{ source('lh_cdm_stg', 'SF_DIM_Supplier') }}