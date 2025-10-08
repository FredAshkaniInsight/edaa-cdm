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
        create or replace table lh_cdm_loyprm.sf_dim_store
      as
SELECT
    STORE_SK                                                    AS store_sk,                           
    StoreId                                                     AS storeid,                            
    StoreName                                                   AS storename,                          
    StoreParentName                                             AS storeparentname,                    
    StoreAccountNumber                                          AS storeaccountnumber,                 
    StoreDescription                                            AS storedescription,                   
    StoreRating                                                 AS storerating,                        
    StoreSite                                                   AS storesite,                          
    StoreCreatedDate_SK                                         AS storecreateddate_sk,                
    StoreLastModifiedDate_SK                                    AS storelastmodifieddate_sk,           
    StoreSystemModDate_SK                                       AS storesystemmoddate_sk,              
    StoreLastActivityDate_SK                                    AS storelastactivitydate_sk,           
    StoreExcludedFromRealign                                    AS storeexcludedfromrealign,           
    StorePartner                                                AS storepartner,                       
    LoyaltyStore                                                AS loyaltystore,                       
    LoyaltyPartialPoints                                        AS loyaltypartialpoints,               
    LoyaltyFullPoints                                           AS loyaltyfullpoints,                  
    StoreCustomerPortal                                         AS storecustomerportal,                
    StoreAccountSource                                          AS storeaccountsource,                 
    StoreBusPillarCode                                          AS storebuspillarcode,                 
    StorePillarStateCode                                        AS storepillarstatecode,               
    StoreChannelCode                                            AS storechannelcode,                   
    StoreLocationCode                                           AS storelocationcode,                  
    StoreTypeCode                                               AS storetypecode,                      
    StoreCompetitionName                                        AS storecompetitionname,               
    RetailSalesRangeGroupCode                                   AS retailsalesrangegroupcode,          
    StoreBenchmarkGroupCode                                     AS storebenchmarkgroupcode,            
    StoreABNNumber                                              AS storeabnnumber,                     
    StoreCustomerNumber                                         AS storecustomernumber,                
    MasterCustomerAccountNumber                                 AS mastercustomeraccountnumber,        
    MasterCustomerAccountName                                   AS mastercustomeraccountname,          
    StoreActiveFlag                                             AS storeactiveflag,                    
    StoreBannerGroupCode                                        AS storebannergroupcode,               
    StoreBannerGroupName                                        AS storebannergroupname,               
    StoreRetailM2RangeCode                                      AS storeretailm2rangecode,             
    StoreRetailM2Quantity                                       AS storeretailm2quantity,              
    StoreOpenDate_SK                                            AS storeopendate_sk,                   
    StoreCodeDate_SK                                            AS storecodedate_sk,                   
    StoreClosed                                                 AS storeclosed,                        
    IGAVillageCode                                              AS igavillagecode,                     
    IGAVillageName                                              AS igavillagename,                     
    ReferenceBasket                                             AS referencebasket,                    
    FMMCatalogueVersion                                         AS fmmcatalogueversion,                
    Is_Deleted_Flag                                             AS is_deleted_flag,                    
    CreatedDate                                                 AS createddate,                        
    UpdatedDate                                                 AS updateddate,                        
    Pipeline_Run_Id                                             AS pipeline_run_id,                    
    Is_Current_Flag                                             AS is_current_flag,                    
    Batch_Run_Datetime                                          AS batch_run_datetime,                 
    Source_System_Valid_From_Datetime                           AS source_system_valid_from_datetime,  
    Source_System_Valid_To_Datetime                             AS source_system_valid_to_datetime   
FROM lh_cdm_stg.SF_DIM_STORE'''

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
# MAGIC         create or replace table lh_cdm_loyprm.sf_dim_store
# MAGIC       as
# MAGIC SELECT
# MAGIC     STORE_SK                                                    AS store_sk,                           
# MAGIC     StoreId                                                     AS storeid,                            
# MAGIC     StoreName                                                   AS storename,                          
# MAGIC     StoreParentName                                             AS storeparentname,                    
# MAGIC     StoreAccountNumber                                          AS storeaccountnumber,                 
# MAGIC     StoreDescription                                            AS storedescription,                   
# MAGIC     StoreRating                                                 AS storerating,                        
# MAGIC     StoreSite                                                   AS storesite,                          
# MAGIC     StoreCreatedDate_SK                                         AS storecreateddate_sk,                
# MAGIC     StoreLastModifiedDate_SK                                    AS storelastmodifieddate_sk,           
# MAGIC     StoreSystemModDate_SK                                       AS storesystemmoddate_sk,              
# MAGIC     StoreLastActivityDate_SK                                    AS storelastactivitydate_sk,           
# MAGIC     StoreExcludedFromRealign                                    AS storeexcludedfromrealign,           
# MAGIC     StorePartner                                                AS storepartner,                       
# MAGIC     LoyaltyStore                                                AS loyaltystore,                       
# MAGIC     LoyaltyPartialPoints                                        AS loyaltypartialpoints,               
# MAGIC     LoyaltyFullPoints                                           AS loyaltyfullpoints,                  
# MAGIC     StoreCustomerPortal                                         AS storecustomerportal,                
# MAGIC     StoreAccountSource                                          AS storeaccountsource,                 
# MAGIC     StoreBusPillarCode                                          AS storebuspillarcode,                 
# MAGIC     StorePillarStateCode                                        AS storepillarstatecode,               
# MAGIC     StoreChannelCode                                            AS storechannelcode,                   
# MAGIC     StoreLocationCode                                           AS storelocationcode,                  
# MAGIC     StoreTypeCode                                               AS storetypecode,                      
# MAGIC     StoreCompetitionName                                        AS storecompetitionname,               
# MAGIC     RetailSalesRangeGroupCode                                   AS retailsalesrangegroupcode,          
# MAGIC     StoreBenchmarkGroupCode                                     AS storebenchmarkgroupcode,            
# MAGIC     StoreABNNumber                                              AS storeabnnumber,                     
# MAGIC     StoreCustomerNumber                                         AS storecustomernumber,                
# MAGIC     MasterCustomerAccountNumber                                 AS mastercustomeraccountnumber,        
# MAGIC     MasterCustomerAccountName                                   AS mastercustomeraccountname,          
# MAGIC     StoreActiveFlag                                             AS storeactiveflag,                    
# MAGIC     StoreBannerGroupCode                                        AS storebannergroupcode,               
# MAGIC     StoreBannerGroupName                                        AS storebannergroupname,               
# MAGIC     StoreRetailM2RangeCode                                      AS storeretailm2rangecode,             
# MAGIC     StoreRetailM2Quantity                                       AS storeretailm2quantity,              
# MAGIC     StoreOpenDate_SK                                            AS storeopendate_sk,                   
# MAGIC     StoreCodeDate_SK                                            AS storecodedate_sk,                   
# MAGIC     StoreClosed                                                 AS storeclosed,                        
# MAGIC     IGAVillageCode                                              AS igavillagecode,                     
# MAGIC     IGAVillageName                                              AS igavillagename,                     
# MAGIC     ReferenceBasket                                             AS referencebasket,                    
# MAGIC     FMMCatalogueVersion                                         AS fmmcatalogueversion,                
# MAGIC     Is_Deleted_Flag                                             AS is_deleted_flag,                    
# MAGIC     CreatedDate                                                 AS createddate,                        
# MAGIC     UpdatedDate                                                 AS updateddate,                        
# MAGIC     Pipeline_Run_Id                                             AS pipeline_run_id,                    
# MAGIC     Is_Current_Flag                                             AS is_current_flag,                    
# MAGIC     Batch_Run_Datetime                                          AS batch_run_datetime,                 
# MAGIC     Source_System_Valid_From_Datetime                           AS source_system_valid_from_datetime,  
# MAGIC     Source_System_Valid_To_Datetime                             AS source_system_valid_to_datetime   
# MAGIC FROM lh_cdm_stg.SF_DIM_STORE

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }
