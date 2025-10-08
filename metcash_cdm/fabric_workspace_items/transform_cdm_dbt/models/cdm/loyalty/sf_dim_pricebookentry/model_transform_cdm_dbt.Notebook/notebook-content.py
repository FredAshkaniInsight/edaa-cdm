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
        create or replace table lh_cdm_loyprm.sf_dim_pricebookentry
      as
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
FROM lh_cdm_stg.SF_DIM_PricebookEntry'''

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
# MAGIC         create or replace table lh_cdm_loyprm.sf_dim_pricebookentry
# MAGIC       as
# MAGIC SELECT
# MAGIC     PricebookEntry_SK                                                       AS pricebookentry_sk,                  
# MAGIC     PricebookEntryId                                                        AS pricebookentryid,                   
# MAGIC     PricebookEntryName                                                      AS pricebookentryname,                 
# MAGIC     PricebookId                                                             AS pricebookid,                        
# MAGIC     PricebookName                                                           AS pricebookname,                      
# MAGIC     ProductId                                                               AS productid,                          
# MAGIC     ProductCode                                                             AS productcode,                        
# MAGIC     ProductUnitPrice                                                        AS productunitprice,                   
# MAGIC     ProductJustArrived                                                      AS productjustarrived,                 
# MAGIC     ProductMemberPrice                                                      AS productmemberprice,                 
# MAGIC     ProductOnPromotion                                                      AS productonpromotion,                 
# MAGIC     PromotionStartDate_SK                                                   AS promotionstartdate_sk,              
# MAGIC     PromotionEndDate_SK                                                     AS promotionenddate_sk,                
# MAGIC     LoyaltyProgramId                                                        AS loyaltyprogramid,                   
# MAGIC     LoyaltyProgramName                                                      AS loyaltyprogramname,                 
# MAGIC     ExternalId                                                              AS externalid,                         
# MAGIC     PricebookEntryIsActive                                                  AS pricebookentryisactive,             
# MAGIC     PricebookEntryIsDeleted                                                 AS pricebookentryisdeleted,            
# MAGIC     PricebookEntryIsArchived                                                AS pricebookentryisarchived,           
# MAGIC     PricebookEntryCreatedDate_SK                                            AS pricebookentrycreateddate_sk,       
# MAGIC     PricebookEntryLastModifiedDate_SK                                       AS pricebookentrylastmodifieddate_sk,  
# MAGIC     Is_Deleted_Flag                                                         AS is_deleted_flag,                    
# MAGIC     CreatedDate                                                             AS createddate,                        
# MAGIC     UpdatedDate                                                             AS updateddate,                        
# MAGIC     Pipeline_Run_Id                                                         AS pipeline_run_id,                    
# MAGIC     Is_Current_Flag                                                         AS is_current_flag,                    
# MAGIC     Batch_Run_Datetime                                                      AS batch_run_datetime,                 
# MAGIC     Source_System_Valid_From_Datetime                                       AS source_system_valid_from_datetime,  
# MAGIC     Source_System_Valid_To_Datetime                                         AS source_system_valid_to_datetime  
# MAGIC FROM lh_cdm_stg.SF_DIM_PricebookEntry

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }
