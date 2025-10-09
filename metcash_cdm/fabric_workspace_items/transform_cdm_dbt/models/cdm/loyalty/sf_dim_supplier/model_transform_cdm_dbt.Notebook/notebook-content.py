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
        create or replace table lh_cdm_loyprm.sf_dim_supplier
      as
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
FROM lh_cdm_stg.SF_DIM_Supplier'''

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
# MAGIC         create or replace table lh_cdm_loyprm.sf_dim_supplier
# MAGIC       as
# MAGIC SELECT
# MAGIC     SUPPLIER_SK                                                     AS supplier_sk,                        
# MAGIC     SupplierId                                                      AS supplierid,                         
# MAGIC     SupplierType                                                    AS suppliertype,                       
# MAGIC     SupplierName                                                    AS suppliername,                       
# MAGIC     SupplierParentName                                              AS supplierparentname,                 
# MAGIC     SupplierCreatedDate_SK                                          AS suppliercreateddate_sk,             
# MAGIC     SupplierLastModifiedDate_SK                                     AS supplierlastmodifieddate_sk,        
# MAGIC     SupplierSystemModDate_SK                                        AS suppliersystemmoddate_sk,           
# MAGIC     SupplierLastActivityDate_SK                                     AS supplierlastactivitydate_sk,        
# MAGIC     SupplierIsExcludedFromRealign                                   AS supplierisexcludedfromrealign,      
# MAGIC     SupplierIsPartner                                               AS supplierispartner,                  
# MAGIC     SupplierBuyFrom                                                 AS supplierbuyfrom,                    
# MAGIC     SupplierPayTo                                                   AS supplierpayto,                      
# MAGIC     SupplierIsCustomerPortal                                        AS supplieriscustomerportal,           
# MAGIC     SupplierAccountSource                                           AS supplieraccountsource,              
# MAGIC     SupplierTier                                                    AS suppliertier,                       
# MAGIC     SupplierBusPillarCode                                           AS supplierbuspillarcode,              
# MAGIC     SupplierPillarStateCode                                         AS supplierpillarstatecode,            
# MAGIC     SupplierEmailAddress                                            AS supplieremailaddress,               
# MAGIC     Is_Deleted_Flag                                                 AS is_deleted_flag,                    
# MAGIC     CreatedDate                                                     AS createddate,                        
# MAGIC     UpdatedDate                                                     AS updateddate,                        
# MAGIC     Pipeline_Run_Id                                                 AS pipeline_run_id,                    
# MAGIC     Is_Current_Flag                                                 AS is_current_flag,                    
# MAGIC     Batch_Run_Datetime                                              AS batch_run_datetime,                 
# MAGIC     Source_System_Valid_From_Datetime                               AS source_system_valid_from_datetime,  
# MAGIC     Source_System_Valid_To_Datetime                                 AS source_system_valid_to_datetime  
# MAGIC FROM lh_cdm_stg.SF_DIM_Supplier

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }
