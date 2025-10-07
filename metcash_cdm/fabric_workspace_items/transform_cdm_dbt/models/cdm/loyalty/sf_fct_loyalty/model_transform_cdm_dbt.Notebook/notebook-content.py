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
CREATE TABLE IF NOT EXISTS lh_cdm_loyprm.sf_fct_loyalty (
          loyalty_id STRING,
          date_sk STRING,
          store_sk BIGINT,
          product_sk BIGINT,
          member_sk BIGINT,
          loyalty_funding_supplier_sk BIGINT,
          loyaltystatus STRING,
          loyaltycreateddate_sk STRING,
          loyaltylastmodifieddate_sk STRING,
          loyaltysystemmoddate_sk STRING,
          loyaltyactivitydate_sk STRING,
          membernumber STRING,
          loyaltyjournaltype STRING,
          loyaltyjournalsubtype STRING,
          loyaltyqualifyingpoints DECIMAL(18, 2),
          loyaltynonqualifyingpoints DECIMAL(18, 2),
          loyaltypointchange DECIMAL(18, 0),
          loyaltybonuspointsflag INT,
          loyaltyproducttransaction INT,
          loyaltyfundedpoints INT,
          orderid STRING,
          orderitemsort BIGINT,
          promotionalflag BOOLEAN,
          is_deleted_flag BOOLEAN,
          createddate TIMESTAMP,
          updateddate TIMESTAMP
      )'''

for s in sql.split(';\n'):
    spark.sql(s)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


sql = '''
    create or replace temporary view sf_fct_loyalty__dbt_tmp as
SELECT
    Loyalty_ID                                                  AS loyalty_id,                   
    DATE_SK                                                     AS date_sk,                      
    STORE_SK                                                    AS store_sk,                     
    PRODUCT_SK                                                  AS product_sk,                   
    MEMBER_SK                                                   AS member_sk,                    
    LOYALTY_FUNDING_SUPPLIER_SK                                 AS loyalty_funding_supplier_sk,  
    LoyaltyStatus                                               AS loyaltystatus,                
    LoyaltyCreatedDate_SK                                       AS loyaltycreateddate_sk,        
    LoyaltyLastModifiedDate_SK                                  AS loyaltylastmodifieddate_sk,   
    LoyaltySystemModDate_SK                                     AS loyaltysystemmoddate_sk,      
    LoyaltyActivityDate_SK                                      AS loyaltyactivitydate_sk,       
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
FROM lh_cdm_stg.SF_FCT_Loyalty'''

for s in sql.split(';\n'):
    spark.sql(s)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


sql = '''
  merge into lh_cdm_loyprm.sf_fct_loyalty as DBT_INTERNAL_DEST
      using sf_fct_loyalty__dbt_tmp as DBT_INTERNAL_SOURCE
      on 
                  DBT_INTERNAL_SOURCE.loyalty_id = DBT_INTERNAL_DEST.loyalty_id
      when matched then update set
            loyalty_id = DBT_INTERNAL_SOURCE.loyalty_id,
            date_sk = DBT_INTERNAL_SOURCE.date_sk,
            store_sk = DBT_INTERNAL_SOURCE.store_sk,
            product_sk = DBT_INTERNAL_SOURCE.product_sk,
            member_sk = DBT_INTERNAL_SOURCE.member_sk,
            loyalty_funding_supplier_sk = DBT_INTERNAL_SOURCE.loyalty_funding_supplier_sk,
            loyaltystatus = DBT_INTERNAL_SOURCE.loyaltystatus,
            loyaltycreateddate_sk = DBT_INTERNAL_SOURCE.loyaltycreateddate_sk,
            loyaltylastmodifieddate_sk = DBT_INTERNAL_SOURCE.loyaltylastmodifieddate_sk,
            loyaltysystemmoddate_sk = DBT_INTERNAL_SOURCE.loyaltysystemmoddate_sk,
            loyaltyactivitydate_sk = DBT_INTERNAL_SOURCE.loyaltyactivitydate_sk,
            membernumber = DBT_INTERNAL_SOURCE.membernumber,
            loyaltyjournaltype = DBT_INTERNAL_SOURCE.loyaltyjournaltype,
            loyaltyjournalsubtype = DBT_INTERNAL_SOURCE.loyaltyjournalsubtype,
            loyaltyqualifyingpoints = DBT_INTERNAL_SOURCE.loyaltyqualifyingpoints,
            loyaltynonqualifyingpoints = DBT_INTERNAL_SOURCE.loyaltynonqualifyingpoints,
            loyaltypointchange = DBT_INTERNAL_SOURCE.loyaltypointchange,
            loyaltybonuspointsflag = DBT_INTERNAL_SOURCE.loyaltybonuspointsflag,
            loyaltyproducttransaction = DBT_INTERNAL_SOURCE.loyaltyproducttransaction,
            loyaltyfundedpoints = DBT_INTERNAL_SOURCE.loyaltyfundedpoints,
            orderid = DBT_INTERNAL_SOURCE.orderid,
            orderitemsort = DBT_INTERNAL_SOURCE.orderitemsort,
            promotionalflag = DBT_INTERNAL_SOURCE.promotionalflag,
            is_deleted_flag = DBT_INTERNAL_SOURCE.is_deleted_flag,
            createddate = DBT_INTERNAL_SOURCE.createddate,
            updateddate = DBT_INTERNAL_SOURCE.updateddate
      when not matched then insert (loyalty_id, date_sk, store_sk, product_sk, member_sk, loyalty_funding_supplier_sk, loyaltystatus, loyaltycreateddate_sk, loyaltylastmodifieddate_sk, loyaltysystemmoddate_sk, loyaltyactivitydate_sk, membernumber, loyaltyjournaltype, loyaltyjournalsubtype, loyaltyqualifyingpoints, loyaltynonqualifyingpoints, loyaltypointchange, loyaltybonuspointsflag, loyaltyproducttransaction, loyaltyfundedpoints, orderid, orderitemsort, promotionalflag, is_deleted_flag, createddate, updateddate)
      values (DBT_INTERNAL_SOURCE.loyalty_id, DBT_INTERNAL_SOURCE.date_sk, DBT_INTERNAL_SOURCE.store_sk, DBT_INTERNAL_SOURCE.product_sk, DBT_INTERNAL_SOURCE.member_sk, DBT_INTERNAL_SOURCE.loyalty_funding_supplier_sk, DBT_INTERNAL_SOURCE.loyaltystatus, DBT_INTERNAL_SOURCE.loyaltycreateddate_sk, DBT_INTERNAL_SOURCE.loyaltylastmodifieddate_sk, DBT_INTERNAL_SOURCE.loyaltysystemmoddate_sk, DBT_INTERNAL_SOURCE.loyaltyactivitydate_sk, DBT_INTERNAL_SOURCE.membernumber, DBT_INTERNAL_SOURCE.loyaltyjournaltype, DBT_INTERNAL_SOURCE.loyaltyjournalsubtype, DBT_INTERNAL_SOURCE.loyaltyqualifyingpoints, DBT_INTERNAL_SOURCE.loyaltynonqualifyingpoints, DBT_INTERNAL_SOURCE.loyaltypointchange, DBT_INTERNAL_SOURCE.loyaltybonuspointsflag, DBT_INTERNAL_SOURCE.loyaltyproducttransaction, DBT_INTERNAL_SOURCE.loyaltyfundedpoints, DBT_INTERNAL_SOURCE.orderid, DBT_INTERNAL_SOURCE.orderitemsort, DBT_INTERNAL_SOURCE.promotionalflag, DBT_INTERNAL_SOURCE.is_deleted_flag, DBT_INTERNAL_SOURCE.createddate, DBT_INTERNAL_SOURCE.updateddate)'''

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
# MAGIC CREATE TABLE IF NOT EXISTS lh_cdm_loyprm.sf_fct_loyalty (
# MAGIC           loyalty_id STRING,
# MAGIC           date_sk STRING,
# MAGIC           store_sk BIGINT,
# MAGIC           product_sk BIGINT,
# MAGIC           member_sk BIGINT,
# MAGIC           loyalty_funding_supplier_sk BIGINT,
# MAGIC           loyaltystatus STRING,
# MAGIC           loyaltycreateddate_sk STRING,
# MAGIC           loyaltylastmodifieddate_sk STRING,
# MAGIC           loyaltysystemmoddate_sk STRING,
# MAGIC           loyaltyactivitydate_sk STRING,
# MAGIC           membernumber STRING,
# MAGIC           loyaltyjournaltype STRING,
# MAGIC           loyaltyjournalsubtype STRING,
# MAGIC           loyaltyqualifyingpoints DECIMAL(18, 2),
# MAGIC           loyaltynonqualifyingpoints DECIMAL(18, 2),
# MAGIC           loyaltypointchange DECIMAL(18, 0),
# MAGIC           loyaltybonuspointsflag INT,
# MAGIC           loyaltyproducttransaction INT,
# MAGIC           loyaltyfundedpoints INT,
# MAGIC           orderid STRING,
# MAGIC           orderitemsort BIGINT,
# MAGIC           promotionalflag BOOLEAN,
# MAGIC           is_deleted_flag BOOLEAN,
# MAGIC           createddate TIMESTAMP,
# MAGIC           updateddate TIMESTAMP
# MAGIC       )

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC     create or replace temporary view sf_fct_loyalty__dbt_tmp as
# MAGIC SELECT
# MAGIC     Loyalty_ID                                                  AS loyalty_id,                   
# MAGIC     DATE_SK                                                     AS date_sk,                      
# MAGIC     STORE_SK                                                    AS store_sk,                     
# MAGIC     PRODUCT_SK                                                  AS product_sk,                   
# MAGIC     MEMBER_SK                                                   AS member_sk,                    
# MAGIC     LOYALTY_FUNDING_SUPPLIER_SK                                 AS loyalty_funding_supplier_sk,  
# MAGIC     LoyaltyStatus                                               AS loyaltystatus,                
# MAGIC     LoyaltyCreatedDate_SK                                       AS loyaltycreateddate_sk,        
# MAGIC     LoyaltyLastModifiedDate_SK                                  AS loyaltylastmodifieddate_sk,   
# MAGIC     LoyaltySystemModDate_SK                                     AS loyaltysystemmoddate_sk,      
# MAGIC     LoyaltyActivityDate_SK                                      AS loyaltyactivitydate_sk,       
# MAGIC     MemberNumber                                                AS membernumber,                 
# MAGIC     LoyaltyJournalType                                          AS loyaltyjournaltype,           
# MAGIC     LoyaltyJournalSubType                                       AS loyaltyjournalsubtype,        
# MAGIC     LoyaltyQualifyingPoints                                     AS loyaltyqualifyingpoints,      
# MAGIC     LoyaltyNonQualifyingPoints                                  AS loyaltynonqualifyingpoints,   
# MAGIC     LoyaltyPointChange                                          AS loyaltypointchange,           
# MAGIC     LoyaltyBonusPointsFlag                                      AS loyaltybonuspointsflag,       
# MAGIC     LoyaltyProductTransaction                                   AS loyaltyproducttransaction,    
# MAGIC     LoyaltyFundedPoints                                         AS loyaltyfundedpoints,          
# MAGIC     OrderId                                                     AS orderid,                      
# MAGIC     OrderItemSort                                               AS orderitemsort,                
# MAGIC     PromotionalFlag                                             AS promotionalflag,              
# MAGIC     Is_Deleted_Flag                                             AS is_deleted_flag,              
# MAGIC     CreatedDate                                                 AS createddate,                  
# MAGIC     UpdatedDate                                                 AS updateddate     
# MAGIC FROM lh_cdm_stg.SF_FCT_Loyalty

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC   merge into lh_cdm_loyprm.sf_fct_loyalty as DBT_INTERNAL_DEST
# MAGIC       using sf_fct_loyalty__dbt_tmp as DBT_INTERNAL_SOURCE
# MAGIC       on 
# MAGIC                   DBT_INTERNAL_SOURCE.loyalty_id = DBT_INTERNAL_DEST.loyalty_id
# MAGIC       when matched then update set
# MAGIC             loyalty_id = DBT_INTERNAL_SOURCE.loyalty_id,
# MAGIC             date_sk = DBT_INTERNAL_SOURCE.date_sk,
# MAGIC             store_sk = DBT_INTERNAL_SOURCE.store_sk,
# MAGIC             product_sk = DBT_INTERNAL_SOURCE.product_sk,
# MAGIC             member_sk = DBT_INTERNAL_SOURCE.member_sk,
# MAGIC             loyalty_funding_supplier_sk = DBT_INTERNAL_SOURCE.loyalty_funding_supplier_sk,
# MAGIC             loyaltystatus = DBT_INTERNAL_SOURCE.loyaltystatus,
# MAGIC             loyaltycreateddate_sk = DBT_INTERNAL_SOURCE.loyaltycreateddate_sk,
# MAGIC             loyaltylastmodifieddate_sk = DBT_INTERNAL_SOURCE.loyaltylastmodifieddate_sk,
# MAGIC             loyaltysystemmoddate_sk = DBT_INTERNAL_SOURCE.loyaltysystemmoddate_sk,
# MAGIC             loyaltyactivitydate_sk = DBT_INTERNAL_SOURCE.loyaltyactivitydate_sk,
# MAGIC             membernumber = DBT_INTERNAL_SOURCE.membernumber,
# MAGIC             loyaltyjournaltype = DBT_INTERNAL_SOURCE.loyaltyjournaltype,
# MAGIC             loyaltyjournalsubtype = DBT_INTERNAL_SOURCE.loyaltyjournalsubtype,
# MAGIC             loyaltyqualifyingpoints = DBT_INTERNAL_SOURCE.loyaltyqualifyingpoints,
# MAGIC             loyaltynonqualifyingpoints = DBT_INTERNAL_SOURCE.loyaltynonqualifyingpoints,
# MAGIC             loyaltypointchange = DBT_INTERNAL_SOURCE.loyaltypointchange,
# MAGIC             loyaltybonuspointsflag = DBT_INTERNAL_SOURCE.loyaltybonuspointsflag,
# MAGIC             loyaltyproducttransaction = DBT_INTERNAL_SOURCE.loyaltyproducttransaction,
# MAGIC             loyaltyfundedpoints = DBT_INTERNAL_SOURCE.loyaltyfundedpoints,
# MAGIC             orderid = DBT_INTERNAL_SOURCE.orderid,
# MAGIC             orderitemsort = DBT_INTERNAL_SOURCE.orderitemsort,
# MAGIC             promotionalflag = DBT_INTERNAL_SOURCE.promotionalflag,
# MAGIC             is_deleted_flag = DBT_INTERNAL_SOURCE.is_deleted_flag,
# MAGIC             createddate = DBT_INTERNAL_SOURCE.createddate,
# MAGIC             updateddate = DBT_INTERNAL_SOURCE.updateddate
# MAGIC       when not matched then insert (loyalty_id, date_sk, store_sk, product_sk, member_sk, loyalty_funding_supplier_sk, loyaltystatus, loyaltycreateddate_sk, loyaltylastmodifieddate_sk, loyaltysystemmoddate_sk, loyaltyactivitydate_sk, membernumber, loyaltyjournaltype, loyaltyjournalsubtype, loyaltyqualifyingpoints, loyaltynonqualifyingpoints, loyaltypointchange, loyaltybonuspointsflag, loyaltyproducttransaction, loyaltyfundedpoints, orderid, orderitemsort, promotionalflag, is_deleted_flag, createddate, updateddate)
# MAGIC       values (DBT_INTERNAL_SOURCE.loyalty_id, DBT_INTERNAL_SOURCE.date_sk, DBT_INTERNAL_SOURCE.store_sk, DBT_INTERNAL_SOURCE.product_sk, DBT_INTERNAL_SOURCE.member_sk, DBT_INTERNAL_SOURCE.loyalty_funding_supplier_sk, DBT_INTERNAL_SOURCE.loyaltystatus, DBT_INTERNAL_SOURCE.loyaltycreateddate_sk, DBT_INTERNAL_SOURCE.loyaltylastmodifieddate_sk, DBT_INTERNAL_SOURCE.loyaltysystemmoddate_sk, DBT_INTERNAL_SOURCE.loyaltyactivitydate_sk, DBT_INTERNAL_SOURCE.membernumber, DBT_INTERNAL_SOURCE.loyaltyjournaltype, DBT_INTERNAL_SOURCE.loyaltyjournalsubtype, DBT_INTERNAL_SOURCE.loyaltyqualifyingpoints, DBT_INTERNAL_SOURCE.loyaltynonqualifyingpoints, DBT_INTERNAL_SOURCE.loyaltypointchange, DBT_INTERNAL_SOURCE.loyaltybonuspointsflag, DBT_INTERNAL_SOURCE.loyaltyproducttransaction, DBT_INTERNAL_SOURCE.loyaltyfundedpoints, DBT_INTERNAL_SOURCE.orderid, DBT_INTERNAL_SOURCE.orderitemsort, DBT_INTERNAL_SOURCE.promotionalflag, DBT_INTERNAL_SOURCE.is_deleted_flag, DBT_INTERNAL_SOURCE.createddate, DBT_INTERNAL_SOURCE.updateddate)

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }
