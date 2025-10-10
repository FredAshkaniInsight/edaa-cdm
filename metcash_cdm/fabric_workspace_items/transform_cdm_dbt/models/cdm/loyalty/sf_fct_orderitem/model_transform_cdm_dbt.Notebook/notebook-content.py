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
CREATE TABLE IF NOT EXISTS lh_cdm_loyprm.sf_fct_orderitem (
          date_sk STRING,
          store_sk BIGINT,
          product_sk BIGINT,
          member_sk BIGINT,
          pricebookentry_sk BIGINT,
          loyalty_funding_supplier_sk BIGINT,
          promotionstartdate_sk BIGINT,
          promotionenddate_sk BIGINT,
          orderitem_id STRING,
          itemavailablequantity DECIMAL(16, 2),
          itemquantity DECIMAL(16, 2),
          itemunitprice DECIMAL(16, 2),
          itemlistprice DECIMAL(16, 2),
          itemtotalprice DECIMAL(16, 2),
          itemloyaltypoints DECIMAL(16, 2),
          orderid STRING,
          orderitemsort BIGINT,
          externalid STRING,
          loyaltyprogramname STRING,
          memberprice DECIMAL(16, 2),
          listprice DECIMAL(16, 2),
          multibuyflag BOOLEAN,
          multibuyprice DECIMAL(16, 2),
          multibuyquantity DECIMAL(18, 0),
          productcode STRING,
          pricemargin DECIMAL(16, 2),
          loyaltystoreflag BOOLEAN,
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
    create or replace temporary view sf_fct_orderitem__dbt_tmp as
SELECT
    DATE_SK                                                                         AS date_sk,                      
    STORE_SK                                                                        AS store_sk,                     
    PRODUCT_SK                                                                      AS product_sk,                   
    MEMBER_SK                                                                       AS member_sk,                    
    PRICEBOOKENTRY_SK                                                               AS pricebookentry_sk,            
    LOYALTY_FUNDING_SUPPLIER_SK                                                     AS loyalty_funding_supplier_sk,  
    PromotionStartDate_SK                                                           AS promotionstartdate_sk,        
    PromotionEndDate_SK                                                             AS promotionenddate_sk,          
    ORDERITEM_ID                                                                    AS orderitem_id,                 
    ItemAvailableQuantity                                                           AS itemavailablequantity,        
    ItemQuantity                                                                    AS itemquantity,                 
    ItemUnitPrice                                                                   AS itemunitprice,                
    ItemListPrice                                                                   AS itemlistprice,                
    ItemTotalPrice                                                                  AS itemtotalprice,               
    ItemLoyaltyPoints                                                               AS itemloyaltypoints,            
    OrderId                                                                         AS orderid,                      
    OrderItemSort                                                                   AS orderitemsort,                
    ExternalId                                                                      AS externalid,                   
    LoyaltyProgramName                                                              AS loyaltyprogramname,           
    MemberPrice                                                                     AS memberprice,                  
    ListPrice                                                                       AS listprice,                    
    MultibuyFlag                                                                    AS multibuyflag,                 
    MultibuyPrice                                                                   AS multibuyprice,                
    MultibuyQuantity                                                                AS multibuyquantity,             
    ProductCode                                                                     AS productcode,                  
    PriceMargin                                                                     AS pricemargin,                  
    LoyaltyStoreFlag                                                                AS loyaltystoreflag,             
    PromotionalFlag                                                                 AS promotionalflag,              
    Is_Deleted_Flag                                                                 AS is_deleted_flag,              
    CreatedDate                                                                     AS createddate,                  
    UpdatedDate                                                                     AS updateddate       
FROM lh_cdm_stg.SF_FCT_OrderItem'''

for s in sql.split(';\n'):
    spark.sql(s)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


sql = '''
  merge into lh_cdm_loyprm.sf_fct_orderitem as DBT_INTERNAL_DEST
      using sf_fct_orderitem__dbt_tmp as DBT_INTERNAL_SOURCE
      on 
                  DBT_INTERNAL_SOURCE.orderitem_id = DBT_INTERNAL_DEST.orderitem_id
               and 
                  DBT_INTERNAL_SOURCE.orderitemsort = DBT_INTERNAL_DEST.orderitemsort
      when matched then update set
            date_sk = DBT_INTERNAL_SOURCE.date_sk,
            store_sk = DBT_INTERNAL_SOURCE.store_sk,
            product_sk = DBT_INTERNAL_SOURCE.product_sk,
            member_sk = DBT_INTERNAL_SOURCE.member_sk,
            pricebookentry_sk = DBT_INTERNAL_SOURCE.pricebookentry_sk,
            loyalty_funding_supplier_sk = DBT_INTERNAL_SOURCE.loyalty_funding_supplier_sk,
            promotionstartdate_sk = DBT_INTERNAL_SOURCE.promotionstartdate_sk,
            promotionenddate_sk = DBT_INTERNAL_SOURCE.promotionenddate_sk,
            orderitem_id = DBT_INTERNAL_SOURCE.orderitem_id,
            itemavailablequantity = DBT_INTERNAL_SOURCE.itemavailablequantity,
            itemquantity = DBT_INTERNAL_SOURCE.itemquantity,
            itemunitprice = DBT_INTERNAL_SOURCE.itemunitprice,
            itemlistprice = DBT_INTERNAL_SOURCE.itemlistprice,
            itemtotalprice = DBT_INTERNAL_SOURCE.itemtotalprice,
            itemloyaltypoints = DBT_INTERNAL_SOURCE.itemloyaltypoints,
            orderid = DBT_INTERNAL_SOURCE.orderid,
            orderitemsort = DBT_INTERNAL_SOURCE.orderitemsort,
            externalid = DBT_INTERNAL_SOURCE.externalid,
            loyaltyprogramname = DBT_INTERNAL_SOURCE.loyaltyprogramname,
            memberprice = DBT_INTERNAL_SOURCE.memberprice,
            listprice = DBT_INTERNAL_SOURCE.listprice,
            multibuyflag = DBT_INTERNAL_SOURCE.multibuyflag,
            multibuyprice = DBT_INTERNAL_SOURCE.multibuyprice,
            multibuyquantity = DBT_INTERNAL_SOURCE.multibuyquantity,
            productcode = DBT_INTERNAL_SOURCE.productcode,
            pricemargin = DBT_INTERNAL_SOURCE.pricemargin,
            loyaltystoreflag = DBT_INTERNAL_SOURCE.loyaltystoreflag,
            promotionalflag = DBT_INTERNAL_SOURCE.promotionalflag,
            is_deleted_flag = DBT_INTERNAL_SOURCE.is_deleted_flag,
            createddate = DBT_INTERNAL_SOURCE.createddate,
            updateddate = DBT_INTERNAL_SOURCE.updateddate
      when not matched then insert (date_sk, store_sk, product_sk, member_sk, pricebookentry_sk, loyalty_funding_supplier_sk, promotionstartdate_sk, promotionenddate_sk, orderitem_id, itemavailablequantity, itemquantity, itemunitprice, itemlistprice, itemtotalprice, itemloyaltypoints, orderid, orderitemsort, externalid, loyaltyprogramname, memberprice, listprice, multibuyflag, multibuyprice, multibuyquantity, productcode, pricemargin, loyaltystoreflag, promotionalflag, is_deleted_flag, createddate, updateddate)
      values (DBT_INTERNAL_SOURCE.date_sk, DBT_INTERNAL_SOURCE.store_sk, DBT_INTERNAL_SOURCE.product_sk, DBT_INTERNAL_SOURCE.member_sk, DBT_INTERNAL_SOURCE.pricebookentry_sk, DBT_INTERNAL_SOURCE.loyalty_funding_supplier_sk, DBT_INTERNAL_SOURCE.promotionstartdate_sk, DBT_INTERNAL_SOURCE.promotionenddate_sk, DBT_INTERNAL_SOURCE.orderitem_id, DBT_INTERNAL_SOURCE.itemavailablequantity, DBT_INTERNAL_SOURCE.itemquantity, DBT_INTERNAL_SOURCE.itemunitprice, DBT_INTERNAL_SOURCE.itemlistprice, DBT_INTERNAL_SOURCE.itemtotalprice, DBT_INTERNAL_SOURCE.itemloyaltypoints, DBT_INTERNAL_SOURCE.orderid, DBT_INTERNAL_SOURCE.orderitemsort, DBT_INTERNAL_SOURCE.externalid, DBT_INTERNAL_SOURCE.loyaltyprogramname, DBT_INTERNAL_SOURCE.memberprice, DBT_INTERNAL_SOURCE.listprice, DBT_INTERNAL_SOURCE.multibuyflag, DBT_INTERNAL_SOURCE.multibuyprice, DBT_INTERNAL_SOURCE.multibuyquantity, DBT_INTERNAL_SOURCE.productcode, DBT_INTERNAL_SOURCE.pricemargin, DBT_INTERNAL_SOURCE.loyaltystoreflag, DBT_INTERNAL_SOURCE.promotionalflag, DBT_INTERNAL_SOURCE.is_deleted_flag, DBT_INTERNAL_SOURCE.createddate, DBT_INTERNAL_SOURCE.updateddate)'''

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
# MAGIC CREATE TABLE IF NOT EXISTS lh_cdm_loyprm.sf_fct_orderitem (
# MAGIC           date_sk STRING,
# MAGIC           store_sk BIGINT,
# MAGIC           product_sk BIGINT,
# MAGIC           member_sk BIGINT,
# MAGIC           pricebookentry_sk BIGINT,
# MAGIC           loyalty_funding_supplier_sk BIGINT,
# MAGIC           promotionstartdate_sk BIGINT,
# MAGIC           promotionenddate_sk BIGINT,
# MAGIC           orderitem_id STRING,
# MAGIC           itemavailablequantity DECIMAL(16, 2),
# MAGIC           itemquantity DECIMAL(16, 2),
# MAGIC           itemunitprice DECIMAL(16, 2),
# MAGIC           itemlistprice DECIMAL(16, 2),
# MAGIC           itemtotalprice DECIMAL(16, 2),
# MAGIC           itemloyaltypoints DECIMAL(16, 2),
# MAGIC           orderid STRING,
# MAGIC           orderitemsort BIGINT,
# MAGIC           externalid STRING,
# MAGIC           loyaltyprogramname STRING,
# MAGIC           memberprice DECIMAL(16, 2),
# MAGIC           listprice DECIMAL(16, 2),
# MAGIC           multibuyflag BOOLEAN,
# MAGIC           multibuyprice DECIMAL(16, 2),
# MAGIC           multibuyquantity DECIMAL(18, 0),
# MAGIC           productcode STRING,
# MAGIC           pricemargin DECIMAL(16, 2),
# MAGIC           loyaltystoreflag BOOLEAN,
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
# MAGIC     create or replace temporary view sf_fct_orderitem__dbt_tmp as
# MAGIC SELECT
# MAGIC     DATE_SK                                                                         AS date_sk,                      
# MAGIC     STORE_SK                                                                        AS store_sk,                     
# MAGIC     PRODUCT_SK                                                                      AS product_sk,                   
# MAGIC     MEMBER_SK                                                                       AS member_sk,                    
# MAGIC     PRICEBOOKENTRY_SK                                                               AS pricebookentry_sk,            
# MAGIC     LOYALTY_FUNDING_SUPPLIER_SK                                                     AS loyalty_funding_supplier_sk,  
# MAGIC     PromotionStartDate_SK                                                           AS promotionstartdate_sk,        
# MAGIC     PromotionEndDate_SK                                                             AS promotionenddate_sk,          
# MAGIC     ORDERITEM_ID                                                                    AS orderitem_id,                 
# MAGIC     ItemAvailableQuantity                                                           AS itemavailablequantity,        
# MAGIC     ItemQuantity                                                                    AS itemquantity,                 
# MAGIC     ItemUnitPrice                                                                   AS itemunitprice,                
# MAGIC     ItemListPrice                                                                   AS itemlistprice,                
# MAGIC     ItemTotalPrice                                                                  AS itemtotalprice,               
# MAGIC     ItemLoyaltyPoints                                                               AS itemloyaltypoints,            
# MAGIC     OrderId                                                                         AS orderid,                      
# MAGIC     OrderItemSort                                                                   AS orderitemsort,                
# MAGIC     ExternalId                                                                      AS externalid,                   
# MAGIC     LoyaltyProgramName                                                              AS loyaltyprogramname,           
# MAGIC     MemberPrice                                                                     AS memberprice,                  
# MAGIC     ListPrice                                                                       AS listprice,                    
# MAGIC     MultibuyFlag                                                                    AS multibuyflag,                 
# MAGIC     MultibuyPrice                                                                   AS multibuyprice,                
# MAGIC     MultibuyQuantity                                                                AS multibuyquantity,             
# MAGIC     ProductCode                                                                     AS productcode,                  
# MAGIC     PriceMargin                                                                     AS pricemargin,                  
# MAGIC     LoyaltyStoreFlag                                                                AS loyaltystoreflag,             
# MAGIC     PromotionalFlag                                                                 AS promotionalflag,              
# MAGIC     Is_Deleted_Flag                                                                 AS is_deleted_flag,              
# MAGIC     CreatedDate                                                                     AS createddate,                  
# MAGIC     UpdatedDate                                                                     AS updateddate       
# MAGIC FROM lh_cdm_stg.SF_FCT_OrderItem

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC   merge into lh_cdm_loyprm.sf_fct_orderitem as DBT_INTERNAL_DEST
# MAGIC       using sf_fct_orderitem__dbt_tmp as DBT_INTERNAL_SOURCE
# MAGIC       on 
# MAGIC                   DBT_INTERNAL_SOURCE.orderitem_id = DBT_INTERNAL_DEST.orderitem_id
# MAGIC                and 
# MAGIC                   DBT_INTERNAL_SOURCE.orderitemsort = DBT_INTERNAL_DEST.orderitemsort
# MAGIC       when matched then update set
# MAGIC             date_sk = DBT_INTERNAL_SOURCE.date_sk,
# MAGIC             store_sk = DBT_INTERNAL_SOURCE.store_sk,
# MAGIC             product_sk = DBT_INTERNAL_SOURCE.product_sk,
# MAGIC             member_sk = DBT_INTERNAL_SOURCE.member_sk,
# MAGIC             pricebookentry_sk = DBT_INTERNAL_SOURCE.pricebookentry_sk,
# MAGIC             loyalty_funding_supplier_sk = DBT_INTERNAL_SOURCE.loyalty_funding_supplier_sk,
# MAGIC             promotionstartdate_sk = DBT_INTERNAL_SOURCE.promotionstartdate_sk,
# MAGIC             promotionenddate_sk = DBT_INTERNAL_SOURCE.promotionenddate_sk,
# MAGIC             orderitem_id = DBT_INTERNAL_SOURCE.orderitem_id,
# MAGIC             itemavailablequantity = DBT_INTERNAL_SOURCE.itemavailablequantity,
# MAGIC             itemquantity = DBT_INTERNAL_SOURCE.itemquantity,
# MAGIC             itemunitprice = DBT_INTERNAL_SOURCE.itemunitprice,
# MAGIC             itemlistprice = DBT_INTERNAL_SOURCE.itemlistprice,
# MAGIC             itemtotalprice = DBT_INTERNAL_SOURCE.itemtotalprice,
# MAGIC             itemloyaltypoints = DBT_INTERNAL_SOURCE.itemloyaltypoints,
# MAGIC             orderid = DBT_INTERNAL_SOURCE.orderid,
# MAGIC             orderitemsort = DBT_INTERNAL_SOURCE.orderitemsort,
# MAGIC             externalid = DBT_INTERNAL_SOURCE.externalid,
# MAGIC             loyaltyprogramname = DBT_INTERNAL_SOURCE.loyaltyprogramname,
# MAGIC             memberprice = DBT_INTERNAL_SOURCE.memberprice,
# MAGIC             listprice = DBT_INTERNAL_SOURCE.listprice,
# MAGIC             multibuyflag = DBT_INTERNAL_SOURCE.multibuyflag,
# MAGIC             multibuyprice = DBT_INTERNAL_SOURCE.multibuyprice,
# MAGIC             multibuyquantity = DBT_INTERNAL_SOURCE.multibuyquantity,
# MAGIC             productcode = DBT_INTERNAL_SOURCE.productcode,
# MAGIC             pricemargin = DBT_INTERNAL_SOURCE.pricemargin,
# MAGIC             loyaltystoreflag = DBT_INTERNAL_SOURCE.loyaltystoreflag,
# MAGIC             promotionalflag = DBT_INTERNAL_SOURCE.promotionalflag,
# MAGIC             is_deleted_flag = DBT_INTERNAL_SOURCE.is_deleted_flag,
# MAGIC             createddate = DBT_INTERNAL_SOURCE.createddate,
# MAGIC             updateddate = DBT_INTERNAL_SOURCE.updateddate
# MAGIC       when not matched then insert (date_sk, store_sk, product_sk, member_sk, pricebookentry_sk, loyalty_funding_supplier_sk, promotionstartdate_sk, promotionenddate_sk, orderitem_id, itemavailablequantity, itemquantity, itemunitprice, itemlistprice, itemtotalprice, itemloyaltypoints, orderid, orderitemsort, externalid, loyaltyprogramname, memberprice, listprice, multibuyflag, multibuyprice, multibuyquantity, productcode, pricemargin, loyaltystoreflag, promotionalflag, is_deleted_flag, createddate, updateddate)
# MAGIC       values (DBT_INTERNAL_SOURCE.date_sk, DBT_INTERNAL_SOURCE.store_sk, DBT_INTERNAL_SOURCE.product_sk, DBT_INTERNAL_SOURCE.member_sk, DBT_INTERNAL_SOURCE.pricebookentry_sk, DBT_INTERNAL_SOURCE.loyalty_funding_supplier_sk, DBT_INTERNAL_SOURCE.promotionstartdate_sk, DBT_INTERNAL_SOURCE.promotionenddate_sk, DBT_INTERNAL_SOURCE.orderitem_id, DBT_INTERNAL_SOURCE.itemavailablequantity, DBT_INTERNAL_SOURCE.itemquantity, DBT_INTERNAL_SOURCE.itemunitprice, DBT_INTERNAL_SOURCE.itemlistprice, DBT_INTERNAL_SOURCE.itemtotalprice, DBT_INTERNAL_SOURCE.itemloyaltypoints, DBT_INTERNAL_SOURCE.orderid, DBT_INTERNAL_SOURCE.orderitemsort, DBT_INTERNAL_SOURCE.externalid, DBT_INTERNAL_SOURCE.loyaltyprogramname, DBT_INTERNAL_SOURCE.memberprice, DBT_INTERNAL_SOURCE.listprice, DBT_INTERNAL_SOURCE.multibuyflag, DBT_INTERNAL_SOURCE.multibuyprice, DBT_INTERNAL_SOURCE.multibuyquantity, DBT_INTERNAL_SOURCE.productcode, DBT_INTERNAL_SOURCE.pricemargin, DBT_INTERNAL_SOURCE.loyaltystoreflag, DBT_INTERNAL_SOURCE.promotionalflag, DBT_INTERNAL_SOURCE.is_deleted_flag, DBT_INTERNAL_SOURCE.createddate, DBT_INTERNAL_SOURCE.updateddate)

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }
