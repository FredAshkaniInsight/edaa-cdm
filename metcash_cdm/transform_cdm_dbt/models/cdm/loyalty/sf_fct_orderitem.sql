{{
    config(
        materialized = 'incremental',
        incremental_strategy = 'merge',
        unique_key = ['orderitem_id', 'orderitemsort']
    )
}}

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

FROM {{ source('lh_cdm_stg', 'SF_FCT_OrderItem') }}   