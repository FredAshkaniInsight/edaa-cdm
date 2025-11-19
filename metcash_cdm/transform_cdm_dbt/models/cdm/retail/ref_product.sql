{{
    config(
        materialized = 'table'
    )
}}

WITH RS_Product AS (
    SELECT *
    FROM {{ source('lh_cdm_stg', 'RS_Product')}}
)

SELECT
    SiteId AS siteid,
    SaleTimeStamp AS saletimestamp,
    POSId AS posid,
    POSSaleId AS possaleid,
    SaleLineNumber AS salelinenumber,
    SalesDate AS salesdate,
    GTINPLU AS gtinplu,
    ProductName AS productname,
    ProductMSC AS productmsc,
    DeptId AS deptid,
    MetcashProductCode AS metcashproductcode,
    BaseSellInc AS basesellinc,
    SaleQty AS saleqty,
    SaleUnit AS saleunit,
    SellValueInc AS sellvalueinc,
    SellValueEx AS sellvalueex,
    SellGSTRate AS sellgstrate,
    CostValueEx AS costvalueex,
    CostGSTRate AS costgstrate,
    LoyaltyPoints AS loyaltypoints,
    CreatedDate AS createddate,
    DataLakeModified_DateTime AS datalakemodified_datetime,
    DML_Action AS dml_action,
    RECID AS recid,
    Pipeline_Run_Id AS pipeline_run_id,
    Is_Delete_Flag AS is_delete_flag,
    Is_Current_Flag AS is_current_flag,
    Batch_Run_Datetime AS batch_run_datetime,
    Source_System_Valid_From_Datetime AS source_system_valid_from_datetime,
    Source_System_Valid_To_Datetime AS source_system_valid_to_datetime
FROM RS_Product