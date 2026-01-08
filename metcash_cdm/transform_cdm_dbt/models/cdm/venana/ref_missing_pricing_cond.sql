{{
    config(
        materialized='table'
    )
}}

SELECT
    Branch_SK AS branch_sk,
    Fiscal_Monthend_Date_Sk AS fiscal_monthend_date_sk,
    Vendor_Account_Code AS vendor_account_code,
    Vendor_Group_Id AS vendor_group_id,
    Rebate_Code AS rebate_code,
    Condition_Itemnum AS condition_itemnum,
    Purchase_Group AS purchase_group,
    Cost_Centre_Id AS cost_centre_id,
    Profit_Centre_Id AS profit_centre_id,
    Glaccount_Number AS glaccount_number,
    Supplier_Type AS supplier_type,
    Category_Manager_Code AS category_manager_code,
    Pdm_Manager_Code AS pdm_manager_code,
    Product_Manager_Type AS product_manager_type,
    Source_System_Code AS source_system_code,
    Fiscal_Monthend_Date AS fiscal_monthend_date,
    Company_Code AS company_code,
    Currency_Code AS currency_code,
    Amount AS amount,
    Discount_Amount AS discount_amount,
    Invoice_Amount AS invoice_amount,
    Discount_Rate AS discount_rate,
    Alloc_Rate_Mrper AS alloc_rate_mrper,
    Allocated_Inv_Amt AS allocated_inv_amt
FROM {{ source('lh_cdm_stg', 'SPL_MISSING_PRICING_COND') }}