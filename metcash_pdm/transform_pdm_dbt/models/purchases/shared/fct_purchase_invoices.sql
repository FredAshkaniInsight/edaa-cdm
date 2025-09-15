WITH fct_purchase_invoices AS (
    SELECT *
    FROM {{ source('lh_cdm_purch', 'fct_purchase_invoices') }}
)

SELECT
    pk_hash_sk AS [PK_HASH_SK],
    date_invoiced_sk AS [DATE_INVOICED_SK],
    location_sk AS [LOCATION_SK],
    vendor_sk AS [VENDOR_SK],
    item_sk AS [ITEM_SK],
    dataarea_id AS [DataArea ID],
    invent_location_id AS [InventLocationId],
    currency_code AS [Currency Code],
    order_account AS [OrderAccount],
    item_id AS [Itemid],
    orig_purch_id AS [Original PO Number],
    purch_id AS [PO Number],
    inv_header_date AS [Invoice Header Date],
    purchase_line_line_number AS [PO Invoice Line Number],
    invoice_id AS [Invoice Number],
    inv_created_by AS [Created By],
    inv_created_date AS [Created Date Time],
    exchange_rate AS [Exchange Rate],
    imported_amount AS [Imported Amount],
    imported_sales_tax AS [Imported Sales Tax Amount],
    inter_company_company_id AS [Inter Company ID],
    invoice_amount AS [Invoice Amount],
    modified_date_time AS [Modified Date Time],
    sum_tax AS [Tax Amount],
    invoiced_line_amount AS [Invoiced Line Amount],
    invoiced_amount_actual AS [Invoiced Amount Actual],
    part_delivery AS [Part Delivery],
    tax_amount AS [Invoiced Tax Amount],
    pds_cw_qty_inv AS [Catch Weight Quantity],
    purch_price AS [Purchase Price],
    purch_units AS [Purch Unit],
    qty_invent_units AS [Qty Inv In Invent Unit],
    qty_purch_units_inv AS [Qty Inv In Purch Unit],
    invent_trans_id AS [Transactionid],
    --qty_sales_units AS [Qty Inv In Sales Unit], -- Iteration 2: missing item details
    --retained_amount AS [Retained Amount], -- Iteration 2: missing item details
    created_dt AS [CREATED_DT],
    updated_dt AS [UPDATED_DT],
    created_by AS [CREATED_BY],
    updated_by AS [UPDATED_BY],
    is_deleted AS [IS_DELETED],
    source_system_cd AS [SOURCE_SYSTEM_CD]
FROM fct_purchase_invoices