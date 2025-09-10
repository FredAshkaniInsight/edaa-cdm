WITH fct_purchase_receipts AS (
    SELECT *
    FROM {{ source('lh_cdm_purch', 'fct_purchase_receipts') }}
)

SELECT
    pk_hash_sk AS [PK_HASH_SK],
    location_sk AS [LOCATION_SK],
    vendor_sk AS [VENDOR_SK],
    item_sk AS [ITEM_SK],
    date_delivery_sk AS [DATE_DELIVERY_SK],
    dataarea_id AS [DataArea ID],
    orig_purch_id AS [Original PO Number],
    invent_location_id AS [InventLocationId],
    order_account AS [Buy From Account],
    item_id AS [Item Number],
    received_date_time AS [Received Timestamp],
    packing_slip_id AS [Receiver],
    purchase_line_line_number AS [LineNumber],
    line_number AS [Line Number],
    pds_cw_qty_rec AS [Qty Received CW],
    pds_cw_remain AS [Qty Remaining CW],
    remain AS [Qty Remaining],
    value_mst AS [Cost Amount],
    qty_invent_units AS [Qty Recv In Invent Unit],
    qty_purch_units AS [Qty Recv In Purch Unit],
    invent_trans_id AS [Transactionid],
    --qty_sales_units AS [Qty Recv In Sales Unit], -- Iteration 2: missing item details
    --sticks_sale_unit_rec AS [Cigarrette Cases Received], -- Iteration 2: missing item details
    --sticks_invent_unit_rec AS [Cigarrette Sticks Received], -- Iteration 2: missing item details
    delivery_status AS [Delivery Status],
    source_document_header AS [Source Document Header],
    source_document_line AS [Source Document Line],
    delivery_date AS [Delivery Date],
    receiving_number AS [Receiving Number],
    created_dt AS [CREATED_DT],
    updated_dt AS [UPDATED_DT],
    created_by AS [CREATED_BY],
    updated_by AS [UPDATED_BY],
    is_deleted AS [IS_DELETED],
    source_system_cd AS [SOURCE_SYSTEM_CD]
FROM fct_purchase_receipts