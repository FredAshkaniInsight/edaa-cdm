{{
    config(
        materialized='table',
    )
}}

WITH sales_claims AS (
    SELECT *
    FROM {{ ref('int_sales_orders_d365') }}
    WHERE 
        data_area_id IN ('1000', '2000') 
        AND sales_type_code = 4  -- Claims/Returns only
        AND sales_status_code = 3  -- Invoiced only
        AND met_sales_order_type IS NOT NULL -- No missing order types (bad data)
        AND met_sales_order_type NOT IN ('CHARGE THROUGH', '') -- No charge through orders
),

invoices AS (
    SELECT *
    FROM {{ ref('int_sales_invoices_d365') }}
    WHERE data_area_id IN ('1000', '2000')
),

final AS (
    SELECT
        {{ generate_hash_key([
            'inv.data_area_id',
            'inv.invoice_id',
            'inv.invoice_line_number',
            'inv.invoice_line_sequence_num'
        ]) }} AS pk_hash_sk,

        -- Keys
        inv.data_area_id,
        ord.sales_id,
        ord.order_line_number,
        ord.invent_trans_id,
        inv.invoice_id,
        inv.invoice_line_number,
        inv.invoice_line_sequence_num,

        -- Order Fields
        ord.sales_origin_id,
        ord.banner_group_cd,
        ord.inter_company_order,
        ord.order_processing_status,
        ord.met_sales_order_type,
        ord.met_credit_check_sales_order,
        ord.met_route,
        ord.header_line_charges,
        ord.cust_account,
        ord.customer_ref,
        --ord.customer_state, cant find this
        ord.customer_delivery_address,
        ord.contact_person_id,
        ord.invoice_account,
        ord.item_id,
        ord.category_code,
        ord.sales_unit,
        ord.item_substitute_flag,
        ord.broken_case_flg,
        ord.qty_ordered,
        ord.sold_units_sales_order,
        ord.ordered_qty_in_sales_unit,
        ord.expected_ret_qty,
        ord.pds_cw_expected_ret_qty,
        ord.unit_price,
        ord.order_line_amount,
        ord.line_charge,
        ord.invent_location_id,
        ord.invent_site_id,
        ord.invent_status_id,
        ord.original_location_id,
        ord.return_number,
        ord.return_reason_code_id,
        ord.return_status,
        ord.invent_trans_id_return,
        ord.update_inventory_line_flg,
        ord.parent_claim_id,
        ord.original_invoice,
        ord.replacement,
        ord.upfront_replacement,
        ord.apply_credit_to_exchange,
        ord.advance_exchange,
        ord.do_not_process_flg,
        ord.deduction_id,
        ord.buy_from_vend_id,
        ord.purchase_wms_factor,
        ord.sales_rep_name,
        ord.sales_name,

        -- Invoice Fields
        inv.promo_line_flag,
        inv.invoice_date,
        inv.invoice_amount,
        inv.invoiced_qty,
        inv.extended_litres,
        inv.gross_weight,
        inv.line_amount_incl_tax,
        inv.standard_case_qty,
        inv.extended_catch_weight,
        inv.tax_item_group,
        inv.gst_rate,
        inv.line_gst,
        inv.line_wet,
        inv.internal_sales_flag,
        inv.cig_sleeve_qty,

        -- Dates
        ord.sales_created_date_time,
        ord.sales_modified_date_time,

        -- User Tracking
        ord.sales_created_by,
        ord.sales_modified_by

    FROM sales_claims ord
    INNER JOIN invoices inv
        ON inv.invent_trans_id = ord.invent_trans_id
        AND inv.data_area_id = ord.data_area_id
)

SELECT *
FROM final

-- TODO: Add missing columns
--
-- Product Attributes, should these come from masters instead?
--   - DealItemID
--   - ItemName
--   - ItemSize
--   - ItemType
--   - ItemTradeShowFlag
--   - CDS Material Type
--   - CDSItemFlag
--   - Sales Item Pack
--   - SubrangeDesc
--   - SubrangeId
--   - CategoryDescription

-- 
-- Customer Attributes, should this come from masters instead?
--   - CustomerName
--   - IsInternalCustomer
--
-- Mapping Issues:
--
-- Renamed (already available with different names):
--   - SalesPrice -- renamed to unit_price in CDL Sales Invoices
--   - LineNetAmount -- renamed to order_line_amount
--   - PdsCWQty -- renamed to extended_catch_weight in CDL Sales Invoices
--   - SalesQty -- renamed to sold_units_sales_order in CDL Sales Invoices
--   - SalesLineNumber -- renamed to OrderLineNumber in CDL Sales Orders
--   - Warehouse -- renamed to InventLocationID in CDL Sales Orders
--   - WET_XMT -- renamed to line_wet in CDL Sales Invoices
--   - Division number -- renamed to DataAreaID in CDL Sales Orders/Invoices
--
-- Not Available:
--   - CustomerState -- not in CDL Sales Invoices
--   - Allowance Amount -- not in CDL Sales Invoices
--   - Allowance perCase -- not in CDL Sales Invoices
--   - CustomerGroup -- not in CDL Sales Orders/Invoices
--   - Customer Group Code -- not in CDL Sales Orders/Invoices
--
-- Iteration 2:
--   - OriginalOrderedQty -- iteration 2
--   - OrderPricingCode -- iteration 2
--   - SCO_ALLOWANCE_XMT -- iteration 2
--   - SHORTEN_BUY_INCOME_XMT -- iteration 2
--   - TOTAL_COST_XMT -- iteration 2
--   - ULLAGE_ALLOWANCE_XMT -- iteration 2
--   - VENDOR_PRICE_MATCH_XMT -- iteration 2
--   - PRICE_OVERRIDE_AMT -- iteration 2
--   - ActualCost -- iteration 2
--   - MarketCost -- iteration 2

