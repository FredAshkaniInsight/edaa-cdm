{{
    config(
        materialized='table',
    )
}}

WITH sales_orders AS (
    SELECT *
    FROM {{ ref('int_sales_orders_d365') }}
    WHERE data_area_id IN ('1000', '2000')
        AND sales_status_code = 3 -- Invoiced only
        AND sales_type_code = 3  -- Sales orders only
        AND met_sales_order_type IS NOT NULL -- No missing order types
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
        ord.sales_type,
        ord.sales_type_code,
        ord.sales_origin_id,
        ord.banner_group_cd,
        ord.inter_company_order,
        ord.currency_code,
        ord.order_processing_status,
        ord.order_processing_status_code,
        ord.sales_status,
        ord.sales_status_code,
        ord.cust_account,
        ord.customer_ref,
        ord.customer_delivery_address,
        ord.contact_person_id,
        ord.invoice_account,
        ord.item_id,
        ord.category_code,
        ord.sales_unit,
        ord.item_substitute_flag,
        ord.substitution_code,
        ord.is_bonus_item,
        ord.broken_case_flg,
        ord.qty_ordered,
        ord.sold_units_sales_order,
        ord.ordered_qty_in_sales_unit,
        ord.unit_price,
        ord.order_line_amount,
        ord.line_charge,
        ord.header_line_charges,
        ord.case_inventory_price_including_duty,
        ord.sales_unit_weight,
        ord.met_route,
        ord.met_route_stop,
        ord.transfer_order_number,
        ord.invent_location_id,
        ord.invent_site_id,
        ord.invent_status_id,
        ord.original_location_id,
        ord.do_not_process_flg,
        ord.met_credit_check_sales_order,
        ord.met_sales_order_type,
        ord.event_id,
        ord.deduction_id,
        ord.buy_from_vend_id,
        ord.purchase_wms_factor,
        ord.sales_responsible_id,
        ord.sales_rep_name,
        ord.sales_name,

        -- Invoice Fields
        inv.promo_line_flag,
        inv.invoice_date,
        inv.invoice_amount,
        inv.gross_weight,
        inv.line_amount_incl_tax,
        inv.invoiced_qty,
        inv.standard_case_qty,
        inv.invoice_line_amount,
        inv.standard_unit_qty,
        inv.extended_catch_weight,
        inv.extended_non_inventory_sales,
        inv.tax_item_group,
        inv.gst_rate,
        inv.line_gst,
        inv.wet_rate,
        inv.line_wet,
        inv.internal_sales_flag,
        inv.inter_company_posted,
        inv.inter_company_purch_id,
        inv.extended_litres,
        inv.discount_amount,
        inv.cig_sleeve_qty,
        inv.line_cogs_amount,

        -- Dates
        inv.invoice_created_date_time,
        ord.sales_created_date_time,
        ord.sales_modified_date_time,
        ord.receipt_date_requested,
        ord.receipt_date_confirmed,
        ord.shipping_date_requested,
        ord.shipping_date_confirmed,

        -- User Tracking
        ord.sales_created_by,
        ord.sales_modified_by

    FROM sales_orders ord
    INNER JOIN invoices inv
        ON inv.invent_trans_id = ord.invent_trans_id
        AND inv.data_area_id = ord.data_area_id
)

SELECT *
FROM final
