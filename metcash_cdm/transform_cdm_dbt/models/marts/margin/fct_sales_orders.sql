{{
    config(
        materialized='table',
    )
}}

WITH sales_orders AS (
    SELECT *
    FROM {{ ref('int_sales_orders_d365') }}
    WHERE data_area_id IN ('1000', '2000')
        AND sales_type_code = 3  -- Sales orders only
        AND met_sales_order_type IS NOT NULL -- No missing order types
        AND met_sales_order_type NOT IN ('CHARGE THROUGH', '') -- No charge through orders
),

final AS (
    SELECT
        {{ generate_hash_key([
            'ord.data_area_id',
            'ord.invent_trans_id'
        ]) }} AS pk_hash_sk,

        -- Keys
        ord.data_area_id,
        ord.sales_id,
        ord.order_line_number,
        ord.invent_trans_id,

        -- Order Fields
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

        -- Dates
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
)

SELECT *
FROM final
