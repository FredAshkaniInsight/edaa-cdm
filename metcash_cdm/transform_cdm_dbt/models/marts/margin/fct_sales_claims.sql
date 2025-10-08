{{
    config(
        materialized='table',
    )
}}

WITH sales_claims AS (
    SELECT *
    FROM {{ ref('int_sales_orders_d365') }}
    WHERE sales_type_code = 4  -- Claims/Returns only
        AND data_area_id IN ('1000', '2000')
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
        ord.order_processing_status,
        ord.met_sales_order_type,
        ord.met_credit_check_sales_order,
        ord.met_route,
        ord.header_line_charges,
        ord.cust_account,
        ord.customer_ref,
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

        -- Dates
        ord.sales_created_date_time,
        ord.sales_modified_date_time,

        -- User Tracking
        ord.sales_created_by,
        ord.sales_modified_by

    FROM sales_claims ord
)

SELECT *
FROM final
