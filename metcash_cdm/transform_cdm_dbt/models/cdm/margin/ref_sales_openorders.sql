{{
    config(
        materialized='table'
    )
}}

SELECT
    SRC_FILE_NM AS src_file_nm,
    DIVISION AS division,
    DEPARTMENT_NUMBER AS department_number,
    STATE AS state,
    CUSTOMER_GROUP_CODE AS customer_group_code,
    CUSTOMER_NUMBER AS customer_number,
    CUSTOMER_NAME AS customer_name,
    ORDER_TYPE AS order_type,
    ORDER_NUMBER AS order_number,
    LINE_NUMBER AS line_number,
    CREATION_DATE AS creation_date,
    CREATION_TIME AS creation_time,
    SHIP_DATE AS ship_date,
    MEMO_BILLING_CODE AS memo_billing_code,
    ROUTE_NUMBER AS route_number,
    PROMO_FLAG AS promo_flag,
    ITEM_NUMBER AS item_number,
    ITEM_DESCRIPTION AS item_description,
    ITEM_PACK AS item_pack,
    ITEM_SUBRANGE AS item_subrange,
    PRODUCT_SECTION AS product_section,
    ITEM_CATEGORY AS item_category,
    QUANTITY_ORDERED AS quantity_ordered,
    QUANTITY_SHIPPED AS quantity_shipped,
    BROKEN_CASE_CODE AS broken_case_code,
    DERIVED_CASE_QTY AS derived_case_qty,
    MARKET_COST AS market_cost,
    ORDER_VALUE AS order_value,
    EXTRACT_DATE AS extract_date,
    CREATED_DT AS created_dt,
    CREATED_BY AS created_by,
    UPDATED_DT AS updated_dt,
    UPDATED_BY AS updated_by,
    REC_COUNTER AS rec_counter,
    P_YEAR AS p_year,
    P_MONTH AS p_month
FROM {{ source('lh_cdm_stg', 'PE_REPORT_Q57') }}