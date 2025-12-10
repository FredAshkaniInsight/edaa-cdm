{{
    config(
        materialized = 'table'
    )
}}

WITH ref_dallas_claims_daily AS (
    SELECT *
    FROM {{ source('lh_sc_raw_dallas', 'dallas_7039_daily') }}
),

splits AS (
    SELECT
        substring(SOURCE_TEXT, 1, 4) AS record_id,
        substring(SOURCE_TEXT, 5, 2) AS distribution_center,
        substring(SOURCE_TEXT, 7, 2) AS warehouse,
        substring(SOURCE_TEXT, 9, 8) AS date_assignment_completed,
        substring(SOURCE_TEXT, 17, 8) AS time_assignment_copmleted,
        substring(SOURCE_TEXT, 25, 9) AS customers_invoice_number,
        substring(SOURCE_TEXT, 34, 8) AS customer_id,
        substring(SOURCE_TEXT, 42, 30) AS customer_name,
        substring(SOURCE_TEXT, 72, 9) AS assignment_number,
        substring(SOURCE_TEXT, 81, 8) AS begin_location,
        substring(SOURCE_TEXT, 89, 8) AS end_location,
        substring(SOURCE_TEXT, 97, 10) AS assiciate_id,
        substring(SOURCE_TEXT, 107, 13) AS associate_name,
        substring(SOURCE_TEXT, 120, 9) AS split_assign_number,
        substring(SOURCE_TEXT, 129, 8) AS assign_start_date,
        substring(SOURCE_TEXT, 137, 8) AS assign_start_time,
        substring(SOURCE_TEXT, 145, 9) AS assign_std_time,
        substring(SOURCE_TEXT, 154, 8) AS assign_weight,
        substring(SOURCE_TEXT, 162, 5) AS number_of_products_in_assignment,
        substring(SOURCE_TEXT, 167, 8) AS number_of_units_in_assignment,
        substring(SOURCE_TEXT, 175, 4) AS order_type,
        substring(SOURCE_TEXT, 179, 1) AS work_schedule_code,
        substring(SOURCE_TEXT, 180, 1) AS report_group_code
    FROM ref_dallas_claims_daily
)

SELECT
    record_id,
    distribution_center,
    warehouse,
    date_assignment_completed,
    time_assignment_copmleted,
    customers_invoice_number,
    customer_id,
    customer_name,
    CASE 
        WHEN TRIM(assignment_number) == "" THEN NULL
        ELSE assignment_number 
    END AS assignment_number,
    begin_location,
    end_location,
    CASE 
        WHEN TRIM(assiciate_id) == "" THEN NULL
        ELSE assiciate_id
    END AS assiciate_id,
    associate_name,
    CASE 
        WHEN TRIM(split_assign_number) == "" THEN NULL
        ELSE split_assign_number
    END AS split_assign_number,
    CASE 
        WHEN TRIM(assign_start_date) == "" THEN NULL
        ELSE assign_start_date
    END AS assign_start_date,
    assign_start_time,
    assign_std_time,
    assign_weight,
    number_of_products_in_assignment,
    number_of_units_in_assignment,
    order_type,
    work_schedule_code,
    report_group_code
FROM splits