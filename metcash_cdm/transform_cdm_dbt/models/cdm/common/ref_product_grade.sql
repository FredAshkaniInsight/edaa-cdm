{{
    config(
    materialized = 'table'
    )
}}

SELECT    
    src_file_name,
    company,
    division,
    state,
    department_number,
    item_number,
    mega_channel,
    mega_channel_name,
    product_grade,
    pg_description,
    extract_date,
    created_dt,
    created_by,
    updated_dt,
    updated_by,
    rec_counter,
    p_year,
    p_month
FROM  {{ source('lh_cdm_stg', 'PE_REPORT_K49') }}