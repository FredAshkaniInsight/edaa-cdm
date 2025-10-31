{{
    config(
        materialized = 'incremental',
        incremental_strategy="merge",
        unique_key = ['item_sk', 'natfin_year_num', 'extract_day_num']
    )
}}

WITH dim_product_denorm AS (
    SELECT *
    FROM {{ ref('dim_product_denorm') }}
),

hana_dim_date AS (
    SELECT *
    FROM {{ source('lh_cdm_stg', 'HANA_DIM_DATE') }}
),

final AS (
    SELECT 
        a.item_sk AS product_sk,
        a.product_cd,
        a.product_desc,
        a.active_flag,
        a.item_type_cd,
        a.item_type_desc,
        a.msc_sub_comm_cd,
        a.msc_sub_comm_nm,
        a.msc_commodity_cd,
        a.msc_commodity_nm,
        a.msc_category_cd,
        a.msc_category_nm,
        a.msc_section_cd,
        a.msc_section_nm,
        a.sub_range_cd,
        a.sub_range_nm,
        a.msc_dept_cd_orig,
        a.msc_dept_nm_orig,
        a.retail_department_cd AS finance_department_cd,
        a.retail_department_nm AS finance_department_nm,
        a.fp_retail_product_category_cd,
        a.tobacco_flag,
        a.liquor_flag,
        a.count,
        a.category_manager,
        a.category_manager_code,
        a.segment_gm,
        a.segment_hom,
        a.private_label_gm,
        a.private_label_pdm,
        a.pdm_code,
        a.category_manager_code01,
        a.segment_gm01,
        a.segment_hom01,
        a.general_manager_nm01,
        a.hom_nm01,
        a.fresh_flag,
        a.prod_mat_nm,
        a.consumer_unit_qty,
        a.slot_area,
        a.product_storage_typ,
        a.order_split_category_cd,
        a.bus_pillar_cd,
        a.pillar_state_cd,
        a.brch_num,
        a.contract_bottler_flg,
        a.supplier_cds_levy_amt,
        CAST(NULL AS STRING) corporate_brand_cd,
        CAST(NULL AS STRING) corporate_brand_dsc,
        CAST(NULL AS STRING) AS mso_brand,
        CAST(NULL AS STRING) AS corporate_brand_type,
        CAST(NULL AS STRING) AS private_label_type,
        CAST(NULL AS STRING) AS cds_item_ind,
        CAST(NULL AS STRING) AS prod_mat_cd,
        b.natfin_year_num,
        CAST(DATE_FORMAT(CURRENT_DATE, 'yyyyMMdd') AS INT) AS extract_day_num,
        CURRENT_DATE AS created_dt
    FROM dim_product_denorm a
    JOIN hana_dim_date b
        ON CAST(CONCAT(YEAR(CURRENT_DATE), '0101') AS INT) = b.date_sk
)

SELECT * 
FROM final