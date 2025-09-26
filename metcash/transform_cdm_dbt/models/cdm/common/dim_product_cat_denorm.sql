{{
    config(
        materialized = 'table',
    )
}}


WITH distinct_categories AS (
    SELECT DISTINCT 
        msc_category_cd
    FROM {{ ref('dim_item') }}
),

dim_product_denorm_filtered AS (
    SELECT *,
        ROW_NUMBER() OVER (PARTITION BY msc_category_cd ORDER BY msc_category_cd) as rn
    FROM {{ ref('dim_product_denorm') }}
    WHERE active_flag = 'Y' 
        AND bus_pillar_cd <> 'ALM'
        AND brch_num NOT IN ('S01', 'S02')
        AND category_manager_code NOT IN ('-', 'Unknown', 'IBS')
),

dim_product_denorm AS (
    SELECT *
    FROM dim_product_denorm_filtered
    WHERE rn = 1
),

final AS (
    SELECT 
        dc.msc_category_cd,
        ca.msc_category_nm,
        ca.msc_sub_comm_cd,
        ca.msc_sub_comm_nm,
        ca.msc_commodity_cd,
        ca.msc_commodity_nm,
        ca.msc_section_cd,
        ca.msc_section_nm,
        CASE 
            WHEN dc.msc_category_cd IN ('-', '-1', '-2') THEN 'Unknown'
            ELSE ca.category_manager_code
        END AS category_manager_code,
        ca.category_manager,
        ca.segment_gm,
        ca.segment_hom,
        CASE 
            WHEN dc.msc_category_cd IN ('292', '293', '294') THEN 'Tobacco'
            ELSE 'Non Tobacco'
        END AS tobacco_flag,
        ca.private_label_gm,
        ca.pdm_code,
        ca.private_label_pdm
    FROM distinct_categories dc
    LEFT JOIN dim_product_denorm ca
        ON dc.msc_category_cd = ca.msc_category_cd
)

SELECT *
FROM final

