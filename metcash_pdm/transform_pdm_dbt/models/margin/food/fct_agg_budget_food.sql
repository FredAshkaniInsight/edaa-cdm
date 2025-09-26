WITH fct_agg_budget_food AS (
    SELECT *
    FROM {{ source('lh_cdm_margin', 'fct_agg_budget_food') }}
),

budget_data AS (
    SELECT
        category_manager_code,
        msc_category_cd,
        branch_sk,
        branch_code,
        branch_bus_pillar_code,
        source_system_cd,
        internal_sales_ind,
        fresh_flag,
        tobacco_flag,
        budget_plan_typ,
        privatelabel_type,
        fisc_wk_end_dt,
        CASE
            WHEN pdm_cd IN ('0', '-') THEN 'Unknown'
            ELSE pdm_cd
        END AS pdm_code,
        budget_amt,
        CASE
            WHEN branch_bus_pillar_code = 'IGAF' THEN 'IN0F3'
            WHEN category_manager_code = 'INF15' THEN 'IN0F3'
            ELSE category_manager_code
        END AS realligned_category_manager_cd,
        CASE
            WHEN msc_category_cd IN ('292', '293', '294') AND branch_bus_pillar_code <> 'IGAF' THEN 'T'
            ELSE 'NT'
        END AS realligned_tobocco_flag
    FROM fct_agg_budget_food
    WHERE budget_plan_typ = 'INV'
    
    UNION
    
    SELECT
        category_manager_code,
        msc_category_cd,
        branch_sk,
        branch_code,
        branch_bus_pillar_code,
        source_system_cd,
        internal_sales_ind,
        fresh_flag,
        tobacco_flag,
        budget_plan_typ,
        privatelabel_type,
        fisc_wk_end_dt,
        CASE
            WHEN pdm_cd IN ('0', '-') THEN 'Unknown'
            ELSE pdm_cd
        END AS pdm_code,
        budget_amt,
        CASE
            WHEN branch_bus_pillar_code = 'IGAF' THEN 'IN0F3'
            WHEN category_manager_code = 'INF15' THEN 'IN0F3'
            ELSE category_manager_code
        END AS realligned_category_manager_cd,
        'NT' AS realligned_tobocco_flag
    FROM fct_agg_budget_food
    WHERE budget_plan_typ = 'DIR'
)

SELECT
    category_manager_code,
    msc_category_cd,
    branch_sk,
    branch_code,
    branch_bus_pillar_code,
    source_system_cd,
    internal_sales_ind,
    fresh_flag,
    tobacco_flag,
    budget_plan_typ,
    privatelabel_type,
    fisc_wk_end_dt,
    pdm_code,
    budget_amt,
    realligned_category_manager_cd,
    realligned_tobocco_flag,
    CONCAT(branch_bus_pillar_code, branch_code, msc_category_cd, realligned_category_manager_cd, realligned_tobocco_flag) AS cp_key_category,
    CONCAT(branch_bus_pillar_code, branch_code, realligned_category_manager_cd, realligned_tobocco_flag) AS cp_key_manager,
    CONCAT(branch_bus_pillar_code, branch_code, msc_category_cd, pdm_code, realligned_tobocco_flag) AS cp_key_pdm,
    CONCAT(branch_bus_pillar_code, branch_code, pdm_code, realligned_tobocco_flag) AS cp_key_pdm_manager
FROM budget_data