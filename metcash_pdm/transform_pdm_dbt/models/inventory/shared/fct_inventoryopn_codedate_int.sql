{{
    config(
        enabled = false
    )
}}
WITH ex1 AS (
    SELECT ProcessDate, StartDate
    FROM (
        SELECT ProcessDate, StartDate,
               ROW_NUMBER() OVER (ORDER BY StartDate ASC) AS row_num
        FROM {{ source('lh_cdm_dmplan', 'by_fct_skuprojections_weekly') }}
        WHERE ProcessDate = (SELECT MAX(ProcessDate) FROM {{ source('lh_cdm_dmplan', 'by_fct_skuprojections_weekly') }})
        GROUP BY ProcessDate, StartDate
    ) AS subquery
    WHERE row_num <= 4
),

ex3 AS (
    SELECT f.ProcessDate, f.Product_sk, f.Location_sk, SUM(f.TotDmd) AS TotDmd
    FROM {{ source('lh_cdm_dmplan', 'by_fct_skuprojections_weekly') }} f
    INNER JOIN ex1
      ON f.StartDate = ex1.StartDate 
     AND f.ProcessDate = ex1.ProcessDate
    GROUP BY f.ProcessDate, f.Product_sk, f.Location_sk
)
SELECT
    date_sk,
    branch_sk,
    product_sk,
    employee_sk,
    supplier_sk,
    branch_number,
    file_created_date,
    distribution_center_cd,
    warehouse_cd,
    stock_controller_cd,
    code_dated_flag,
    retailer_case_weight,
    units_per_retailer_case,
    std_cost_per_retail_case,
    slot_location_id,
    slot_uom,
    location_usage_cd,
    received_dt,
    code_date,
    product_age_days,
    tot_stock_hand_retailer_case,
    total_stock_value,
    DESPATCH_LIMIT_DAYS AS despatch_limit_days,
    last_date_to_despatch,
    days_left_to_despatch,
    pk_hash_sk,
    dispatch_date,
    rcv2code_days,
    rep2code_days,
    rep2disp_days,    
    exp_age_days,
    CASE
        WHEN code_date <= file_created_date THEN 'Past Code'
        WHEN file_created_date >= dispatch_date THEN 'Past DL'
        WHEN product_group = 'PER' AND DATEDIFF(day,file_created_date,dispatch_date) BETWEEN 1 AND 4 THEN 'Work On'
        WHEN product_group = 'GRO' AND DATEDIFF(day,file_created_date,dispatch_date) BETWEEN 1 AND 10 THEN 'Work On'
        WHEN product_group = 'PER' AND DATEDIFF(day,file_created_date,dispatch_date) BETWEEN 5 AND 10 THEN 'Needs Work'
        WHEN product_group = 'GRO' AND DATEDIFF(day,file_created_date,dispatch_date) BETWEEN 11 AND 20 THEN 'Needs Work'
		WHEN "4wkforecast" < 1 OR wkstockcover >= rep2disp_days
		THEN 'Over Stock'					
		   ELSE 'OK'
    END AS exp_age_group,
    product_group,
    "4wkforecast",
    avg4wkforecast,
    wkstockcover,
    inventory_status_cd,
    units_per_outer,
    units_per_inner,
    qty_slot_uom,
    max_shelf_days
FROM(
SELECT
    a.date_sk,
    a.branch_sk,
    a.product_sk,
    a.employee_sk,
    a.supplier_sk,
    a.branch_number,
    a.file_created_date,
    a.distribution_center_cd,
    a.warehouse_cd,
    a.stock_controller_cd,
    a.code_dated_flag,
    a.retailer_case_weight,
    a.units_per_retailer_case,
    a.std_cost_per_retail_case,
    a.slot_location_id,
    a.slot_uom,
    a.location_usage_cd,
    a.received_dt,
    a.code_date,
    a.product_age_days,
    SUM(a.tot_stock_hand_retailer_case) AS tot_stock_hand_retailer_case,
    SUM(a.total_stock_value) AS total_stock_value,
    p.DESPATCH_LIMIT_DAYS,
    a.last_date_to_despatch,
    a.days_left_to_despatch,
    a.pk_hash_sk,
    DATEADD(day,-p.DESPATCH_LIMIT_DAYS,a.code_date) AS dispatch_date,
    DATEDIFF(day, a.received_dt, a.code_date) AS rcv2code_days,
    DATEDIFF(day, a.file_created_date, a.code_date) AS rep2code_days,
    DATEDIFF(day, a.file_created_date, DATEADD(day,-p.DESPATCH_LIMIT_DAYS,a.code_date)) AS rep2disp_days,
    
    -- Age bucket
    CASE    
        WHEN DATEDIFF(day,a.file_created_date,a.code_date) BETWEEN 1 AND 30 THEN '0 - 30 Days'
        WHEN DATEDIFF(day,a.file_created_date,a.code_date) BETWEEN 31 AND 90 THEN '31 - 90 Days'
        WHEN DATEDIFF(day,a.file_created_date,a.code_date) BETWEEN 91 AND 120 THEN '90 - 120 Days'
        WHEN DATEDIFF(day,a.file_created_date,a.code_date) BETWEEN 121 AND 180 THEN '120 - 180 Days'
        WHEN DATEDIFF(day,a.file_created_date,a.code_date) > 180 THEN 'Over 180 Days'
        ELSE 'Expired'
    END AS exp_age_days,
    CASE
        WHEN a.code_date <= a.file_created_date THEN 'Past Code'
        WHEN a.file_created_date >= dateadd(day,-p.DESPATCH_LIMIT_DAYS,a.code_date) THEN 'Past DL'
        WHEN ([branch_number] IN ('018','069','088','962','993')) AND DATEDIFF(day,file_created_date,DATEADD(day,-p.DESPATCH_LIMIT_DAYS,a.code_date)) BETWEEN 1 AND 4 THEN 'Work On'
        WHEN ([branch_number] NOT IN ('018','069','088','962','993')) AND DATEDIFF(day,file_created_date,DATEADD(day,-p.DESPATCH_LIMIT_DAYS,a.code_date)) BETWEEN 1 AND 10 THEN 'Work On'
        WHEN ([branch_number] IN ('018','069','088','962','993')) AND DATEDIFF(day,file_created_date,DATEADD(day,-p.DESPATCH_LIMIT_DAYS,a.code_date)) BETWEEN 5 AND 10 THEN 'Needs Work'
        WHEN ([branch_number] NOT IN ('018','069','088','962','993')) AND DATEDIFF(day,file_created_date,DATEADD(day,-p.DESPATCH_LIMIT_DAYS,a.code_date)) BETWEEN 11 AND 20 THEN 'Needs Work'
        WHEN  SUM([tot_stock_hand_retailer_case]) / nullif(((SUM(TotDmd)/[PRODUCT_PACK_QTY])/4),0)*7 >1 THEN 'Over Stock'
        ELSE 'OK'
    END AS exp_age_group,
    -- Product group
    CASE
        WHEN a.branch_number IN ('018','069','088','962','993') THEN 'PER'
        ELSE 'GRO'
    END AS product_group,
    (SUM(ex3.TotDmd)/p.PRODUCT_PACK_QTY) AS "4wkforecast",
    COALESCE((SUM(ex3.TotDmd)/p.PRODUCT_PACK_QTY)/4,0) AS avg4wkforecast,
    SUM(a.tot_stock_hand_retailer_case) / NULLIF(((SUM(ex3.TotDmd)/p.PRODUCT_PACK_QTY)/4),0)*7 AS wkstockcover,
    a.inventory_status_cd,
    a.units_per_outer,
    a.units_per_inner,
    CASE 
        WHEN a.slot_uom = 'E' THEN a.tot_stock_hand_retailer_case * a.units_per_inner
        ELSE a.tot_stock_hand_retailer_case
    END AS qty_slot_uom,
    COALESCE(c.max_shelf_days,0) AS max_shelf_days
FROM {{ source('lh_cdm_invtry', 'fct_inventory_opn') }} a
INNER JOIN {{ source('lh_cdm_cmn', 'dim_product_denorm') }} p
    ON a.product_sk = p.PRODUCT_SK
LEFT JOIN ex3
    ON a.product_sk = ex3.Product_sk
LEFT JOIN {{ source('lh_cdm_cmn','ref_itemcritical_fields') }} c
    ON a.product_sk = c.product_sk
WHERE a.product_sk > 0
  AND a.code_dated_flag = 'Y'
  AND a.code_date > '2000-01-01'
  AND a.file_created_date = (SELECT MAX(file_created_date) FROM {{ source('lh_cdm_invtry','fct_inventory_opn') }})

GROUP BY
    a.date_sk,
    a.branch_sk,
    a.product_sk,
    a.employee_sk,
    a.supplier_sk,
    a.branch_number,
    a.file_created_date,
    a.distribution_center_cd,
    a.warehouse_cd,
    a.stock_controller_cd,
    a.code_dated_flag,
    a.retailer_case_weight,
    a.units_per_retailer_case,
    a.std_cost_per_retail_case,
    a.slot_location_id,
    a.slot_uom,
    a.location_usage_cd,
    a.received_dt,
    a.code_date,
    a.product_age_days,
    p.PRODUCT_PACK_QTY,
    p.DESPATCH_LIMIT_DAYS,
    a.last_date_to_despatch,
    a.days_left_to_despatch,
    a.pk_hash_sk,
    a.inventory_status_cd,
    a.units_per_outer,
    a.units_per_inner,
    a.tot_stock_hand_retailer_case,
    c.max_shelf_days
) z