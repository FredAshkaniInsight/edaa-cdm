SELECT DISTINCT
    a.date_sk AS [Date SK],
    a.greg_date AS [Date],
    a.greg_day_nm AS [Day],
    a.greg_day_abbr_nm AS [Day short],
    a.greg_wk_day_num AS [Week Day No],
    a.greg_wk_start_dt AS [Week Start Date],
    a.greg_wk_end_dt AS [Week End Date],
    a.greg_mth_day_num AS [Month Day No],
    a.greg_mth_wk_num AS [Month Week No],
    a.greg_mth_num AS [Assigned Warehouse],
    a.greg_month_nm AS [Month],
    a.greg_mth_abbr_nm AS [Month short],
    a.greg_mth_start_dt AS [Month Start Date],
    a.greg_mth_end_dt AS [Month End Date],
    a.greg_qtr_num AS [Quarter No],
    a.greg_qtr_nm AS [Quarter],
    a.greg_qtr_start_dt AS [Quarter Start Date],
    a.greg_qtr_end_dt AS [Quarter End Date],
    a.greg_year_day_num AS [Year Day No],
    a.greg_year_wk_num AS [Year Wk No],
    a.greg_year_num AS [Year No],
    a.greg_year_nm AS [Year],
    a.greg_year_start_dt AS [Year Start Date],
    a.greg_year_end_dt AS [Year End Date],
    a.greg_mlst_day_ind AS [Month Last Day Indicator],
    a.greg_qlst_day_ind AS [Quarter Last Day Indicator],
    a.greg_ylst_day_ind AS [Year Last Day Indicator],
    a.prom_date AS [Prom Date],
    a.prom_day_nm AS [Prom Day],
    a.prom_day_abbr_nm AS [Prom Day short],
    a.prom_wk_day_num AS [Prom Week Day No],
    a.prom_wk_start_dt AS [Prom Week Start Date],
    a.prom_wk_end_dt AS [Prom Week End Date],
    a.prom_mth_day_num AS [Prom Month Day No],
    a.prom_mth_wk_num AS [Prom Month Wk No],
    a.prom_mth_num AS [Prom Month No],
    a.prom_month_nm AS [Prom Assigned Warehouse],
    a.prom_mth_abbr_nm AS [Prom Month short],
    a.prom_mth_start_dt AS [Prom Month Start Date],
    a.prom_mth_end_dt AS [Prom Month End Date],
    a.prom_qtr_num AS [Prom Quarter No],
    a.prom_qtr_nm AS [Prom Quarter],
    a.prom_qtr_start_dt AS [Prom Quarter Start Date],
    a.prom_qtr_end_dt AS [Prom Quarter End Date],
    a.prom_year_day_num AS [Prom Year Day No],
    a.prom_year_wk_num AS [Prom Year Week No],
    a.prom_year_num AS [Prom Year No],
    a.prom_year_nm AS [Prom Year],
    a.prom_year_start_dt AS [Prom Year Start Date],
    a.prom_year_end_dt AS [Prom Year End Date],
    a.prom_mlst_day_ind AS [Prom Last Day Indicator],
    a.prom_qlst_day_ind AS [Prom Quarter Last Day Indicator],
    a.prom_ylst_day_ind AS [Prom Year Last Day Indicator],
    a.fisc_date AS [Fiscal Date],
    a.fisc_day_nm AS [Fiscal Day],
    a.fisc_day_abbr_nm AS [Fiscal Day short],
    a.fisc_wk_day_num AS [Fiscal Week Day No],
    CAST(CONVERT(CHAR(8),a.fisc_wk_end_dt,112) AS BIGINT) AS [Fiscal Week End Day No],
    a.fisc_wk_start_dt AS [Fiscal Week Start Date],
    a.fisc_wk_end_dt AS [Fiscal Week End Date],
    a.fisc_mth_day_num AS [Fiscal Month Day No],
    a.fisc_mth_wk_num AS [Fiscal Month Week No],
    a.fisc_mth_num AS [Fiscal Month No],
    a.fisc_month_nm AS [Fiscal Month],
    a.fisc_mth_abbr_nm AS [Fiscal Month short],
    CAST(t3.fiscal_monthend_date_description  AS VARCHAR(MAX)) AS [Fiscal Month End Date Short],
    a.fisc_mth_start_dt AS [Fiscal Month Start Date],
    a.fisc_mth_end_dt AS [Fiscal Month End Date],
    a.fisc_qtr_num AS [Fiscal Quarter No],
    a.fisc_qtr_nm AS [Fiscal Quarter],
    DATEDIFF(day, a.fisc_qtr_start_dt, a.fisc_date) + 1 AS [Fiscal Quarter Day No],
    a.fisc_qtr_start_dt AS [Fiscal Quarter Start Date],
    a.fisc_qtr_end_dt AS [Fiscal Quarter End Date],
    a.fisc_year_day_num AS [Fiscal Year Day No],
    a.fisc_year_wk_num AS [Fiscal Year Week No],
    a.fisc_year_num AS [Fiscal Year No],
    a.fisc_year_nm AS [Fiscal Year],
    CONCAT(a.fisc_year_num, RIGHT('0' + CAST(a.fisc_year_wk_num AS VARCHAR(2)),2)) AS [Fiscal Year Week],
    CONVERT(VARCHAR(4), a.fisc_year_num) + '-M' + RIGHT('00' + CONVERT(VARCHAR(2), a.fisc_mth_num), 2) AS [Fiscal Year Month],
    a.fisc_year_start_dt AS [Fiscal Year Start Date],
    a.fisc_year_end_dt AS [Fiscal Year End Date],
    t2.fisc_wk_end_dt AS [Current Fiscal Week],
    CASE 
        WHEN a.date_sk = CONVERT(CHAR(8), DATEADD(hour, 10, GETUTCDATE()), 112) - 1
             THEN 'Current Date'
        ELSE CONVERT(CHAR(8), a.date_sk)
    END AS [Current Day Indicator],
    a.fisc_mlst_day_ind AS [Fiscal Month Last Day Indicator],
    a.fisc_qlst_day_ind AS [Fiscal Quarter Last Day Indicator],
    a.fisc_ylst_day_ind AS [Fiscal Year Last Day Indicator],
    a.natfin_date AS [Nat Fin Date],
    a.natfin_day_nm AS [Nat Fin Day],
    a.natfin_day_abbr_nm AS [Nat Fin Day short],
    a.natfin_wk_day_num AS [Nat Fin Week Day No],
    a.natfin_wk_start_dt AS [Nat Fin Week Start Date],
    a.natfin_wk_end_dt AS [Nat Fin Week End Date],
    a.natfin_mth_day_num AS [Nat Fin Month Day No],
    a.natfin_mth_wk_num AS [Nat Fin Month Week No],
    a.natfin_mth_num AS [Nat Fin Month No],
    a.natfin_month_nm AS [Nat Fin Month],
    a.natfin_mth_abbr_nm AS [Nat Fin Month short],
    a.natf_mth_start_dt AS [Nat Fin Month Start Date],
    a.natfin_mth_end_dt AS [Nat Fin Month End Date],
    a.natfin_qtr_num AS [Nat Fin Quarter No],
    a.natfin_qtr_nm AS [Nat Fin Quarter],
    a.natf_qtr_start_dt AS [Nat Fin Quarter Start Date],
    a.natfin_qtr_end_dt AS [Nat Fin Quarter End Date],
    a.natf_year_day_num AS [Nat Fin Year Day No],
    a.natfin_year_wk_num AS [Nat Fin Year Week No],
    a.natfin_year_num AS [Nat Fin Year No],
    a.natfin_year_nm AS [Nat Fin Year],
    a.natf_year_start_dt AS [Nat Fin Year Start Date],
    a.natfin_year_end_dt AS [Nat Fin Year End Date],
    a.natf_mlst_day_ind AS [Nat Month Last Day Indicator],
    a.natf_qlst_day_ind AS [Nat Quarter Last Day Indicator],
    a.natf_ylst_day_ind AS [Nat Year Last Day Indicator],
    a.daylight_sav_ind AS [Day Light Saving Indicator],
    a.created_batch_no AS [Created Batch No],
    a.updated_batch_no AS [Updated Batch No],
    a.created_dt AS [Created Date],
    a.updated_dt AS [Updated Date]
FROM {{ source('lh_cdm_cmn', 'dim_date') }} a

LEFT JOIN (
    SELECT 
        b.fisc_year_wk_num,
        b.fisc_wk_end_dt
    FROM {{ source('lh_cdm_cmn', 'dim_date') }} b
    WHERE b.fisc_year_num = (
        SELECT c.fisc_year_num
        FROM {{ source('lh_cdm_cmn', 'dim_date') }} c
        WHERE c.date_sk = CONVERT(CHAR(8), DATEADD(hour, 10, GETUTCDATE()), 112)
    )
    GROUP BY b.fisc_year_wk_num, b.fisc_wk_end_dt
) t2
ON a.fisc_year_wk_num = t2.fisc_year_wk_num

LEFT JOIN (
    SELECT 
        CASE 
            WHEN d.fisc_mth_end_dt = maxend.fisc_mth_end_dt THEN 'Latest Month End Date'
            ELSE CONVERT(VARCHAR(10), d.fisc_mth_end_dt, 103)
        END AS fiscal_monthend_date_description,
        d.fisc_mth_end_dt
    FROM {{ source('lh_cdm_cmn', 'dim_date') }} d
    LEFT JOIN (
        SELECT MAX(c.fisc_mth_end_dt) AS fisc_mth_end_dt
        FROM {{ source('lh_cdm_cmn', 'dim_date') }} c
        WHERE c.fisc_mth_end_dt <= GETDATE()
    ) maxend
        ON d.fisc_mth_end_dt = maxend.fisc_mth_end_dt
) t3
ON a.fisc_mth_end_dt = t3.fisc_mth_end_dt 
WHERE a.fisc_year_num >= 2019
