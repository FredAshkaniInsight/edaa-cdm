{{
    config(
        materialized='view'
    )
}}

SELECT DISTINCT
     [DATE_SK]                                                                    AS DATE_SK,
     [Fiscal Week End Date]                                                       AS Fiscal_WeekEnd_Date,
     [Fiscal Week End Day No]                                                     AS Fiscal_WeekEnd_Date_Num,
     [Fiscal Week Start Date]                                                     AS Fiscal_WeekStart_Date,
     CAST(Convert(char(8),[Fiscal Week Start Date],112) AS BIGINT)                AS Fiscal_WeekStart_Date_Num,
     [Fiscal Week Day No]                                                         AS Fiscal_Week_Day_Num,
     [Fiscal Month Week No]                                                       AS Fiscal_Month_Week_Num,
     [Fiscal Month Day No]                                                        AS Fiscal_Month_Day_Num,
     [Fiscal Month No]                                                            AS Fiscal_Month_Num,
     [Fiscal Month short]                                                         AS Fiscal_Month_ABBR_Name,
     [Fiscal Quarter]                                                             AS Fiscal_Quarter_Num,
     [Fiscal Quarter Day No]                                                      AS Fiscal_Quarter_Day_Num,
     [Fiscal Year Week No]                                                        AS Fiscal_Year_Week_Num,
     [Fiscal Year No]                                                             AS Fiscal_Year_Num,
     [Fiscal Year Day No]                                                         AS Fiscal_Year_Day_Num,
     [Fiscal Month]                                                               AS Fiscal_Month_Name,
     [Fiscal Date]                                                                AS Fiscal_Date,
     [Fiscal Day short]                                                           AS Fiscal_Day,
     [Fiscal Month End Date]                                                      AS Fiscal_MonthEnd_Date,
     [Fiscal Month End Date Short]                                                AS Fiscal_MonthEnd_Date_Description,
     [Fiscal Year Week]                                                           AS Fiscal_Year_Week,
     [Fiscal Year Month]                                                          AS Fiscal_Year_Month,
     [Current Fiscal Week]                                                        AS CFWeek,
     [Date]                                                                       AS GREG_DATE,
     [Day]                                                                        AS GREG_DAY_NM,
     [Day short]                                                                  AS GREG_DAY_ABBR_NM,
     [Month]                                                                      AS GREG_MONTH_NM,
     [Month short]                                                                AS GREG_MTH_ABBR_NM,
     [Month Day No]                                                               AS GREG_MTH_DAY_NUM,
     [Month End Date]                                                             AS GREG_MTH_END_DT,
     [Assigned Warehouse]                                                         AS GREG_MTH_NUM,
     [Month Start Date]                                                           AS GREG_MTH_START_DT,
     [Month Week No]                                                              AS GREG_MTH_WK_NUM,
     [Week Day No]                                                                AS GREG_WK_DAY_NUM,
     [Week End Date]                                                              AS GREG_WK_END_DT,
     [Week Start Date]                                                            AS GREG_WK_START_DT,
     [Year Day No]                                                                AS GREG_YEAR_DAY_NUM,
     [Year End Date]                                                              AS GREG_YEAR_END_DT,
     [Year]                                                                       AS GREG_YEAR_NM,
     [Year No]                                                                    AS GREG_YEAR_NUM,
     [Current Day Indicator]                                                      AS CurrentDay_Flag

FROM
    {{ source('lh_cdm_cmn', 'dim_date') }} dd
WHERE dd.[Fiscal Year No] >= '2019'
