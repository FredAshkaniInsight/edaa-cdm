WITH DateExpanded AS (
    SELECT 
        Location,
        CONVERT(DATE, dd.[Fiscal_Date]) as  Date,
        Type,
        Monday,
        Tuesday,
        Wednesday,
        Thursday,
        Friday,
        Saturday,
        Sunday
    FROM 
        (SELECT 
            Location, 
            Type, 
            StartDate, 
            COALESCE(EndDate, '9999-12-31') AS EndDate,
            Monday, 
            Tuesday, 
            Wednesday, 
            Thursday, 
            Friday, 
            Saturday, 
            Sunday
         FROM {{ source('lh_cdm_dmplan', 'ref_dcinboundcapacities') }}
    ) AS a
  
    INNER JOIN {{ ref('dim_date') }} dd 
    ON dd.[Fiscal_Date] 
        BETWEEN a.StartDate AND ISNULL(a.EndDate, '9999-12-31')
	-- WHERE Location = '017'
),
Capacities AS (
    SELECT
        Location,
        Date,
        Type,
        CASE 
            WHEN DATEPART(WEEKDAY, Date) = 2 THEN Monday
            WHEN DATEPART(WEEKDAY, Date) = 3 THEN Tuesday
            WHEN DATEPART(WEEKDAY, Date) = 4 THEN Wednesday
            WHEN DATEPART(WEEKDAY, Date) = 5 THEN Thursday
            WHEN DATEPART(WEEKDAY, Date) = 6 THEN Friday
            WHEN DATEPART(WEEKDAY, Date) = 7 THEN Saturday
            WHEN DATEPART(WEEKDAY, Date) = 1 THEN Sunday
        END AS DayCapacity,
        ROW_NUMBER() OVER (PARTITION BY Location, Date ORDER BY Type DESC) AS rn
    FROM DateExpanded
),
FallbackCapacities AS (
    SELECT
        Location,
        Date,
        Type,
        CASE 
            WHEN DATEPART(WEEKDAY, Date) = 2 THEN Monday
            WHEN DATEPART(WEEKDAY, Date) = 3 THEN Tuesday
            WHEN DATEPART(WEEKDAY, Date) = 4 THEN Wednesday
            WHEN DATEPART(WEEKDAY, Date) = 5 THEN Thursday
            WHEN DATEPART(WEEKDAY, Date) = 6 THEN Friday
            WHEN DATEPART(WEEKDAY, Date) = 7 THEN Saturday
            WHEN DATEPART(WEEKDAY, Date) = 1 THEN Sunday
        END AS DayCapacity
    FROM DateExpanded
    WHERE Type = 'DEFAULT'
)

SELECT
    CASE 
        WHEN y.LOCATION_SK IS null
            THEN -1 
            ELSE y.LOCATION_SK 
    END                                                             AS LOCATION_SK,
    CAST(CONVERT(VARCHAR, b.Date, 112) AS INTEGER)                  AS DATE_SK,
    b.Location,
    b.[Date],
    CASE DATEPART(WEEKDAY, b.Date)
        WHEN 2 THEN CAST('Monday'       AS varchar(10))
        WHEN 3 THEN CAST('Tuesday'      AS varchar(10))
        WHEN 4 THEN CAST('Wednesday'    AS varchar(10))
        WHEN 5 THEN CAST('Thursday'     AS varchar(10))
        WHEN 6 THEN CAST('Friday'       AS varchar(10))
        WHEN 7 THEN CAST('Saturday'     AS varchar(10))
        WHEN 1 THEN CAST('Sunday'       AS varchar(10))
    END                                                             AS Day_Of_Week,
    b.Type                                                          AS Type,       
    b.DayCapacity                                                   AS CAPACITY_Active,
    COALESCE(c.DayCapacity, b.DayCapacity)                          AS CAPACITY_Fallback
FROM Capacities AS b
LEFT JOIN FallbackCapacities AS c
    ON b.Location = c.Location 
    AND b.[Date] = c.[Date]
LEFT JOIN {{ source('lh_cdm_cmn', 'dim_location') }} AS y
    ON FORMAT(CAST(b.Location AS INTEGER), '000')  = y.BRANCH_NUM
    --ON b.Location  = y.BRANCH_NUM
    AND y.SOURCE_SYSTEM_CD = 1
    AND y.ACTIVE_FLAG = 'Y'
WHERE b.rn = 1;
