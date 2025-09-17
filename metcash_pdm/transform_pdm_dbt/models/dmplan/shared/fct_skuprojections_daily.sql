WITH d AS (
    SELECT 
        b.Location_sk                                                                           AS Location_sk,
        b.Product_sk                                                                            AS Product_sk,
        b.Source_SK                                                                             AS Source_SK,
        b.Item                                                                                  AS ITEM,
        b.Loc                                                                                   AS LOC,
        b.Source                                                                                AS Source,
        b.StartDate                                                                             AS StartDate,
        b.Dur                                                                                   AS Dur,
        b.ProcessDate                                                                           AS ProcessDate,
        CAST(ROUND(b.TotDmd,            2) AS DECIMAL(18,2))                                    AS TotDmd,
        CAST(ROUND(b.IgnoreDmd,         2) AS DECIMAL(18,2))                                    AS IgnoreDmd,
        CAST(ROUND(b.NonFcstCustOrders, 2) AS DECIMAL(18,2))                                    AS NonFcstCustOrders,
        CAST(ROUND(b.FcstCustOrders,    2) AS DECIMAL(18,2))                                    AS FcstCustOrders,
        CAST(ROUND(b.AdjAllocTotFcst,   2) AS DECIMAL(18,2))                                    AS AdjAllocTotFcst,
        CAST(ROUND(b.CommitIntransOut,  2) AS DECIMAL(18,2))                                    AS CommitIntransOut,
        CAST(ROUND(b.TotShip,           2) AS DECIMAL(18,2))                                    AS TotShip,
        CAST(ROUND(b.SOQ,               2) AS DECIMAL(18,2))                                    AS SOQ,
        CAST(ROUND(b.OrderPointProjOH,  2) AS DECIMAL(18,2))                                    AS OrderPointProjOH,
        CAST(ROUND(b.OrderPointSSQty,   2) AS DECIMAL(18,2))                                    AS OrderPointSSQty,
        b.OrderPointDate                                                                        AS OrderPointDate,
        b.OrderUptoLevelDate                                                                    AS OrderUptoLevelDate,   
        CAST(ROUND(b.OrderUptoLevelProjOH,2) AS DECIMAL(18,2))                                  AS OrderUptoLevelProjOH,
        CAST(ROUND(b.OrderUptoLevelSSQty, 2) AS DECIMAL(18,2))                                  AS OrderUptoLevelSSQty,
        CAST(ROUND(b.TotSupply,         2) AS DECIMAL(18,2))                                    AS TotSupply,
        CAST(ROUND(b.SchedRcpts,        2) AS DECIMAL(18,2))                                    AS SchedRcpts,
        CAST(ROUND(b.ActualIntransIn,   2) AS DECIMAL(18,2))                                    AS ActualIntransIn,
        CAST(ROUND(b.CommitIntransIn,   2) AS DECIMAL(18,2))                                    AS CommitIntransIn,
        CAST(ROUND(b.PlanArriv,         2) AS DECIMAL(18,2))                                    AS PlanArriv,
        CAST(ROUND(b.StatSS,            2) AS DECIMAL(18,2))                                    AS StatSS,
        CAST(ROUND(b.PresentationQty,   2) AS DECIMAL(18,2))                                    AS PresentationQty,
        CAST(ROUND(b.DisplayQty,        2) AS DECIMAL(18,2))                                    AS DisplayQty,
        CAST(ROUND(b.IncMinCovDur,      2) AS DECIMAL(18,2))                                    AS IncMinCovDur,
        CAST(ROUND(b.SS,                2) AS DECIMAL(18,2))                                    AS SS,
        CAST(ROUND(b.ProjAvail,         2) AS DECIMAL(18,2))                                    AS ProjAvail,
        b.CovDur                                                                                AS CovDur,
        CAST(ROUND(b.ProjOH,            2) AS DECIMAL(18,2))                                    AS ProjOH,
        CAST(ROUND(b.UnUseOH,           2) AS DECIMAL(18,2))                                    AS UnUseOH,
        CAST(ROUND(b.ExpOH,             2) AS DECIMAL(18,2))                                    AS ExpOH,

        DATEDIFF(DAY,  CONVERT(DATE, CONVERT(VARCHAR(8), b.ProcessDate)),
                    CONVERT(DATE, CONVERT(VARCHAR(8), b.StartDate)))                            AS Effective_In_Days,
        DATEDIFF(WEEK, CONVERT(DATE, CONVERT(VARCHAR(8), b.ProcessDate)),
                    CONVERT(DATE, CONVERT(VARCHAR(8), b.StartDate))) + 1                        AS Effective_In_Weeks,

        -- dim_product_v 
        pv.[Item Id]                                                                            AS [Item ID],
        pv.PRODUCT_DESCRIPTION                                                                  AS [Item Desc],
        pv.Branch_Number                                                                        AS [Warehouse ID],
        pv.[Retail Pack Size]                                                                   AS [Retail Pack Size],
        pv.ITEM_MASTER_PACK                                                                     AS [Purch Item Pack Size],
        pv.[Supplier Ti]                                                                        AS [Cartons Per Layer],
        pv.[Supplier Hi]                                                                        AS [Supplier HI],
        pv.Units_Per_Pallet                                                                     AS [Units per Pallet],
        pv.[Market Cost Per Retailer Case]                                                      AS MARKET_COST_PER_RETAILER_CASE,
        pv.[Standard Cost Per Retailer Case]                                                    AS STANDARD_COST_PER_RETAILER_CASE,
        pv.Units_Per_Outer                                                                      AS Units_Per_Outer,
        pv.Units_Per_Layer                                                                      AS Units_Per_Layer,
        ROUND(pv.[Market Cost Per Retailer Case] / NULLIF(pv.[Retail Pack Size], 0), 2)         AS Unit_Cost,


        -- derived: sell units / layers / pallets using pv.* pack sizes
        ROUND(b.SOQ       / NULLIF(pv.Units_Per_Outer,  0), 2)                                  AS SOQ_Sell_Units,
        ROUND(b.ProjOH    / NULLIF(pv.Units_Per_Outer,  0), 2)                                  AS ProjOH_Sell_Units,
        ROUND(b.PlanArriv / NULLIF(pv.Units_Per_Outer,  0), 2)                                  AS PlanArriv_Sell_Units,
        ROUND(b.SchedRcpts/ NULLIF(pv.Units_Per_Outer,  0), 2)                                  AS SchedRcpts_Sell_Units,
        ROUND(b.TotSupply / NULLIF(pv.Units_Per_Outer,  0), 2)                                  AS TotSupply_Sell_Units,

        ROUND(b.SOQ       / NULLIF(pv.Units_Per_Layer,  0), 2)                                  AS SOQ_Layers,

        CEILING(b.SOQ       / NULLIF(pv.Units_Per_Pallet, 0))                                   AS SOQ_Pallets,
        CEILING(b.ProjOH    / NULLIF(pv.Units_Per_Pallet, 0))                                   AS ProjOH_Pallets,
        CEILING(b.PlanArriv / NULLIF(pv.Units_Per_Pallet, 0))                                   AS PlanArriv_Pallets,
        CEILING(b.SchedRcpts/ NULLIF(pv.Units_Per_Pallet, 0))                                   AS SchedRcpts_Pallets,
        CEILING(b.TotSupply / NULLIF(pv.Units_Per_Pallet, 0))                                   AS TotSupply_Pallets,
        
        b.CreatedDt                                                                             AS CreatedDt,
        b.UpdatedDt                                                                             AS UpdatedDt

    
    FROM {{ source('lh_cdm_dmplan', 'fct_skuprojections_daily')}} b
    LEFT JOIN {{ ref('dim_product_v')}} pv
        ON b.[Product_sk] = pv.[Product_sk]
)
SELECT

    d.*,
    -- derived: dollars using pv.Unit_Cost
    ROUND(d.SOQ            * d.Unit_Cost, 1)                                               AS SOQ_$$,
    ROUND(d.ProjOH         * d.Unit_Cost, 1)                                               AS ProjOH_$$,
    ROUND(d.PresentationQty* d.Unit_Cost, 1)                                               AS PresentationQty_$$,
    ROUND(d.SS             * d.Unit_Cost, 1)                                               AS SS_$$,
    ROUND(d.DisplayQty     * d.Unit_Cost, 1)                                               AS DisplayQty_$$,
    ROUND(d.IgnoreDmd      * d.Unit_Cost, 1)                                               AS IgnoreDmd_$$,
    ROUND(d.UnUseOH        * d.Unit_Cost, 1)                                               AS UnUseOH_$$,
    ROUND(d.ExpOH          * d.Unit_Cost, 1)                                               AS ExpOH_$$,
    ROUND(d.PlanArriv      * d.Unit_Cost, 1)                                               AS PlanArriv_$$,
    ROUND(d.SchedRcpts     * d.Unit_Cost, 1)                                               AS SchedRcpts_$$,
    ROUND(d.TotSupply      * d.Unit_Cost, 1)                                               AS TotSupply_$$,
    ROUND(d.TotDmd         * d.Unit_Cost, 1)                                               AS TotDmd_$$

FROM d