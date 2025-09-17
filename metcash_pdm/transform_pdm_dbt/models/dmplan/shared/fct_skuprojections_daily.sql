WITH d AS (
    SELECT 
        b.location_sk                                                                           AS Location_sk,
        b.product_sk                                                                            AS Product_sk,
        b.source_sk                                                                             AS Source_SK,
        b.item                                                                                  AS ITEM,
        b.loc                                                                                   AS LOC,
        b.source                                                                                AS Source,
        b.startdate                                                                             AS StartDate,
        b.dur                                                                                   AS Dur,
        b.processdate                                                                           AS ProcessDate,
        CAST(ROUND(b.totdmd,            2) AS DECIMAL(18,2))                                    AS TotDmd,
        CAST(ROUND(b.ignoredmd,         2) AS DECIMAL(18,2))                                    AS IgnoreDmd,
        CAST(ROUND(b.nonfcstcustorders, 2) AS DECIMAL(18,2))                                    AS NonFcstCustOrders,
        CAST(ROUND(b.fcstcustorders,    2) AS DECIMAL(18,2))                                    AS FcstCustOrders,
        CAST(ROUND(b.adjalloctotfcst,   2) AS DECIMAL(18,2))                                    AS AdjAllocTotFcst,
        CAST(ROUND(b.commitintransout,  2) AS DECIMAL(18,2))                                    AS CommitIntransOut,
        CAST(ROUND(b.totship,           2) AS DECIMAL(18,2))                                    AS TotShip,
        CAST(ROUND(b.soq,               2) AS DECIMAL(18,2))                                    AS SOQ,
        CAST(ROUND(b.orderpointprojoh,  2) AS DECIMAL(18,2))                                    AS OrderPointProjOH,
        CAST(ROUND(b.orderpointssqty,   2) AS DECIMAL(18,2))                                    AS OrderPointSSQty,
        b.orderpointdate                                                                        AS OrderPointDate,
        b.orderuptoleveldate                                                                    AS OrderUptoLevelDate,   
        CAST(ROUND(b.orderuptolevelprojoh,2) AS DECIMAL(18,2))                                  AS OrderUptoLevelProjOH,
        CAST(ROUND(b.orderuptolevelssqty, 2) AS DECIMAL(18,2))                                  AS OrderUptoLevelSSQty,
        CAST(ROUND(b.totsupply,         2) AS DECIMAL(18,2))                                    AS TotSupply,
        CAST(ROUND(b.schedrcpts,        2) AS DECIMAL(18,2))                                    AS SchedRcpts,
        CAST(ROUND(b.actualintransin,   2) AS DECIMAL(18,2))                                    AS ActualIntransIn,
        CAST(ROUND(b.commitintransin,   2) AS DECIMAL(18,2))                                    AS CommitIntransIn,
        CAST(ROUND(b.planarriv,         2) AS DECIMAL(18,2))                                    AS PlanArriv,
        CAST(ROUND(b.statss,            2) AS DECIMAL(18,2))                                    AS StatSS,
        CAST(ROUND(b.presentationqty,   2) AS DECIMAL(18,2))                                    AS PresentationQty,
        CAST(ROUND(b.displayqty,        2) AS DECIMAL(18,2))                                    AS DisplayQty,
        CAST(ROUND(b.incmincovdur,      2) AS DECIMAL(18,2))                                    AS IncMinCovDur,
        CAST(ROUND(b.ss,                2) AS DECIMAL(18,2))                                    AS SS,
        CAST(ROUND(b.projavail,         2) AS DECIMAL(18,2))                                    AS ProjAvail,
        b.covdur                                                                                AS CovDur,
        CAST(ROUND(b.projoh,            2) AS DECIMAL(18,2))                                    AS ProjOH,
        CAST(ROUND(b.unuseoh,           2) AS DECIMAL(18,2))                                    AS UnUseOH,
        CAST(ROUND(b.expoh,             2) AS DECIMAL(18,2))                                    AS ExpOH,

        DATEDIFF(DAY,  CONVERT(DATE, CONVERT(VARCHAR(8), b.processdate)),
                    CONVERT(DATE, CONVERT(VARCHAR(8), b.startdate)))                            AS Effective_In_Days,
        DATEDIFF(WEEK, CONVERT(DATE, CONVERT(VARCHAR(8), b.processdate)),
                    CONVERT(DATE, CONVERT(VARCHAR(8), b.startdate))) + 1                        AS Effective_In_Weeks,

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
        ROUND(b.soq       / NULLIF(pv.Units_Per_Outer,  0), 2)                                  AS SOQ_Sell_Units,
        ROUND(b.projoh    / NULLIF(pv.Units_Per_Outer,  0), 2)                                  AS ProjOH_Sell_Units,
        ROUND(b.planarriv / NULLIF(pv.Units_Per_Outer,  0), 2)                                  AS PlanArriv_Sell_Units,
        ROUND(b.schedrcpts/ NULLIF(pv.Units_Per_Outer,  0), 2)                                  AS SchedRcpts_Sell_Units,
        ROUND(b.totsupply / NULLIF(pv.Units_Per_Outer,  0), 2)                                  AS TotSupply_Sell_Units,

        ROUND(b.soq       / NULLIF(pv.Units_Per_Layer,  0), 2)                                  AS SOQ_Layers,

        CEILING(b.soq       / NULLIF(pv.Units_Per_Pallet, 0))                                   AS SOQ_Pallets,
        CEILING(b.projoh    / NULLIF(pv.Units_Per_Pallet, 0))                                   AS ProjOH_Pallets,
        CEILING(b.planarriv / NULLIF(pv.Units_Per_Pallet, 0))                                   AS PlanArriv_Pallets,
        CEILING(b.schedrcpts/ NULLIF(pv.Units_Per_Pallet, 0))                                   AS SchedRcpts_Pallets,
        CEILING(b.totsupply / NULLIF(pv.Units_Per_Pallet, 0))                                   AS TotSupply_Pallets,
        
        b.createddt                                                                             AS CreatedDt,
        b.updateddt                                                                             AS UpdatedDt

    
    FROM {{ source('lh_cdm_dmplan', 'fct_skuprojections_daily')}} b
    LEFT JOIN {{ ref('dim_product_v')}} pv
        ON b.[product_sk] = pv.[Product_sk]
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