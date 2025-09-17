{{
    config(
        materialized='view'
    )
}}
SELECT
    prod.*,
    COALESCE(pf.portfolio,'Unknown') AS Portfolio,
    COALESCE(tm.team, 'Unknown') AS Team,
    COALESCE(tm.buyername,'Unknown') AS BuyerName,
    COALESCE(tm.manager, 'Unknown') AS Manager
FROM
(
    SELECT 
        l1.PROD_EIM_LINK,
        l1.Product_sk,
        l1.[Item Id],
        l1.PRODUCT_DESCRIPTION,
        l1.Active_Flag,
        l1.Private_Label_Code,
        l1.Private_Label_Description,
        l1.MSC_Sub_Commodity_Code,
        l1.MSC_Sub_Commodity_Name,
        l1.MSC_Commodity_Code,
        l1.MSC_Commodity_Name,
        l1.MSC_Category_Code,
        l1.MSC_Category_Name,
        l1.MSC_Section_Code,
        l1.MSC_Section_Name,
        l1.Sub_Range_Code,
        l1.Sub_Range_Name,
        l1.Primary_Supplier_Code,
        l1.Primary_Supplier_Name,
        l1.Pay_To_Supplier_Code,
        l1.Tobacco_Flag,
        l1.Corporate_Brand_Type,
        l1.PrivateLabel_PDM,
        l1.PrivateLabel_PDM_Code,
        l1.Category_Manager,
        l1.Segment_Head_of_Trade,
        l1.Segment_Trading_Manager,
        l1.Head_of_Trade,
        l1.Trading_Manager,
        l1.Product_Status_Flg,
        l1.[OSC Code],
        l1.[Dispatch Limit],
        l1.[Best Before Days],
        l1.[Item Id_Description],
        l1.[Market Cost Per Retailer Case],
        l1.[Standard Cost Per Retailer Case],
        l1.NDC_ITEM_FLAG,
        l1.[Cons Unit Per Trade Unit],
        l1.STATE_CATEGORY_MANAGER_CD,
        l1.STATE_CATEGORY_MANAGER_NM,
        l1.[Retail Pack Size],
        l1.[Catch Weight Item Flag],
        l1.[Cartons Per Layer],
        l1.[Cartons Per Layer] AS [Supplier Ti],
        l1.[Supplier Hi],
        l1.Units_Per_Outer,
        l1.Units_Per_Layer,
        l1.Units_Per_Pallet,
        l1.Unit_Cost,
        l1.BUYER_NUMBER,
        l1.WAREHOUSE_AREA_ID,
        l1.ITEM_PACK,
        l1.ITEM_MASTER_PACK,
        l1.WAREHOUSE,
        l1.SOH_CASE_QTY,
        l1.SOH,
        l1.State_Category_Manager_Code_Name,
        CAST(l1.Portfolio_key AS BIGINT) AS Portfolio_key,
        CAST(l1.LocChamberCapacity_key AS BIGINT) AS LocChamberCapacity_key,
        l1.Pillar_State_Code,
        l1.Branch_Number,
        l1.Business_Pillar_Code,
        CONCAT(TRIM(l1.Branch_Number), TRIM(l1.BUYER_NUMBER), TRIM(l1.Pillar_State_Code)) AS Team_key
    FROM
    (
        SELECT 
            (d_prod.[product_cd] + '-' + d_prod.[brch_num])                                                                 AS PROD_EIM_LINK,
            d_prod.item_sk                                                                                                  AS Product_sk,
            d_prod.product_cd                                                                                               AS [Item Id],
            -- denorm                       
            d_prod_denorm.product_desc                                                                                      AS PRODUCT_DESCRIPTION,
            d_prod_denorm.active_flag                                                                                       AS Active_Flag,
            d_prod_denorm.item_type_cd                                                                                      AS Product_Type_Code,
            d_prod_denorm.item_type_desc                                                                                    AS Product_Type_Description,
            d_prod_denorm.corporate_brand_cd                                                                                AS Private_Label_Code,
            d_prod_denorm.corporate_brand_dsc                                                                               AS Private_Label_Description,
            d_prod_denorm.msc_sub_comm_cd                                                                                   AS MSC_Sub_Commodity_Code,
            d_prod_denorm.msc_sub_comm_nm                                                                                   AS MSC_Sub_Commodity_Name,
            d_prod_denorm.msc_commodity_cd                                                                                  AS MSC_Commodity_Code,
            d_prod_denorm.msc_commodity_nm                                                                                  AS MSC_Commodity_Name,
            d_prod_denorm.msc_category_cd                                                                                   AS MSC_Category_Code,
            d_prod_denorm.msc_category_nm                                                                                   AS MSC_Category_Name,
            d_prod_denorm.msc_section_cd                                                                                    AS MSC_Section_Code,
            d_prod_denorm.msc_section_nm                                                                                    AS MSC_Section_Name,
            d_prod_denorm.msc_dept_cd_orig                                                                                  AS MSC_Dept_Code,
            d_prod_denorm.msc_dept_nm_orig                                                                                  AS MSC_Dept_Name,
            d_prod_denorm.sub_range_cd                                                                                      AS Sub_Range_Code,
            d_prod_denorm.sub_range_nm                                                                                      AS Sub_Range_Name,
            d_prod_denorm.tobacco_flag                                                                                      AS Tobacco_Flag,
            d_prod_denorm.liquor_flag                                                                                       AS Liquor_Flag,
            d_prod_denorm.mso_brand                                                                                         AS Corporate_MSO_Brand,
            d_prod_denorm.corporate_brand_type                                                                              AS Corporate_Brand_Type,
            d_prod_denorm.private_label_type                                                                                AS PrivateLabel_Type,
            d_prod_denorm.category_manager                                                                                  AS Category_Manager_Name,
            d_prod_denorm.private_label_gm                                                                                  AS PrivateLabel_GM,
            d_prod_denorm.private_label_pdm                                                                                 AS PrivateLabel_PDM,
            d_prod_denorm.pdm_code                                                                                          AS PrivateLabel_PDM_Code,
            d_prod_denorm.category_manager_code01                                                                           AS Category_Manager,
            d_prod_denorm.segment_gm01                                                                                      AS Segment_Head_of_Trade,
            d_prod_denorm.segment_hom01                                                                                     AS Segment_Trading_Manager,
            d_prod_denorm.general_manager_nm01                                                                              AS Head_of_Trade,
            d_prod_denorm.hom_nm01                                                                                          AS Trading_Manager,
            d_prod_denorm.fresh_flag                                                                                        AS Fresh_Flag,
            d_prod_denorm.bus_pillar_cd                                                                                     AS Business_Pillar_Code,
            d_prod_denorm.pillar_state_cd                                                                                   AS Pillar_State_Code,
            d_prod_denorm.product_pack_qty                                                                                  AS Product_Pack_Qty,
            -- product                      
            d_prod.brch_num                                                                                                 AS Branch_Number,
            -- denorm                       
            d_prod_denorm.product_status_flg                                                                                AS Product_Status_Flg,
            d_prod_denorm.product_grade                                                                                     AS Product_Grade,
            -- product                      
            d_prod.stocked_item_ind                                                                                         AS [Distribution Method],
            d_prod.order_split_category_cd                                                                                  AS [Split Category Flag],
            d_prod.max_order_qty                                                                                            AS [Max Order Qty],
            d_prod.mb_grade_cd                                                                                              AS [Mb Grade Code],
            d_prod.imported_flag_ind                                                                                        AS [Imported Flag Indicator],
            d_prod.product_status_national_cd                                                                               AS [Item Status],
            d_prod.product_status_branch_cd                                                                                 AS [Product Status Branch Code],
            d_prod.product_pack_qty                                                                                         AS [Retail Pack Size],
            -- denorm                       
            d_prod_denorm.catch_weight_ind                                                                                  AS [Catch Weight Item Flag],
            d_prod_denorm.random_weight_ind                                                                                 AS [Random Weight Item Flag],
            d_prod_denorm.cds_item_ind                                                                                      AS [CDS Item Flag],
            -- product                      
            d_prod.order_split_category_cd                                                                                  AS [OSC Code],
            d_prod.contract_bottler_flg                                                                                     AS Contract_Bottler_Flag,
            d_prod.supplier_cds_levy_amt                                                                                    AS [CDS Levy Dollars Per Unit Currency],
            d_prod.primary_supp_cd                                                                                          AS Primary_Supplier_Code,
            d_prod.primary_supp_nm                                                                                          AS Primary_Supplier_Name,
            d_prod.pay_to_supp_cd                                                                                           AS Pay_To_Supplier_Code,
            d_prod.supplier_ti                                                                                              AS [Cartons Per Layer],
            d_prod.supplier_hi                                                                                              AS [Supplier Hi],
            d_prod.deletion_date                                                                                            AS [Deletion Date],
            d_prod.despatch_limit_days                                                                                      AS [Dispatch Limit],
            d_prod.receiving_limit_days                                                                                     AS [Best Before Days],
            d_prod.temporary_product_code                                                                                   AS Temporary_Item_Id,
            d_prod.temporary_product_flag                                                                                   AS Temporary_Product_Flg,
            CONCAT(d_prod.[sub_range_cd], ' - ', d_prod.[sub_range_nm])                                                     AS [Sub_Range_Code_Description],
            CONCAT(d_prod.[product_cd], ' - ', d_prod.[product_desc])                                                       AS [Item Id_Description],
            d_prod.market_cost_per_retailer_case                                                                            AS [Market Cost Per Retailer Case],
            d_prod.standard_cost_per_retailer_case                                                                          AS [Standard Cost Per Retailer Case],
            NULL                                                                                                            AS [Item Brand ID], -- NULL in dim_item
            d_prod.brand_nm                                                                                                 AS [Item Brand],
            d_prod.customs_excise_cd                                                                                        AS [Customs Excise],
            d_prod.under_bond_ind                                                                                           AS [Under Bond],
            d_prod.wet_applicable_ind                                                                                       AS WET,
            d_prod.gst_applicable_ind                                                                                       AS GST,
            d_prod_denorm.prod_mat_cd                                                                                       AS PROD_MAT_CD,
            d_prod_denorm.prod_mat_nm                                                                                       AS [Product Material Code],
            d_prod.[consumer_unit_qty]                                                                                      AS [Cons Unit Per Trade Unit],
            d_mang.product_manager_cd                                                                                       AS STATE_CATEGORY_MANAGER_CD,
            d_mang.product_manager_nm                                                                                       AS STATE_CATEGORY_MANAGER_NM,
            (d_prod.[product_pack_qty] * COALESCE(k48.item_master_pack,1))                                                  AS Units_Per_Outer,
            (d_prod.[product_pack_qty] * COALESCE(k48.item_master_pack,1) * d_prod.[supplier_ti])                           AS Units_Per_Layer,
            (d_prod.[product_pack_qty] * COALESCE(k48.item_master_pack,1) * d_prod.[supplier_ti] * d_prod.[supplier_hi])    AS Units_Per_Pallet,
            ROUND(d_prod.[market_cost_per_retailer_case] / NULLIF(d_prod.[product_pack_qty], 0), 2)                         AS Unit_Cost,
            k48.ndc_item_flag                                                                                               AS NDC_ITEM_FLAG,
            k48.buyer_number                                                                                                AS BUYER_NUMBER,
            k48.warehouse_area_id                                                                                           AS WAREHOUSE_AREA_ID,
            k48.item_pack                                                                                                   AS ITEM_PACK,
            k48.item_master_pack                                                                                            AS ITEM_MASTER_PACK,
            k48.warehouse                                                                                                   AS WAREHOUSE,
            k48.soh_case_qty                                                                                                AS SOH_CASE_QTY,
            k48.soh_unit_qty                                                                                                AS SOH,
            CASE  
                WHEN d_prod_denorm.msc_category_cd IN ('-','-1','-2') THEN -1 
                WHEN d_prod_denorm.msc_section_cd IN ('-','-1','-2') THEN -1  
                ELSE CONCAT(d_prod_denorm.msc_section_cd,d_prod_denorm.msc_category_cd) 
            END                                                                                                             AS Portfolio_key,
            CASE  
                WHEN d_prod_denorm.msc_category_cd IN ('-','-1','-2') THEN -1 
                WHEN d_prod_denorm.msc_section_cd IN ('-','-1','-2') THEN -1  
                ELSE CONCAT(d_prod.[brch_num],d_prod_denorm.msc_section_cd,d_prod_denorm.msc_category_cd) 
            END                                                                                                             AS LocChamberCapacity_key,
            CONCAT(d_mang.product_manager_cd,' - ',d_mang.product_manager_nm) AS [State_Category_Manager_Code_Name],
            ROW_NUMBER() OVER (PARTITION BY d_prod.[product_cd], d_prod.[brch_num] ORDER BY d_prod.created_dt DESC)         AS row_chk
        FROM 
            {{ source('lh_cdm_cmn', 'dim_item') }} d_prod
            INNER JOIN {{ source('lh_cdm_cmn', 'dim_product_denorm') }} d_prod_denorm
                ON d_prod.item_sk = d_prod_denorm.product_sk
            LEFT JOIN {{ source('lh_cdm_dmplan', 'dim_product_manager') }} d_mang -- needs changing, temp fix to build PRODUCT_MANAGER into dmplan as not in cdm_cmn at the moment
                ON d_prod.state_category_manager_sk = d_mang.product_manager_sk
            LEFT JOIN {{ source('lh_cdm_cmn', 'ref_itemcritical_fields') }} k48
                ON d_prod.item_sk = k48.product_sk
        WHERE 
            d_prod.[brch_num] NOT IN ('S01','S02')
            AND d_prod_denorm.[bus_pillar_cd] IN ('IGA','CCC','CSD','ALM')
    ) l1
) prod
LEFT JOIN
(
    SELECT ref_sk, portfolio
    FROM {{ source('lh_cdm_dmplan', 'ref_portfoliomapping') }}
) pf
    ON prod.Portfolio_key = pf.ref_sk
LEFT JOIN
(
    SELECT 
        v1.*,
        CONCAT(TRIM(v1.[whse]), TRIM(v1.[buyerno]), TRIM(v1.[state])) AS Team_key
    FROM
    (
        SELECT [state], [whse], [buyerno], [buyername], [team], [manager]
        FROM {{ source('lh_cdm_dmplan', 'ref_teammembers') }}
    ) v1
) tm
    ON prod.Team_key = tm.Team_key;
