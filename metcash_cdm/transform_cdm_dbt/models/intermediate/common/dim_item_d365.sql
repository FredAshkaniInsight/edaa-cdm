{{
    config(
        materialized='table'
    )
}}

WITH inventitembarcode AS (
    SELECT * FROM {{ source('lh_sc_d365', 'inventitembarcode') }}
    WHERE isdelete IS NULL OR NOT isdelete
),
inventtable AS (
    SELECT * FROM {{ source('lh_sc_d365', 'inventtable') }}
    WHERE isdelete IS NULL OR NOT isdelete
),
ecoresproduct AS (
    SELECT * FROM {{ source('lh_sc_d365', 'ecoresproduct') }}
    WHERE isdelete IS NULL OR NOT isdelete
),
ecoresproductinstancevalue AS (
    SELECT * FROM {{ source('lh_sc_d365', 'ecoresproductinstancevalue') }}
    WHERE isdelete IS NULL OR NOT isdelete
),
ecoresinstancevalue AS (
    SELECT * FROM {{ source('lh_sc_d365', 'ecoresinstancevalue') }}
    WHERE isdelete IS NULL OR NOT isdelete
),
ecoresattributevalue AS (
    SELECT * FROM {{ source('lh_sc_d365', 'ecoresattributevalue') }}
    WHERE isdelete IS NULL OR NOT isdelete
),
ecoresvalue AS (
    SELECT * FROM {{ source('lh_sc_d365', 'ecoresvalue') }}
    WHERE isdelete IS NULL OR NOT isdelete
),
ecoresattribute AS (
    SELECT * FROM {{ source('lh_sc_d365', 'ecoresattribute') }}
    WHERE isdelete IS NULL OR NOT isdelete
),
ecoresbooleanvalue AS (
    SELECT * FROM {{ source('lh_sc_d365', 'ecoresbooleanvalue') }}
    WHERE isdelete IS NULL OR NOT isdelete
),
ecorestextvalue AS (
    SELECT * FROM {{ source('lh_sc_d365', 'ecorestextvalue') }}
    WHERE isdelete IS NULL OR NOT isdelete
),
taxonitem AS (
    SELECT * FROM {{ source('lh_sc_d365', 'taxonitem') }}
    WHERE isdelete IS NULL OR NOT isdelete
),
taxtable AS (
    SELECT * FROM {{ source('lh_sc_d365', 'taxtable') }}
    WHERE isdelete IS NULL OR NOT isdelete
),
taxdata AS (
    SELECT * FROM {{ source('lh_sc_d365', 'taxdata') }}
    WHERE isdelete IS NULL OR NOT isdelete
),
logisticspostaladdress AS (
    SELECT * FROM {{ source('lh_sc_d365', 'logisticspostaladdress') }}
    WHERE isdelete IS NULL OR NOT isdelete
),
logisticslocation AS (
    SELECT * FROM {{ source('lh_sc_d365', 'logisticslocation') }}
    WHERE isdelete IS NULL OR NOT isdelete
),
dirpartylocation AS (
    SELECT * FROM {{ source('lh_sc_d365', 'dirpartylocation') }}
    WHERE isdelete IS NULL OR NOT isdelete
),
dirpartylocationrole AS (
    SELECT * FROM {{ source('lh_sc_d365', 'dirpartylocationrole') }}
    WHERE isdelete IS NULL OR NOT isdelete
),
logisticslocationrole AS (
    SELECT * FROM {{ source('lh_sc_d365', 'logisticslocationrole') }}
    WHERE isdelete IS NULL OR NOT isdelete
),
reqitemtable AS (
    SELECT * FROM {{ source('lh_sc_d365', 'reqitemtable') }}
    WHERE isdelete IS NULL OR NOT isdelete
),
inventdim AS (
    SELECT * FROM {{ source('lh_sc_d365', 'inventdim') }}
    WHERE isdelete IS NULL OR NOT isdelete
),
inventitemsalessetup AS (
    SELECT * FROM {{ source('lh_sc_d365', 'inventitemsalessetup') }}
    WHERE isdelete IS NULL OR NOT isdelete
),
metinventtable AS (
    SELECT * FROM {{ source('lh_sc_d365', 'metinventtable') }}
    WHERE isdelete IS NULL OR NOT isdelete
),
metinventitemordersetup AS (
    SELECT * FROM {{ source('lh_sc_d365', 'metinventitemordersetup') }}
    WHERE isdelete IS NULL OR NOT isdelete
),
metitemtype AS (
    SELECT * FROM {{ source('lh_sc_d365', 'metitemtype') }}
    WHERE isdelete IS NULL OR NOT isdelete
),
metreqitemtable AS (
    SELECT * FROM {{ source('lh_sc_d365', 'metreqitemtable') }}
    WHERE isdelete IS NULL OR NOT isdelete
),
metsalesitemsubstitute AS (
    SELECT * FROM {{ source('lh_sc_d365', 'metsalesitemsubstitute') }}
    WHERE isdelete IS NULL OR NOT isdelete
),
mettariffitemcodebase AS (
    SELECT * FROM {{ source('lh_sc_d365', 'mettariffitemcodebase') }}
    WHERE isdelete IS NULL OR NOT isdelete
),
inventtablemodule AS (
    SELECT * FROM {{ source('lh_sc_d365', 'inventtablemodule') }}
    WHERE isdelete IS NULL OR NOT isdelete
),
vendtable AS (
    SELECT * FROM {{ source('lh_sc_d365', 'vendtable') }}
    WHERE isdelete IS NULL OR NOT isdelete
),
ecoresproducttranslation AS (
    SELECT * FROM {{ source('lh_sc_d365', 'ecoresproducttranslation') }}
    WHERE isdelete IS NULL OR NOT isdelete
),
ecoresproductcategory AS (
    SELECT * FROM {{ source('lh_sc_d365', 'ecoresproductcategory') }}
    WHERE isdelete IS NULL OR NOT isdelete
),
ecorescategory AS (
    SELECT * FROM {{ source('lh_sc_d365', 'ecorescategory') }}
    WHERE isdelete IS NULL OR NOT isdelete
),
dirpartytable AS (
    SELECT * FROM {{ source('lh_sc_d365', 'dirpartytable') }}
    WHERE isdelete IS NULL OR NOT isdelete
),
inventlocation AS (
    SELECT * FROM {{ source('lh_sc_d365', 'inventlocation') }}
    WHERE isdelete IS NULL OR NOT isdelete
),
met_industrykeysetup AS (
    SELECT * FROM {{ source('lh_sc_d365', 'met_industrykeysetup') }}
    WHERE isdelete IS NULL OR NOT isdelete
),
inventlocationlogisticslocation AS (
    SELECT * FROM {{ source('lh_sc_d365', 'inventlocationlogisticslocation') }}
    WHERE isdelete IS NULL OR NOT isdelete
),
inventitempurchsetup AS (
    SELECT * FROM {{ source('lh_sc_d365', 'inventitempurchsetup') }}
    WHERE isdelete IS NULL OR NOT isdelete
),
metsalesitemsubstitutionparentchild AS (
    SELECT * FROM {{ source('lh_sc_d365', 'metsalesitemsubstitutionparentchild') }}
    WHERE isdelete IS NULL OR NOT isdelete
),
metwhsphysdimuomsite AS (
    SELECT * FROM {{ source('lh_sc_d365', 'metwhsphysdimuomsite') }}
    WHERE isdelete IS NULL OR NOT isdelete
),
unitofmeasure AS (
    SELECT * FROM {{ source('lh_sc_d365', 'unitofmeasure') }}
    WHERE isdelete IS NULL OR NOT isdelete
),
unitofmeasureconversion AS (
    SELECT * FROM {{ source('lh_sc_d365', 'unitofmeasureconversion') }}
    WHERE isdelete IS NULL OR NOT isdelete
),
inventbuyergroup AS (
    SELECT * FROM {{ source('lh_sc_d365', 'inventbuyergroup') }}
    WHERE isdelete IS NULL OR NOT isdelete
),
hcmworker AS (
    SELECT * FROM {{ source('lh_sc_d365', 'hcmworker') }}
    WHERE isdelete IS NULL OR NOT isdelete
),
hmimitemmaterial AS (
    SELECT * FROM {{ source('lh_sc_d365', 'hmimitemmaterial') }}
    WHERE isdelete IS NULL OR NOT isdelete
),
methmimitemmaterial AS (
    SELECT * FROM {{ source('lh_sc_d365', 'methmimitemmaterial') }}
    WHERE isdelete IS NULL OR NOT isdelete
),
metitemstatustable AS (
    SELECT * FROM {{ source('lh_sc_d365', 'metitemstatustable') }}
    WHERE isdelete IS NULL OR NOT isdelete
),
metvendsitesettingssetup AS (
    SELECT * FROM {{ source('lh_sc_d365', 'metvendsitesettingssetup') }}
    WHERE isdelete IS NULL OR NOT isdelete
),
globaloptionsetmetadata AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'GlobalOptionsetMetadata') }}
),
dimensionattribute AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'dimensionattribute') }}
),
dimensionattributevalue AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'dimensionattributevalue') }}
),
dimensionattributevalueset AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'dimensionattributevalueset') }}
),
dimensionattributevaluesetitem AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'dimensionattributevaluesetitem') }}
),
dimensionfinancialtag AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'dimensionfinancialtag') }}
),
coorule AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'coorule') }}
),
pe_item_ref AS (
    SELECT *
    FROM {{ ref('src_pe_item_ref') }}
 ),
pe_item_categorymanager AS (
    SELECT *
    FROM {{ ref('src_pe_item_categorymanager') }}
 ),

cte_itm_gtins AS (
    SELECT
        dataareaid,
        itemid,
        metvendaccount,
        MAX(CASE WHEN unitid = 'EA' THEN itembarcode ELSE NULL END) AS gtin,
        MAX(CASE WHEN unitid LIKE 'inner%%' THEN itembarcode ELSE NULL END) AS inner_gtin,
        MAX(CASE WHEN unitid LIKE 'outer%%' THEN itembarcode ELSE NULL END) AS outer_gtin
    FROM inventitembarcode
    GROUP BY
        dataareaid,
        itemid,
        metvendaccount
),

-- Returns flat row per item as
-- itemid, australian_made, brand, private_label,cds_material_type, unit_pricing_reqd, unit_pricing_uom
cte_itm_attrs AS (
    -- Common Table Expression (CTE) to aggregate item attributes
    SELECT
        itemid, -- Key product number
        -- Use MAX with CASE to pivot attribute values into columns
        -- List all the attributes you need, ensuring to select boolean or text values
        -- based on the type of the attribute value. In the below example all of them assumed text values
        -- The following is for Item / Product.
        -- Note: "Australian Made" doesn't exist in the UI, and the names have been
        -- aligned to match the UI: "Brand" from "item brand" and "Private label"
        -- as "Private label Y/N".
        MAX(CASE WHEN name = 'Australian Made' THEN booleanvalue ELSE NULL END) AS australian_made,
        MAX(CASE WHEN name = 'Brand' THEN textvalue ELSE NULL END) AS brand,
        MAX(CASE WHEN name = 'Item brand' THEN textvalue ELSE NULL END) AS brand_cd,
        MAX(CASE WHEN name = 'Private label' THEN booleanvalue ELSE NULL END) AS private_label,
        MAX(CASE WHEN name = 'CDS material type' THEN textvalue ELSE NULL END) AS cds_material_type,
        MAX(CASE WHEN name = 'Unit pricing required' THEN booleanvalue ELSE NULL END) AS unit_pricing_reqd,
        MAX(CASE WHEN name = 'Unit pricing UOM' THEN textvalue ELSE NULL END) AS unit_pricing_uom,
        MAX(CASE WHEN name = 'Price by weight' THEN booleanvalue ELSE NULL END) AS price_by_weight,
        MAX(CASE WHEN name = 'Container deposit item' THEN booleanvalue ELSE NULL END) AS container_deposit_item,
        MAX(CASE WHEN name = 'Levy Type' THEN textvalue ELSE NULL END) AS levy_type,
        MAX(CASE WHEN name = 'Consumer GST exempt' THEN textvalue ELSE NULL END) AS consumer_gst_exempt,
        MAX(CASE WHEN name = 'Rateable Item' THEN booleanvalue ELSE NULL END) AS rateable_Item,
        MAX(CASE WHEN name = 'Department' THEN booleanvalue ELSE NULL END) AS department,
        MAX(displayvalue) as finance_department_cd,
        MAX(description) as finance_department_nm



    FROM (
        -- Inner query to gather item attributes and their values
        SELECT
            it.itemid,
            era.name,
            ertv.textvalue,
            erbv.booleanvalue,
            davsi.displayvalue,
            dft.description

        FROM inventtable AS it
        JOIN ecoresproduct AS erp
            ON erp.recid = it.product
        JOIN ecoresproductinstancevalue AS erpiv
            ON erpiv.product = erp.recid
        JOIN ecoresinstancevalue AS eriv
            ON erpiv.recid = eriv.recid
        JOIN ecoresattributevalue AS erav
            ON erav.instancevalue = eriv.recid
        JOIN ecoresvalue AS erv
            ON erav.value = erv.recid
        JOIN ecoresattribute AS era
            -- Filter attributes to only those of interest
            ON era.recid = erav.attribute
                AND era.name IN (
                    'Australian Made',
                    'Brand',
                    'Private label',
                    'CDS material type',
                    'Unit pricing required',
                    'Unit pricing UOM',
                    'Price by weight',
                    'Container deposit item',
                    'Levy Type',
                    'Consumer GST exempt',
                    'Rateable Item',
                    'Department'
                )
        LEFT JOIN ecoresbooleanvalue AS erbv
            ON erav.value = erbv.recid
        LEFT JOIN ecorestextvalue AS ertv
            ON erav.value = ertv.recid
        LEFT JOIN
            dimensionattributevalueset AS davs ON davs.recid = it.defaultdimension
        LEFT JOIN
            dimensionattributevaluesetitem AS davsi ON davsi.dimensionattributevalueset = davs.recid
        LEFT JOIN
            dimensionfinancialtag dft on dft.value = davsi.displayvalue
        LEFT JOIN
            dimensionattributevalue AS dav ON dav.recid = davsi.dimensionattributevalue
        LEFT JOIN
            dimensionattribute AS da ON da.recid = dav.dimensionattribute
                                 AND da.name = 'Department'
    ) AS pattrs
    -- Group by itemid to aggregate the attributes for each item
    GROUP BY
        itemid
),

cte_tax AS (
    SELECT
        toi.dataareaid,
        toi.taxitemgroup,
        MAX(CASE WHEN tt.taxaccountgroup = 'GST' THEN toi.taxcode ELSE NULL END) AS gstcode,
        MAX(CASE WHEN tt.taxaccountgroup = 'WET' THEN toi.taxcode ELSE NULL END) AS wetcode,
        MAX(CASE WHEN tt.taxaccountgroup = 'GST' THEN td.taxvalue ELSE 0 END) AS gstrate,
        MAX(CASE WHEN tt.taxaccountgroup = 'WET' THEN td.taxvalue ELSE 0 END) AS wetrate
    FROM taxonitem AS toi
    INNER JOIN taxtable AS tt
        ON toi.taxcode = tt.taxcode
            AND toi.dataareaid = tt.dataareaid
    INNER JOIN taxdata AS td
        ON toi.taxcode = td.taxcode
            AND toi.dataareaid = td.dataareaid
    GROUP BY
        toi.dataareaid,
        toi.taxitemgroup
),

cte_invoice AS (
    SELECT
        party,
        street,
        countryregionid,
        city,
        state,
        zipcode
    FROM (
        SELECT
            invpartylocation.party AS party,
            invlogisticspostaladdress.street AS street,
            invlogisticspostaladdress.countryregionid AS countryregionid,
            invlogisticspostaladdress.city AS city,
            invlogisticspostaladdress.state AS state,
            invlogisticspostaladdress.zipcode AS zipcode,
            ROW_NUMBER() OVER (PARTITION BY invpartylocation.party ORDER BY invpartylocation.party) AS rn
        FROM logisticspostaladdress AS invlogisticspostaladdress
        LEFT JOIN logisticslocation AS invlocation
            ON invlocation.recid = invlogisticspostaladdress.location
        JOIN dirpartylocation AS invpartylocation
            ON invpartylocation.location = invlocation.recid
        LEFT JOIN dirpartylocationrole AS invpartylocationrole
            ON invpartylocationrole.partylocation = invpartylocation.recid
                AND invpartylocationrole.locationrole = invpartylocation.recid
        LEFT JOIN (
            SELECT
                dplrii.*,
                llri.name AS llri_name,
                llri.type AS llri_type
            FROM dirpartylocationrole AS dplrii
            INNER JOIN logisticslocationrole AS llri
                ON llri.recid = dplrii.locationrole
                    AND llri.type = 1
        ) AS dplri
            ON dplri.partylocation = invpartylocation.recid
        WHERE
            invlogisticspostaladdress.validfrom <= CURRENT_TIMESTAMP()
            AND invlogisticspostaladdress.validto >= CURRENT_TIMESTAMP()
            AND llri_type = 1
    ) AS d
    WHERE rn = 1
),

final AS (
    SELECT
        -- CAST(NULL AS BIGINT) AS item_sk,         -- Removing item_sk for surrogate key. SK will be generated in DIM_Item Master
        it.dataareaid AS dataareaid,
        it.itemid AS product_cd,
        CAST(NULL AS STRING) AS country_cd,
        CAST(NULL AS STRING) AS comp_cd,
        CAST(NULL AS STRING) AS mn_comp_cd,
        miks.met_businesspillar AS bus_pillar_cd, --JW (how to JOIN lh_sc_d365.dbo.InventLocation table?)
        CASE
            WHEN vt.accountnum LIKE '11%%' THEN 'NSW'
            WHEN vt.accountnum LIKE '12%%' THEN 'VIC'
            WHEN vt.accountnum LIKE '13%%' THEN 'QLD'
            WHEN vt.accountnum LIKE '14%%' THEN 'WA'
            WHEN vt.accountnum LIKE '15%%' THEN 'SA'
            WHEN vt.accountnum LIKE '16%%' THEN 'NT'
            WHEN vt.accountnum LIKE '17%%' THEN 'TAS'
            WHEN vt.accountnum LIKE '18%%' THEN 'ACT'
            WHEN vt.vendgroup = 'ZTV1' THEN lpa.state
            ELSE cin.state
        END AS pillar_state_cd,
        CAST(NULL AS STRING) AS mn_comp_nm,
        CAST(NULL AS STRING) AS country_nm,
        CAST(NULL AS STRING) AS country_formal_nm,
        CAST(NULL AS STRING) AS comp_nm,
        CAST(NULL AS STRING) AS bus_pillar_nm,
        CAST(NULL AS STRING) AS division_cd,
        CAST(NULL AS STRING) AS division_nm,
        CAST(NULL AS STRING) AS pillar_state_nm,
        CAST(NULL AS STRING) AS pillar_state_num,
        id1.inventlocationid AS brch_num,
        CAST(NULL AS STRING) AS brch_long_nm,
        CAST(NULL AS STRING) AS brch_short_nm,
        erpt.name AS product_desc,
        CONCAT(it.itemid, erpt.name) as product_code_description,
        CAST(NULL AS STRING) AS sub_brand_nm,
        l3.code AS msc_section_cd,
        l3.name AS msc_section_nm,
        l4.code AS msc_dept_cd,
        l4.name AS msc_dept_nm,
        l5.code AS msc_category_cd,
        l5.name AS msc_category_nm,
        l6.code AS msc_commodity_cd,
        l6.name AS msc_commodity_nm,
        l7.code AS msc_sub_comm_cd,
        l7.name AS msc_sub_comm_nm,
        CAST(NULL AS STRING) AS primary_supp_cd,
        CAST(NULL AS STRING) AS primary_supp_nm,
        vt.invoiceaccount AS pay_to_supp_cd,
        miios.subrangeid AS sub_range_cd,
        miios.subrangedesc AS sub_range_nm,
        gtins.gtin AS gti_num,
        CASE WHEN itm1.moduletype = '2' THEN t.gstrate END AS gst_rate,
        CASE WHEN t.gstrate = '0' AND itm.moduletype = '2' THEN 'N' ELSE 'Y' END AS gst_applicable_ind,
        CASE WHEN t.wetrate = '0' THEN 'Y' ELSE 'N' END AS wet_applicable_ind, --This needs to be verified, wetrate = 0, then  IND should be N.
        CAST(NULL AS STRING) AS ratability_cd,
        CAST(NULL AS STRING) AS unit_shape_desc,
        CAST(NULL AS DECIMAL(15,3)) AS basunit_cap_qty,
        CAST(NULL AS STRING) AS basunit_cap_uom_cd,
        CAST(NULL AS DECIMAL(9,0)) AS basunit_p_otu_qty,
        CAST(NULL AS DECIMAL(9,0)) AS basunit_p_itu_qty,
        CAST(NULL AS DECIMAL(9,0)) AS min_sell_qty,
        miios.distributionmethod AS stocked_item_ind,
        CASE WHEN msis.substitutioncode = 2 AND msis.accountcode = 2 THEN msis.substitutioncode END AS substitute_prod_cd,
        CAST(NULL AS STRING) AS package_type,
        CAST(NULL AS STRING) AS house_brand_ind,
        e.levy_type as levy_type,
        CAST(NULL AS STRING) AS levy_type_nm,
        miios.itemtype AS item_type_cd,
        mityp.description AS item_type_desc,
        CAST(NULL AS STRING) AS duty_free_ind,
        CAST(NULL AS STRING) AS cntry_of_manuf_cd,
        CAST(NULL AS STRING) AS cntry_of_manuf_nm,
        CAST(NULL AS STRING) AS cntry_of_pack_cd,
        CAST(NULL AS STRING) AS cntry_of_pack_nm,
        CAST(NULL AS STRING) AS ship_from_cntry_cd,
        CAST(NULL AS STRING) AS ship_from_cntry_nm,
        CAST(NULL AS STRING) AS alcohol_stren_desc,
        CAST(NULL AS DECIMAL(12,4)) AS alcohol_vol_perc,
        CAST(NULL AS DECIMAL(12,4)) AS lal_qty,
        CAST(NULL AS STRING) AS tax_cd,
        CAST(NULL AS STRING) AS targ_mkt_seg_nm,
        CAST(NULL AS DECIMAL(10,0)) AS age_year_qty,
        CAST(NULL AS DECIMAL(10,0)) AS vintage_year_num,
        CAST(NULL AS STRING) AS region_nm,
        CAST(NULL AS DECIMAL(14,4)) AS wet_rate,
        CAST(NULL AS STRING) AS area_nm,
        CAST(NULL AS STRING) AS additives_nm,
        CAST(NULL AS STRING) AS sweetness_lev_nm,
        CAST(NULL AS STRING) AS sparkling_ind,
        CAST(NULL AS STRING) AS grape_variety_nm,
        CAST(NULL AS STRING) AS fortified_type_nm,
        CAST(NULL AS STRING) AS wooded_cd,
        CAST(NULL AS STRING) AS crushability_cd,
        CAST(NULL AS STRING) AS gm_transfer_ind,
        CAST(NULL AS STRING) AS flow_through_ind,
        CAST(NULL AS STRING) AS cs_prod_cat_cd,
        CAST(NULL AS STRING) AS pricing_unit_cd,
        CASE WHEN mrit.osccode = 'S-Slow Moving' THEN 'Y' ELSE 'N' END AS slow_mover_ind,
        CAST(NULL AS STRING) AS bonus_pk_prod_ind,
        CAST(NULL AS TIMESTAMP) AS prod_activation_dt,
        CAST(NULL AS STRING) AS major_line_ind,
        CAST(NULL AS STRING) AS cost_prod_grp_cd,
        CAST(NULL AS DECIMAL(9,0)) AS sleeve_stick_qty,
        CAST(NULL AS STRING) AS pharmacy_item_ind,
        CAST(NULL AS STRING) AS dom_dist_locn_nm,
        iiss.highestqty AS max_order_qty,
        CAST(NULL AS DOUBLE) AS case_weight_kg,
        CAST(NULL AS DOUBLE) AS case_litres,
        CAST(NULL AS STRING) AS mb_grade_cd,
        CAST(NULL AS STRING) AS imported_flag_ind,
        CAST(NULL AS STRING) AS max_order_in_force_ind,
        CAST(NULL AS STRING) AS trade_gti_num,
        CAST(NULL AS DECIMAL(9,0)) AS shipping_qty,
        CAST(NULL AS DECIMAL(17,5)) AS outers_per_layer_qty,
        CAST(NULL AS DECIMAL(17,5)) AS layers_per_pallet_qty,
        CAST(NULL AS DECIMAL(17,5)) AS outer_height_mm,
        CAST(NULL AS DECIMAL(17,5)) AS outer_width_mm,
        CAST(NULL AS DECIMAL(17,5)) AS outer_depth_mm,
        split(e.brand, '-')[0] AS corporate_brand_cd,
        split(e.brand, '-')[1] AS corporate_brand_dsc,
        case
            when e.private_label = 'Y' then 'Proprietary'
            when e.private_label = 'N' then 'Corporate'
            else NULL
        end AS corporate_brand_type,
        e.brand_cd AS brand_cd,
        e.brand_cd AS brand_nm,
        gom_cec.localizedlabel AS customs_excise_cd,
        CAST(NULL AS STRING) AS direct_product_ind,
        CAST(NULL AS STRING) AS product_conversion_cd,
        mit.itemstatus AS product_status_national_cd,
        CAST(NULL AS STRING) AS product_status_branch_cd,
        CAST(NULL AS STRING) AS restricted_product_ind,
        CAST(NULL AS DECIMAL(9,0)) AS retail_pack_qty,
        CASE WHEN mticb.customsexcise IS NOT NULL THEN 'Y' ELSE 'N' END AS under_bond_ind,
        CAST(NULL AS STRING) AS retail_department_cd,
        CAST(NULL AS STRING) AS retail_department_nm,
        CAST(NULL AS STRING) AS retail_product_cd,
        case
            when l3.code = 'S04' then '1'
            when l3.code = 'S05' then '1'
            when l3.code = 'S06' then '1'
            when l3.code = 'S07' then '1'
         else '0'
        end AS fresh_ind,
        miios.itemstatus AS product_status_flg,
        miios.retailpacksize AS product_pack_qty,
        e.price_by_weight AS catch_weight_ind,
        erp.pdscwproduct AS random_weight_ind,
        CAST(NULL AS STRING) AS vttg_cd,
        CAST(NULL AS STRING) AS fp_product_cd,
        CAST(NULL AS DECIMAL(15,3)) AS fp_retail_product_lt,
        CAST(NULL AS STRING) AS fp_retail_master_group_cd,
        CAST(NULL AS STRING) AS fp_retail_master_group_nm,
        CAST(NULL AS STRING) AS fp_retail_product_group_cd,
        CAST(NULL AS STRING) AS fp_retail_product_group_nm,
        CAST(NULL AS STRING) AS fp_retail_product_family_cd,
        CAST(NULL AS STRING) AS fp_retail_product_family_nm,
        CAST(NULL AS STRING) AS fp_retail_product_sector_cd,
        CAST(NULL AS STRING) AS fp_retail_product_sector_nm,
        CAST(NULL AS STRING) AS fp_retail_product_category_cd,
        CAST(NULL AS STRING) AS fp_retail_product_category_nm,
        CAST(NULL AS DECIMAL(15,9)) AS fp_retail_qty_conv_factor,
        CAST(NULL AS STRING) AS fp_retail_active_status_ind,
        CAST(NULL AS BIGINT) AS national_category_manager_sk,
        CAST(NULL AS BIGINT) AS state_category_manager_sk,
        CAST(NULL AS BIGINT) AS pdm_category_manager_sk,
        e.container_deposit_item AS cds_item_ind,
        e.cds_material_type AS prod_mat_cd,
        CAST(NULL AS STRING) AS prod_mat_nm,
        miios.consunitpertradeunit AS consumer_unit_qty,
        mrit.slotarea AS slot_area,
        CAST(NULL AS STRING) AS product_storage_typ,
        CASE
            WHEN (mrit.osccode = 'G-Grocery' OR mrit.osccode = 'G') THEN 'G'
            WHEN (mrit.osccode = 'L-Liquor' OR mrit.osccode = 'L') THEN 'L'
            WHEN (mrit.osccode = 'P-Perishable' OR mrit.osccode = 'P') THEN 'P'
            WHEN mrit.osccode = '' THEN 'Unkown'
            WHEN (mrit.osccode = 'S-Slow Moving' OR mrit.osccode = 'S') THEN 'S'
            WHEN (mrit.osccode = 'V-General Merchandis' OR mrit.osccode = 'V') THEN 'V'
            ELSE NULL
        END AS order_split_category_cd,
        miios.contractbottling AS contract_bottler_flg,
        miios.cdslevydollarsperunitcurrency AS supplier_cds_levy_amt,
        gtins.inner_gtin AS inner_gtin,
        gtins.outer_gtin AS outer_gtin,
        CAST(NULL AS STRING) AS unit_shape_code,
        CAST(NULL AS STRING) AS duty_country_of_origin,
        CAST(NULL AS STRING) AS grape_variety_cd,
        CAST(NULL AS STRING) AS alcohol_strength_cd,
        CAST(NULL AS STRING) AS tax_cd_nm,
        miios.cartonperlayer AS supplier_ti,
        miios.layers AS supplier_hi,
        miios.deletestatusdate AS deletion_date,
        CAST(NULL AS TIMESTAMP) AS discontinued_date,
        CAST(NULL AS STRING) AS code_dated_flag,
        e.australian_made AS australian_made_and_grown_flag,
        CAST(NULL AS STRING) AS food_non_food_flag,
        e.private_label AS private_label_flag,
        mit.dispatchlimit AS despatch_limit_days,
        it.pdsbestbefore AS receiving_limit_days,
        pir.market_cost AS market_cost_per_retailer_case,
        pir.actual_cost AS standard_cost_per_retailer_case,
        CAST(NULL AS DOUBLE) AS new_line_base_srp,
        CAST(NULL AS DOUBLE) AS strata_amount,
        miios.tempitempackchg AS temporary_product_code,
        CAST(NULL AS STRING) AS final_product_code,
        CAST(NULL AS STRING) AS temporary_product_flag,
        CAST(NULL AS STRING) AS unit_of_measure,	
        (miios.retailpacksize * coalesce(puomc.factor,1) * miios.cartonperlayer)  as units_per_layer,
        (miios.retailpacksize * coalesce(puomc.factor,1)) as units_per_outer,
        (miios.retailpacksize * coalesce(puomc.factor,1) * miios.cartonperlayer) * miios.layers AS units_per_pallet,
        mrit.itembuyergroupid AS buyer_number,
        CASE WHEN iiss.metaltsalesunit IS NOT NULL THEN 'Y' ELSE 'N' END AS broken_case_code,
        rit.vendid AS buyfrom_vendor,
        miios.cdscontainerregnumber AS cds_container_regnno,
        mit.cigsleevecontents AS cigs_sleeve_contents,
        e.consumer_gst_exempt AS consumer_gst_exempt,
        miios.filtercode AS dry_chill_frozen_flg,
        CASE WHEN itm.moduletype = '2' THEN t.gstcode ELSE NULL END AS gst_code,
        puomc.factor AS item_master_pack,
        suomc.factor AS item_pack,
        mit.itemsize AS item_size,
        CASE WHEN mwpdus.uom = 'EA' THEN mwpdus.netweight END AS item_weight,
        id1.inventsiteid AS location,
        miios.retailunitlucpack AS luc_srp_pack,
        miios.mtclegacycode AS mlc,
        CASE miios.lowstorage WHEN 0 THEN 'N' WHEN 1 THEN 'Y' END AS ndc_liquid_item_flag,
        CASE WHEN mwpdus.uom = 'EA' THEN mwpdus.netweight END AS outer_net_weight,
        CASE WHEN it.pdsshelflife > 0 THEN 'Y' ELSE 'N' END AS packed_on_date_ind,
        msispc.parentitemid AS parent_item_number,
        dpt.name AS payto_vendor_name,
        iib3.itembarcode AS plu_code,
        e.rateable_item AS ratable_item_flag,
        miios.registerdept AS register_department,
        mrit.slotloc1area AS slot_location,
        miios.tradeshowonlyitem AS trade_show_only_item,
        miios.itemstatus AS erp_active_flag,
        CASE WHEN l3.code = 'S15' THEN '1' ELSE '0' END AS liquor_flag,
        CASE
            WHEN l3.code = '292' THEN '1'
            WHEN l3.code = '293' THEN '1'
            WHEN l3.code = '294' THEN '1'
            WHEN l3.code = '295' THEN '1'
            ELSE '0'
        END AS tobacco_flag,
        -- Additional Fields from D365
        mit.alcoholcontent AS alcohol_content,
        CASE WHEN msis.substitutioncode = 2 AND msis.accountcode = 2 THEN msis.substituteitemid END AS alternate_item_id,
        mvsss.defaultitemcoverwh AS default_item_cover_wh,
        mrit.alternatesellunitwh AS alternate_sell_unit_warehouse,
        CASE iiss1.metaltsalesunit WHEN 'EA' THEN iiss1.multipleqty ELSE 0 END AS broken_case_order_multiple,
        miios.buyinplc AS buy_in_plc,
        iips.stopped AS purch_stopped,
        ibg.description AS item_buyer_group_desc,
        dpt1.name AS orderer_manager_name,
        dpt2.name AS orderer_name,
        miios.cartonperlayer AS carton_per_pallet,
        CASE WHEN mwpdus.uom = 'EA' THEN (mwpdus.depth / 1000) * (mwpdus.height / 1000) * (mwpdus.width / 1000) END AS case_volume,
        CASE WHEN mwpdus.uom = iiss.metsalesunit THEN mwpdus.depth END AS sales_unit_depth,
        CASE WHEN mwpdus.uom = iiss.metsalesunit THEN mwpdus.height END AS sales_unit_height,
        CASE WHEN mwpdus.uom = iiss.metsalesunit THEN mwpdus.width END AS sales_unit_width,
        e.price_by_weight AS catch_weight_code,
        miios.cdslevydollarsperunitcurrency AS cds_levy_dollars_per_unit,
        him.classcode AS haz_class_code,
        CASE WHEN mwpdus.uom = 'EA' THEN mwpdus.depth END AS unit_depth,
        CASE WHEN mwpdus.uom = 'EA' THEN mwpdus.height END AS unit_height,
        CASE WHEN mwpdus.uom = 'EA' THEN mwpdus.width END AS unit_width,
        miios.containersdepositvaluepercarton AS containers_deposit_value_per_carton,
        him.divisioncode AS haz_division_code,
        it.dataareaid AS legal_entity,
        -- pir.bbqcdte AS ORDER_GUIDE_ADD_DATE  --JW - Missing PE table
        miios.stockavaildate AS stock_avail_date,
        miios.deletionreason AS deletion_reason,
        miios.discontinuedate AS discontinue_date,
        miios.distributionmethoddesc AS distribution_method_desc,
        him.emscode AS haz_ems_code,
        mhim.emscodespillageschedid AS haz_ems_code_spillage_sched_id,
        CASE WHEN msis.substitutioncode = 4 AND msis.accountcode = 2 THEN msis.substituteitemid END AS deal_item_id,
        him.flashpoint AS haz_flash_point_id,
        CAST(NULL AS STRING) AS gst_desc, --ST added
        him.identificationcode AS haz_identification_code,
        CASE WHEN itm.moduletype = 0 THEN itm.unitid END AS inventory_unit,
        him.labelcode AS haz_label_code,
        miios.layers AS layers,
        iips.leadtime AS purch_lead_time,
        miios.likeitem AS like_item,
        miios.likeitemratio AS like_item_ratio,
        mit.bottlesize AS bottle_size,
        iips.lowestqty AS lowest_qty,
        rit.inventlocationidreqmain AS main_warehouse,
        him.marinepollutant AS haz_marine_pollutant,
        CAST(NULL AS STRING) AS marine_qty, --ST added
        him.materialcode AS haz_material_code,
        him.materialdescription AS haz_material_description,
        iips.metpurchunit AS purch_unit,
        iiss1.metsalesunit AS sales_unit,
        CAST(NULL AS STRING) AS msds_on_file, --ST added
        CAST(NULL AS DATE) AS msds_issue_date, --ST added
        CAST(NULL AS DATE) AS msds_expiry_date, --ST added
        miios.mtclegacycodedesc AS mtc_legacy_code_desc,
        him.packcode AS haz_pack_code,
        him.packinggroupcode AS haz_packing_group_code,
        CAST(NULL AS STRING) AS pallet_layer_qty, --ST added
        mrit.pendingvendaccountnumber AS pending_vend_account_number,
        mrit.pendingvendchangedate AS pending_vend_change_date,
        rit.reqpotype AS planned_order_type,
        mhim.poisonousbyinhalation AS haz_poisonous_by_inhalation,
        e.department AS department_id,
        e.finance_department_cd AS finance_department_cd,
        e.finance_department_nm AS finance_department_nm,
        CASE WHEN mwpdus.uom = 'EA' THEN mwpdus.weight END AS unit_gross_weight,
        erp.producttype AS product_type,
        CASE WHEN mwpdus.uom = iips.metpurchunit THEN mwpdus.depth END AS purch_unit_depth,
        CASE WHEN mwpdus.uom = iips.metpurchunit THEN mwpdus.weight END AS purch_unit_gross_weight,
        CASE WHEN mwpdus.uom = iips.metpurchunit THEN mwpdus.height END AS purch_unit_height,
        CASE WHEN mwpdus.uom = iips.metpurchunit THEN (mwpdus.width * mwpdus.depth * mwpdus.height) / 1000000000 END AS purch_unit_volume,
        CASE WHEN mwpdus.uom = iips.metpurchunit THEN mwpdus.width END AS purch_unit_width,
        him.qty AS haz_unit_size,
        him.regcode AS haz_reg_code,
        miios.retailunitlucpack AS retail_unit,
        CASE WHEN mwpdus.uom = iiss.metsalesunit THEN mwpdus.weight END AS sales_unit_gross_weight,
        CASE WHEN mwpdus.uom = iiss.metsalesunit THEN mwpdus.netweight END AS sales_unit_net_weight,
        CASE WHEN mwpdus.uom = iiss.metsalesunit THEN (mwpdus.width * mwpdus.depth * mwpdus.height) / 1000000000 END AS sales_unit_volume,
        CAST(NULL AS STRING) AS section_subcommodity_code, --ST added
        miios.segregationcode AS segregation_code,
        erp.searchname AS search_name,
        mrit.slotloc2area AS slot_location_2,
        miios.tempdisplimit AS temp_disp_limit,
        miios.temprcvlimit AS temp_rcv_limit,
        miios.temprcvlimitexp AS temp_rcv_limit_exp,
        him.unitofmeasure AS haz_unit_of_measure,
        CASE WHEN mwpdus.uom = 'EA' THEN (mwpdus.width * mwpdus.depth * mwpdus.height) / 1000000000 END AS unit_volume,
        miios.vendabsorbcdslevy AS vend_absorb_cds_levy,
        CAST(NULL AS STRING) AS whs_filter_code_desc,
        CAST(NULL AS STRING) AS wet_code,
        CAST(NULL AS STRING) AS wet_desc,
        (miios.cartonperlayer * 100) + miios.layers AS ti_hi,
        cr.origcountryregionid as country_of_origin,
        case
         when erpt.name like '%% S/C' or erpt.name like '%% S/C %%' then 'Y'
         else 'N'
        end as scan_code_item_flag,
        erpt.description as item_description,
        pir.proforma_cost AS proforma_cost,
        pir.last_po_cost as last_po_cost,
        pir.sales_rep_cost AS sales_rep_cost,
        pir.comp_retail_srp as comp_srp,
        pir.actual_market_spread_calc_code as actual_market_spread_calc_code,
        pir.actual_market_spread_calc_rate as actual_market_spread_calc_rate,
        pir.product_grade as product_grade,
        pir.date_first_available_for_sale as date_first_available_for_sale,
        pir.common_srp as common_srp,
        pir.australian_made_and_grown as australian_made_and_grown,
        pir.cool_code as cool_code,
        pir.cool_code_level as cool_code_level,
        pic.state_category_code,
        pic.state_category_code_description,
        pic.national_category_code,
        pic.national_category_code_description,
        pic.national_category_manager_code,     
        pic.national_category_manager_name,
        pic.state_category_manager_code,
        pic.state_category_manager_name,
        pic.state,
        e.department AS product_dept,
        --pir.external_ranging_flag,
        CAST(NULL AS STRING) as external_ranging_flag,
        -- New fields for Item Critical Model (SOLUTION GAP 339961)
        it.createddatetime AS item_created_date,
        it.createdby AS item_created_by,
        CAST(NULL AS TIMESTAMP) AS eff_start_dt,
        CAST(NULL AS TIMESTAMP) AS eff_end_dt,
        'Y' AS active_flag,
        CAST(NULL AS DECIMAL(10,0)) AS created_batch_no,
        CAST(NULL AS DECIMAL(10,0)) AS updated_batch_no,
        CURRENT_TIMESTAMP() AS created_dt,
        CURRENT_TIMESTAMP() AS updated_dt,
        'MANUAL' AS created_by,
        'MANUAL' AS updated_by,
        20 AS source_system_cd
    FROM inventtable AS it
    LEFT JOIN coorule AS cr
        ON it.Itemid  = cr.Itemid
    LEFT JOIN (
        SELECT DISTINCT
            itemid,
            dataareaid,
            vendid,
            inventlocationidreqmain,
            reqpotype,
            covinventdimid,
            recid
        FROM reqitemtable
    ) AS rit
        ON it.itemid = rit.itemid
            AND rit.dataareaid = it.dataareaid
    LEFT JOIN inventdim AS id1
        ON rit.covinventdimid = id1.inventdimid
            AND id1.dataareaid = it.dataareaid
    LEFT JOIN cte_itm_gtins AS gtins
        ON it.itemid = gtins.itemid
            AND rit.vendid = gtins.metvendaccount
            AND it.dataareaid = gtins.dataareaid
    LEFT JOIN pe_item_categorymanager pic
        ON it.itemid=pic.item_id
            AND id1.inventlocationid = pic.location_id
    -- LEFT JOIN lh_sc_d365.inventitembarcode iib2
    --  ON it.itemid = iib2.itemid
    -- AND iib2.metvendaccount = rit.vendid
    -- AND iib2.metdefault = '1'
    -- AND iib2.unitid = 'EA'
    -- AND iib2.barcodesetupid = 'GTIN-14'
    LEFT JOIN inventitemsalessetup AS iiss
        ON it.itemid = iiss.itemid
            AND iiss.inventdimid = id1.inventdimid
            AND iiss.dataareaid = it.dataareaid
    LEFT JOIN metinventtable AS mit
        ON it.itemid = mit.itemid
            AND it.dataareaid = mit.dataareaid
    LEFT JOIN metinventitemordersetup AS miios
        ON it.itemid = miios.itemid
            AND id1.inventsiteid = miios.siteid
            AND miios.dataareaid = it.dataareaid
    LEFT JOIN metitemtype AS mityp
        ON miios.itemtype = mityp.itemtype
            AND it.dataareaid = mityp.dataareaid
    LEFT JOIN metreqitemtable AS mrit
        ON rit.recid = mrit.recid
            AND rit.dataareaid = mrit.dataareaid
    LEFT JOIN metsalesitemsubstitute AS msis
        ON it.itemid = msis.itemid
            AND it.dataareaid = msis.dataareaid
            AND id1.inventsiteid = msis.inventsiteid
            AND validto >= CURRENT_TIMESTAMP() and validfrom <= CURRENT_TIMESTAMP()
    LEFT JOIN mettariffitemcodebase AS mticb
        ON mticb.recid = mit.mettariffitemcodebaserecid
            AND mticb.dataareaid = mit.dataareaid
    LEFT JOIN globaloptionsetmetadata gom_cec 
        ON entityname = 'mettariffitemcodebase' and optionsetname = 'customsexcise' AND gom_cec.option = mticb.customsexcise
    LEFT JOIN inventtablemodule AS itm
        ON it.itemid = itm.itemid
            AND it.dataareaid = itm.dataareaid
            AND itm.moduletype = 0
    LEFT JOIN inventtablemodule AS itm1
        ON it.itemid = itm1.itemid
            AND it.dataareaid = itm1.dataareaid
            AND itm1.moduletype = 2
    LEFT JOIN cte_tax AS t
        ON it.dataareaid = t.dataareaid
            AND (itm.taxitemgroupid = t.taxitemgroup OR itm1.taxitemgroupid = t.taxitemgroup)
    LEFT JOIN vendtable AS vt
        ON rit.vendid = vt.accountnum
            AND rit.dataareaid = vt.dataareaid
    LEFT JOIN ecoresproduct AS erp
        ON erp.recid = it.product
    LEFT JOIN ecoresproducttranslation AS erpt
        ON it.product = erpt.product
    /*LEFT JOIN (
          -- not correct, this will explode the rows, should be joining the below with where era.name = "AustralianMade" / "Unit Pricing requied"
          -- USE CTE_ITM_ATTRS defined in the top
          -- The following should be CTE then joined multiple time with era.name = "<attribute>"
          -- if we are gettting 6 attributes then it should be joined 6 times each with different era.name = <attribute>
          -- This one returns will return mutliple rows = no . of attributes populated for that item
        SELECT DISTINCT era.name, ertv.textvalue, erbv.booleanvalue, eriv.recid
        FROM lh_sc_d365.ecoresinstancevalue eriv
        JOIN lh_sc_d365.ecoresattributevalue erav ON erav.instancevalue = eriv.recid
        JOIN lh_sc_d365.ecoresvalue erv ON erav.value = erv.recid
        LEFT JOIN lh_sc_d365.ecoresbooleanvalue erbv ON erav.value = erbv.recid  -- LEFT JOIN as it can be boolean or text
        LEFT JOIN lh_sc_d365.ecorestextvalue ertv ON erav.value = ertv.recid -- LEFT JOIN as it can be boolean or text
        JOIN lh_sc_d365.ecoresattribute era ON era.recid = erav.attribute
        AND era.name IN ('AustralianMade','Brand','Private label Y/N','CDS material type','Unit pricing required','Unit pricing UOM')
    ) e ON erpiv.recid = e.recid*/
    LEFT JOIN cte_itm_attrs AS e
        ON e.itemid = it.itemid
    LEFT JOIN ecoresproductcategory AS pc
        ON it.product = pc.product -- this returns more than one record for a particular product 100012
    LEFT JOIN ecorescategory AS l7
        ON l7.recid = pc.category AND l7.level = '7'
    LEFT JOIN ecorescategory AS l6
        ON l6.recid = l7.parentcategory
    LEFT JOIN ecorescategory AS l5
        ON l5.recid = l6.parentcategory
    LEFT JOIN ecorescategory AS l4
        ON l4.recid = l5.parentcategory
    LEFT JOIN ecorescategory AS l3
        ON l3.recid = l4.parentcategory
    LEFT JOIN ecorescategory AS l2
        ON l2.recid = l3.parentcategory
    LEFT JOIN ecorescategory AS l1
        ON l1.recid = l2.parentcategory
    LEFT JOIN vendtable AS v2
        ON vt.invoiceaccount = v2.accountnum
            AND vt.dataareaid = v2.dataareaid
    LEFT JOIN dirpartytable AS dpt
        ON v2.party = dpt.recid
            AND v2.dataareaid = dpt.dataareaid
    LEFT JOIN cte_invoice AS cin
        ON cin.party = dpt.recid
    LEFT JOIN inventlocation AS il
        ON id1.inventlocationid = il.inventlocationid
            AND il.inventlocationtype = '0' -- one to many there is 2 metwhsubentity for a product 211842 (050)
            AND il.metwhsubentity IS NOT NULL -- Adding this to remove the duplicates
    LEFT JOIN met_industrykeysetup AS miks
        ON il.metwhsubentity = miks.met_industrykey
    LEFT JOIN inventlocationlogisticslocation AS illl
        ON il.recid = illl.inventlocation
    LEFT JOIN logisticslocation AS ll
        ON illl.location = ll.recid
    LEFT JOIN logisticspostaladdress AS lpa
        ON ll.recid = lpa.location
            AND lpa.validfrom <= CURRENT_TIMESTAMP()
            AND lpa.validto >= CURRENT_TIMESTAMP()
    LEFT JOIN ( -- should return 1 row ?? if it returns multiple, then dupliate rows will be returned
        SELECT
            iib.itemid,
            iib.itembarcode
        FROM inventitembarcode AS iib
        INNER JOIN inventitempurchsetup AS iips
            ON iib.itemid = iips.itemid
        INNER JOIN inventdim AS id
            ON iips.inventdimid = id.inventdimid
                AND iib.unitid = iips.metpurchunit
                AND iib.unitid = 'EA'
                AND iib.barcodesetupid = 'PLU'
    ) AS iib3
        ON it.itemid = iib3.itemid
    LEFT JOIN metsalesitemsubstitutionparentchild AS msispc
        ON it.itemid = msispc.childitemid
            AND id1.inventsiteid = msispc.inventsiteid-- This has 1 to many join, so i added invent site id join
    LEFT JOIN metwhsphysdimuomsite AS mwpdus
        ON it.itemid = mwpdus.itemid
            AND id1.inventsiteid = mwpdus.siteid
            AND mwpdus.uom = 'EA'
    LEFT JOIN (
        SELECT DISTINCT
            iips.itemid,
            iips.inventdimid,
            iips.metpurchunit
        FROM inventitempurchsetup AS iips
        INNER JOIN inventdim AS id
            ON iips.inventdimid = id.inventdimid
    ) AS purch
        ON it.itemid = purch.itemid
            AND rit.covinventdimid = purch.inventdimid
    LEFT JOIN unitofmeasure AS puomfr
        ON purch.metpurchunit = puomfr.symbol
    LEFT JOIN unitofmeasure AS puomto
        ON puomto.symbol = 'EA'
    LEFT JOIN unitofmeasureconversion AS puomc
        ON puomfr.recid = puomc.fromunitofmeasure
            AND puomto.recid = puomc.tounitofmeasure
            AND it.product = puomc.product
    LEFT JOIN (
        SELECT
            iiss.itemid,
            iiss.inventdimid,
            iiss.metsalesunit
        FROM inventitemsalessetup AS iiss
        INNER JOIN inventdim AS id
            ON iiss.inventdimid = id.inventdimid
    ) AS sale
        ON it.itemid = sale.itemid
            AND rit.covinventdimid = sale.inventdimid
    LEFT JOIN unitofmeasure AS suomfr
        ON sale.metsalesunit = suomfr.symbol
    LEFT JOIN unitofmeasure AS suomto
        ON suomto.symbol = 'EA'
    LEFT JOIN unitofmeasureconversion AS suomc
        ON suomfr.recid = suomc.fromunitofmeasure
            AND suomto.recid = suomc.tounitofmeasure
            AND it.product = suomc.product
    LEFT JOIN inventbuyergroup AS ibg
        ON mrit.itembuyergroupid = ibg.group
            AND mrit.dataareaid = ibg.dataareaid
    LEFT JOIN hcmworker AS hcmw1
        ON ibg.metmanager = hcmw1.recid
    LEFT JOIN dirpartytable AS dpt1
        ON hcmw1.person = dpt1.recid
    LEFT JOIN hcmworker AS hcmw2
        ON ibg.metorderer = hcmw2.recid
    LEFT JOIN dirpartytable AS dpt2
        ON hcmw2.person = dpt2.recid
    LEFT JOIN hmimitemmaterial AS him
        ON him.itemid = it.itemid -- the product 260346 causing duplicate
    LEFT JOIN methmimitemmaterial AS mhim
        ON him.recid = mhim.recid
    LEFT JOIN (
        SELECT
            iips.itemid,
            iips.stopped,
            iips.leadtime,
            iips.lowestqty,
            iips.metpurchunit,
            miios.inventdimid
        FROM inventitempurchsetup AS iips
        INNER JOIN metinventitemordersetup AS miios
            ON miios.itemid = iips.itemid AND miios.inventdimid = iips.inventdimid
        INNER JOIN metitemstatustable AS mist
            ON mist.itemstatus = miios.itemstatus AND mist.dataareaid = miios.dataareaid
    ) AS iips
        ON iips.itemid = it.itemid AND iips.inventdimid = id1.inventdimid
    LEFT JOIN (
        SELECT
            iiss.itemid,
            iiss.multipleqty,
            iiss.metaltsalesunit,
            iiss.metsalesunit,
            iiss.inventdimid
        FROM inventitemsalessetup AS iiss
        INNER JOIN metinventitemordersetup AS miios
            ON miios.itemid = iiss.itemid AND miios.inventdimid = iiss.inventdimid
        INNER JOIN metitemstatustable AS mist
            ON mist.itemstatus = miios.itemstatus AND mist.status = 1
    ) AS iiss1
        ON it.itemid = iiss1.itemid AND iiss1.inventdimid = rit.covinventdimid
    LEFT JOIN metvendsitesettingssetup AS mvsss
        ON rit.vendid = mvsss.assignedvendoraccount
            AND id1.inventsiteid = mvsss.assignedsite
            AND id1.inventlocationid = mvsss.assignedwh
            AND mvsss.dataareaid = rit.dataareaid
    LEFT JOIN pe_item_ref AS pir
        ON it.itemid = pir.item_id
            AND pir.location_id = id1.inventlocationid
    WHERE
        it.dataareaid IN ('1000', '2000')
),

final_with_rn AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY dataareaid, product_cd, brch_num
            ORDER BY product_cd, brch_num
        ) AS rn
    FROM final
    WHERE COALESCE(bus_pillar_cd, '') <> '' -- exclude records with null/empty bus_pillar_cd
        AND COALESCE(pillar_state_cd, '') <> '' -- exclude records with null/empty pillar_state_cd
)

SELECT * 
FROM final_with_rn
WHERE rn = 1
