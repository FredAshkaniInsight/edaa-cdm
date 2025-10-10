# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   }
# META }

# MARKDOWN ********************

# [comment]: # (Attach Default Lakehouse Markdown Cell)
# # 📌 Attach Default Lakehouse
# ❗**Note the code in the cell that follows is required to programatically attach the lakehouse and enable the running of spark.sql(). If this cell fails simply restart your session as this cell MUST be the first command executed on session start.**

# CELL ********************

# MAGIC %%configure
# MAGIC {
# MAGIC     "defaultLakehouse": {  
# MAGIC         "name": "lh_cdm_cmn",
# MAGIC     }
# MAGIC }

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# # 📦 Pip
# Pip installs reqired specifically for this template should occur here

# CELL ********************

# No pip installs needed for this notebook

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# # 🔗 Imports

# CELL ********************

from notebookutils import mssparkutils # type: ignore

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# # #️⃣ Functions

# CELL ********************

def pre_execute_notebook(notebook_file):

    try:
        mssparkutils.notebook.run(notebook_file, {{ notebook_timeout }})
        status = 'PreExecute Notebook Executed'
        error = None
    except Exception as e:
        status = 'No PreExecute Notebook Found'
        error = str(e)

    return status

def post_execute_notebook(notebook_file):

    try:
        mssparkutils.notebook.run(notebook_file, {{ notebook_timeout }})
        status = 'PostExecute Notebook Executed'
        error = None
    except Exception as e:
        status = 'No PostExecute Notebook Found'
        error = str(e)

    return status

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# # Pre-Execution Python Script

# MARKDOWN ********************

# # Declare and Execute Pre-Execution Notebook

# CELL ********************

#Read the context of the notebook
notebook_info = mssparkutils.runtime.context

# Extract the currentNotebookName from the dictionary
current_notebook_name = notebook_info.get("currentNotebookName")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Execute Pre-Execute Notebook
preexecute_notebook_name  = current_notebook_name+ ".preexecute"
pre_execute_notebook(preexecute_notebook_name)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# # Declare and Execute SQL Statements

# CELL ********************


sql = '''
        create or replace table lh_cdm_int.dim_item_d365
      as
WITH inventitembarcode AS (
    SELECT * FROM lh_sc_d365.inventitembarcode
),
inventtable AS (
    SELECT * FROM lh_sc_d365.inventtable
),
ecoresproduct AS (
    SELECT * FROM lh_sc_d365.ecoresproduct
),
ecoresproductinstancevalue AS (
    SELECT * FROM lh_sc_d365.ecoresproductinstancevalue
),
ecoresinstancevalue AS (
    SELECT * FROM lh_sc_d365.ecoresinstancevalue
),
ecoresattributevalue AS (
    SELECT * FROM lh_sc_d365.ecoresattributevalue
),
ecoresvalue AS (
    SELECT * FROM lh_sc_d365.ecoresvalue
),
ecoresattribute AS (
    SELECT * FROM lh_sc_d365.ecoresattribute
),
ecoresbooleanvalue AS (
    SELECT * FROM lh_sc_d365.ecoresbooleanvalue
),
ecorestextvalue AS (
    SELECT * FROM lh_sc_d365.ecorestextvalue
),
taxonitem AS (
    SELECT * FROM lh_sc_d365.taxonitem
),
taxtable AS (
    SELECT * FROM lh_sc_d365.taxtable
),
taxdata AS (
    SELECT * FROM lh_sc_d365.taxdata
),
logisticspostaladdress AS (
    SELECT * FROM lh_sc_d365.logisticspostaladdress
),
logisticslocation AS (
    SELECT * FROM lh_sc_d365.logisticslocation
),
dirpartylocation AS (
    SELECT * FROM lh_sc_d365.dirpartylocation
),
dirpartylocationrole AS (
    SELECT * FROM lh_sc_d365.dirpartylocationrole
),
logisticslocationrole AS (
    SELECT * FROM lh_sc_d365.logisticslocationrole
),
reqitemtable AS (
    SELECT * FROM lh_sc_d365.reqitemtable
),
inventdim AS (
    SELECT * FROM lh_sc_d365.inventdim
),
inventitemsalessetup AS (
    SELECT * FROM lh_sc_d365.inventitemsalessetup
),
metinventtable AS (
    SELECT * FROM lh_sc_d365.metinventtable
),
metinventitemordersetup AS (
    SELECT * FROM lh_sc_d365.metinventitemordersetup
),
metitemtype AS (
    SELECT * FROM lh_sc_d365.metitemtype
),
metreqitemtable AS (
    SELECT * FROM lh_sc_d365.metreqitemtable
),
metsalesitemsubstitute AS (
    SELECT * FROM lh_sc_d365.metsalesitemsubstitute
),
mettariffitemcodebase AS (
    SELECT * FROM lh_sc_d365.mettariffitemcodebase
),
inventtablemodule AS (
    SELECT * FROM lh_sc_d365.inventtablemodule
),
vendtable AS (
    SELECT * FROM lh_sc_d365.vendtable
),
ecoresproducttranslation AS (
    SELECT * FROM lh_sc_d365.ecoresproducttranslation
),
ecoresproductcategory AS (
    SELECT * FROM lh_sc_d365.ecoresproductcategory
),
ecorescategory AS (
    SELECT * FROM lh_sc_d365.ecorescategory
),
dirpartytable AS (
    SELECT * FROM lh_sc_d365.dirpartytable
),
inventlocation AS (
    SELECT * FROM lh_sc_d365.inventlocation
),
met_industrykeysetup AS (
    SELECT * FROM lh_sc_d365.met_industrykeysetup
),
inventlocationlogisticslocation AS (
    SELECT * FROM lh_sc_d365.inventlocationlogisticslocation
),
inventitempurchsetup AS (
    SELECT * FROM lh_sc_d365.inventitempurchsetup
),
metsalesitemsubstitutionparentchild AS (
    SELECT * FROM lh_sc_d365.metsalesitemsubstitutionparentchild
),
metwhsphysdimuomsite AS (
    SELECT * FROM lh_sc_d365.metwhsphysdimuomsite
),
unitofmeasure AS (
    SELECT * FROM lh_sc_d365.unitofmeasure
),
unitofmeasureconversion AS (
    SELECT * FROM lh_sc_d365.unitofmeasureconversion
),
inventbuyergroup AS (
    SELECT * FROM lh_sc_d365.inventbuyergroup
),
hcmworker AS (
    SELECT * FROM lh_sc_d365.hcmworker
),
hmimitemmaterial AS (
    SELECT * FROM lh_sc_d365.hmimitemmaterial
),
methmimitemmaterial AS (
    SELECT * FROM lh_sc_d365.methmimitemmaterial
),
metitemstatustable AS (
    SELECT * FROM lh_sc_d365.metitemstatustable
),
metvendsitesettingssetup AS (
    SELECT * FROM lh_sc_d365.metvendsitesettingssetup
),
cte_itm_gtins AS (
    SELECT
        dataareaid,
        itemid,
        metvendaccount,
        MAX(CASE WHEN unitid = 'EA' THEN itembarcode ELSE NULL END) AS gtin,
        MAX(CASE WHEN unitid LIKE 'inner%' THEN itembarcode ELSE NULL END) AS inner_gtin,
        MAX(CASE WHEN unitid LIKE 'outer%' THEN itembarcode ELSE NULL END) AS outer_gtin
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
        MAX(CASE WHEN name = 'Australian Made' THEN textvalue ELSE NULL END) AS australian_made,
        MAX(CASE WHEN name = 'Brand' THEN textvalue ELSE NULL END) AS brand,
        MAX(CASE WHEN name = 'Private label' THEN textvalue ELSE NULL END) AS private_label,
        MAX(CASE WHEN name = 'CDS material type' THEN textvalue ELSE NULL END) AS cds_material_type,
        MAX(CASE WHEN name = 'Unit pricing required' THEN textvalue ELSE NULL END) AS unit_pricing_reqd,
        MAX(CASE WHEN name = 'Unit pricing UOM' THEN textvalue ELSE NULL END) AS unit_pricing_uom
    FROM (
        -- Inner query to gather item attributes and their values
        SELECT
            it.itemid,
            era.name,
            ertv.textvalue,
            erbv.booleanvalue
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
                    'Unit pricing UOM'
                )
        LEFT JOIN ecoresbooleanvalue AS erbv
            ON erav.value = erbv.recid
        LEFT JOIN ecorestextvalue AS ertv
            ON erav.value = ertv.recid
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
        CAST(NULL AS BIGINT) AS item_sk,
        it.dataareaid AS dataareaid,
        it.itemid AS product_cd,
        CAST(NULL AS STRING) AS country_cd,
        CAST(NULL AS STRING) AS comp_cd,
        CAST(NULL AS STRING) AS mn_comp_cd,
        miks.met_businesspillar AS bus_pillar_cd, --JW (how to JOIN lh_sc_d365.dbo.InventLocation table?)
        CASE
            WHEN vt.accountnum LIKE '11%' THEN 'NSW'
            WHEN vt.accountnum LIKE '12%' THEN 'VIC'
            WHEN vt.accountnum LIKE '13%' THEN 'QLD'
            WHEN vt.accountnum LIKE '14%' THEN 'WA'
            WHEN vt.accountnum LIKE '15%' THEN 'SA'
            WHEN vt.accountnum LIKE '16%' THEN 'NT'
            WHEN vt.accountnum LIKE '17%' THEN 'TAS'
            WHEN vt.accountnum LIKE '18%' THEN 'ACT'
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
        e.brand AS brand_nm,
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
        -- CASE WHEN e.name =  'Levy type' THEN e.textvalue END AS LEVY_TYPE,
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
        mticb.customsexcise AS customs_excise_cd,
        CAST(NULL AS STRING) AS direct_product_ind,
        CAST(NULL AS STRING) AS product_conversion_cd,
        mit.itemstatus AS product_status_national_cd,
        CAST(NULL AS STRING) AS product_status_branch_cd,
        CAST(NULL AS STRING) AS restricted_product_ind,
        CAST(NULL AS DECIMAL(9,0)) AS retail_pack_qty,
        CASE WHEN mticb.customsexcise IS NOT NULL THEN 'Y' ELSE 'N' END AS under_bond_ind,
        --CASE WHEN e.name = 'Brand' THEN LEFT(e.textvalue,CHARINDEX('-',textvalue)-1) END AS BRAND_CD,
        CAST(NULL AS STRING) AS retail_department_cd,
        CAST(NULL AS STRING) AS retail_department_nm,
        CAST(NULL AS STRING) AS retail_product_cd,
        CAST(NULL AS STRING) AS fresh_ind,
        miios.itemstatus AS product_status_flg,
        miios.retailpacksize AS product_pack_qty,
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
        CAST(NULL AS STRING) AS cool_code,
        CAST(NULL AS STRING) AS cool_code_level,
        --CASE WHEN e.name = 'Australian Made' THEN e.booleanvalue END AS AUSTRALIAN_MADE_AND_GROWN_FLAG, -- There is no such product attribute
        CAST(NULL AS STRING) AS food_non_food_flag,
        mit.dispatchlimit AS despatch_limit_days,
        it.pdsbestbefore AS receiving_limit_days,
        CAST(NULL AS DOUBLE) AS market_cost_per_retailer_case,
        CAST(NULL AS DOUBLE) AS standard_cost_per_retailer_case,
        CAST(NULL AS DOUBLE) AS new_line_base_srp,
        CAST(NULL AS DOUBLE) AS strata_amount,
        miios.tempitempackchg AS temporary_product_code,
        CAST(NULL AS STRING) AS final_product_code,
        CAST(NULL AS STRING) AS temporary_product_flag,
        CAST(NULL AS STRING) AS common_srp,
        CAST(NULL AS STRING) AS unit_of_measure,
        CAST(NULL AS DOUBLE) AS units_per_pallet,
        mrit.itembuyergroupid AS buyer_number,
        CASE WHEN iiss.metaltsalesunit IS NOT NULL THEN 'Y' ELSE 'N' END AS broken_case_code,
        rit.vendid AS buyfrom_vendor,
        miios.cdscontainerregnumber AS cds_container_regnno,
        mit.cigsleevecontents AS cigs_sleeve_contents,
        --CASE WHEN e.name = 'Consumer GST exempt' THEN e.textvalue ELSE NULL END AS CONSUMER_GST_EXEMPT,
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
        --CASE WHEN e.name = 'RateableItem' THEN e.booleanvalue ELSE NULL END AS RATABLE_ITEM_FLAG,  -- There is no such product attribute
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
        -- CASE WHEN e.name = 'Price by weight' THEN e.booleanvalue END AS CATCH_WEIGHT_CODE,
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
        --CASE WHEN e.name = 'Department' THEN e.booleanvalue END AS DEPARTMENT_ID, -- There is no such product attribute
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
            AND id1.inventsiteid = msis.inventsiteid -- added this join to get unique record -- still there is a product 369433 with 2 different substitution code - verify the join
    LEFT JOIN mettariffitemcodebase AS mticb
        ON mticb.recid = mit.mettariffitemcodebaserecid
            AND mticb.dataareaid = mit.dataareaid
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
    WHERE
        it.dataareaid IN ('1000', '2000')
)
SELECT * FROM final'''

for s in sql.split(';\n'):
    spark.sql(s)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# # 🛑 Execution Stop

# CELL ********************

# Execute Post-Execute Notebook
postexecute_notebook_name  = current_notebook_name + ".postexecute"
post_execute_notebook(postexecute_notebook_name)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

#Exit to prevent spark sql debug cell running 
mssparkutils.notebook.exit("value string")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# # SPARK SQL Cells for Debugging

# CELL ********************

# MAGIC %%sql
# MAGIC         create or replace table lh_cdm_int.dim_item_d365
# MAGIC       as
# MAGIC WITH inventitembarcode AS (
# MAGIC     SELECT * FROM lh_sc_d365.inventitembarcode
# MAGIC ),
# MAGIC inventtable AS (
# MAGIC     SELECT * FROM lh_sc_d365.inventtable
# MAGIC ),
# MAGIC ecoresproduct AS (
# MAGIC     SELECT * FROM lh_sc_d365.ecoresproduct
# MAGIC ),
# MAGIC ecoresproductinstancevalue AS (
# MAGIC     SELECT * FROM lh_sc_d365.ecoresproductinstancevalue
# MAGIC ),
# MAGIC ecoresinstancevalue AS (
# MAGIC     SELECT * FROM lh_sc_d365.ecoresinstancevalue
# MAGIC ),
# MAGIC ecoresattributevalue AS (
# MAGIC     SELECT * FROM lh_sc_d365.ecoresattributevalue
# MAGIC ),
# MAGIC ecoresvalue AS (
# MAGIC     SELECT * FROM lh_sc_d365.ecoresvalue
# MAGIC ),
# MAGIC ecoresattribute AS (
# MAGIC     SELECT * FROM lh_sc_d365.ecoresattribute
# MAGIC ),
# MAGIC ecoresbooleanvalue AS (
# MAGIC     SELECT * FROM lh_sc_d365.ecoresbooleanvalue
# MAGIC ),
# MAGIC ecorestextvalue AS (
# MAGIC     SELECT * FROM lh_sc_d365.ecorestextvalue
# MAGIC ),
# MAGIC taxonitem AS (
# MAGIC     SELECT * FROM lh_sc_d365.taxonitem
# MAGIC ),
# MAGIC taxtable AS (
# MAGIC     SELECT * FROM lh_sc_d365.taxtable
# MAGIC ),
# MAGIC taxdata AS (
# MAGIC     SELECT * FROM lh_sc_d365.taxdata
# MAGIC ),
# MAGIC logisticspostaladdress AS (
# MAGIC     SELECT * FROM lh_sc_d365.logisticspostaladdress
# MAGIC ),
# MAGIC logisticslocation AS (
# MAGIC     SELECT * FROM lh_sc_d365.logisticslocation
# MAGIC ),
# MAGIC dirpartylocation AS (
# MAGIC     SELECT * FROM lh_sc_d365.dirpartylocation
# MAGIC ),
# MAGIC dirpartylocationrole AS (
# MAGIC     SELECT * FROM lh_sc_d365.dirpartylocationrole
# MAGIC ),
# MAGIC logisticslocationrole AS (
# MAGIC     SELECT * FROM lh_sc_d365.logisticslocationrole
# MAGIC ),
# MAGIC reqitemtable AS (
# MAGIC     SELECT * FROM lh_sc_d365.reqitemtable
# MAGIC ),
# MAGIC inventdim AS (
# MAGIC     SELECT * FROM lh_sc_d365.inventdim
# MAGIC ),
# MAGIC inventitemsalessetup AS (
# MAGIC     SELECT * FROM lh_sc_d365.inventitemsalessetup
# MAGIC ),
# MAGIC metinventtable AS (
# MAGIC     SELECT * FROM lh_sc_d365.metinventtable
# MAGIC ),
# MAGIC metinventitemordersetup AS (
# MAGIC     SELECT * FROM lh_sc_d365.metinventitemordersetup
# MAGIC ),
# MAGIC metitemtype AS (
# MAGIC     SELECT * FROM lh_sc_d365.metitemtype
# MAGIC ),
# MAGIC metreqitemtable AS (
# MAGIC     SELECT * FROM lh_sc_d365.metreqitemtable
# MAGIC ),
# MAGIC metsalesitemsubstitute AS (
# MAGIC     SELECT * FROM lh_sc_d365.metsalesitemsubstitute
# MAGIC ),
# MAGIC mettariffitemcodebase AS (
# MAGIC     SELECT * FROM lh_sc_d365.mettariffitemcodebase
# MAGIC ),
# MAGIC inventtablemodule AS (
# MAGIC     SELECT * FROM lh_sc_d365.inventtablemodule
# MAGIC ),
# MAGIC vendtable AS (
# MAGIC     SELECT * FROM lh_sc_d365.vendtable
# MAGIC ),
# MAGIC ecoresproducttranslation AS (
# MAGIC     SELECT * FROM lh_sc_d365.ecoresproducttranslation
# MAGIC ),
# MAGIC ecoresproductcategory AS (
# MAGIC     SELECT * FROM lh_sc_d365.ecoresproductcategory
# MAGIC ),
# MAGIC ecorescategory AS (
# MAGIC     SELECT * FROM lh_sc_d365.ecorescategory
# MAGIC ),
# MAGIC dirpartytable AS (
# MAGIC     SELECT * FROM lh_sc_d365.dirpartytable
# MAGIC ),
# MAGIC inventlocation AS (
# MAGIC     SELECT * FROM lh_sc_d365.inventlocation
# MAGIC ),
# MAGIC met_industrykeysetup AS (
# MAGIC     SELECT * FROM lh_sc_d365.met_industrykeysetup
# MAGIC ),
# MAGIC inventlocationlogisticslocation AS (
# MAGIC     SELECT * FROM lh_sc_d365.inventlocationlogisticslocation
# MAGIC ),
# MAGIC inventitempurchsetup AS (
# MAGIC     SELECT * FROM lh_sc_d365.inventitempurchsetup
# MAGIC ),
# MAGIC metsalesitemsubstitutionparentchild AS (
# MAGIC     SELECT * FROM lh_sc_d365.metsalesitemsubstitutionparentchild
# MAGIC ),
# MAGIC metwhsphysdimuomsite AS (
# MAGIC     SELECT * FROM lh_sc_d365.metwhsphysdimuomsite
# MAGIC ),
# MAGIC unitofmeasure AS (
# MAGIC     SELECT * FROM lh_sc_d365.unitofmeasure
# MAGIC ),
# MAGIC unitofmeasureconversion AS (
# MAGIC     SELECT * FROM lh_sc_d365.unitofmeasureconversion
# MAGIC ),
# MAGIC inventbuyergroup AS (
# MAGIC     SELECT * FROM lh_sc_d365.inventbuyergroup
# MAGIC ),
# MAGIC hcmworker AS (
# MAGIC     SELECT * FROM lh_sc_d365.hcmworker
# MAGIC ),
# MAGIC hmimitemmaterial AS (
# MAGIC     SELECT * FROM lh_sc_d365.hmimitemmaterial
# MAGIC ),
# MAGIC methmimitemmaterial AS (
# MAGIC     SELECT * FROM lh_sc_d365.methmimitemmaterial
# MAGIC ),
# MAGIC metitemstatustable AS (
# MAGIC     SELECT * FROM lh_sc_d365.metitemstatustable
# MAGIC ),
# MAGIC metvendsitesettingssetup AS (
# MAGIC     SELECT * FROM lh_sc_d365.metvendsitesettingssetup
# MAGIC ),
# MAGIC cte_itm_gtins AS (
# MAGIC     SELECT
# MAGIC         dataareaid,
# MAGIC         itemid,
# MAGIC         metvendaccount,
# MAGIC         MAX(CASE WHEN unitid = 'EA' THEN itembarcode ELSE NULL END) AS gtin,
# MAGIC         MAX(CASE WHEN unitid LIKE 'inner%' THEN itembarcode ELSE NULL END) AS inner_gtin,
# MAGIC         MAX(CASE WHEN unitid LIKE 'outer%' THEN itembarcode ELSE NULL END) AS outer_gtin
# MAGIC     FROM inventitembarcode
# MAGIC     GROUP BY
# MAGIC         dataareaid,
# MAGIC         itemid,
# MAGIC         metvendaccount
# MAGIC ),
# MAGIC -- Returns flat row per item as
# MAGIC -- itemid, australian_made, brand, private_label,cds_material_type, unit_pricing_reqd, unit_pricing_uom
# MAGIC cte_itm_attrs AS (
# MAGIC     -- Common Table Expression (CTE) to aggregate item attributes
# MAGIC     SELECT
# MAGIC         itemid, -- Key product number
# MAGIC         -- Use MAX with CASE to pivot attribute values into columns
# MAGIC         -- List all the attributes you need, ensuring to select boolean or text values
# MAGIC         -- based on the type of the attribute value. In the below example all of them assumed text values
# MAGIC         -- The following is for Item / Product.
# MAGIC         -- Note: "Australian Made" doesn't exist in the UI, and the names have been
# MAGIC         -- aligned to match the UI: "Brand" from "item brand" and "Private label"
# MAGIC         -- as "Private label Y/N".
# MAGIC         MAX(CASE WHEN name = 'Australian Made' THEN textvalue ELSE NULL END) AS australian_made,
# MAGIC         MAX(CASE WHEN name = 'Brand' THEN textvalue ELSE NULL END) AS brand,
# MAGIC         MAX(CASE WHEN name = 'Private label' THEN textvalue ELSE NULL END) AS private_label,
# MAGIC         MAX(CASE WHEN name = 'CDS material type' THEN textvalue ELSE NULL END) AS cds_material_type,
# MAGIC         MAX(CASE WHEN name = 'Unit pricing required' THEN textvalue ELSE NULL END) AS unit_pricing_reqd,
# MAGIC         MAX(CASE WHEN name = 'Unit pricing UOM' THEN textvalue ELSE NULL END) AS unit_pricing_uom
# MAGIC     FROM (
# MAGIC         -- Inner query to gather item attributes and their values
# MAGIC         SELECT
# MAGIC             it.itemid,
# MAGIC             era.name,
# MAGIC             ertv.textvalue,
# MAGIC             erbv.booleanvalue
# MAGIC         FROM inventtable AS it
# MAGIC         JOIN ecoresproduct AS erp
# MAGIC             ON erp.recid = it.product
# MAGIC         JOIN ecoresproductinstancevalue AS erpiv
# MAGIC             ON erpiv.product = erp.recid
# MAGIC         JOIN ecoresinstancevalue AS eriv
# MAGIC             ON erpiv.recid = eriv.recid
# MAGIC         JOIN ecoresattributevalue AS erav
# MAGIC             ON erav.instancevalue = eriv.recid
# MAGIC         JOIN ecoresvalue AS erv
# MAGIC             ON erav.value = erv.recid
# MAGIC         JOIN ecoresattribute AS era
# MAGIC             -- Filter attributes to only those of interest
# MAGIC             ON era.recid = erav.attribute
# MAGIC                 AND era.name IN (
# MAGIC                     'Australian Made',
# MAGIC                     'Brand',
# MAGIC                     'Private label',
# MAGIC                     'CDS material type',
# MAGIC                     'Unit pricing required',
# MAGIC                     'Unit pricing UOM'
# MAGIC                 )
# MAGIC         LEFT JOIN ecoresbooleanvalue AS erbv
# MAGIC             ON erav.value = erbv.recid
# MAGIC         LEFT JOIN ecorestextvalue AS ertv
# MAGIC             ON erav.value = ertv.recid
# MAGIC     ) AS pattrs
# MAGIC     -- Group by itemid to aggregate the attributes for each item
# MAGIC     GROUP BY
# MAGIC         itemid
# MAGIC ),
# MAGIC cte_tax AS (
# MAGIC     SELECT
# MAGIC         toi.dataareaid,
# MAGIC         toi.taxitemgroup,
# MAGIC         MAX(CASE WHEN tt.taxaccountgroup = 'GST' THEN toi.taxcode ELSE NULL END) AS gstcode,
# MAGIC         MAX(CASE WHEN tt.taxaccountgroup = 'WET' THEN toi.taxcode ELSE NULL END) AS wetcode,
# MAGIC         MAX(CASE WHEN tt.taxaccountgroup = 'GST' THEN td.taxvalue ELSE 0 END) AS gstrate,
# MAGIC         MAX(CASE WHEN tt.taxaccountgroup = 'WET' THEN td.taxvalue ELSE 0 END) AS wetrate
# MAGIC     FROM taxonitem AS toi
# MAGIC     INNER JOIN taxtable AS tt
# MAGIC         ON toi.taxcode = tt.taxcode
# MAGIC             AND toi.dataareaid = tt.dataareaid
# MAGIC     INNER JOIN taxdata AS td
# MAGIC         ON toi.taxcode = td.taxcode
# MAGIC             AND toi.dataareaid = td.dataareaid
# MAGIC     GROUP BY
# MAGIC         toi.dataareaid,
# MAGIC         toi.taxitemgroup
# MAGIC ),
# MAGIC cte_invoice AS (
# MAGIC     SELECT
# MAGIC         party,
# MAGIC         street,
# MAGIC         countryregionid,
# MAGIC         city,
# MAGIC         state,
# MAGIC         zipcode
# MAGIC     FROM (
# MAGIC         SELECT
# MAGIC             invpartylocation.party AS party,
# MAGIC             invlogisticspostaladdress.street AS street,
# MAGIC             invlogisticspostaladdress.countryregionid AS countryregionid,
# MAGIC             invlogisticspostaladdress.city AS city,
# MAGIC             invlogisticspostaladdress.state AS state,
# MAGIC             invlogisticspostaladdress.zipcode AS zipcode,
# MAGIC             ROW_NUMBER() OVER (PARTITION BY invpartylocation.party ORDER BY invpartylocation.party) AS rn
# MAGIC         FROM logisticspostaladdress AS invlogisticspostaladdress
# MAGIC         LEFT JOIN logisticslocation AS invlocation
# MAGIC             ON invlocation.recid = invlogisticspostaladdress.location
# MAGIC         JOIN dirpartylocation AS invpartylocation
# MAGIC             ON invpartylocation.location = invlocation.recid
# MAGIC         LEFT JOIN dirpartylocationrole AS invpartylocationrole
# MAGIC             ON invpartylocationrole.partylocation = invpartylocation.recid
# MAGIC                 AND invpartylocationrole.locationrole = invpartylocation.recid
# MAGIC         LEFT JOIN (
# MAGIC             SELECT
# MAGIC                 dplrii.*,
# MAGIC                 llri.name AS llri_name,
# MAGIC                 llri.type AS llri_type
# MAGIC             FROM dirpartylocationrole AS dplrii
# MAGIC             INNER JOIN logisticslocationrole AS llri
# MAGIC                 ON llri.recid = dplrii.locationrole
# MAGIC                     AND llri.type = 1
# MAGIC         ) AS dplri
# MAGIC             ON dplri.partylocation = invpartylocation.recid
# MAGIC         WHERE
# MAGIC             invlogisticspostaladdress.validfrom <= CURRENT_TIMESTAMP()
# MAGIC             AND invlogisticspostaladdress.validto >= CURRENT_TIMESTAMP()
# MAGIC             AND llri_type = 1
# MAGIC     ) AS d
# MAGIC     WHERE rn = 1
# MAGIC ),
# MAGIC final AS (
# MAGIC     SELECT
# MAGIC         CAST(NULL AS BIGINT) AS item_sk,
# MAGIC         it.dataareaid AS dataareaid,
# MAGIC         it.itemid AS product_cd,
# MAGIC         CAST(NULL AS STRING) AS country_cd,
# MAGIC         CAST(NULL AS STRING) AS comp_cd,
# MAGIC         CAST(NULL AS STRING) AS mn_comp_cd,
# MAGIC         miks.met_businesspillar AS bus_pillar_cd, --JW (how to JOIN lh_sc_d365.dbo.InventLocation table?)
# MAGIC         CASE
# MAGIC             WHEN vt.accountnum LIKE '11%' THEN 'NSW'
# MAGIC             WHEN vt.accountnum LIKE '12%' THEN 'VIC'
# MAGIC             WHEN vt.accountnum LIKE '13%' THEN 'QLD'
# MAGIC             WHEN vt.accountnum LIKE '14%' THEN 'WA'
# MAGIC             WHEN vt.accountnum LIKE '15%' THEN 'SA'
# MAGIC             WHEN vt.accountnum LIKE '16%' THEN 'NT'
# MAGIC             WHEN vt.accountnum LIKE '17%' THEN 'TAS'
# MAGIC             WHEN vt.accountnum LIKE '18%' THEN 'ACT'
# MAGIC             WHEN vt.vendgroup = 'ZTV1' THEN lpa.state
# MAGIC             ELSE cin.state
# MAGIC         END AS pillar_state_cd,
# MAGIC         CAST(NULL AS STRING) AS mn_comp_nm,
# MAGIC         CAST(NULL AS STRING) AS country_nm,
# MAGIC         CAST(NULL AS STRING) AS country_formal_nm,
# MAGIC         CAST(NULL AS STRING) AS comp_nm,
# MAGIC         CAST(NULL AS STRING) AS bus_pillar_nm,
# MAGIC         CAST(NULL AS STRING) AS division_cd,
# MAGIC         CAST(NULL AS STRING) AS division_nm,
# MAGIC         CAST(NULL AS STRING) AS pillar_state_nm,
# MAGIC         CAST(NULL AS STRING) AS pillar_state_num,
# MAGIC         id1.inventlocationid AS brch_num,
# MAGIC         CAST(NULL AS STRING) AS brch_long_nm,
# MAGIC         CAST(NULL AS STRING) AS brch_short_nm,
# MAGIC         erpt.name AS product_desc,
# MAGIC         e.brand AS brand_nm,
# MAGIC         CAST(NULL AS STRING) AS sub_brand_nm,
# MAGIC         l3.code AS msc_section_cd,
# MAGIC         l3.name AS msc_section_nm,
# MAGIC         l4.code AS msc_dept_cd,
# MAGIC         l4.name AS msc_dept_nm,
# MAGIC         l5.code AS msc_category_cd,
# MAGIC         l5.name AS msc_category_nm,
# MAGIC         l6.code AS msc_commodity_cd,
# MAGIC         l6.name AS msc_commodity_nm,
# MAGIC         l7.code AS msc_sub_comm_cd,
# MAGIC         l7.name AS msc_sub_comm_nm,
# MAGIC         CAST(NULL AS STRING) AS primary_supp_cd,
# MAGIC         CAST(NULL AS STRING) AS primary_supp_nm,
# MAGIC         vt.invoiceaccount AS pay_to_supp_cd,
# MAGIC         miios.subrangeid AS sub_range_cd,
# MAGIC         miios.subrangedesc AS sub_range_nm,
# MAGIC         gtins.gtin AS gti_num,
# MAGIC         CASE WHEN itm1.moduletype = '2' THEN t.gstrate END AS gst_rate,
# MAGIC         CASE WHEN t.gstrate = '0' AND itm.moduletype = '2' THEN 'N' ELSE 'Y' END AS gst_applicable_ind,
# MAGIC         CASE WHEN t.wetrate = '0' THEN 'Y' ELSE 'N' END AS wet_applicable_ind, --This needs to be verified, wetrate = 0, then  IND should be N.
# MAGIC         CAST(NULL AS STRING) AS ratability_cd,
# MAGIC         CAST(NULL AS STRING) AS unit_shape_desc,
# MAGIC         CAST(NULL AS DECIMAL(15,3)) AS basunit_cap_qty,
# MAGIC         CAST(NULL AS STRING) AS basunit_cap_uom_cd,
# MAGIC         CAST(NULL AS DECIMAL(9,0)) AS basunit_p_otu_qty,
# MAGIC         CAST(NULL AS DECIMAL(9,0)) AS basunit_p_itu_qty,
# MAGIC         CAST(NULL AS DECIMAL(9,0)) AS min_sell_qty,
# MAGIC         miios.distributionmethod AS stocked_item_ind,
# MAGIC         CASE WHEN msis.substitutioncode = 2 AND msis.accountcode = 2 THEN msis.substitutioncode END AS substitute_prod_cd,
# MAGIC         CAST(NULL AS STRING) AS package_type,
# MAGIC         CAST(NULL AS STRING) AS house_brand_ind,
# MAGIC         -- CASE WHEN e.name =  'Levy type' THEN e.textvalue END AS LEVY_TYPE,
# MAGIC         CAST(NULL AS STRING) AS levy_type_nm,
# MAGIC         miios.itemtype AS item_type_cd,
# MAGIC         mityp.description AS item_type_desc,
# MAGIC         CAST(NULL AS STRING) AS duty_free_ind,
# MAGIC         CAST(NULL AS STRING) AS cntry_of_manuf_cd,
# MAGIC         CAST(NULL AS STRING) AS cntry_of_manuf_nm,
# MAGIC         CAST(NULL AS STRING) AS cntry_of_pack_cd,
# MAGIC         CAST(NULL AS STRING) AS cntry_of_pack_nm,
# MAGIC         CAST(NULL AS STRING) AS ship_from_cntry_cd,
# MAGIC         CAST(NULL AS STRING) AS ship_from_cntry_nm,
# MAGIC         CAST(NULL AS STRING) AS alcohol_stren_desc,
# MAGIC         CAST(NULL AS DECIMAL(12,4)) AS alcohol_vol_perc,
# MAGIC         CAST(NULL AS DECIMAL(12,4)) AS lal_qty,
# MAGIC         CAST(NULL AS STRING) AS tax_cd,
# MAGIC         CAST(NULL AS STRING) AS targ_mkt_seg_nm,
# MAGIC         CAST(NULL AS DECIMAL(10,0)) AS age_year_qty,
# MAGIC         CAST(NULL AS DECIMAL(10,0)) AS vintage_year_num,
# MAGIC         CAST(NULL AS STRING) AS region_nm,
# MAGIC         CAST(NULL AS DECIMAL(14,4)) AS wet_rate,
# MAGIC         CAST(NULL AS STRING) AS area_nm,
# MAGIC         CAST(NULL AS STRING) AS additives_nm,
# MAGIC         CAST(NULL AS STRING) AS sweetness_lev_nm,
# MAGIC         CAST(NULL AS STRING) AS sparkling_ind,
# MAGIC         CAST(NULL AS STRING) AS grape_variety_nm,
# MAGIC         CAST(NULL AS STRING) AS fortified_type_nm,
# MAGIC         CAST(NULL AS STRING) AS wooded_cd,
# MAGIC         CAST(NULL AS STRING) AS crushability_cd,
# MAGIC         CAST(NULL AS STRING) AS gm_transfer_ind,
# MAGIC         CAST(NULL AS STRING) AS flow_through_ind,
# MAGIC         CAST(NULL AS STRING) AS cs_prod_cat_cd,
# MAGIC         CAST(NULL AS STRING) AS pricing_unit_cd,
# MAGIC         CASE WHEN mrit.osccode = 'S-Slow Moving' THEN 'Y' ELSE 'N' END AS slow_mover_ind,
# MAGIC         CAST(NULL AS STRING) AS bonus_pk_prod_ind,
# MAGIC         CAST(NULL AS TIMESTAMP) AS prod_activation_dt,
# MAGIC         CAST(NULL AS STRING) AS major_line_ind,
# MAGIC         CAST(NULL AS STRING) AS cost_prod_grp_cd,
# MAGIC         CAST(NULL AS DECIMAL(9,0)) AS sleeve_stick_qty,
# MAGIC         CAST(NULL AS STRING) AS pharmacy_item_ind,
# MAGIC         CAST(NULL AS STRING) AS dom_dist_locn_nm,
# MAGIC         iiss.highestqty AS max_order_qty,
# MAGIC         CAST(NULL AS DOUBLE) AS case_weight_kg,
# MAGIC         CAST(NULL AS DOUBLE) AS case_litres,
# MAGIC         CAST(NULL AS STRING) AS mb_grade_cd,
# MAGIC         CAST(NULL AS STRING) AS imported_flag_ind,
# MAGIC         CAST(NULL AS STRING) AS max_order_in_force_ind,
# MAGIC         CAST(NULL AS STRING) AS trade_gti_num,
# MAGIC         CAST(NULL AS DECIMAL(9,0)) AS shipping_qty,
# MAGIC         CAST(NULL AS DECIMAL(17,5)) AS outers_per_layer_qty,
# MAGIC         CAST(NULL AS DECIMAL(17,5)) AS layers_per_pallet_qty,
# MAGIC         CAST(NULL AS DECIMAL(17,5)) AS outer_height_mm,
# MAGIC         CAST(NULL AS DECIMAL(17,5)) AS outer_width_mm,
# MAGIC         CAST(NULL AS DECIMAL(17,5)) AS outer_depth_mm,
# MAGIC         mticb.customsexcise AS customs_excise_cd,
# MAGIC         CAST(NULL AS STRING) AS direct_product_ind,
# MAGIC         CAST(NULL AS STRING) AS product_conversion_cd,
# MAGIC         mit.itemstatus AS product_status_national_cd,
# MAGIC         CAST(NULL AS STRING) AS product_status_branch_cd,
# MAGIC         CAST(NULL AS STRING) AS restricted_product_ind,
# MAGIC         CAST(NULL AS DECIMAL(9,0)) AS retail_pack_qty,
# MAGIC         CASE WHEN mticb.customsexcise IS NOT NULL THEN 'Y' ELSE 'N' END AS under_bond_ind,
# MAGIC         --CASE WHEN e.name = 'Brand' THEN LEFT(e.textvalue,CHARINDEX('-',textvalue)-1) END AS BRAND_CD,
# MAGIC         CAST(NULL AS STRING) AS retail_department_cd,
# MAGIC         CAST(NULL AS STRING) AS retail_department_nm,
# MAGIC         CAST(NULL AS STRING) AS retail_product_cd,
# MAGIC         CAST(NULL AS STRING) AS fresh_ind,
# MAGIC         miios.itemstatus AS product_status_flg,
# MAGIC         miios.retailpacksize AS product_pack_qty,
# MAGIC         erp.pdscwproduct AS random_weight_ind,
# MAGIC         CAST(NULL AS STRING) AS vttg_cd,
# MAGIC         CAST(NULL AS STRING) AS fp_product_cd,
# MAGIC         CAST(NULL AS DECIMAL(15,3)) AS fp_retail_product_lt,
# MAGIC         CAST(NULL AS STRING) AS fp_retail_master_group_cd,
# MAGIC         CAST(NULL AS STRING) AS fp_retail_master_group_nm,
# MAGIC         CAST(NULL AS STRING) AS fp_retail_product_group_cd,
# MAGIC         CAST(NULL AS STRING) AS fp_retail_product_group_nm,
# MAGIC         CAST(NULL AS STRING) AS fp_retail_product_family_cd,
# MAGIC         CAST(NULL AS STRING) AS fp_retail_product_family_nm,
# MAGIC         CAST(NULL AS STRING) AS fp_retail_product_sector_cd,
# MAGIC         CAST(NULL AS STRING) AS fp_retail_product_sector_nm,
# MAGIC         CAST(NULL AS STRING) AS fp_retail_product_category_cd,
# MAGIC         CAST(NULL AS STRING) AS fp_retail_product_category_nm,
# MAGIC         CAST(NULL AS DECIMAL(15,9)) AS fp_retail_qty_conv_factor,
# MAGIC         CAST(NULL AS STRING) AS fp_retail_active_status_ind,
# MAGIC         CAST(NULL AS BIGINT) AS national_category_manager_sk,
# MAGIC         CAST(NULL AS BIGINT) AS state_category_manager_sk,
# MAGIC         CAST(NULL AS BIGINT) AS pdm_category_manager_sk,
# MAGIC         CAST(NULL AS STRING) AS prod_mat_nm,
# MAGIC         miios.consunitpertradeunit AS consumer_unit_qty,
# MAGIC         mrit.slotarea AS slot_area,
# MAGIC         CAST(NULL AS STRING) AS product_storage_typ,
# MAGIC         CASE
# MAGIC             WHEN (mrit.osccode = 'G-Grocery' OR mrit.osccode = 'G') THEN 'G'
# MAGIC             WHEN (mrit.osccode = 'L-Liquor' OR mrit.osccode = 'L') THEN 'L'
# MAGIC             WHEN (mrit.osccode = 'P-Perishable' OR mrit.osccode = 'P') THEN 'P'
# MAGIC             WHEN mrit.osccode = '' THEN 'Unkown'
# MAGIC             WHEN (mrit.osccode = 'S-Slow Moving' OR mrit.osccode = 'S') THEN 'S'
# MAGIC             WHEN (mrit.osccode = 'V-General Merchandis' OR mrit.osccode = 'V') THEN 'V'
# MAGIC             ELSE NULL
# MAGIC         END AS order_split_category_cd,
# MAGIC         miios.contractbottling AS contract_bottler_flg,
# MAGIC         miios.cdslevydollarsperunitcurrency AS supplier_cds_levy_amt,
# MAGIC         gtins.inner_gtin AS inner_gtin,
# MAGIC         gtins.outer_gtin AS outer_gtin,
# MAGIC         CAST(NULL AS STRING) AS unit_shape_code,
# MAGIC         CAST(NULL AS STRING) AS duty_country_of_origin,
# MAGIC         CAST(NULL AS STRING) AS grape_variety_cd,
# MAGIC         CAST(NULL AS STRING) AS alcohol_strength_cd,
# MAGIC         CAST(NULL AS STRING) AS tax_cd_nm,
# MAGIC         miios.cartonperlayer AS supplier_ti,
# MAGIC         miios.layers AS supplier_hi,
# MAGIC         miios.deletestatusdate AS deletion_date,
# MAGIC         CAST(NULL AS TIMESTAMP) AS discontinued_date,
# MAGIC         CAST(NULL AS STRING) AS code_dated_flag,
# MAGIC         CAST(NULL AS STRING) AS cool_code,
# MAGIC         CAST(NULL AS STRING) AS cool_code_level,
# MAGIC         --CASE WHEN e.name = 'Australian Made' THEN e.booleanvalue END AS AUSTRALIAN_MADE_AND_GROWN_FLAG, -- There is no such product attribute
# MAGIC         CAST(NULL AS STRING) AS food_non_food_flag,
# MAGIC         mit.dispatchlimit AS despatch_limit_days,
# MAGIC         it.pdsbestbefore AS receiving_limit_days,
# MAGIC         CAST(NULL AS DOUBLE) AS market_cost_per_retailer_case,
# MAGIC         CAST(NULL AS DOUBLE) AS standard_cost_per_retailer_case,
# MAGIC         CAST(NULL AS DOUBLE) AS new_line_base_srp,
# MAGIC         CAST(NULL AS DOUBLE) AS strata_amount,
# MAGIC         miios.tempitempackchg AS temporary_product_code,
# MAGIC         CAST(NULL AS STRING) AS final_product_code,
# MAGIC         CAST(NULL AS STRING) AS temporary_product_flag,
# MAGIC         CAST(NULL AS STRING) AS common_srp,
# MAGIC         CAST(NULL AS STRING) AS unit_of_measure,
# MAGIC         CAST(NULL AS DOUBLE) AS units_per_pallet,
# MAGIC         mrit.itembuyergroupid AS buyer_number,
# MAGIC         CASE WHEN iiss.metaltsalesunit IS NOT NULL THEN 'Y' ELSE 'N' END AS broken_case_code,
# MAGIC         rit.vendid AS buyfrom_vendor,
# MAGIC         miios.cdscontainerregnumber AS cds_container_regnno,
# MAGIC         mit.cigsleevecontents AS cigs_sleeve_contents,
# MAGIC         --CASE WHEN e.name = 'Consumer GST exempt' THEN e.textvalue ELSE NULL END AS CONSUMER_GST_EXEMPT,
# MAGIC         miios.filtercode AS dry_chill_frozen_flg,
# MAGIC         CASE WHEN itm.moduletype = '2' THEN t.gstcode ELSE NULL END AS gst_code,
# MAGIC         puomc.factor AS item_master_pack,
# MAGIC         suomc.factor AS item_pack,
# MAGIC         mit.itemsize AS item_size,
# MAGIC         CASE WHEN mwpdus.uom = 'EA' THEN mwpdus.netweight END AS item_weight,
# MAGIC         id1.inventsiteid AS location,
# MAGIC         miios.retailunitlucpack AS luc_srp_pack,
# MAGIC         miios.mtclegacycode AS mlc,
# MAGIC         CASE miios.lowstorage WHEN 0 THEN 'N' WHEN 1 THEN 'Y' END AS ndc_liquid_item_flag,
# MAGIC         CASE WHEN mwpdus.uom = 'EA' THEN mwpdus.netweight END AS outer_net_weight,
# MAGIC         CASE WHEN it.pdsshelflife > 0 THEN 'Y' ELSE 'N' END AS packed_on_date_ind,
# MAGIC         msispc.parentitemid AS parent_item_number,
# MAGIC         dpt.name AS payto_vendor_name,
# MAGIC         iib3.itembarcode AS plu_code,
# MAGIC         --CASE WHEN e.name = 'RateableItem' THEN e.booleanvalue ELSE NULL END AS RATABLE_ITEM_FLAG,  -- There is no such product attribute
# MAGIC         miios.registerdept AS register_department,
# MAGIC         mrit.slotloc1area AS slot_location,
# MAGIC         miios.tradeshowonlyitem AS trade_show_only_item,
# MAGIC         miios.itemstatus AS erp_active_flag,
# MAGIC         CASE WHEN l3.code = 'S15' THEN '1' ELSE '0' END AS liquor_flag,
# MAGIC         CASE
# MAGIC             WHEN l3.code = '292' THEN '1'
# MAGIC             WHEN l3.code = '293' THEN '1'
# MAGIC             WHEN l3.code = '294' THEN '1'
# MAGIC             WHEN l3.code = '295' THEN '1'
# MAGIC             ELSE '0'
# MAGIC         END AS tobacco_flag,
# MAGIC         -- Additional Fields from D365
# MAGIC         mit.alcoholcontent AS alcohol_content,
# MAGIC         CASE WHEN msis.substitutioncode = 2 AND msis.accountcode = 2 THEN msis.substituteitemid END AS alternate_item_id,
# MAGIC         mvsss.defaultitemcoverwh AS default_item_cover_wh,
# MAGIC         mrit.alternatesellunitwh AS alternate_sell_unit_warehouse,
# MAGIC         CASE iiss1.metaltsalesunit WHEN 'EA' THEN iiss1.multipleqty ELSE 0 END AS broken_case_order_multiple,
# MAGIC         miios.buyinplc AS buy_in_plc,
# MAGIC         iips.stopped AS purch_stopped,
# MAGIC         ibg.description AS item_buyer_group_desc,
# MAGIC         dpt1.name AS orderer_manager_name,
# MAGIC         dpt2.name AS orderer_name,
# MAGIC         miios.cartonperlayer AS carton_per_pallet,
# MAGIC         CASE WHEN mwpdus.uom = 'EA' THEN (mwpdus.depth / 1000) * (mwpdus.height / 1000) * (mwpdus.width / 1000) END AS case_volume,
# MAGIC         CASE WHEN mwpdus.uom = iiss.metsalesunit THEN mwpdus.depth END AS sales_unit_depth,
# MAGIC         CASE WHEN mwpdus.uom = iiss.metsalesunit THEN mwpdus.height END AS sales_unit_height,
# MAGIC         CASE WHEN mwpdus.uom = iiss.metsalesunit THEN mwpdus.width END AS sales_unit_width,
# MAGIC         -- CASE WHEN e.name = 'Price by weight' THEN e.booleanvalue END AS CATCH_WEIGHT_CODE,
# MAGIC         miios.cdslevydollarsperunitcurrency AS cds_levy_dollars_per_unit,
# MAGIC         him.classcode AS haz_class_code,
# MAGIC         CASE WHEN mwpdus.uom = 'EA' THEN mwpdus.depth END AS unit_depth,
# MAGIC         CASE WHEN mwpdus.uom = 'EA' THEN mwpdus.height END AS unit_height,
# MAGIC         CASE WHEN mwpdus.uom = 'EA' THEN mwpdus.width END AS unit_width,
# MAGIC         miios.containersdepositvaluepercarton AS containers_deposit_value_per_carton,
# MAGIC         him.divisioncode AS haz_division_code,
# MAGIC         it.dataareaid AS legal_entity,
# MAGIC         -- pir.bbqcdte AS ORDER_GUIDE_ADD_DATE  --JW - Missing PE table
# MAGIC         miios.stockavaildate AS stock_avail_date,
# MAGIC         miios.deletionreason AS deletion_reason,
# MAGIC         miios.discontinuedate AS discontinue_date,
# MAGIC         miios.distributionmethoddesc AS distribution_method_desc,
# MAGIC         him.emscode AS haz_ems_code,
# MAGIC         mhim.emscodespillageschedid AS haz_ems_code_spillage_sched_id,
# MAGIC         CASE WHEN msis.substitutioncode = 4 AND msis.accountcode = 2 THEN msis.substituteitemid END AS deal_item_id,
# MAGIC         him.flashpoint AS haz_flash_point_id,
# MAGIC         CAST(NULL AS STRING) AS gst_desc, --ST added
# MAGIC         him.identificationcode AS haz_identification_code,
# MAGIC         CASE WHEN itm.moduletype = 0 THEN itm.unitid END AS inventory_unit,
# MAGIC         him.labelcode AS haz_label_code,
# MAGIC         miios.layers AS layers,
# MAGIC         iips.leadtime AS purch_lead_time,
# MAGIC         miios.likeitem AS like_item,
# MAGIC         miios.likeitemratio AS like_item_ratio,
# MAGIC         mit.bottlesize AS bottle_size,
# MAGIC         iips.lowestqty AS lowest_qty,
# MAGIC         rit.inventlocationidreqmain AS main_warehouse,
# MAGIC         him.marinepollutant AS haz_marine_pollutant,
# MAGIC         CAST(NULL AS STRING) AS marine_qty, --ST added
# MAGIC         him.materialcode AS haz_material_code,
# MAGIC         him.materialdescription AS haz_material_description,
# MAGIC         iips.metpurchunit AS purch_unit,
# MAGIC         iiss1.metsalesunit AS sales_unit,
# MAGIC         CAST(NULL AS STRING) AS msds_on_file, --ST added
# MAGIC         CAST(NULL AS DATE) AS msds_issue_date, --ST added
# MAGIC         CAST(NULL AS DATE) AS msds_expiry_date, --ST added
# MAGIC         miios.mtclegacycodedesc AS mtc_legacy_code_desc,
# MAGIC         him.packcode AS haz_pack_code,
# MAGIC         him.packinggroupcode AS haz_packing_group_code,
# MAGIC         CAST(NULL AS STRING) AS pallet_layer_qty, --ST added
# MAGIC         mrit.pendingvendaccountnumber AS pending_vend_account_number,
# MAGIC         mrit.pendingvendchangedate AS pending_vend_change_date,
# MAGIC         rit.reqpotype AS planned_order_type,
# MAGIC         mhim.poisonousbyinhalation AS haz_poisonous_by_inhalation,
# MAGIC         --CASE WHEN e.name = 'Department' THEN e.booleanvalue END AS DEPARTMENT_ID, -- There is no such product attribute
# MAGIC         CASE WHEN mwpdus.uom = 'EA' THEN mwpdus.weight END AS unit_gross_weight,
# MAGIC         erp.producttype AS product_type,
# MAGIC         CASE WHEN mwpdus.uom = iips.metpurchunit THEN mwpdus.depth END AS purch_unit_depth,
# MAGIC         CASE WHEN mwpdus.uom = iips.metpurchunit THEN mwpdus.weight END AS purch_unit_gross_weight,
# MAGIC         CASE WHEN mwpdus.uom = iips.metpurchunit THEN mwpdus.height END AS purch_unit_height,
# MAGIC         CASE WHEN mwpdus.uom = iips.metpurchunit THEN (mwpdus.width * mwpdus.depth * mwpdus.height) / 1000000000 END AS purch_unit_volume,
# MAGIC         CASE WHEN mwpdus.uom = iips.metpurchunit THEN mwpdus.width END AS purch_unit_width,
# MAGIC         him.qty AS haz_unit_size,
# MAGIC         him.regcode AS haz_reg_code,
# MAGIC         miios.retailunitlucpack AS retail_unit,
# MAGIC         CASE WHEN mwpdus.uom = iiss.metsalesunit THEN mwpdus.weight END AS sales_unit_gross_weight,
# MAGIC         CASE WHEN mwpdus.uom = iiss.metsalesunit THEN mwpdus.netweight END AS sales_unit_net_weight,
# MAGIC         CASE WHEN mwpdus.uom = iiss.metsalesunit THEN (mwpdus.width * mwpdus.depth * mwpdus.height) / 1000000000 END AS sales_unit_volume,
# MAGIC         CAST(NULL AS STRING) AS section_subcommodity_code, --ST added
# MAGIC         miios.segregationcode AS segregation_code,
# MAGIC         erp.searchname AS search_name,
# MAGIC         mrit.slotloc2area AS slot_location_2,
# MAGIC         miios.tempdisplimit AS temp_disp_limit,
# MAGIC         miios.temprcvlimit AS temp_rcv_limit,
# MAGIC         miios.temprcvlimitexp AS temp_rcv_limit_exp,
# MAGIC         him.unitofmeasure AS haz_unit_of_measure,
# MAGIC         CASE WHEN mwpdus.uom = 'EA' THEN (mwpdus.width * mwpdus.depth * mwpdus.height) / 1000000000 END AS unit_volume,
# MAGIC         miios.vendabsorbcdslevy AS vend_absorb_cds_levy,
# MAGIC         CAST(NULL AS STRING) AS whs_filter_code_desc,
# MAGIC         CAST(NULL AS STRING) AS wet_code,
# MAGIC         CAST(NULL AS STRING) AS wet_desc,
# MAGIC         (miios.cartonperlayer * 100) + miios.layers AS ti_hi,
# MAGIC         CAST(NULL AS TIMESTAMP) AS eff_start_dt,
# MAGIC         CAST(NULL AS TIMESTAMP) AS eff_end_dt,
# MAGIC         'Y' AS active_flag,
# MAGIC         CAST(NULL AS DECIMAL(10,0)) AS created_batch_no,
# MAGIC         CAST(NULL AS DECIMAL(10,0)) AS updated_batch_no,
# MAGIC         CURRENT_TIMESTAMP() AS created_dt,
# MAGIC         CURRENT_TIMESTAMP() AS updated_dt,
# MAGIC         'MANUAL' AS created_by,
# MAGIC         'MANUAL' AS updated_by,
# MAGIC         20 AS source_system_cd
# MAGIC     FROM inventtable AS it
# MAGIC     LEFT JOIN (
# MAGIC         SELECT DISTINCT
# MAGIC             itemid,
# MAGIC             dataareaid,
# MAGIC             vendid,
# MAGIC             inventlocationidreqmain,
# MAGIC             reqpotype,
# MAGIC             covinventdimid,
# MAGIC             recid
# MAGIC         FROM reqitemtable
# MAGIC     ) AS rit
# MAGIC         ON it.itemid = rit.itemid
# MAGIC             AND rit.dataareaid = it.dataareaid
# MAGIC     LEFT JOIN inventdim AS id1
# MAGIC         ON rit.covinventdimid = id1.inventdimid
# MAGIC             AND id1.dataareaid = it.dataareaid
# MAGIC     LEFT JOIN cte_itm_gtins AS gtins
# MAGIC         ON it.itemid = gtins.itemid
# MAGIC             AND rit.vendid = gtins.metvendaccount
# MAGIC             AND it.dataareaid = gtins.dataareaid
# MAGIC     -- LEFT JOIN lh_sc_d365.inventitembarcode iib2
# MAGIC     --  ON it.itemid = iib2.itemid
# MAGIC     -- AND iib2.metvendaccount = rit.vendid
# MAGIC     -- AND iib2.metdefault = '1'
# MAGIC     -- AND iib2.unitid = 'EA'
# MAGIC     -- AND iib2.barcodesetupid = 'GTIN-14'
# MAGIC     LEFT JOIN inventitemsalessetup AS iiss
# MAGIC         ON it.itemid = iiss.itemid
# MAGIC             AND iiss.inventdimid = id1.inventdimid
# MAGIC             AND iiss.dataareaid = it.dataareaid
# MAGIC     LEFT JOIN metinventtable AS mit
# MAGIC         ON it.itemid = mit.itemid
# MAGIC             AND it.dataareaid = mit.dataareaid
# MAGIC     LEFT JOIN metinventitemordersetup AS miios
# MAGIC         ON it.itemid = miios.itemid
# MAGIC             AND id1.inventsiteid = miios.siteid
# MAGIC             AND miios.dataareaid = it.dataareaid
# MAGIC     LEFT JOIN metitemtype AS mityp
# MAGIC         ON miios.itemtype = mityp.itemtype
# MAGIC             AND it.dataareaid = mityp.dataareaid
# MAGIC     LEFT JOIN metreqitemtable AS mrit
# MAGIC         ON rit.recid = mrit.recid
# MAGIC             AND rit.dataareaid = mrit.dataareaid
# MAGIC     LEFT JOIN metsalesitemsubstitute AS msis
# MAGIC         ON it.itemid = msis.itemid
# MAGIC             AND it.dataareaid = msis.dataareaid
# MAGIC             AND id1.inventsiteid = msis.inventsiteid -- added this join to get unique record -- still there is a product 369433 with 2 different substitution code - verify the join
# MAGIC     LEFT JOIN mettariffitemcodebase AS mticb
# MAGIC         ON mticb.recid = mit.mettariffitemcodebaserecid
# MAGIC             AND mticb.dataareaid = mit.dataareaid
# MAGIC     LEFT JOIN inventtablemodule AS itm
# MAGIC         ON it.itemid = itm.itemid
# MAGIC             AND it.dataareaid = itm.dataareaid
# MAGIC             AND itm.moduletype = 0
# MAGIC     LEFT JOIN inventtablemodule AS itm1
# MAGIC         ON it.itemid = itm1.itemid
# MAGIC             AND it.dataareaid = itm1.dataareaid
# MAGIC             AND itm1.moduletype = 2
# MAGIC     LEFT JOIN cte_tax AS t
# MAGIC         ON it.dataareaid = t.dataareaid
# MAGIC             AND (itm.taxitemgroupid = t.taxitemgroup OR itm1.taxitemgroupid = t.taxitemgroup)
# MAGIC     LEFT JOIN vendtable AS vt
# MAGIC         ON rit.vendid = vt.accountnum
# MAGIC             AND rit.dataareaid = vt.dataareaid
# MAGIC     LEFT JOIN ecoresproduct AS erp
# MAGIC         ON erp.recid = it.product
# MAGIC     LEFT JOIN ecoresproducttranslation AS erpt
# MAGIC         ON it.product = erpt.product
# MAGIC     LEFT JOIN cte_itm_attrs AS e
# MAGIC         ON e.itemid = it.itemid
# MAGIC     LEFT JOIN ecoresproductcategory AS pc
# MAGIC         ON it.product = pc.product -- this returns more than one record for a particular product 100012
# MAGIC     LEFT JOIN ecorescategory AS l7
# MAGIC         ON l7.recid = pc.category AND l7.level = '7'
# MAGIC     LEFT JOIN ecorescategory AS l6
# MAGIC         ON l6.recid = l7.parentcategory
# MAGIC     LEFT JOIN ecorescategory AS l5
# MAGIC         ON l5.recid = l6.parentcategory
# MAGIC     LEFT JOIN ecorescategory AS l4
# MAGIC         ON l4.recid = l5.parentcategory
# MAGIC     LEFT JOIN ecorescategory AS l3
# MAGIC         ON l3.recid = l4.parentcategory
# MAGIC     LEFT JOIN ecorescategory AS l2
# MAGIC         ON l2.recid = l3.parentcategory
# MAGIC     LEFT JOIN ecorescategory AS l1
# MAGIC         ON l1.recid = l2.parentcategory
# MAGIC     LEFT JOIN vendtable AS v2
# MAGIC         ON vt.invoiceaccount = v2.accountnum
# MAGIC             AND vt.dataareaid = v2.dataareaid
# MAGIC     LEFT JOIN dirpartytable AS dpt
# MAGIC         ON v2.party = dpt.recid
# MAGIC             AND v2.dataareaid = dpt.dataareaid
# MAGIC     LEFT JOIN cte_invoice AS cin
# MAGIC         ON cin.party = dpt.recid
# MAGIC     LEFT JOIN inventlocation AS il
# MAGIC         ON id1.inventlocationid = il.inventlocationid
# MAGIC             AND il.inventlocationtype = '0' -- one to many there is 2 metwhsubentity for a product 211842 (050)
# MAGIC             AND il.metwhsubentity IS NOT NULL -- Adding this to remove the duplicates
# MAGIC     LEFT JOIN met_industrykeysetup AS miks
# MAGIC         ON il.metwhsubentity = miks.met_industrykey
# MAGIC     LEFT JOIN inventlocationlogisticslocation AS illl
# MAGIC         ON il.recid = illl.inventlocation
# MAGIC     LEFT JOIN logisticslocation AS ll
# MAGIC         ON illl.location = ll.recid
# MAGIC     LEFT JOIN logisticspostaladdress AS lpa
# MAGIC         ON ll.recid = lpa.location
# MAGIC             AND lpa.validfrom <= CURRENT_TIMESTAMP()
# MAGIC             AND lpa.validto >= CURRENT_TIMESTAMP()
# MAGIC     LEFT JOIN ( -- should return 1 row ?? if it returns multiple, then dupliate rows will be returned
# MAGIC         SELECT
# MAGIC             iib.itemid,
# MAGIC             iib.itembarcode
# MAGIC         FROM inventitembarcode AS iib
# MAGIC         INNER JOIN inventitempurchsetup AS iips
# MAGIC             ON iib.itemid = iips.itemid
# MAGIC         INNER JOIN inventdim AS id
# MAGIC             ON iips.inventdimid = id.inventdimid
# MAGIC                 AND iib.unitid = iips.metpurchunit
# MAGIC                 AND iib.unitid = 'EA'
# MAGIC                 AND iib.barcodesetupid = 'PLU'
# MAGIC     ) AS iib3
# MAGIC         ON it.itemid = iib3.itemid
# MAGIC     LEFT JOIN metsalesitemsubstitutionparentchild AS msispc
# MAGIC         ON it.itemid = msispc.childitemid
# MAGIC             AND id1.inventsiteid = msispc.inventsiteid-- This has 1 to many join, so i added invent site id join
# MAGIC     LEFT JOIN metwhsphysdimuomsite AS mwpdus
# MAGIC         ON it.itemid = mwpdus.itemid
# MAGIC             AND id1.inventsiteid = mwpdus.siteid
# MAGIC             AND mwpdus.uom = 'EA'
# MAGIC     LEFT JOIN (
# MAGIC         SELECT DISTINCT
# MAGIC             iips.itemid,
# MAGIC             iips.inventdimid,
# MAGIC             iips.metpurchunit
# MAGIC         FROM inventitempurchsetup AS iips
# MAGIC         INNER JOIN inventdim AS id
# MAGIC             ON iips.inventdimid = id.inventdimid
# MAGIC     ) AS purch
# MAGIC         ON it.itemid = purch.itemid
# MAGIC             AND rit.covinventdimid = purch.inventdimid
# MAGIC     LEFT JOIN unitofmeasure AS puomfr
# MAGIC         ON purch.metpurchunit = puomfr.symbol
# MAGIC     LEFT JOIN unitofmeasure AS puomto
# MAGIC         ON puomto.symbol = 'EA'
# MAGIC     LEFT JOIN unitofmeasureconversion AS puomc
# MAGIC         ON puomfr.recid = puomc.fromunitofmeasure
# MAGIC             AND puomto.recid = puomc.tounitofmeasure
# MAGIC             AND it.product = puomc.product
# MAGIC     LEFT JOIN (
# MAGIC         SELECT
# MAGIC             iiss.itemid,
# MAGIC             iiss.inventdimid,
# MAGIC             iiss.metsalesunit
# MAGIC         FROM inventitemsalessetup AS iiss
# MAGIC         INNER JOIN inventdim AS id
# MAGIC             ON iiss.inventdimid = id.inventdimid
# MAGIC     ) AS sale
# MAGIC         ON it.itemid = sale.itemid
# MAGIC             AND rit.covinventdimid = sale.inventdimid
# MAGIC     LEFT JOIN unitofmeasure AS suomfr
# MAGIC         ON sale.metsalesunit = suomfr.symbol
# MAGIC     LEFT JOIN unitofmeasure AS suomto
# MAGIC         ON suomto.symbol = 'EA'
# MAGIC     LEFT JOIN unitofmeasureconversion AS suomc
# MAGIC         ON suomfr.recid = suomc.fromunitofmeasure
# MAGIC             AND suomto.recid = suomc.tounitofmeasure
# MAGIC             AND it.product = suomc.product
# MAGIC     LEFT JOIN inventbuyergroup AS ibg
# MAGIC         ON mrit.itembuyergroupid = ibg.group
# MAGIC             AND mrit.dataareaid = ibg.dataareaid
# MAGIC     LEFT JOIN hcmworker AS hcmw1
# MAGIC         ON ibg.metmanager = hcmw1.recid
# MAGIC     LEFT JOIN dirpartytable AS dpt1
# MAGIC         ON hcmw1.person = dpt1.recid
# MAGIC     LEFT JOIN hcmworker AS hcmw2
# MAGIC         ON ibg.metorderer = hcmw2.recid
# MAGIC     LEFT JOIN dirpartytable AS dpt2
# MAGIC         ON hcmw2.person = dpt2.recid
# MAGIC     LEFT JOIN hmimitemmaterial AS him
# MAGIC         ON him.itemid = it.itemid -- the product 260346 causing duplicate
# MAGIC     LEFT JOIN methmimitemmaterial AS mhim
# MAGIC         ON him.recid = mhim.recid
# MAGIC     LEFT JOIN (
# MAGIC         SELECT
# MAGIC             iips.itemid,
# MAGIC             iips.stopped,
# MAGIC             iips.leadtime,
# MAGIC             iips.lowestqty,
# MAGIC             iips.metpurchunit,
# MAGIC             miios.inventdimid
# MAGIC         FROM inventitempurchsetup AS iips
# MAGIC         INNER JOIN metinventitemordersetup AS miios
# MAGIC             ON miios.itemid = iips.itemid AND miios.inventdimid = iips.inventdimid
# MAGIC         INNER JOIN metitemstatustable AS mist
# MAGIC             ON mist.itemstatus = miios.itemstatus AND mist.dataareaid = miios.dataareaid
# MAGIC     ) AS iips
# MAGIC         ON iips.itemid = it.itemid AND iips.inventdimid = id1.inventdimid
# MAGIC     LEFT JOIN (
# MAGIC         SELECT
# MAGIC             iiss.itemid,
# MAGIC             iiss.multipleqty,
# MAGIC             iiss.metaltsalesunit,
# MAGIC             iiss.metsalesunit,
# MAGIC             iiss.inventdimid
# MAGIC         FROM inventitemsalessetup AS iiss
# MAGIC         INNER JOIN metinventitemordersetup AS miios
# MAGIC             ON miios.itemid = iiss.itemid AND miios.inventdimid = iiss.inventdimid
# MAGIC         INNER JOIN metitemstatustable AS mist
# MAGIC             ON mist.itemstatus = miios.itemstatus AND mist.status = 1
# MAGIC     ) AS iiss1
# MAGIC         ON it.itemid = iiss1.itemid AND iiss1.inventdimid = rit.covinventdimid
# MAGIC     LEFT JOIN metvendsitesettingssetup AS mvsss
# MAGIC         ON rit.vendid = mvsss.assignedvendoraccount
# MAGIC             AND id1.inventsiteid = mvsss.assignedsite
# MAGIC             AND id1.inventlocationid = mvsss.assignedwh
# MAGIC             AND mvsss.dataareaid = rit.dataareaid
# MAGIC     WHERE
# MAGIC         it.dataareaid IN ('1000', '2000')
# MAGIC )
# MAGIC SELECT * FROM final

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }
