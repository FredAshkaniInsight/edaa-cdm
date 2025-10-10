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
CREATE TABLE IF NOT EXISTS lh_cdm_exreg.fct_excise_register_trans (
          pk_hash_sk string,
          location_sk bigint,
          vendor_sk bigint,
          item_sk bigint,
          customer_sk bigint,
          date_sk bigint,
          supplier_lodgement_number varchar(8000),
          case_qty_on_hand decimal(38,6),
          units_on_hand bigint,
          item_id varchar(8000),
          total_qty decimal(38,6),
          supplier_lodge_nbr bigint,
          tracking_number varchar(8000),
          reference_number varchar(8000),
          supplier_cp_number varchar(8000),
          reason_code varchar(8000),
          duty_amount decimal(38,6),
          value_for_duty decimal(38,6),
          site_id varchar(8000),
          excise_per_case decimal(38,6),
          country_of_orign_code varchar(8000),
          preferance_scheme varchar(8000),
          preferance_rule varchar(8000),
          item_size varchar(8000),
          liter_per_unit decimal(38,6),
          liters_per_pricing_unit decimal(38,6),
          duty_development_rate decimal(38,6),
          statistical_code varchar(8000),
          tarrif_item_code varchar(8000),
          custom_excise bigint,
          nat_3040 bigint,
          alcohol_strength decimal(38,6),
          duty_lal decimal(38,6),
          beer_allowance bigint,
          item_name varchar(8000),
          qty_ordered decimal(38,6),
          qty_received decimal(38,6),
          buy_from_vend_id varchar(8000),
          mtc_legacy_code bigint,
          mtc_legacy_description varchar(8000),
          sales_item_pack bigint,
          vendor_id varchar(8000),
          customer_number TIMESTAMP,
          creation_date TIMESTAMP,
          user_id varchar(8000),
          sink_modified_on TIMESTAMP,
          created_dt TIMESTAMP,
          updated_dt TIMESTAMP,
          created_by STRING,
          updated_by STRING,
          source_system_cd INT,
          is_deleted BOOLEAN
      )'''

for s in sql.split(';\n'):
    spark.sql(s)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


sql = '''
    create or replace temporary view fct_excise_register_trans__dbt_tmp as
WITH metexciseinformationtable AS (
    SELECT *
    FROM lh_sc_d365.metexciseinformationtable
    WHERE (packingslipid IS NOT NULL) AND (NOT IFNULL(isdelete, False))
),
metexciseregisterentry AS (
    SELECT *
    FROM lh_sc_d365.metexciseregisterentry
    WHERE NOT IFNULL(isdelete, False)
),
metexcisesitedutysetup AS (
    SELECT *
    FROM lh_sc_d365.metexcisesitedutysetup
    WHERE NOT IFNULL(isdelete, False)
),
metinventtable AS (
    SELECT *
    FROM lh_sc_d365.metinventtable
    WHERE NOT IFNULL(isdelete, False)
),
metdutycountryoforigin AS (
    SELECT *
    FROM lh_sc_d365.metdutycountryoforigin
    WHERE NOT IFNULL(isdelete, False)
),
mettariffitemcodebase AS (
    SELECT *
    FROM lh_sc_d365.mettariffitemcodebase
    WHERE NOT IFNULL(isdelete, False)
),
mettariffitemcode AS (
    SELECT *
    FROM lh_sc_d365.mettariffitemcode
    WHERE NOT IFNULL(isdelete, False)
),
inventtable AS (
    SELECT *
    FROM lh_sc_d365.inventtable
    WHERE NOT IFNULL(isdelete, False)
),
vendpackingsliptrans AS (
    SELECT DISTINCT dataareaid, 
        itemid,
        inventtransid, 
        packingslipid, 
        inventdimid,
        qty,
        ordered
    FROM lh_sc_d365.vendpackingsliptrans
    WHERE NOT IFNULL(isdelete, False)
),
metinventitemordersetup AS (
    SELECT *
    FROM lh_sc_d365.metinventitemordersetup
    WHERE NOT IFNULL(isdelete, False)
),
inventdim AS (
    SELECT *
    FROM lh_sc_d365.inventdim
    WHERE NOT IFNULL(isdelete, False)
),
reqitemtable AS (
    SELECT *
    FROM lh_sc_d365.reqitemtable
    WHERE NOT IFNULL(isdelete, False)
),
inventitemsalessetup AS (
    SELECT *
    FROM lh_sc_d365.inventitemsalessetup
    WHERE NOT IFNULL(isdelete, False)
),
unitofmeasure AS (
    SELECT *
    FROM lh_sc_d365.unitofmeasure
    WHERE NOT IFNULL(isdelete, False)
),
inventtrans AS (
    SELECT *
    FROM lh_sc_d365.inventtrans
    WHERE NOT IFNULL(isdelete, False)
),
inventtransorigin AS (
    SELECT *
    FROM lh_sc_d365.inventtransorigin
    WHERE NOT IFNULL(isdelete, False)
),
salesline AS (
    SELECT *
    FROM lh_sc_d365.salesline
    WHERE NOT IFNULL(isdelete, False)
),
salestable AS (
    SELECT *
    FROM lh_sc_d365.salestable
    WHERE NOT IFNULL(isdelete, False)
),
purchline AS (
    SELECT *
    FROM lh_sc_d365.purchline
    WHERE NOT IFNULL(isdelete, False)
),
purchtable AS (
    SELECT *
    FROM lh_sc_d365.purchtable
    WHERE NOT IFNULL(isdelete, False)
),
ecoresproducttranslation AS (
    SELECT *
    FROM lh_sc_d365.ecoresproducttranslation
    WHERE NOT IFNULL(isdelete, False)
),
unitofmeasureconversion AS (
    SELECT *
    FROM lh_sc_d365.unitofmeasureconversion
    WHERE NOT IFNULL(isdelete, False)
),
dim_vendor AS (
    SELECT *
    FROM lh_cdm_cmn.dim_vendor
    WHERE active_flag = 'Y'
),
dim_item AS (
    SELECT *
    FROM lh_cdm_cmn.dim_item
    WHERE active_flag = 'Y'
),
dim_customer AS (
    SELECT *
    FROM lh_cdm_cmn.dim_customer
    WHERE active_flag = 'Y'
),
dim_date AS (
    SELECT *
    FROM lh_cdm_cmn.dim_date
    WHERE active_flag = 'Y'
),
final AS (
    SELECT
        SHA2(CONCAT(COALESCE(CAST(meit.ItemId AS STRING), '_null'), '||', COALESCE(CAST(meit.SiteId AS STRING), '_null'), '||', COALESCE(CAST(meit.dataareaid AS STRING), '_null'), '||', COALESCE(CAST(meit.inventtransid AS STRING), '_null'), '||', COALESCE(CAST(meit.lodgement AS STRING), '_null'), '||', COALESCE(CAST(meit.referencenumber AS STRING), '_null')), 256)   AS pk_hash_sk,
        COALESCE(dl.location_sk, -1)    AS location_sk,
        COALESCE(dv.vendor_sk, -1)      AS vendor_sk,
        COALESCE(di.item_sk, -1)        AS item_sk,
        COALESCE(dc.customer_sk, -1)    AS customer_sk,
        COALESCE(dd.date_sk, -1)        AS date_sk,
        meit.Lodgement                  AS supplier_lodgement_number,
        meit.AvailableQty               AS case_qty_on_hand,
        meit.InventoryQty               AS units_on_hand,
        meit.ItemId                     AS item_id,
        meit.InventoryQty               AS total_qty,
        meit.LodgementClosed            AS supplier_lodge_nbr,
        meit.InventTransID              AS tracking_number,
        meit.ReferenceNumber            AS reference_number,
        mere.PermissionNumber           AS supplier_cp_number,
        mere.EditReasonCode             AS reason_code,
        mesds.DutyTotal                 AS duty_amount,
        mesds.ValueForDuty              AS value_for_duty,
        mesds.SiteId                    AS site_id,
        mesds.ExcisePerCase             AS excise_per_case,
        mit.CountryCode                 AS country_of_orign_code,
        mit.preferencescheme            AS preferance_scheme,
        mit.preferencerule              AS preferance_rule,
        mit.itemsize                    AS item_size,
        mit.bottlesize                  AS liter_per_unit,
        (mit.ItemPack * mit.BottleSize) AS liters_per_pricing_unit,
        mdcoo.DevelopingRate            AS duty_development_rate,
        mticb.StatCode                  AS statistical_code,
        mticb.TariffItem                AS tarrif_item_code,
        CASE
            WHEN mticb.CustomsExcise = 0 THEN 'C'
            WHEN mticb.CustomsExcise = 1 THEN 'E'
            ELSE '-'
        END                             AS custom_excise,
        mticb.NAT3040                   AS nat_3040,
        mtic.strengthlessorequal        AS alcohol_strength,
        mtic.dutylal                    AS duty_lal,              
        CASE
            WHEN mtic.beerallowance = 0 THEN 'No'
            WHEN mtic.beerallowance = 1 THEN 'Yes'
            ELSE '-'
        END                             AS beer_allowance,
        erpt.name                       AS item_name,
        vpst.Ordered                    AS qty_ordered,
        vpst.Qty                        AS qty_received,
        rit.vendid                      AS buy_from_vend_id,
        miios.mtclegacycode             AS mtc_legacy_code,
        miios.mtclegacycodedesc         AS mtc_legacy_description,
        CAST(IFNULL(suomc.factor, 1) AS INT) AS sales_item_pack,
        pt.OrderAccount                 AS vendor_id,
        st.CustAccount                  AS customer_number,
        it.CreatedDateTime              AS creation_date,
        it.CreatedBy                    AS user_id,
        LEAST(
        COALESCE(meit.sinkmodifiedon, TIMESTAMP('1900-01-01')),
        COALESCE(mere.sinkmodifiedon, TIMESTAMP('1900-01-01')),
        COALESCE(mesds.sinkmodifiedon, TIMESTAMP('1900-01-01')),
        COALESCE(mit.sinkmodifiedon, TIMESTAMP('1900-01-01')),
        COALESCE(mdcoo.sinkmodifiedon, TIMESTAMP('1900-01-01')),
        COALESCE(mticb.vspj_sinkmodifiedon, TIMESTAMP('1900-01-01')),
        COALESCE(mtic.sinkmodifiedon, TIMESTAMP('1900-01-01')),
        COALESCE(erpt.sinkmodifiedon, TIMESTAMP('1900-01-01')),
        COALESCE(vpst.sinkmodifiedon, TIMESTAMP('1900-01-01')),
        COALESCE(miios.sinkmodifiedon, TIMESTAMP('1900-01-01')),
        COALESCE(invd.sinkmodifiedon, TIMESTAMP('1900-01-01')),
        COALESCE(rit.sinkmodifiedon, TIMESTAMP('1900-01-01')),
        COALESCE(iiss.sinkmodifiedon, TIMESTAMP('1900-01-01')),
        COALESCE(suomfr.sinkmodifiedon, TIMESTAMP('1900-01-01')),
        COALESCE(suomc.sinkmodifiedon, TIMESTAMP('1900-01-01')),
        COALESCE(it.sinkmodifiedon, TIMESTAMP('1900-01-01')),
        COALESCE(ito.sinkmodifiedon, TIMESTAMP('1900-01-01')),
        COALESCE(sl.sinkmodifiedon, TIMESTAMP('1900-01-01')),
        COALESCE(st.sinkmodifiedon, TIMESTAMP('1900-01-01')),
        COALESCE(pl.sinkmodifiedon, TIMESTAMP('1900-01-01')),
        COALESCE(pt.sinkmodifiedon, TIMESTAMP('1900-01-01'))
                                      ) AS sink_modified_on,
        CURRENT_TIMESTAMP()             AS created_dt,
        CURRENT_TIMESTAMP()             AS updated_dt,
        'MANUAL' AS created_by,
        'MANUAL' AS updated_by,
        20 AS source_system_cd,
        COALESCE(meit.isdelete, false)  AS is_deleted
    FROM
        METExciseInformationTable AS meit
    LEFT JOIN METExciseRegisterEntry AS mere
        ON mere.ItemId = meit.ItemId
        AND mere.SiteId= meit.SiteId
        AND mere.Lodgement = meit.Lodgement
        AND mere.dataareaid = meit.dataareaid
        AND mere.ValidTo <= current_date() AND mere.ValidFrom >= current_date()
    LEFT JOIN METExciseSiteDutySetup AS mesds
        ON mesds.ItemId = meit.ItemId
        AND mesds.SiteId= meit.SiteId
        AND mesds.dataareaid = meit.dataareaid
    LEFT JOIN METInventTable AS mit
        ON mit.ItemId = meit.ItemId
        AND mit.dataareaid = meit.dataareaid
    LEFT JOIN METDutyCountryOfOrigin AS mdcoo
        ON mdcoo.CountryCode = mit.CountryCode
        AND mdcoo.dataareaid = mit.dataareaid
    LEFT JOIN METTariffItemCodeBase AS mticb
        ON mticb.RecId = mit.METTariffItemCodeBaseRecid
        AND mticb.dataareaid = mit.dataareaid
    LEFT JOIN METTariffItemCode AS mtic
        ON mtic.METTariffItemCodeBase = mticb.RecId
        AND mtic.dataareaid = mticb.dataareaid
        AND mtic.ValidTo >= current_date() AND mtic.ValidFrom <= current_date()
    LEFT JOIN InventTable AS invt
        ON invt.itemid = mit.itemid
        AND invt.dataareaid = mit.dataareaid
    LEFT JOIN EcoResProductTranslation AS erpt
        ON erpt.Product = invt.product
        -- TODO: REMOVE IFNULL ONCE DATA QUALITY HAS BEEN FIXED
        AND IFNULL(erpt.dataareaid, 1000) = invt.dataareaid
    LEFT JOIN VendPackingSlipTrans AS vpst
        ON vpst.packingslipid = meit.packingslipid
        AND vpst.inventtransid = meit.inventtransid
        AND vpst.dataareaid = meit.dataareaid
    LEFT JOIN MetInventItemOrderSetup AS miios
        ON miios.ItemId = meit.ItemId
        AND miios.SiteId = meit.SiteId
        AND miios.dataareaid = meit.dataareaid
    LEFT JOIN InventDim AS invd
        ON invd.inventDimid = miios.inventdimid
        AND invd.dataareaid = miios.dataareaid
    LEFT JOIN ReqItemTable AS rit
        ON rit.itemid = invt.itemid
        AND rit.covinventdimid = invd.inventdimid
        AND rit.dataareaid = invt.dataareaid
    LEFT JOIN inventitemsalessetup AS iiss
        ON iiss.itemid = invt.itemid
        AND iiss.inventdimid != 'AllBlank'
        AND iiss.inventdimid = invd.inventdimid
        AND iiss.dataareaid = invt.dataareaid
    LEFT JOIN unitofmeasure AS suomfr
        ON suomfr.symbol = iiss.metsalesunit
        AND ((suomfr.dataareaid = iiss.dataareaid) OR (suomfr.dataareaid IS NULL))
    LEFT JOIN unitofmeasure AS suomto  
        ON suomto.Symbol='EA'
    LEFT JOIN unitofmeasureconversion AS suomc
        ON suomc.fromunitofmeasure = suomfr.recid
        AND suomc.tounitofmeasure = suomto.recid
        AND suomc.product = invt.product
        AND ((suomc.dataareaid = invt.dataareaid) OR (suomc.dataareaid IS NULL))
    LEFT JOIN InventTrans AS it
        ON it.RecId = meit.InventTransRefRecId
        AND it.dataareaid = meit.dataareaid
    LEFT JOIN InventTransOrigin AS ito
        ON ito.RecId = it.inventtransorigin
        AND ito.dataareaid = it.dataareaid
    LEFT JOIN SalesLine AS sl
        ON sl.InventTransId = ito.InventTransId
        AND sl.dataareaid = ito.dataareaid
    LEFT JOIN SalesTable AS st 
        ON st.SalesId = sl.SalesId
        AND st.dataareaid = sl.dataareaid
    LEFT JOIN PurchLine AS pl
        ON pl.InventTransId = ito.InventTransId
        AND pl.dataareaid = ito.dataareaid
    LEFT JOIN PurchTable AS pt
        ON pt.PurchId = pl.PurchId
        AND pt.dataareaid = pt.dataareaid
    LEFT JOIN lh_cdm_cmn.dim_location dl
        ON dl.branch_num = pt.inventlocationid
        AND dl.dataarea_id = pt.dataareaid
    LEFT JOIN lh_cdm_cmn.dim_vendor dv 
        ON dv.supplier_cd = pt.OrderAccount
        AND dv.assigned_wh = pt.inventlocationid
        AND dv.dataarea_id = pt.dataareaid
    LEFT JOIN lh_cdm_cmn.dim_item di
        ON di.product_cd = meit.itemid
        AND di.brch_num = pt.inventlocationid
        AND di.dataareaid = meit.dataareaid
    LEFT JOIN lh_cdm_cmn.dim_customer dc
        ON dc.customer_cd = st.custaccount
        AND dc.warehouse = st.inventlocationid
        AND dc.dataareaid = st.dataareaid
    LEFT JOIN lh_cdm_cmn.dim_date AS dd
        ON dd.greg_date = to_date(it.CreatedDateTime)
)
SELECT *
FROM final
WHERE sink_modified_on >= COALESCE((SELECT DATE_SUB(MAX(sink_modified_on), 1) FROM lh_cdm_exreg.fct_excise_register_trans), '1900-01-01')'''

for s in sql.split(';\n'):
    spark.sql(s)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


sql = '''
  merge into lh_cdm_exreg.fct_excise_register_trans as DBT_INTERNAL_DEST
      using fct_excise_register_trans__dbt_tmp as DBT_INTERNAL_SOURCE
      on 
                  DBT_INTERNAL_SOURCE.pk_hash_sk = DBT_INTERNAL_DEST.pk_hash_sk
      when matched then update set
            pk_hash_sk = DBT_INTERNAL_SOURCE.pk_hash_sk,
            location_sk = DBT_INTERNAL_SOURCE.location_sk,
            vendor_sk = DBT_INTERNAL_SOURCE.vendor_sk,
            item_sk = DBT_INTERNAL_SOURCE.item_sk,
            customer_sk = DBT_INTERNAL_SOURCE.customer_sk,
            date_sk = DBT_INTERNAL_SOURCE.date_sk,
            supplier_lodgement_number = DBT_INTERNAL_SOURCE.supplier_lodgement_number,
            case_qty_on_hand = DBT_INTERNAL_SOURCE.case_qty_on_hand,
            units_on_hand = DBT_INTERNAL_SOURCE.units_on_hand,
            item_id = DBT_INTERNAL_SOURCE.item_id,
            total_qty = DBT_INTERNAL_SOURCE.total_qty,
            supplier_lodge_nbr = DBT_INTERNAL_SOURCE.supplier_lodge_nbr,
            tracking_number = DBT_INTERNAL_SOURCE.tracking_number,
            reference_number = DBT_INTERNAL_SOURCE.reference_number,
            supplier_cp_number = DBT_INTERNAL_SOURCE.supplier_cp_number,
            reason_code = DBT_INTERNAL_SOURCE.reason_code,
            duty_amount = DBT_INTERNAL_SOURCE.duty_amount,
            value_for_duty = DBT_INTERNAL_SOURCE.value_for_duty,
            site_id = DBT_INTERNAL_SOURCE.site_id,
            excise_per_case = DBT_INTERNAL_SOURCE.excise_per_case,
            country_of_orign_code = DBT_INTERNAL_SOURCE.country_of_orign_code,
            preferance_scheme = DBT_INTERNAL_SOURCE.preferance_scheme,
            preferance_rule = DBT_INTERNAL_SOURCE.preferance_rule,
            item_size = DBT_INTERNAL_SOURCE.item_size,
            liter_per_unit = DBT_INTERNAL_SOURCE.liter_per_unit,
            liters_per_pricing_unit = DBT_INTERNAL_SOURCE.liters_per_pricing_unit,
            duty_development_rate = DBT_INTERNAL_SOURCE.duty_development_rate,
            statistical_code = DBT_INTERNAL_SOURCE.statistical_code,
            tarrif_item_code = DBT_INTERNAL_SOURCE.tarrif_item_code,
            custom_excise = DBT_INTERNAL_SOURCE.custom_excise,
            nat_3040 = DBT_INTERNAL_SOURCE.nat_3040,
            alcohol_strength = DBT_INTERNAL_SOURCE.alcohol_strength,
            duty_lal = DBT_INTERNAL_SOURCE.duty_lal,
            beer_allowance = DBT_INTERNAL_SOURCE.beer_allowance,
            item_name = DBT_INTERNAL_SOURCE.item_name,
            qty_ordered = DBT_INTERNAL_SOURCE.qty_ordered,
            qty_received = DBT_INTERNAL_SOURCE.qty_received,
            buy_from_vend_id = DBT_INTERNAL_SOURCE.buy_from_vend_id,
            mtc_legacy_code = DBT_INTERNAL_SOURCE.mtc_legacy_code,
            mtc_legacy_description = DBT_INTERNAL_SOURCE.mtc_legacy_description,
            sales_item_pack = DBT_INTERNAL_SOURCE.sales_item_pack,
            vendor_id = DBT_INTERNAL_SOURCE.vendor_id,
            customer_number = DBT_INTERNAL_SOURCE.customer_number,
            creation_date = DBT_INTERNAL_SOURCE.creation_date,
            user_id = DBT_INTERNAL_SOURCE.user_id,
            sink_modified_on = DBT_INTERNAL_SOURCE.sink_modified_on,
            updated_dt = DBT_INTERNAL_SOURCE.updated_dt,
            updated_by = DBT_INTERNAL_SOURCE.updated_by,
            source_system_cd = DBT_INTERNAL_SOURCE.source_system_cd,
            is_deleted = DBT_INTERNAL_SOURCE.is_deleted
      when not matched then insert (pk_hash_sk, location_sk, vendor_sk, item_sk, customer_sk, date_sk, supplier_lodgement_number, case_qty_on_hand, units_on_hand, item_id, total_qty, supplier_lodge_nbr, tracking_number, reference_number, supplier_cp_number, reason_code, duty_amount, value_for_duty, site_id, excise_per_case, country_of_orign_code, preferance_scheme, preferance_rule, item_size, liter_per_unit, liters_per_pricing_unit, duty_development_rate, statistical_code, tarrif_item_code, custom_excise, nat_3040, alcohol_strength, duty_lal, beer_allowance, item_name, qty_ordered, qty_received, buy_from_vend_id, mtc_legacy_code, mtc_legacy_description, sales_item_pack, vendor_id, customer_number, creation_date, user_id, sink_modified_on, created_dt, updated_dt, created_by, updated_by, source_system_cd, is_deleted)
      values (DBT_INTERNAL_SOURCE.pk_hash_sk, DBT_INTERNAL_SOURCE.location_sk, DBT_INTERNAL_SOURCE.vendor_sk, DBT_INTERNAL_SOURCE.item_sk, DBT_INTERNAL_SOURCE.customer_sk, DBT_INTERNAL_SOURCE.date_sk, DBT_INTERNAL_SOURCE.supplier_lodgement_number, DBT_INTERNAL_SOURCE.case_qty_on_hand, DBT_INTERNAL_SOURCE.units_on_hand, DBT_INTERNAL_SOURCE.item_id, DBT_INTERNAL_SOURCE.total_qty, DBT_INTERNAL_SOURCE.supplier_lodge_nbr, DBT_INTERNAL_SOURCE.tracking_number, DBT_INTERNAL_SOURCE.reference_number, DBT_INTERNAL_SOURCE.supplier_cp_number, DBT_INTERNAL_SOURCE.reason_code, DBT_INTERNAL_SOURCE.duty_amount, DBT_INTERNAL_SOURCE.value_for_duty, DBT_INTERNAL_SOURCE.site_id, DBT_INTERNAL_SOURCE.excise_per_case, DBT_INTERNAL_SOURCE.country_of_orign_code, DBT_INTERNAL_SOURCE.preferance_scheme, DBT_INTERNAL_SOURCE.preferance_rule, DBT_INTERNAL_SOURCE.item_size, DBT_INTERNAL_SOURCE.liter_per_unit, DBT_INTERNAL_SOURCE.liters_per_pricing_unit, DBT_INTERNAL_SOURCE.duty_development_rate, DBT_INTERNAL_SOURCE.statistical_code, DBT_INTERNAL_SOURCE.tarrif_item_code, DBT_INTERNAL_SOURCE.custom_excise, DBT_INTERNAL_SOURCE.nat_3040, DBT_INTERNAL_SOURCE.alcohol_strength, DBT_INTERNAL_SOURCE.duty_lal, DBT_INTERNAL_SOURCE.beer_allowance, DBT_INTERNAL_SOURCE.item_name, DBT_INTERNAL_SOURCE.qty_ordered, DBT_INTERNAL_SOURCE.qty_received, DBT_INTERNAL_SOURCE.buy_from_vend_id, DBT_INTERNAL_SOURCE.mtc_legacy_code, DBT_INTERNAL_SOURCE.mtc_legacy_description, DBT_INTERNAL_SOURCE.sales_item_pack, DBT_INTERNAL_SOURCE.vendor_id, DBT_INTERNAL_SOURCE.customer_number, DBT_INTERNAL_SOURCE.creation_date, DBT_INTERNAL_SOURCE.user_id, DBT_INTERNAL_SOURCE.sink_modified_on, DBT_INTERNAL_SOURCE.created_dt, DBT_INTERNAL_SOURCE.updated_dt, DBT_INTERNAL_SOURCE.created_by, DBT_INTERNAL_SOURCE.updated_by, DBT_INTERNAL_SOURCE.source_system_cd, DBT_INTERNAL_SOURCE.is_deleted)'''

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
# MAGIC CREATE TABLE IF NOT EXISTS lh_cdm_exreg.fct_excise_register_trans (
# MAGIC           pk_hash_sk string,
# MAGIC           location_sk bigint,
# MAGIC           vendor_sk bigint,
# MAGIC           item_sk bigint,
# MAGIC           customer_sk bigint,
# MAGIC           date_sk bigint,
# MAGIC           supplier_lodgement_number varchar(8000),
# MAGIC           case_qty_on_hand decimal(38,6),
# MAGIC           units_on_hand bigint,
# MAGIC           item_id varchar(8000),
# MAGIC           total_qty decimal(38,6),
# MAGIC           supplier_lodge_nbr bigint,
# MAGIC           tracking_number varchar(8000),
# MAGIC           reference_number varchar(8000),
# MAGIC           supplier_cp_number varchar(8000),
# MAGIC           reason_code varchar(8000),
# MAGIC           duty_amount decimal(38,6),
# MAGIC           value_for_duty decimal(38,6),
# MAGIC           site_id varchar(8000),
# MAGIC           excise_per_case decimal(38,6),
# MAGIC           country_of_orign_code varchar(8000),
# MAGIC           preferance_scheme varchar(8000),
# MAGIC           preferance_rule varchar(8000),
# MAGIC           item_size varchar(8000),
# MAGIC           liter_per_unit decimal(38,6),
# MAGIC           liters_per_pricing_unit decimal(38,6),
# MAGIC           duty_development_rate decimal(38,6),
# MAGIC           statistical_code varchar(8000),
# MAGIC           tarrif_item_code varchar(8000),
# MAGIC           custom_excise bigint,
# MAGIC           nat_3040 bigint,
# MAGIC           alcohol_strength decimal(38,6),
# MAGIC           duty_lal decimal(38,6),
# MAGIC           beer_allowance bigint,
# MAGIC           item_name varchar(8000),
# MAGIC           qty_ordered decimal(38,6),
# MAGIC           qty_received decimal(38,6),
# MAGIC           buy_from_vend_id varchar(8000),
# MAGIC           mtc_legacy_code bigint,
# MAGIC           mtc_legacy_description varchar(8000),
# MAGIC           sales_item_pack bigint,
# MAGIC           vendor_id varchar(8000),
# MAGIC           customer_number TIMESTAMP,
# MAGIC           creation_date TIMESTAMP,
# MAGIC           user_id varchar(8000),
# MAGIC           sink_modified_on TIMESTAMP,
# MAGIC           created_dt TIMESTAMP,
# MAGIC           updated_dt TIMESTAMP,
# MAGIC           created_by STRING,
# MAGIC           updated_by STRING,
# MAGIC           source_system_cd INT,
# MAGIC           is_deleted BOOLEAN
# MAGIC       )

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC     create or replace temporary view fct_excise_register_trans__dbt_tmp as
# MAGIC WITH metexciseinformationtable AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_d365.metexciseinformationtable
# MAGIC     WHERE (packingslipid IS NOT NULL) AND (NOT IFNULL(isdelete, False))
# MAGIC ),
# MAGIC metexciseregisterentry AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_d365.metexciseregisterentry
# MAGIC     WHERE NOT IFNULL(isdelete, False)
# MAGIC ),
# MAGIC metexcisesitedutysetup AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_d365.metexcisesitedutysetup
# MAGIC     WHERE NOT IFNULL(isdelete, False)
# MAGIC ),
# MAGIC metinventtable AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_d365.metinventtable
# MAGIC     WHERE NOT IFNULL(isdelete, False)
# MAGIC ),
# MAGIC metdutycountryoforigin AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_d365.metdutycountryoforigin
# MAGIC     WHERE NOT IFNULL(isdelete, False)
# MAGIC ),
# MAGIC mettariffitemcodebase AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_d365.mettariffitemcodebase
# MAGIC     WHERE NOT IFNULL(isdelete, False)
# MAGIC ),
# MAGIC mettariffitemcode AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_d365.mettariffitemcode
# MAGIC     WHERE NOT IFNULL(isdelete, False)
# MAGIC ),
# MAGIC inventtable AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_d365.inventtable
# MAGIC     WHERE NOT IFNULL(isdelete, False)
# MAGIC ),
# MAGIC vendpackingsliptrans AS (
# MAGIC     SELECT DISTINCT dataareaid, 
# MAGIC         itemid,
# MAGIC         inventtransid, 
# MAGIC         packingslipid, 
# MAGIC         inventdimid,
# MAGIC         qty,
# MAGIC         ordered
# MAGIC     FROM lh_sc_d365.vendpackingsliptrans
# MAGIC     WHERE NOT IFNULL(isdelete, False)
# MAGIC ),
# MAGIC metinventitemordersetup AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_d365.metinventitemordersetup
# MAGIC     WHERE NOT IFNULL(isdelete, False)
# MAGIC ),
# MAGIC inventdim AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_d365.inventdim
# MAGIC     WHERE NOT IFNULL(isdelete, False)
# MAGIC ),
# MAGIC reqitemtable AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_d365.reqitemtable
# MAGIC     WHERE NOT IFNULL(isdelete, False)
# MAGIC ),
# MAGIC inventitemsalessetup AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_d365.inventitemsalessetup
# MAGIC     WHERE NOT IFNULL(isdelete, False)
# MAGIC ),
# MAGIC unitofmeasure AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_d365.unitofmeasure
# MAGIC     WHERE NOT IFNULL(isdelete, False)
# MAGIC ),
# MAGIC inventtrans AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_d365.inventtrans
# MAGIC     WHERE NOT IFNULL(isdelete, False)
# MAGIC ),
# MAGIC inventtransorigin AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_d365.inventtransorigin
# MAGIC     WHERE NOT IFNULL(isdelete, False)
# MAGIC ),
# MAGIC salesline AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_d365.salesline
# MAGIC     WHERE NOT IFNULL(isdelete, False)
# MAGIC ),
# MAGIC salestable AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_d365.salestable
# MAGIC     WHERE NOT IFNULL(isdelete, False)
# MAGIC ),
# MAGIC purchline AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_d365.purchline
# MAGIC     WHERE NOT IFNULL(isdelete, False)
# MAGIC ),
# MAGIC purchtable AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_d365.purchtable
# MAGIC     WHERE NOT IFNULL(isdelete, False)
# MAGIC ),
# MAGIC ecoresproducttranslation AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_d365.ecoresproducttranslation
# MAGIC     WHERE NOT IFNULL(isdelete, False)
# MAGIC ),
# MAGIC unitofmeasureconversion AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_d365.unitofmeasureconversion
# MAGIC     WHERE NOT IFNULL(isdelete, False)
# MAGIC ),
# MAGIC dim_vendor AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_cdm_cmn.dim_vendor
# MAGIC     WHERE active_flag = 'Y'
# MAGIC ),
# MAGIC dim_item AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_cdm_cmn.dim_item
# MAGIC     WHERE active_flag = 'Y'
# MAGIC ),
# MAGIC dim_customer AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_cdm_cmn.dim_customer
# MAGIC     WHERE active_flag = 'Y'
# MAGIC ),
# MAGIC dim_date AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_cdm_cmn.dim_date
# MAGIC     WHERE active_flag = 'Y'
# MAGIC ),
# MAGIC final AS (
# MAGIC     SELECT
# MAGIC         SHA2(CONCAT(COALESCE(CAST(meit.ItemId AS STRING), '_null'), '||', COALESCE(CAST(meit.SiteId AS STRING), '_null'), '||', COALESCE(CAST(meit.dataareaid AS STRING), '_null'), '||', COALESCE(CAST(meit.inventtransid AS STRING), '_null'), '||', COALESCE(CAST(meit.lodgement AS STRING), '_null'), '||', COALESCE(CAST(meit.referencenumber AS STRING), '_null')), 256)   AS pk_hash_sk,
# MAGIC         COALESCE(dl.location_sk, -1)    AS location_sk,
# MAGIC         COALESCE(dv.vendor_sk, -1)      AS vendor_sk,
# MAGIC         COALESCE(di.item_sk, -1)        AS item_sk,
# MAGIC         COALESCE(dc.customer_sk, -1)    AS customer_sk,
# MAGIC         COALESCE(dd.date_sk, -1)        AS date_sk,
# MAGIC         meit.Lodgement                  AS supplier_lodgement_number,
# MAGIC         meit.AvailableQty               AS case_qty_on_hand,
# MAGIC         meit.InventoryQty               AS units_on_hand,
# MAGIC         meit.ItemId                     AS item_id,
# MAGIC         meit.InventoryQty               AS total_qty,
# MAGIC         meit.LodgementClosed            AS supplier_lodge_nbr,
# MAGIC         meit.InventTransID              AS tracking_number,
# MAGIC         meit.ReferenceNumber            AS reference_number,
# MAGIC         mere.PermissionNumber           AS supplier_cp_number,
# MAGIC         mere.EditReasonCode             AS reason_code,
# MAGIC         mesds.DutyTotal                 AS duty_amount,
# MAGIC         mesds.ValueForDuty              AS value_for_duty,
# MAGIC         mesds.SiteId                    AS site_id,
# MAGIC         mesds.ExcisePerCase             AS excise_per_case,
# MAGIC         mit.CountryCode                 AS country_of_orign_code,
# MAGIC         mit.preferencescheme            AS preferance_scheme,
# MAGIC         mit.preferencerule              AS preferance_rule,
# MAGIC         mit.itemsize                    AS item_size,
# MAGIC         mit.bottlesize                  AS liter_per_unit,
# MAGIC         (mit.ItemPack * mit.BottleSize) AS liters_per_pricing_unit,
# MAGIC         mdcoo.DevelopingRate            AS duty_development_rate,
# MAGIC         mticb.StatCode                  AS statistical_code,
# MAGIC         mticb.TariffItem                AS tarrif_item_code,
# MAGIC         CASE
# MAGIC             WHEN mticb.CustomsExcise = 0 THEN 'C'
# MAGIC             WHEN mticb.CustomsExcise = 1 THEN 'E'
# MAGIC             ELSE '-'
# MAGIC         END                             AS custom_excise,
# MAGIC         mticb.NAT3040                   AS nat_3040,
# MAGIC         mtic.strengthlessorequal        AS alcohol_strength,
# MAGIC         mtic.dutylal                    AS duty_lal,              
# MAGIC         CASE
# MAGIC             WHEN mtic.beerallowance = 0 THEN 'No'
# MAGIC             WHEN mtic.beerallowance = 1 THEN 'Yes'
# MAGIC             ELSE '-'
# MAGIC         END                             AS beer_allowance,
# MAGIC         erpt.name                       AS item_name,
# MAGIC         vpst.Ordered                    AS qty_ordered,
# MAGIC         vpst.Qty                        AS qty_received,
# MAGIC         rit.vendid                      AS buy_from_vend_id,
# MAGIC         miios.mtclegacycode             AS mtc_legacy_code,
# MAGIC         miios.mtclegacycodedesc         AS mtc_legacy_description,
# MAGIC         CAST(IFNULL(suomc.factor, 1) AS INT) AS sales_item_pack,
# MAGIC         pt.OrderAccount                 AS vendor_id,
# MAGIC         st.CustAccount                  AS customer_number,
# MAGIC         it.CreatedDateTime              AS creation_date,
# MAGIC         it.CreatedBy                    AS user_id,
# MAGIC         LEAST(
# MAGIC         COALESCE(meit.sinkmodifiedon, TIMESTAMP('1900-01-01')),
# MAGIC         COALESCE(mere.sinkmodifiedon, TIMESTAMP('1900-01-01')),
# MAGIC         COALESCE(mesds.sinkmodifiedon, TIMESTAMP('1900-01-01')),
# MAGIC         COALESCE(mit.sinkmodifiedon, TIMESTAMP('1900-01-01')),
# MAGIC         COALESCE(mdcoo.sinkmodifiedon, TIMESTAMP('1900-01-01')),
# MAGIC         COALESCE(mticb.vspj_sinkmodifiedon, TIMESTAMP('1900-01-01')),
# MAGIC         COALESCE(mtic.sinkmodifiedon, TIMESTAMP('1900-01-01')),
# MAGIC         COALESCE(erpt.sinkmodifiedon, TIMESTAMP('1900-01-01')),
# MAGIC         COALESCE(vpst.sinkmodifiedon, TIMESTAMP('1900-01-01')),
# MAGIC         COALESCE(miios.sinkmodifiedon, TIMESTAMP('1900-01-01')),
# MAGIC         COALESCE(invd.sinkmodifiedon, TIMESTAMP('1900-01-01')),
# MAGIC         COALESCE(rit.sinkmodifiedon, TIMESTAMP('1900-01-01')),
# MAGIC         COALESCE(iiss.sinkmodifiedon, TIMESTAMP('1900-01-01')),
# MAGIC         COALESCE(suomfr.sinkmodifiedon, TIMESTAMP('1900-01-01')),
# MAGIC         COALESCE(suomc.sinkmodifiedon, TIMESTAMP('1900-01-01')),
# MAGIC         COALESCE(it.sinkmodifiedon, TIMESTAMP('1900-01-01')),
# MAGIC         COALESCE(ito.sinkmodifiedon, TIMESTAMP('1900-01-01')),
# MAGIC         COALESCE(sl.sinkmodifiedon, TIMESTAMP('1900-01-01')),
# MAGIC         COALESCE(st.sinkmodifiedon, TIMESTAMP('1900-01-01')),
# MAGIC         COALESCE(pl.sinkmodifiedon, TIMESTAMP('1900-01-01')),
# MAGIC         COALESCE(pt.sinkmodifiedon, TIMESTAMP('1900-01-01'))
# MAGIC                                       ) AS sink_modified_on,
# MAGIC         CURRENT_TIMESTAMP()             AS created_dt,
# MAGIC         CURRENT_TIMESTAMP()             AS updated_dt,
# MAGIC         'MANUAL' AS created_by,
# MAGIC         'MANUAL' AS updated_by,
# MAGIC         20 AS source_system_cd,
# MAGIC         COALESCE(meit.isdelete, false)  AS is_deleted
# MAGIC     FROM
# MAGIC         METExciseInformationTable AS meit
# MAGIC     LEFT JOIN METExciseRegisterEntry AS mere
# MAGIC         ON mere.ItemId = meit.ItemId
# MAGIC         AND mere.SiteId= meit.SiteId
# MAGIC         AND mere.Lodgement = meit.Lodgement
# MAGIC         AND mere.dataareaid = meit.dataareaid
# MAGIC         AND mere.ValidTo <= current_date() AND mere.ValidFrom >= current_date()
# MAGIC     LEFT JOIN METExciseSiteDutySetup AS mesds
# MAGIC         ON mesds.ItemId = meit.ItemId
# MAGIC         AND mesds.SiteId= meit.SiteId
# MAGIC         AND mesds.dataareaid = meit.dataareaid
# MAGIC     LEFT JOIN METInventTable AS mit
# MAGIC         ON mit.ItemId = meit.ItemId
# MAGIC         AND mit.dataareaid = meit.dataareaid
# MAGIC     LEFT JOIN METDutyCountryOfOrigin AS mdcoo
# MAGIC         ON mdcoo.CountryCode = mit.CountryCode
# MAGIC         AND mdcoo.dataareaid = mit.dataareaid
# MAGIC     LEFT JOIN METTariffItemCodeBase AS mticb
# MAGIC         ON mticb.RecId = mit.METTariffItemCodeBaseRecid
# MAGIC         AND mticb.dataareaid = mit.dataareaid
# MAGIC     LEFT JOIN METTariffItemCode AS mtic
# MAGIC         ON mtic.METTariffItemCodeBase = mticb.RecId
# MAGIC         AND mtic.dataareaid = mticb.dataareaid
# MAGIC         AND mtic.ValidTo >= current_date() AND mtic.ValidFrom <= current_date()
# MAGIC     LEFT JOIN InventTable AS invt
# MAGIC         ON invt.itemid = mit.itemid
# MAGIC         AND invt.dataareaid = mit.dataareaid
# MAGIC     LEFT JOIN EcoResProductTranslation AS erpt
# MAGIC         ON erpt.Product = invt.product
# MAGIC         -- TODO: REMOVE IFNULL ONCE DATA QUALITY HAS BEEN FIXED
# MAGIC         AND IFNULL(erpt.dataareaid, 1000) = invt.dataareaid
# MAGIC     LEFT JOIN VendPackingSlipTrans AS vpst
# MAGIC         ON vpst.packingslipid = meit.packingslipid
# MAGIC         AND vpst.inventtransid = meit.inventtransid
# MAGIC         AND vpst.dataareaid = meit.dataareaid
# MAGIC     LEFT JOIN MetInventItemOrderSetup AS miios
# MAGIC         ON miios.ItemId = meit.ItemId
# MAGIC         AND miios.SiteId = meit.SiteId
# MAGIC         AND miios.dataareaid = meit.dataareaid
# MAGIC     LEFT JOIN InventDim AS invd
# MAGIC         ON invd.inventDimid = miios.inventdimid
# MAGIC         AND invd.dataareaid = miios.dataareaid
# MAGIC     LEFT JOIN ReqItemTable AS rit
# MAGIC         ON rit.itemid = invt.itemid
# MAGIC         AND rit.covinventdimid = invd.inventdimid
# MAGIC         AND rit.dataareaid = invt.dataareaid
# MAGIC     LEFT JOIN inventitemsalessetup AS iiss
# MAGIC         ON iiss.itemid = invt.itemid
# MAGIC         AND iiss.inventdimid != 'AllBlank'
# MAGIC         AND iiss.inventdimid = invd.inventdimid
# MAGIC         AND iiss.dataareaid = invt.dataareaid
# MAGIC     LEFT JOIN unitofmeasure AS suomfr
# MAGIC         ON suomfr.symbol = iiss.metsalesunit
# MAGIC         AND ((suomfr.dataareaid = iiss.dataareaid) OR (suomfr.dataareaid IS NULL))
# MAGIC     LEFT JOIN unitofmeasure AS suomto  
# MAGIC         ON suomto.Symbol='EA'
# MAGIC     LEFT JOIN unitofmeasureconversion AS suomc
# MAGIC         ON suomc.fromunitofmeasure = suomfr.recid
# MAGIC         AND suomc.tounitofmeasure = suomto.recid
# MAGIC         AND suomc.product = invt.product
# MAGIC         AND ((suomc.dataareaid = invt.dataareaid) OR (suomc.dataareaid IS NULL))
# MAGIC     LEFT JOIN InventTrans AS it
# MAGIC         ON it.RecId = meit.InventTransRefRecId
# MAGIC         AND it.dataareaid = meit.dataareaid
# MAGIC     LEFT JOIN InventTransOrigin AS ito
# MAGIC         ON ito.RecId = it.inventtransorigin
# MAGIC         AND ito.dataareaid = it.dataareaid
# MAGIC     LEFT JOIN SalesLine AS sl
# MAGIC         ON sl.InventTransId = ito.InventTransId
# MAGIC         AND sl.dataareaid = ito.dataareaid
# MAGIC     LEFT JOIN SalesTable AS st 
# MAGIC         ON st.SalesId = sl.SalesId
# MAGIC         AND st.dataareaid = sl.dataareaid
# MAGIC     LEFT JOIN PurchLine AS pl
# MAGIC         ON pl.InventTransId = ito.InventTransId
# MAGIC         AND pl.dataareaid = ito.dataareaid
# MAGIC     LEFT JOIN PurchTable AS pt
# MAGIC         ON pt.PurchId = pl.PurchId
# MAGIC         AND pt.dataareaid = pt.dataareaid
# MAGIC     LEFT JOIN lh_cdm_cmn.dim_location dl
# MAGIC         ON dl.branch_num = pt.inventlocationid
# MAGIC         AND dl.dataarea_id = pt.dataareaid
# MAGIC     LEFT JOIN lh_cdm_cmn.dim_vendor dv 
# MAGIC         ON dv.supplier_cd = pt.OrderAccount
# MAGIC         AND dv.assigned_wh = pt.inventlocationid
# MAGIC         AND dv.dataarea_id = pt.dataareaid
# MAGIC     LEFT JOIN lh_cdm_cmn.dim_item di
# MAGIC         ON di.product_cd = meit.itemid
# MAGIC         AND di.brch_num = pt.inventlocationid
# MAGIC         AND di.dataareaid = meit.dataareaid
# MAGIC     LEFT JOIN lh_cdm_cmn.dim_customer dc
# MAGIC         ON dc.customer_cd = st.custaccount
# MAGIC         AND dc.warehouse = st.inventlocationid
# MAGIC         AND dc.dataareaid = st.dataareaid
# MAGIC     LEFT JOIN lh_cdm_cmn.dim_date AS dd
# MAGIC         ON dd.greg_date = to_date(it.CreatedDateTime)
# MAGIC )
# MAGIC SELECT *
# MAGIC FROM final
# MAGIC WHERE sink_modified_on >= COALESCE((SELECT DATE_SUB(MAX(sink_modified_on), 1) FROM lh_cdm_exreg.fct_excise_register_trans), '1900-01-01')

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC   merge into lh_cdm_exreg.fct_excise_register_trans as DBT_INTERNAL_DEST
# MAGIC       using fct_excise_register_trans__dbt_tmp as DBT_INTERNAL_SOURCE
# MAGIC       on 
# MAGIC                   DBT_INTERNAL_SOURCE.pk_hash_sk = DBT_INTERNAL_DEST.pk_hash_sk
# MAGIC       when matched then update set
# MAGIC             pk_hash_sk = DBT_INTERNAL_SOURCE.pk_hash_sk,
# MAGIC             location_sk = DBT_INTERNAL_SOURCE.location_sk,
# MAGIC             vendor_sk = DBT_INTERNAL_SOURCE.vendor_sk,
# MAGIC             item_sk = DBT_INTERNAL_SOURCE.item_sk,
# MAGIC             customer_sk = DBT_INTERNAL_SOURCE.customer_sk,
# MAGIC             date_sk = DBT_INTERNAL_SOURCE.date_sk,
# MAGIC             supplier_lodgement_number = DBT_INTERNAL_SOURCE.supplier_lodgement_number,
# MAGIC             case_qty_on_hand = DBT_INTERNAL_SOURCE.case_qty_on_hand,
# MAGIC             units_on_hand = DBT_INTERNAL_SOURCE.units_on_hand,
# MAGIC             item_id = DBT_INTERNAL_SOURCE.item_id,
# MAGIC             total_qty = DBT_INTERNAL_SOURCE.total_qty,
# MAGIC             supplier_lodge_nbr = DBT_INTERNAL_SOURCE.supplier_lodge_nbr,
# MAGIC             tracking_number = DBT_INTERNAL_SOURCE.tracking_number,
# MAGIC             reference_number = DBT_INTERNAL_SOURCE.reference_number,
# MAGIC             supplier_cp_number = DBT_INTERNAL_SOURCE.supplier_cp_number,
# MAGIC             reason_code = DBT_INTERNAL_SOURCE.reason_code,
# MAGIC             duty_amount = DBT_INTERNAL_SOURCE.duty_amount,
# MAGIC             value_for_duty = DBT_INTERNAL_SOURCE.value_for_duty,
# MAGIC             site_id = DBT_INTERNAL_SOURCE.site_id,
# MAGIC             excise_per_case = DBT_INTERNAL_SOURCE.excise_per_case,
# MAGIC             country_of_orign_code = DBT_INTERNAL_SOURCE.country_of_orign_code,
# MAGIC             preferance_scheme = DBT_INTERNAL_SOURCE.preferance_scheme,
# MAGIC             preferance_rule = DBT_INTERNAL_SOURCE.preferance_rule,
# MAGIC             item_size = DBT_INTERNAL_SOURCE.item_size,
# MAGIC             liter_per_unit = DBT_INTERNAL_SOURCE.liter_per_unit,
# MAGIC             liters_per_pricing_unit = DBT_INTERNAL_SOURCE.liters_per_pricing_unit,
# MAGIC             duty_development_rate = DBT_INTERNAL_SOURCE.duty_development_rate,
# MAGIC             statistical_code = DBT_INTERNAL_SOURCE.statistical_code,
# MAGIC             tarrif_item_code = DBT_INTERNAL_SOURCE.tarrif_item_code,
# MAGIC             custom_excise = DBT_INTERNAL_SOURCE.custom_excise,
# MAGIC             nat_3040 = DBT_INTERNAL_SOURCE.nat_3040,
# MAGIC             alcohol_strength = DBT_INTERNAL_SOURCE.alcohol_strength,
# MAGIC             duty_lal = DBT_INTERNAL_SOURCE.duty_lal,
# MAGIC             beer_allowance = DBT_INTERNAL_SOURCE.beer_allowance,
# MAGIC             item_name = DBT_INTERNAL_SOURCE.item_name,
# MAGIC             qty_ordered = DBT_INTERNAL_SOURCE.qty_ordered,
# MAGIC             qty_received = DBT_INTERNAL_SOURCE.qty_received,
# MAGIC             buy_from_vend_id = DBT_INTERNAL_SOURCE.buy_from_vend_id,
# MAGIC             mtc_legacy_code = DBT_INTERNAL_SOURCE.mtc_legacy_code,
# MAGIC             mtc_legacy_description = DBT_INTERNAL_SOURCE.mtc_legacy_description,
# MAGIC             sales_item_pack = DBT_INTERNAL_SOURCE.sales_item_pack,
# MAGIC             vendor_id = DBT_INTERNAL_SOURCE.vendor_id,
# MAGIC             customer_number = DBT_INTERNAL_SOURCE.customer_number,
# MAGIC             creation_date = DBT_INTERNAL_SOURCE.creation_date,
# MAGIC             user_id = DBT_INTERNAL_SOURCE.user_id,
# MAGIC             sink_modified_on = DBT_INTERNAL_SOURCE.sink_modified_on,
# MAGIC             updated_dt = DBT_INTERNAL_SOURCE.updated_dt,
# MAGIC             updated_by = DBT_INTERNAL_SOURCE.updated_by,
# MAGIC             source_system_cd = DBT_INTERNAL_SOURCE.source_system_cd,
# MAGIC             is_deleted = DBT_INTERNAL_SOURCE.is_deleted
# MAGIC       when not matched then insert (pk_hash_sk, location_sk, vendor_sk, item_sk, customer_sk, date_sk, supplier_lodgement_number, case_qty_on_hand, units_on_hand, item_id, total_qty, supplier_lodge_nbr, tracking_number, reference_number, supplier_cp_number, reason_code, duty_amount, value_for_duty, site_id, excise_per_case, country_of_orign_code, preferance_scheme, preferance_rule, item_size, liter_per_unit, liters_per_pricing_unit, duty_development_rate, statistical_code, tarrif_item_code, custom_excise, nat_3040, alcohol_strength, duty_lal, beer_allowance, item_name, qty_ordered, qty_received, buy_from_vend_id, mtc_legacy_code, mtc_legacy_description, sales_item_pack, vendor_id, customer_number, creation_date, user_id, sink_modified_on, created_dt, updated_dt, created_by, updated_by, source_system_cd, is_deleted)
# MAGIC       values (DBT_INTERNAL_SOURCE.pk_hash_sk, DBT_INTERNAL_SOURCE.location_sk, DBT_INTERNAL_SOURCE.vendor_sk, DBT_INTERNAL_SOURCE.item_sk, DBT_INTERNAL_SOURCE.customer_sk, DBT_INTERNAL_SOURCE.date_sk, DBT_INTERNAL_SOURCE.supplier_lodgement_number, DBT_INTERNAL_SOURCE.case_qty_on_hand, DBT_INTERNAL_SOURCE.units_on_hand, DBT_INTERNAL_SOURCE.item_id, DBT_INTERNAL_SOURCE.total_qty, DBT_INTERNAL_SOURCE.supplier_lodge_nbr, DBT_INTERNAL_SOURCE.tracking_number, DBT_INTERNAL_SOURCE.reference_number, DBT_INTERNAL_SOURCE.supplier_cp_number, DBT_INTERNAL_SOURCE.reason_code, DBT_INTERNAL_SOURCE.duty_amount, DBT_INTERNAL_SOURCE.value_for_duty, DBT_INTERNAL_SOURCE.site_id, DBT_INTERNAL_SOURCE.excise_per_case, DBT_INTERNAL_SOURCE.country_of_orign_code, DBT_INTERNAL_SOURCE.preferance_scheme, DBT_INTERNAL_SOURCE.preferance_rule, DBT_INTERNAL_SOURCE.item_size, DBT_INTERNAL_SOURCE.liter_per_unit, DBT_INTERNAL_SOURCE.liters_per_pricing_unit, DBT_INTERNAL_SOURCE.duty_development_rate, DBT_INTERNAL_SOURCE.statistical_code, DBT_INTERNAL_SOURCE.tarrif_item_code, DBT_INTERNAL_SOURCE.custom_excise, DBT_INTERNAL_SOURCE.nat_3040, DBT_INTERNAL_SOURCE.alcohol_strength, DBT_INTERNAL_SOURCE.duty_lal, DBT_INTERNAL_SOURCE.beer_allowance, DBT_INTERNAL_SOURCE.item_name, DBT_INTERNAL_SOURCE.qty_ordered, DBT_INTERNAL_SOURCE.qty_received, DBT_INTERNAL_SOURCE.buy_from_vend_id, DBT_INTERNAL_SOURCE.mtc_legacy_code, DBT_INTERNAL_SOURCE.mtc_legacy_description, DBT_INTERNAL_SOURCE.sales_item_pack, DBT_INTERNAL_SOURCE.vendor_id, DBT_INTERNAL_SOURCE.customer_number, DBT_INTERNAL_SOURCE.creation_date, DBT_INTERNAL_SOURCE.user_id, DBT_INTERNAL_SOURCE.sink_modified_on, DBT_INTERNAL_SOURCE.created_dt, DBT_INTERNAL_SOURCE.updated_dt, DBT_INTERNAL_SOURCE.created_by, DBT_INTERNAL_SOURCE.updated_by, DBT_INTERNAL_SOURCE.source_system_cd, DBT_INTERNAL_SOURCE.is_deleted)

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }
