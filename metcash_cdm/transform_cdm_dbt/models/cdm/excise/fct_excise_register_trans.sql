{{
    config(
        materialized = 'incremental',
        incremental_strategy = 'merge',
        unique_key = ['pk_hash_sk'],
        merge_exclude_columns=['created_dt', 'created_by'],
        pre_hook = [
             '{{ handle_unknown_dimension(
                    "`lh_cdm_cmn`.`dim_location`",
                    id_column="location_sk",
                    id_value=-1,
                    columns_list=["branch_long_nm", "created_dt", "updated_dt"],
                    values_list=["\'unknown\'", "current_timestamp()", "current_timestamp()"]
              ) }}',
        
              '{{ handle_unknown_dimension(
                    "`lh_cdm_cmn`.`dim_item`",
                    id_column="item_sk",
                    id_value=-1,
                    columns_list=["product_cd", "created_dt", "updated_dt"],
                    values_list=["\'unknown\'", "current_timestamp()", "current_timestamp()"]
              ) }}',
        
              '{{ handle_unknown_dimension(
                    "`lh_cdm_cmn`.`dim_vendor`",
                    id_column="vendor_sk",
                    id_value=-1,
                    columns_list=["supplier_nm", "created_dt", "updated_dt"],
                    values_list=["\'unknown\'", "current_timestamp()", "current_timestamp()"]
              ) }}',
        
              '{{ handle_unknown_dimension(
                    "`lh_cdm_cmn`.`dim_customer`",
                    id_column="customer_sk",
                    id_value=-1,
                    columns_list=["customer_cd", "created_dt", "updated_dt"],
                    values_list=["\'unknown\'", "current_timestamp()", "current_timestamp()"]
              ) }}'
         ]
    )
}}

WITH metexciseinformationtable AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'metexciseinformationtable') }}
    WHERE NOT IFNULL(isdelete, False)
),
metexciseregisterentry AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'metexciseregisterentry') }}
    WHERE NOT IFNULL(isdelete, False)
),
metexcisesitedutysetup AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'metexcisesitedutysetup') }}
    WHERE NOT IFNULL(isdelete, False)
),
metinventtable AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'metinventtable') }}
    WHERE NOT IFNULL(isdelete, False)
),
metdutycountryoforigin AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'metdutycountryoforigin') }}
    WHERE NOT IFNULL(isdelete, False)
),
mettariffitemcodebase AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'mettariffitemcodebase') }}
    WHERE NOT IFNULL(isdelete, False)
),
mettariffitemcode AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'mettariffitemcode') }}
    WHERE NOT IFNULL(isdelete, False)
),
inventtable AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'inventtable') }}
    WHERE NOT IFNULL(isdelete, False)
),
vendpackingsliptrans AS (
    SELECT * FROM (
        SELECT *,
        ROW_NUMBER () OVER (PARTITION BY  packingslipid, inventtransid, dataareaid ORDER BY createddatetime DESC) as rownum
        FROM {{ source('lh_sc_d365', 'vendpackingsliptrans') }}
    )
    WHERE NOT IFNULL(isdelete, False) AND rownum = 1
),
metinventitemordersetup AS (
    SELECT *
    FROM {{ ref('src_d365_metinventitemordersetup') }}
    WHERE NOT IFNULL(isdelete, False)
),
inventdim AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'inventdim') }}
    WHERE NOT IFNULL(isdelete, False)
),
reqitemtable AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'reqitemtable') }}
    WHERE NOT IFNULL(isdelete, False)
),
inventitemsalessetup AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'inventitemsalessetup') }}
    WHERE NOT IFNULL(isdelete, False)
),
unitofmeasure AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'unitofmeasure') }}
    WHERE NOT IFNULL(isdelete, False)
),
inventtrans AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'inventtrans') }}
    WHERE NOT IFNULL(isdelete, False)
),
inventtransorigin AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'inventtransorigin') }}
    WHERE NOT IFNULL(isdelete, False)
),
salesline AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'salesline') }}
    WHERE NOT IFNULL(isdelete, False)
),
salestable AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'salestable') }}
    WHERE NOT IFNULL(isdelete, False)
),
purchline AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'purchline') }}
    WHERE NOT IFNULL(isdelete, False)
),
purchtable AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'purchtable') }}
    WHERE NOT IFNULL(isdelete, False)
),
ecoresproducttranslation AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'ecoresproducttranslation') }}
    WHERE NOT IFNULL(isdelete, False)
),
unitofmeasureconversion AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'unitofmeasureconversion') }}
    WHERE NOT IFNULL(isdelete, False)
),
metdutyrollvariance AS (
    SELECT * 
    FROM {{ source('lh_sc_d365', 'metdutyrollvariance') }}
    WHERE NOT IFNULL(isdelete, False)
),
metdutyrollvaluesline AS (
    SELECT * 
    FROM {{ source('lh_sc_d365', 'metdutyrollvaluesline') }}
    WHERE NOT IFNULL(isdelete, False)
),
dim_vendor AS (
    SELECT *
    FROM {{ ref('dim_vendor') }}
    WHERE active_flag = 'Y'
),
dim_item AS (
    SELECT *
    FROM {{ ref('dim_item') }}
    WHERE active_flag = 'Y'
),
dim_customer AS (
    SELECT *
    FROM {{ ref('dim_customer') }}
    WHERE active_flag = 'Y'
),
dim_location AS (
    SELECT *
    FROM {{ ref('dim_location') }}
    WHERE active_flag = 'Y'
),
dim_date AS (
    SELECT *
    FROM {{ ref('dim_date') }}
),
final AS (
    SELECT
        {{ generate_hash_key([
                'meit.ItemId', 
                'meit.SiteId', 
                'meit.dataareaid', 
                'meit.inventtransrefrecid', 
                'meit.lodgement', 
                'meit.referencenumber'
                                ]) }}   AS pk_hash_sk,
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
        mit.bottlesize                  AS litres_per_unit,
        (mit.ItemPack * mit.BottleSize) AS litres_per_pricing_unit,
        (di.item_pack * mit.BottleSize) AS litres_per_case,
        mdcoo.DevelopingRate            AS duty_development_rate,
        mticb.StatCode                  AS statistical_code,
        mticb.TariffItem                AS tarrif_item_code,
        CASE
            WHEN mticb.CustomsExcise = 1 THEN 'C'
            WHEN mticb.CustomsExcise = 2 THEN 'E'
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
        sl.CustAccount                  AS customer_number,
        it.CreatedDateTime              AS creation_date,
        it.CreatedBy                    AS user_id,
        mdr.dutyvalue                   AS duty_value,
        mdr.averagevfd                  AS average_vfd,
        (mdr.variance * meit.availableqty)  AS variance,
        mdvl.unit                       AS unit,
        mere.tiuv                       AS tiuv,
        mere.origintype                 AS origin_type,
        mit.alcoholcontent              AS alcohol_content,
        mere.receiptquantity            AS litres_of_alcohol,
        CASE 
            WHEN mticb.customsexcise = 1 THEN mdvl.totaldutypercase -- 1 being 'C'
            ELSE NULL
        END                             AS customs_value,

        -- Platform fields
        COALESCE(meit.sinkmodifiedon, TIMESTAMP('1900-01-01')) AS sink_modified_on,
        CURRENT_TIMESTAMP()             AS created_dt,
        CURRENT_TIMESTAMP()             AS updated_dt,
        {{ var('platform_created_by_default') }} AS created_by,
        {{ var('platform_created_by_default') }} AS updated_by,
        {{ var('source_system_cd_d365') }} AS source_system_cd,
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
    LEFT JOIN metdutyrollvariance AS mdr 
        ON mdr.lodgement = meit.lodgement
        AND mdr.itemid = meit.itemid
        AND mdr.ordernumber = meit.referencenumber
    LEFT JOIN metdutyrollvaluesline AS mdvl
        ON mdvl.itemid = meit.itemid
        AND mdvl.site = meit.siteid
        AND mdvl.validto >= current_date() AND mdvl.validfrom <= current_date()
    LEFT JOIN dim_location dl
        ON dl.branch_num = st.inventlocationid
    LEFT JOIN dim_customer dc
        ON dc.customer_cd = st.custaccount
        AND dc.bus_pillar_cd = dl.bus_pillar_cd
    LEFT JOIN dim_item di
        ON di.product_cd = meit.itemid
        AND di.brch_num = st.inventlocationid
        AND di.source_system_cd IN (1,20)
    LEFT JOIN dim_vendor dv 
        ON dv.supplier_cd = di.buyfrom_vendor
        AND dv.assigned_wh = st.inventlocationid
    LEFT JOIN dim_date AS dd
        ON dd.greg_date = to_date(it.CreatedDateTime)
)
SELECT *
FROM final
WHERE sink_modified_on >= COALESCE((SELECT DATE_SUB(MAX(sink_modified_on), 1) FROM {{ this }}), '1900-01-01')