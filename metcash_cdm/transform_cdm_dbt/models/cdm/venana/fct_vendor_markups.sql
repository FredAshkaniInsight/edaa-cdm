{{
    config(
        materialized = 'incremental',
        incremental_strategy = 'merge',
        unique_key = ['pk_hash_sk'],
        merge_exclude_columns=['created_dt','created_by'],
        pre_hook = [
            '{{ handle_unknown_dimension(
             "`lh_cdm_cmn`.`dim_location`",
             id_column="location_sk",
             id_value=-1,
             columns_list=["branch_long_nm", "created_dt", "updated_dt"],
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
             "`lh_cdm_cmn`.`dim_item`",
             id_column="item_sk",
             id_value=-1,
             columns_list=["product_cd", "created_dt", "updated_dt"],
             values_list=["\'unknown\'", "current_timestamp()", "current_timestamp()"]    
            )  }}'

        ]
    )
}}

WITH markuptrans AS (
    SELECT * FROM {{ source('lh_sc_d365', 'markuptrans')}}
),

markuptable AS (
    SELECT * FROM {{ source('lh_sc_d365', 'markuptable')}}
    WHERE NOT COALESCE(isdelete, false)
),

vendpackingsliptrans AS (
    SELECT * FROM {{ source('lh_sc_d365', 'vendpackingsliptrans')}}
    WHERE NOT COALESCE(isdelete, false)
),

vendpackingslipjour AS (
    SELECT * FROM {{ source('lh_sc_d365', 'vendpackingslipjour')}}
    WHERE NOT COALESCE(isdelete, false)
),

inventdim AS (
    SELECT * FROM {{ source('lh_sc_d365', 'inventdim')}}
    WHERE NOT COALESCE(isdelete, false)
),

GlobalOptionsetMetadata AS (
    SELECT * FROM {{ source('lh_sc_d365', 'GlobalOptionsetMetadata')}}
),

dimensionattributevaluecombination AS (
    SELECT * FROM {{ source('lh_sc_d365', 'dimensionattributevaluecombination')}}
    WHERE NOT COALESCE(isdelete, false)
),

guppricetermtable AS (
    SELECT * FROM {{ source('lh_sc_d365', 'guppricetermtable')}}
    WHERE NOT COALESCE(isdelete, false)
),

-- DIM TABELS --

dim_item AS (
    SELECT *
    FROM {{ ref('dim_item') }}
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

dim_vendor AS (
    SELECT *
    FROM {{ ref('dim_vendor') }}
    WHERE active_flag = 'Y'
),

final AS (
    SELECT
        -- TODO: CHECK BUSINESS KEYS
        {{ generate_hash_key([
            'mutr.markupcode', 
            'mutr.voucher',
            'mutr.transdate',
            'mutr.dataareaid',
            'vpst.itemid',
            'vpst.linenum'
                                    ]) }} AS pk_hash_sk,
        COALESCE(location_sk, -1) AS location_sk,
        COALESCE(item_sk, -1) AS item_sk,
        COALESCE(vendor_sk, -1) AS vendor_sk,
        COALESCE(date_sk, -1) AS date_sk,
        -- ========================
        -- MarkupTrans (BASE TABLE)
        -- ========================
        mutr.markupcode AS markup_code,
        mutr.value AS charged_rate,
        mutr.taxamount AS gst,
        mutr.voucher AS voucher,
        mutr.transdate AS transaction_date,
        mutr.taxitemgroup AS tax_item,
        mutr.calculatedamount AS rebate_amount,
        mutr.transrecid AS transrecid,
        mutr.dataareaid AS dataareaid,
        -- ========================
        -- VendPackingSlipTrans
        -- ========================
        vpst.costledgervoucher AS cost_ledger_voucher,
        vpst.defaultdimension AS defaultdimension,
        vpst.deliverydate AS received_date,
        vpst.inventdimid AS inventdimid,
        vpst.inventqty AS qty_rec_inventory_units,
        vpst.inventtransid AS inventtransid,
        vpst.itemid AS item_id,
        vpst.linenum AS line_number,
        vpst.origpurchid AS purchase_order,
        vpst.packingslipid AS receipt,
        vpst.pdscwqty AS catch_weight_inventory,
        vpst.purchunit AS purchase_unit,
        vpst.qty AS qty_rec_purchase_units,
        vpst.valuemst AS purchased_amount,
        -- ========================
        -- Header & Dimensions
        -- ========================
        vpsj.orderaccount AS vendor_number,
        id.inventlocationid AS invent_location_id,
        -- ========================
        -- Markup setup
        -- ========================
        davc1.displayvalue AS debit_account,
        davc2.displayvalue AS credit_account,
        -- ========================
        -- Price term setup
        -- ========================
        gptt.description AS ttg_description,
        gptt.code AS ttg_code,
        -- ========================
        -- Option set text
        -- ========================
        gomd1.ExternalValue AS markup_category_desc,
        gomd2.ExternalValue AS calculate_method_desc,
        CASE 
            WHEN gomd2.ExternalValue = 'FixedAmount' THEN '$' 
            ELSE '%%' 
        END AS dollar_or_perc_flag,
        -- PLATFORM FIELDS --
        GREATEST(
                COALESCE(mutr.sinkmodifiedon, TIMESTAMP('1900-01-01')),
                COALESCE(vpst.sinkmodifiedon, TIMESTAMP('1900-01-01'))
                                                                    )       AS sink_modified_on,
        CURRENT_TIMESTAMP()                                                 AS created_dt,
        CURRENT_TIMESTAMP()                                                 AS updated_dt,
        {{ var('platform_created_by_default') }}                            AS created_by,
        {{ var('platform_created_by_default') }}                            AS updated_by,
        {{ var('source_system_cd_d365') }}                                  AS source_system_cd,
        (COALESCE(mutr.isdelete, false) OR COALESCE(vpst.isdelete, false))  AS is_deleted
    FROM markuptrans AS mutr
    LEFT JOIN markuptable AS mut
        ON mut.markupcode = mutr.markupcode 
        AND mut.moduletype = mutr.moduletype 
        AND mut.dataareaid = mutr.dataareaid
    INNER JOIN vendpackingsliptrans AS vpst
        ON vpst.tableid = mutr.transtableid 
        AND vpst.recid = mutr.transrecid 
        AND vpst.dataareaid = mutr.dataareaid
    LEFT JOIN vendpackingslipjour AS vpsj
        ON vpsj.packingslipid = vpst.packingslipid 
        AND vpsj.purchid = vpst.origpurchid 
        AND vpsj.dataareaid = vpst.dataareaid
    LEFT JOIN inventdim AS id
        ON id.inventdimid = vpst.inventdimid
    LEFT JOIN GlobalOptionsetMetadata AS gomd1
        ON gomd1.EntityName = 'markuptrans' 
        AND gomd1.OptionSetName = 'markupcategory' 
        AND gomd1.Option = mutr.markupcategory
    LEFT JOIN dimensionattributevaluecombination AS davc1
        ON mut.customerledgerdimension = davc1.recid
    LEFT JOIN dimensionattributevaluecombination AS davc2
        ON mut.vendorledgerdimension = davc2.recid
    LEFT JOIN guppricetermtable AS gptt
        ON gptt.chargecode = mutr.markupcode 
        AND gptt.dataareaid = mutr.dataareaid
    LEFT JOIN GlobalOptionsetMetadata AS gomd2
        ON gomd2.EntityName = 'guppricetermtable' 
        AND gomd2.OptionSetName = 'calculatemethod' 
        AND gomd2.Option = gptt.calculatemethod
    -- JOINS TO DIM TABLES --
    LEFT JOIN dim_location AS dl
        ON dl.branch_num = id.inventlocationid
    LEFT JOIN dim_item AS di
        ON vpst.itemid = di.product_cd
        AND id.inventlocationid = di.brch_num
        AND di.source_system_cd IN (1, 20)
    LEFT JOIN dim_vendor AS dv
        ON dv.assigned_wh = id.inventlocationid
        AND dv.supplier_cd = di.buyfrom_vendor
    LEFT JOIN dim_date AS dd
        ON dd.greg_date = mutr.transdate
)

SELECT * FROM final
WHERE sink_modified_on >= COALESCE((SELECT DATE_SUB(MAX(sink_modified_on), 1) FROM {{ this }}), '1900-01-01')
