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
             "`lh_cdm_cmn`.`dim_customer`",
             id_column="customer_sk",
             id_value=-1,
             columns_list=["customer_cd", "created_dt", "updated_dt"],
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

WITH gupdiscountclaimtransaction AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'gupdiscountclaimtransaction') }}
),

gupdiscountclaim AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'gupdiscountclaim') }}
),

gupdiscountvendorclaimfeecalculation AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'gupdiscountvendorclaimfeecalculation') }}
    WHERE NOT COALESCE(IsDelete, False)
),

vendinvoicejour AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'vendinvoicejour') }}
    WHERE NOT COALESCE(IsDelete, False)
),

vendinvoicetrans AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'vendinvoicetrans') }}
    WHERE NOT COALESCE(IsDelete, False)
),

vendtrans AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'vendtrans') }}
    WHERE NOT COALESCE(IsDelete, False)
),

salesline AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'salesline') }}
    WHERE NOT COALESCE(IsDelete, False)
),

salestable AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'salestable') }}
    WHERE NOT COALESCE(IsDelete, False)
),

metsalestable AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'metsalestable') }}
    WHERE NOT COALESCE(IsDelete, False)
),

metcomponentcode AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'metcomponentcode') }}
    WHERE NOT COALESCE(IsDelete, False)
),

metsaleslinepricecomponent AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'metsaleslinepricecomponent') }}
    WHERE NOT COALESCE(IsDelete, False)
),

purchline AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'purchline') }}
    WHERE NOT COALESCE(IsDelete, False)
),

inventdim AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'inventdim') }}
    WHERE NOT COALESCE(IsDelete, False)
),

globaloptionsetmetadata AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'GlobalOptionsetMetadata') }}
),

custinvoicejour AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'custinvoicejour') }}
    WHERE NOT COALESCE(IsDelete, False)
),

dimensionattributevalueset AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'dimensionattributevalueset') }}
    WHERE NOT COALESCE(IsDelete, False)
),

dimensionattributevaluesetitem AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'dimensionattributevaluesetitem') }}
    WHERE NOT COALESCE(IsDelete, False)
),

dimensionattributevalue AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'dimensionattributevalue') }}
    WHERE NOT COALESCE(IsDelete, False)
),

dimensionattribute AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'dimensionattribute') }}
    WHERE NOT COALESCE(IsDelete, False)
),

pe_prom_ref AS (
    SELECT *
    FROM {{ ref('src_pe_prom_ref') }}
),

-- Sub-queries --

gupdiscountvendorclaimfeecalculation_sub_q AS (
    SELECT 
        dataareaid,
        discountclaimid, 
        SUM(amount) AS amount 
    FROM gupdiscountvendorclaimfeecalculation
    GROUP BY dataareaid, discountclaimid
),

dimensionattributevalueset_sub_q AS (
    SELECT 
        davs.recid, 
        da.name, 
        davsi.displayvalue
    FROM dimensionattributevalueset AS davs 
    INNER JOIN dimensionattributevaluesetitem AS davsi 
        ON davsi.dimensionattributevalueset = davs.recid
    INNER JOIN dimensionattributevalue AS dav
        ON dav.recid = davsi.dimensionattributevalue
    INNER JOIN dimensionattribute AS da
        ON da.recid = dav.dimensionattribute
),

dimensionattributevalueset_costcentre AS (
    SELECT * FROM dimensionattributevalueset_sub_q
    WHERE name = 'CostCentre'
),

dimensionattributevalueset_profitcentre AS (
    SELECT * FROM dimensionattributevalueset_sub_q
    WHERE name = 'ProfitCentre'
),

dimensionattributevalueset_pillarvalue AS (
    SELECT * FROM dimensionattributevalueset_sub_q
    WHERE name = 'PillarValue'
),

dimensionattributevalueset_department AS (
    SELECT * FROM dimensionattributevalueset_sub_q
    WHERE name = 'Department'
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

dim_vendor AS (
    SELECT *
    FROM {{ ref('dim_vendor') }}
    WHERE active_flag = 'Y'
),

dim_date AS (
    SELECT *
    FROM {{ ref('dim_date') }}
),

final AS (
    SELECT
        {{ generate_hash_key([
                'gdct.inventtransid',
                'gdct.ledgeraccount',
                'gdct.itemnumber',
                'gdc.vendoraccount',
                'gdc.discountid',
                'gdc.salesinvoice'
                            ]) }} AS pk_hash_sk,
        COALESCE(dv.vendor_sk, -1) AS vendor_sk,
        COALESCE(di.item_sk, -1) AS item_sk,
        COALESCE(dl.location_sk, -1) AS location_sk,
        COALESCE(dc.customer_sk, -1) AS customer_sk,
        COALESCE(d_claimdt.date_sk, -1) AS claim_date_sk, --INVOICE_DATE_SK based on invoice date
        COALESCE(d_invdt.date_sk, -1) AS invoice_date_sk, --created_date_sk
        
        -- Fields --
        gdct.discountclaimid AS discount_claim_id,
        gdct.inventtransid AS invent_trans_id,
        gdct.ledgeraccount AS ledger_account,
        gdct.itemnumber AS vendor_claim_item_id,
        gdct.amount AS claim_amount,
        gdct.metgstamount AS gst_amount,
        gdvcfc.amount AS admin_fee_amount,
        COALESCE(gdct.amount, 0) + COALESCE(gdct.metgstamount, 0) + COALESCE(gdvcfc.amount, 0) AS total_claim_amount,
        gdct.metdealamount AS ext_deal_amount,

        gdct.modifiedon AS pad_change_date,
        gdct.dataareaid AS bus_pillar_code,

        gdc.discountid AS pad_code,
        gdc.metinventsiteid AS site_id,
        gdc.vendoraccount AS invoice_account,
        gdc.metcomponent AS vendor_claim_component_type,
        gdc.vendorclaiminvoice AS vendor_claim_invoice,
        gdc.salesinvoice AS sales_invoice,
        gdc.createdby AS claim_created_by,
        gdc.createdon AS claim_created_date,
        gdc.metdiscountenddate AS discount_end_date,

        gomd1.externalvalue AS claim_posting_profile_type,
        gomd2.externalvalue AS status,
        gomd3.externalvalue AS claim_type,

        vij.internalinvoiceid AS invoice_id,
        vij.orderaccount AS invoice_vendor_account,
        vij.qty AS qty_invoiced,
        vij.description AS invoice_description, 
        vij.invoicedate AS invoice_date,

        sl.salesqty AS quantity_shipped,
        sl.salesid AS order_number,
        st.modifiedon AS order_date,
        CASE WHEN sl.metbrokencaseforclaims = 1 THEN 'Yes' ELSE 'No' END AS broken_case_flag,
        mst.transactionnumber AS transfer_number,

        mcc.mainaccountid AS main_account,
        mspc.value AS allowance_value,

        id.inventdimid AS inventorydim_id,
        vt.paymreference AS payment_reference,
        da_c.displayvalue AS cost_centre,
        da_p.displayvalue AS profit_centre,
        da_s.displayvalue AS pillar,
        da_d.displayvalue AS department,

        COALESCE(prom_item.allowance_type_code, prom_subrange.allowance_type_code) AS allowance_type_code,
        COALESCE(prom_item.allowance_description, prom_subrange.allowance_description) AS allowance_description,
        COALESCE(prom_item.item_attach_type, prom_subrange.item_attach_type) AS item_attach_type,
        COALESCE(prom_item.promotion_plan_code, prom_subrange.promotion_plan_code) AS promotion_plan_code,
        COALESCE(prom_item.deal_type_code, prom_subrange.deal_type_code) AS deal_type_code,
        COALESCE(prom_item.promotion_type_code, prom_subrange.promotion_type_code) AS promotion_type_code,
        COALESCE(prom_item.promotion_number, prom_subrange.promotion_number) AS promotion_number,
        COALESCE(prom_item.allocation_deal, prom_subrange.allocation_deal) AS allocation_deal,
        COALESCE(prom_item.media_placement_code, prom_subrange.media_placement_code) AS media_placement_code,
        COALESCE(prom_item.allocation_deal_flag, prom_subrange.allocation_deal_flag) AS allocation_deal_flag,
        COALESCE(TO_DATE(COALESCE(prom_item.whs_buy_start_date, prom_subrange.whs_buy_start_date), 'yyyymmdd'), DATE('1900-01-01')) AS whs_buy_start_date,
        COALESCE(TO_DATE(COALESCE(prom_item.whs_buy_end_date, prom_subrange.whs_buy_end_date), 'yyyymmdd'), DATE('1900-01-01')) AS whs_buy_end_date,
        COALESCE(prom_item.pad_claim_review_flag, prom_subrange.pad_claim_review_flag) AS pad_claim_review_flag,
        COALESCE(prom_item.consumer_buy_start_week, prom_subrange.consumer_buy_start_week) AS consumer_buy_start_week,
        COALESCE(prom_item.consumer_buy_end_week, prom_subrange.consumer_buy_end_week) AS consumer_buy_end_week,
        COALESCE(TO_DATE(COALESCE(prom_item.customer_buy_start_date, prom_subrange.customer_buy_start_date), 'yyyymmdd'), DATE('1900-01-01')) AS customer_buy_start_date,
        COALESCE(TO_DATE(COALESCE(prom_item.customer_buy_end_date, prom_subrange.customer_buy_end_date), 'yyyymmdd'), DATE('1900-01-01')) AS customer_buy_end_date,
        COALESCE(TO_DATE(COALESCE(prom_item.consumer_buy_start_date, prom_subrange.consumer_buy_start_date), 'yyyymmdd'), DATE('1900-01-01')) AS consumer_buy_start_date,
        COALESCE(TO_DATE(COALESCE(prom_item.consumer_buy_end_date, prom_subrange.consumer_buy_end_date), 'yyyymmdd'), DATE('1900-01-01')) AS consumer_buy_end_date,
        COALESCE(prom_item.customer_allowance_per_case, prom_subrange.customer_allowance_per_case) AS customer_allowance_per_case,
        COALESCE(prom_item.customer_dollar_or_percent, prom_subrange.customer_dollar_or_percent) AS customer_dollar_or_percent,
        COALESCE(prom_item.promo_plan_header_message, prom_subrange.promo_plan_header_message) AS promo_plan_header_message,
        COALESCE(prom_item.vendor_promo_flag, prom_subrange.vendor_promo_flag) AS vendor_promo_flag,

        -- Platform Feilds --
        GREATEST(
            COALESCE(gdct.sinkmodifiedon, TIMESTAMP('1900-01-01')),
            COALESCE(gdc.sinkmodifiedon, TIMESTAMP('1900-01-01'))
            )                                         AS sink_modified_on,
        CURRENT_TIMESTAMP()                           AS created_dt,
        CURRENT_TIMESTAMP()                           AS updated_dt,
        {{ var('platform_created_by_default')}}       AS created_by,
        {{ var('platform_created_by_default') }}      AS updated_by,
        {{ var('source_system_cd_d365') }}            AS source_system_cd,
        (COALESCE(gdc.isdelete, false) 
        OR COALESCE(gdct.isdelete, false))            AS is_deleted

    FROM gupdiscountclaimtransaction AS gdct
    LEFT JOIN gupdiscountclaim AS gdc
        ON gdct.discountclaimid = gdc.discountclaimid 
        AND gdct.dataareaid = gdc.dataareaid
    LEFT JOIN gupdiscountvendorclaimfeecalculation_sub_q AS gdvcfc 
        ON gdvcfc.discountclaimid = gdct.discountclaimid 
        AND gdvcfc.dataareaid = gdct.dataareaid
    LEFT JOIN vendinvoicejour AS vij 
        ON gdc.vendorclaiminvoice = vij.invoiceid 
        AND gdct.dataareaid = gdc.dataareaid
    LEFT JOIN vendinvoicetrans AS vit 
        ON gdct.inventtransid = vit.inventtransid 
        AND gdct.dataareaid = vit.dataareaid
    LEFT JOIN vendtrans AS vt 
        ON vt.voucher = vij.ledgervoucher 
        AND vt.accountnum = vij.invoiceaccount 
        AND vt.transdate = vij.invoicedate 
    LEFT JOIN salesline AS sl 
        ON gdct.inventtransid = sl.inventtransid 
        AND gdct.dataareaid = sl.dataareaid
    LEFT JOIN salestable AS st 
        ON sl.salesid = st.salesid 
        AND sl.dataareaid = st.dataareaid
    LEFT JOIN metsalestable AS mst 
        ON mst.salestable = st.recid
    LEFT JOIN metcomponentcode AS mcc 
        ON mcc.component = gdc.metcomponent 
        AND mcc.dataareaid = gdc.dataareaid
    LEFT JOIN metsaleslinepricecomponent AS mspc 
        ON mspc.inventtransid = sl.inventtransid 
        AND sl.dataareaid = mspc.dataareaid 
        AND mspc.pricecoderef = gdc.discountid
    LEFT JOIN purchline AS pl 
        ON pl.inventtransid = gdct.inventtransid 
        AND gdct.dataareaid = pl.dataareaid
    LEFT JOIN inventdim AS id 
        ON id.inventdimid = vit.inventdimid
    LEFT JOIN globaloptionsetmetadata AS gomd1 
        ON gomd1.EntityName = 'gupdiscountclaim' 
        AND gomd1.OptionSetName = 'claimtype' 
        AND gomd1.Option = gdc.claimtype
    LEFT JOIN globaloptionsetmetadata AS gomd2 
        ON gomd2.EntityName = 'gupdiscountclaim' 
        AND gomd2.OptionSetName = 'status' 
        AND gomd2.Option = gdc.status
    LEFT JOIN globaloptionsetmetadata AS gomd3 
        ON gomd3.EntityName = 'gupdiscountclaim' 
        AND gomd3.OptionSetName = 'metclaimtype' 
        AND gomd3.Option = gdc.metclaimtype
    LEFT JOIN custinvoicejour AS cij 
        ON vij.invoiceid = cij.invoiceid
        AND sl.salesid = cij.salesid 
        AND sl.dataareaid = cij.dataareaid  
    LEFT JOIN dimensionattributevalueset_costcentre da_c 
        ON da_c.recid = gdct.defaultdimension
    LEFT JOIN dimensionattributevalueset_profitcentre AS da_p
        ON da_p.recid = gdct.defaultdimension
    LEFT JOIN dimensionattributevalueset_pillarvalue AS da_s
        ON da_s.recid = gdct.defaultdimension
    LEFT JOIN dimensionattributevalueset_department AS da_d
        ON da_d.recid = gdct.defaultdimension
    -- Dim Joins
    LEFT JOIN dim_location AS dl 
        ON dl.branch_num = st.inventlocationid
    LEFT JOIN dim_customer AS dc 
        ON st.custaccount = dc.customer_cd 
        AND st.inventlocationid = dc.warehouse
    LEFT JOIN dim_item AS di 
        ON sl.itemid = di.product_cd
        AND st.inventlocationid = di.brch_num
        AND di.source_system_cd IN (1, 20)
    LEFT JOIN dim_vendor AS dv
        ON dv.assigned_wh = st.inventlocationid
        AND dv.supplier_cd = di.buyfrom_vendor
    LEFT JOIN dim_date AS d_claimdt 
        ON d_claimdt.greg_date = CASE WHEN gdc.status = 1 THEN CAST(gdc.modifiedon AS DATE) ELSE '' END
    LEFT JOIN dim_date AS d_invdt 
        ON d_invdt.greg_date = vij.invoicedate
    -- Product
    LEFT JOIN pe_prom_ref AS prom_item 
        ON st.inventlocationid = prom_item.location_id
        AND mspc.pricecoderef = prom_item.allowance_code
        AND sl.itemid = prom_item.item_attach_code
        AND prom_item.item_attach_type = 'I'
    --Subrange
    LEFT JOIN pe_prom_ref AS prom_subrange 
        ON st.inventlocationid = prom_subrange.location_id
        AND mspc.pricecoderef = prom_subrange.allowance_code
        AND di.sub_range_cd = prom_subrange.item_attach_code
        AND prom_subrange.item_attach_type = 'S'
)

SELECT * FROM final
WHERE sink_modified_on >= COALESCE((SELECT DATE_SUB(MAX(sink_modified_on), 1) FROM {{ this }}), '1900-01-01')