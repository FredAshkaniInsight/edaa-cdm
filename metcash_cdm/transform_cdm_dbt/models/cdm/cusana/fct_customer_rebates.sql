{{
    config(
        materialized = 'incremental',
        incremental_strategy = 'merge',
        unique_key = ['pk_hash_sk'],
        merge_exclude_columns=['created_dt', 'created_by'],
        pre_hook = [
            '{{ handle_unknown_dimension(
                "`lh_cdm_cmn`.`dim_item`",
                id_column="item_sk",
                id_value=-1,
                columns_list=["product_cd", "created_dt", "updated_dt"],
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
            ) }}'
        ]
    )
}}

WITH tamrebatetable AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'tamrebatetable') }}
    WHERE NOT IFNULL(isdelete, False)
),
tamrebatedeal AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'tamrebatedeal') }}
    WHERE NOT IFNULL(isdelete, False)
),
tamrebatedatetrans AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'tamrebatedatetrans') }}
    WHERE NOT IFNULL(isdelete, False)
),
tamrebatetrans AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'tamrebatetrans') }}
    WHERE NOT IFNULL(isdelete, False)
),
inventdim AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'inventdim') }}
    WHERE NOT IFNULL(isdelete, False)
),
custinvoicetrans AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'custinvoicetrans') }}
    WHERE NOT IFNULL(isdelete, False)
),
tamrebatedatetransledgerjournaltrans AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'tamrebatedatetransledgerjournaltrans') }}
    WHERE NOT IFNULL(isdelete, False)
),
ledgerjournaltrans AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'ledgerjournaltrans') }}
    WHERE NOT IFNULL(isdelete, False)
),
tamrebatedate AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'tamrebatedate') }}
    WHERE NOT IFNULL(isdelete, False)
),
tamrebateline AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'tamrebateline') }}
    WHERE NOT IFNULL(isdelete, False)
),
tamrebateposting AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'tamrebateposting') }}
    WHERE NOT IFNULL(isdelete, False)
),
custtable AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'custtable') }}
    WHERE NOT IFNULL(isdelete, False)
),
metcusttable AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'metcusttable') }}
    WHERE NOT IFNULL(isdelete, False)
),
metstoretable AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'metstoretable') }}
    WHERE NOT IFNULL(isdelete, False)
),
mettierratetrans AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'mettierratetrans') }}
    WHERE NOT IFNULL(isdelete, False)
),
mettierrebatetrans AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'mettierrebatetrans') }}
    WHERE NOT IFNULL(isdelete, False)
),
custinvoicetable AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'custinvoicetable') }}
    WHERE NOT IFNULL(isdelete, False)
),
custinvoicejour AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'custinvoicejour') }}
    WHERE NOT IFNULL(isdelete, False)
),
taxtrans AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'taxtrans') }}
    WHERE NOT IFNULL(isdelete, False)
),
dimensionattributevaluecombination AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'dimensionattributevaluecombination') }}
    WHERE NOT IFNULL(isdelete, False)
),
salesline AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'salesline') }}
    WHERE NOT IFNULL(isdelete, False)
),
gupdiscountclaimtransaction AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'gupdiscountclaimtransaction') }}
    WHERE NOT IFNULL(isdelete, False)
),
gupdiscountvendorclaimfeecalculation AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'gupdiscountvendorclaimfeecalculation') }}
    WHERE NOT IFNULL(isdelete, False)
),
metsalesline AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'metsalesline') }}
    WHERE NOT IFNULL(isdelete, False)
),
guprebateagreementtype AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'guprebateagreementtype') }}
    WHERE NOT IFNULL(isdelete, False)
),
-- SUBQUERIES
ledgerjournaltrans_v AS (
	SELECT DISTINCT trdtljt.rebatedatetransrecid,
        ljt.txt,
		ljt.journalnum
	FROM tamrebatedatetransledgerjournaltrans AS trdtljt 
	JOIN ledgerjournaltrans AS ljt
		ON trdtljt.ledgerjournaltransrecid = ljt.recid
),
taxtrans_agg AS (
    SELECT 
        voucher, 
        transdate, 
        SUM(taxamountcur) AS taxamountcur, 
        SUM(taxamountrep) AS taxamountrep, 
        SUM(taxamount) AS taxamount, 
        MIN(taxbaseamount) AS taxbaseamount, 
        SUM(taxbaseamountrep) AS taxbaseamountrep
    FROM taxtrans 
    GROUP BY voucher, transdate
),
gupdiscountvendorclaimfeecalculation_agg AS (
        SELECT 
            discountclaimid, 
            sum(amount) as amount
        FROM gupdiscountvendorclaimfeecalculation
        GROUP BY discountclaimid
),
-- DIMENSIONS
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
            'trtrans.refcompanyid',
            'id.inventlocationid',
            'trtrans.rebateid',
            'trdt.rebatetransid',
            'trtrans.rebaterefid',
            'trtrans.itemid',
            'trdeal.deal',
            'cit.linecreationsequencenumber',
            'trdt.remittanceaccount'
        ]) }}   AS pk_hash_sk,
        COALESCE(di.item_sk, -1) AS item_sk,
        COALESCE(dc.customer_sk, -1) AS customer_sk,
        COALESCE(dl.location_sk, -1) AS location_sk,
        COALESCE(dv.vendor_sk, -1) AS vendor_sk,
        COALESCE(dd.date_sk, -1) AS date_sk,
        trt.minimumamount AS minimum_amount,
        trt.moduleinventcustvend AS module_name,
        trt.description AS account_description,
        trt.itemcode AS item_number,
        trt.minimumamount AS minimum_value,
        CASE 
            WHEN trline.reflinenum = 3 
            THEN trline.rebatelimit 
        END AS rebate_limit,
        CASE 
            WHEN trline.reflinenum = 1 
            THEN trline.rebatemethod 
        END AS dollar_or_perc_flag,
        CASE 
            WHEN trline.rebatemethod = '1' 
            THEN trline.rebateamount 
        END AS rebate_percent,
        trdate.metavgby454week AS number_of_weeks,
        trdate.rebatefromdate AS claim_start_date,
        trdate.rebatetodate AS claim_end_date,
        trdate.rebateperiodcode AS met_fiscal_period_name,
        trdeal.description AS rebate_code_description,
        trdeal.deal AS rebate_management_deal,
        trdeal.rebateactive AS active,
        trdeal.metrebatedealtype AS generic_number,
        trdeal.rebatetype AS rebate_type,
        trdeal.rebateactive AS rebate_active,
        trdeal.rebatedocumentnotes AS rebate_document_notes,
        trdt.rebatetransid AS rebate_transaction_number,
        trdt.remittanceaccount AS remittance_account,
        trtrans.rebateid AS rebate_code,
        trtrans.rebaterefid AS order_number,
        trtrans.itemid AS item,
        trtrans.refcompanyid AS rebate_company_id,
        trtrans.rebaterefamount AS eligible_sales,
        trtrans.postingamount AS claim_value,
        trtrans.correctedamount AS corrected_amount,
        trtrans.provisionamount AS previously_posted,
        trtrans.rebateamount AS rebate_management_amount,
        trtrans.rebatetodate AS end_date,
        trtrans.rebatepayoutamount AS offset_taxable_line,
        trtrans.rebaterefdate AS invoice_date,
        CASE 
            WHEN trtrans.excluderebatemanagement = 0 
            THEN 'No' 
            ELSE 'Yes' 
        END AS credit_invoice_number,
        ljt.journalnum AS journal_number,
        ljt.txt AS invoice_description,
        trposting.creditledgerdimension AS gl_account_credit,
        mtratet.weeklyaverage AS weekly_average,
        mtratet.eligiblerebate AS rebate_rate,
        mtratet.weeklyaverage AS average_weekly_sales,
        mtratet.ageligibletransamount AS transaction_amount,
        mtrebatet.rebateamount AS rebate_amount,
        mst.adminstate AS admin_state,
        tt.taxamountcur AS gst_amount,
        tt.taxamountrep AS nett_top_end_rebate_taxable,
        tt.taxamount AS nett_top_end_rebate_tax_free,
        tt.taxbaseamount AS rebate_amount_tax_free,
        tt.taxbaseamountrep AS rebate_amount_taxable,
        davc.displayvalue AS sub_account,
        cij.invoiceamount AS invoice_amount,
        cit.linecreationsequencenumber AS line_creation_sequence_number,
        citable.metvolumetrictierdeal AS tier,
        id.inventlocationid AS rebate_location,
        ct.modifiedby AS user_id,
        mct.storeid AS store_description,
        mct.amexchargefee AS service_fee_tax_free,
        gdvcfc.amount as service_fee_taxable,
        gdct.metdealamount AS total_reinstate_taxable,
        (gdct.metdealamount - gdct.metgstamount) AS total_reinstate_tax_free,
        gdct.metgstamount AS sales_gst_amount,
        (sl.salesqty * sl.salesprice) AS extended_gross_sales,
        (((sl.salesqty * sl.salesprice)) - tt.taxamount) AS sales_gst_free,
        msl.salesunitvolume AS ullage_tax_free,
        msl.actualunitvolume AS ullage_taxable,
        msl.supplierreference AS suppliercode,
        cit.invoiceid AS invoice_number,
        grat.description AS rebate_type_id_description,
        ct.metcustopergroupid AS cust_oper_group_id,
        -- Platform fields
        GREATEST(
            COALESCE(trt.sinkmodifiedon, TIMESTAMP('1900-01-01')),
            COALESCE(trdeal.sinkmodifiedon, TIMESTAMP('1900-01-01')),
            COALESCE(trdt.sinkmodifiedon, TIMESTAMP('1900-01-01')),
            COALESCE(trtrans.sinkmodifiedon, TIMESTAMP('1900-01-01')),
            COALESCE(id.sinkmodifiedon, TIMESTAMP('1900-01-01')),
            COALESCE(trdate.sinkmodifiedon, TIMESTAMP('1900-01-01')),
            COALESCE(trline.sinkmodifiedon, TIMESTAMP('1900-01-01')),
            COALESCE(trposting.sinkmodifiedon, TIMESTAMP('1900-01-01')),
            COALESCE(ct.sinkmodifiedon, TIMESTAMP('1900-01-01')),
            COALESCE(mct.sinkmodifiedon, TIMESTAMP('1900-01-01')),
            COALESCE(mst.sinkmodifiedon, TIMESTAMP('1900-01-01')),
            COALESCE(mtratet.sinkmodifiedon, TIMESTAMP('1900-01-01')),
            COALESCE(mtrebatet.sinkmodifiedon, TIMESTAMP('1900-01-01')),
            COALESCE(citable.sinkmodifiedon, TIMESTAMP('1900-01-01')),
            COALESCE(cij.sinkmodifiedon, TIMESTAMP('1900-01-01')),
            COALESCE(davc.sinkmodifiedon, TIMESTAMP('1900-01-01')),
            COALESCE(sl.sinkmodifiedon, TIMESTAMP('1900-01-01')),
            COALESCE(gdct.sinkmodifiedon, TIMESTAMP('1900-01-01')),
            COALESCE(gdct.sinkmodifiedon, TIMESTAMP('1900-01-01')),
            COALESCE(msl.sinkmodifiedon, TIMESTAMP('1900-01-01'))
        ) AS sink_modified_on,
        CURRENT_TIMESTAMP() AS created_dt,
        CURRENT_TIMESTAMP() AS updated_dt,
        {{ var('platform_created_by_default') }} AS created_by,
        {{ var('platform_created_by_default') }} AS updated_by,
        {{ var('source_system_cd_d365') }} AS source_system_cd,
        COALESCE(trt.isdelete, false) AS is_deleted
    FROM tamrebatetable AS trt
    INNER JOIN tamrebatedeal AS trdeal
        ON trt.rebatedeal = trdeal.recid
    INNER JOIN tamrebatedatetrans AS trdt 
        ON trdt.rebateid = trt.rebateid
        AND trdt.rebatedeal = trdeal.recid
        AND trdt.rebatetransactiontype = 1
    INNER JOIN tamrebatetrans AS trtrans
        ON trtrans.rebatetransid = trdt.rebatetransid
    INNER JOIN inventdim AS id 
        ON trtrans.refcompanyid = id.dataareaid 
        AND trtrans.inventdimid = id.inventdimid
    INNER JOIN custinvoicetrans AS cit
        ON trtrans.refcompanyid = cit.dataareaid
        AND trtrans.reftableid = cit.tableid
        AND trtrans.refrecid = cit.recid
    LEFT JOIN ledgerjournaltrans_v AS ljt 
		ON ljt.rebatedatetransrecid = trdt.recid
    LEFT JOIN tamrebatedate AS trdate
        ON trdate.rebateid = trt.rebateid 
    LEFT JOIN tamrebateline AS trline
        ON trline.reflinenum = trdate.linenum 
        AND trline.rebateid = trdate.rebateid
        AND trdt.rebateamount = trline.rebateamount
    LEFT JOIN tamrebateposting AS trposting
        ON trdeal.rebatepostingid = trposting.rebatepostingid
        AND trdeal.moduleinventcustvend = trposting.moduleinventcustvend
        AND trdeal.rebatetype = trposting.rebatetype
    LEFT JOIN custtable AS ct
        ON trdt.remittanceaccount = ct.accountnum
        AND trdt.moduleinventcustvend = 1
        AND ct.dataareaid = trdt.refcompanyid
    LEFT JOIN metcusttable AS mct
        ON mct.accountnum = ct.accountnum
        AND mct.dataareaid = trdt.refcompanyid
    LEFT JOIN metstoretable AS mst
        ON mct.storeid = mst.storeid
        AND mst.dataareaid = trdt.refcompanyid
    LEFT JOIN mettierratetrans AS mtratet
        ON mtratet.tamrebatedealid = trdeal.deal
        AND (mtratet.fromdate <= trtrans.rebaterefdate AND trtrans.rebaterefdate <= mtratet.todate)
        AND mtratet.rebatetransactiontype = 1
        AND mtratet.dataareaid = trdt.refcompanyid
    LEFT JOIN mettierrebatetrans AS mtrebatet
        ON mtrebatet.mettierratetransrecid = mtratet.recid
        AND (mtrebatet.rebatefromdate <= trtrans.rebaterefdate AND trtrans.rebaterefdate <= mtrebatet.rebatetodate)
        AND trtrans.refrecid = mtrebatet.refrecid
    LEFT JOIN custinvoicetable AS citable
        ON trdt.refcompanyid = cit.dataareaid 
        AND trdt.reftableid = citable.tableid 
        AND trdt.refrecid = citable.recid
    LEFT JOIN custinvoicejour AS cij
        ON cit.invoiceid = cij.invoiceid
        AND cit.salesid = cij.salesid
        AND trdt.refcompanyid = cij.dataareaid 
    LEFT JOIN taxtrans_agg AS tt
        ON tt.voucher = cij.ledgervoucher
        AND tt.transdate = cij.invoicedate
    LEFT JOIN dimensionattributevaluecombination AS davc 
        ON trposting.rebateledgerdimension = davc.recid
    LEFT JOIN salesline AS sl 
        ON trtrans.refcompanyid = sl.dataareaid 
        AND trtrans.reftableid = sl.tableid 
        AND trtrans.refrecid = sl.recid
    LEFT JOIN gupdiscountclaimtransaction AS gdct 
        ON gdct.inventtransid = sl.inventtransid
    LEFT JOIN gupdiscountvendorclaimfeecalculation_agg AS gdvcfc
        ON gdct.discountclaimid = gdvcfc.discountclaimid
    LEFT JOIN metsalesline AS msl 
        ON msl.salesline = sl.recid 
        AND msl.dataareaid = sl.dataareaid
    LEFT JOIN guprebateagreementtype AS grat 
        ON trt.rebateagreementtype = grat.typename
        AND trt.rebatecompanyid = grat.dataareaid
    --CDL Master Joins
    LEFT JOIN dim_item AS di
        ON di.product_cd = trtrans.ItemId
        AND di.brch_num = id.InventLocationId
        AND di.source_system_cd IN (1, 20) 
    LEFT JOIN dim_location AS dl
        ON dl.branch_num = id.InventLocationId
    LEFT JOIN dim_customer AS dc
        ON trdt.remittanceaccount = dc.customer_cd
        AND dc.bus_pillar_cd = dl.bus_pillar_cd 
        AND trdt.ModuleInventCustVend = 1
    LEFT JOIN dim_vendor AS dv
        ON dv.supplier_cd = di.buyfrom_vendor
        AND dv.assigned_wh = id.InventLocationId
    LEFT JOIN dim_date AS dd
        ON dd.greg_date = trtrans.rebaterefdate
    -- filter on the module_name
    WHERE trt.moduleinventcustvend = 1
)

SELECT *
FROM final
WHERE sink_modified_on >= COALESCE((SELECT DATE_SUB(MAX(sink_modified_on), 1) FROM {{ this }}), '1900-01-01')