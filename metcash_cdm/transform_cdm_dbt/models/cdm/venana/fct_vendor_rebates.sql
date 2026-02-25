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

WITH
tamrebatetable AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'tamrebatetable') }}
    WHERE NOT COALESCE(IsDelete, False)
),

tamrebatedatetrans AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'tamrebatedatetrans') }}
    WHERE NOT COALESCE(IsDelete, False)
),

metvendorrebatetype AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'metvendorrebatetype') }}
    WHERE NOT COALESCE(IsDelete, False)
),

tamrebatetrans AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'tamrebatetrans') }}
    WHERE NOT COALESCE(IsDelete, False)
),

custinvoicetrans AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'custinvoicetrans') }}
    WHERE NOT COALESCE(IsDelete, False)
),

tamrebatedeal AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'tamrebatedeal') }}
    WHERE NOT COALESCE(IsDelete, False)
),

inventdim AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'inventdim') }}
    WHERE NOT COALESCE(IsDelete, False)
),

tamrebatedate AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'tamrebatedate') }}
    WHERE NOT COALESCE(IsDelete, False)
),

tamrebateline AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'tamrebateline') }}
    WHERE NOT COALESCE(IsDelete, False)
),

GlobalOptionsetMetadata AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'GlobalOptionsetMetadata') }}
),

tamrebateposting AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'tamrebateposting') }}
    WHERE NOT COALESCE(IsDelete, False)
),

tamrebatepostingcompany AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'tamrebatepostingcompany') }}
    WHERE NOT COALESCE(IsDelete, False)
),

salesline AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'salesline') }}
    WHERE NOT COALESCE(IsDelete, False)
),

custpackingsliptrans AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'custpackingsliptrans') }}
    WHERE NOT COALESCE(IsDelete, False)
),

vendpackingsliptrans AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'vendpackingsliptrans') }}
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

metsalesline AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'metsalesline') }}
    WHERE NOT COALESCE(IsDelete, False)
),

inventlocation AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'inventlocation') }}
    WHERE NOT COALESCE(IsDelete, False)
),

metcomponentcode AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'metcomponentcode') }}
    WHERE NOT COALESCE(IsDelete, False)
),

vendtable AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'vendtable') }}
    WHERE NOT COALESCE(IsDelete, False)
),

metpaypricingcondition AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'metpaypricingcondition') }}
    WHERE NOT COALESCE(IsDelete, False)
),

purchline AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'purchline') }}
    WHERE NOT COALESCE(IsDelete, False)
),

vendinvoicetrans AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'vendinvoicetrans') }}
    WHERE NOT COALESCE(IsDelete, False)
),

metmatchingvariancedetailsheader AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'metmatchingvariancedetailsheader') }}
    WHERE NOT COALESCE(IsDelete, False)
),

metmatchingvariancedetaillines AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'metmatchingvariancedetaillines') }}
    WHERE NOT COALESCE(IsDelete, False)
),

mettierratetrans AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'mettierratetrans') }}
    WHERE NOT COALESCE(IsDelete, False)
),

vendpackingslipjour AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'vendpackingslipjour') }}
    WHERE NOT COALESCE(IsDelete, False)
),

vendinvoicejour AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'vendinvoicejour') }}
    WHERE NOT COALESCE(IsDelete, False)
),

purchtable AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'purchtable') }}
    WHERE NOT COALESCE(IsDelete, False)
),

metpurchtable AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'metpurchtable') }}
    WHERE NOT COALESCE(IsDelete, False)
),

gupitembaseprice AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'gupitembaseprice') }}
    WHERE NOT COALESCE(IsDelete, False)
),

tamrebatedatetransledgerjournaltrans AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'tamrebatedatetransledgerjournaltrans') }}
    WHERE NOT COALESCE(IsDelete, False)
),

ledgerjournaltrans AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'ledgerjournaltrans') }}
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

metsaleslinepricecomponentdetail AS (
	SELECT *
	FROM {{ source('lh_sc_d365', 'metsaleslinepricecomponentdetail') }}
	WHERE NOT COALESCE(IsDelete, False)
),

dimensionattributevaluecombination AS  (
    SELECT * FROM {{ source('lh_sc_d365', 'dimensionattributevaluecombination')}}
    WHERE NOT COALESCE(IsDelete, False)
),

-- SUBQUERIES
ledgerjournaltrans_v AS (
	SELECT DISTINCT trdtljt.rebatedatetransrecid,ljt.documentdate,
		ljt.journalnum,
		ljt.receiptdate_w,
		ljt.transferredby
	FROM tamrebatedatetransledgerjournaltrans AS trdtljt 
	JOIN ledgerjournaltrans AS ljt
		ON trdtljt.ledgerjournaltransrecid = ljt.recid
),

dimensionattribute_v AS (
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

metsaleslinepricecomponentdetail_deduped AS (
    SELECT * FROM (
        SELECT 
            *,
            ROW_NUMBER () OVER (PARTITION BY inventtransid, dataareaid ORDER BY sysrowversion DESC) as rownum
        FROM metsaleslinepricecomponentdetail
    ) WHERE rownum = 1
),

-- DIM TABLES
dim_location AS (
    SELECT *
    FROM {{ ref('dim_location') }}
    WHERE active_flag = 'Y'
),

dim_item AS (
    SELECT *
    FROM {{ ref('dim_item') }}
    WHERE active_flag = 'Y'
    AND source_system_cd IN (1, 20)
),

dim_date AS (
    SELECT *
    FROM {{ ref('dim_date') }}
),

dim_customer AS (
    SELECT *
    FROM {{ ref('dim_customer') }}
    WHERE active_flag = 'Y'
),

dim_vendor AS (
    SELECT *
    FROM {{ ref('dim_vendor') }}
    WHERE active_flag = 'Y'
),
 
final AS (
    SELECT 
        {{ generate_hash_key([
            'trt.rebatecompanyid', 
            'trtrans.rebateid',
            'trtrans.itemid', 
            'trtrans.rebaterefid', 
            'trdtrans.rebatetransid', 
            'mvrt.numbersequenceid', 
            'id.inventlocationid', 
            'trt.metvendaccount', 
            'cit.linecreationsequencenumber']) }} AS pk_hash_sk,
        -- SURROGATE KEYS
        COALESCE(dc.customer_sk, -1) AS customer_sk,
        COALESCE(di.item_sk, -1) AS item_sk,
        COALESCE(dl.location_sk, -1) AS location_sk,
        COALESCE(dv.vendor_sk, -1) AS vendor_sk,
        COALESCE(dd.date_sk, -1) AS date_sk,
        trt.rebatecompanyid AS data_area_id,
        trt.metvendaccount AS vendor_number,
        trt.documentnotes AS adj_note_ext_catch_weight,
        trt.rebatebasis AS basis,
        trt.calculationmethod AS calculation_method,
        trt.includetax AS gst_inclusive,
        trt.moduleinventcustvend AS module,
        trt.rebatepostingid AS posting_profile,
        trt.description AS rebate_mgmt_deal_desc,
        trt.rebateid AS rebate_management_number,
        trt.rebatebasisvend AS item_exclusion, -- ADDED ITR 2
        gom_1.LocalizedLabel AS transaction_type_2,
        gom_2.LocalizedLabel AS type,
        CASE WHEN trline.reflinenum = 1 THEN trline.rebatemethod END AS dollar_or_perc_flag,
        CASE WHEN trline.reflinenum = 1 THEN trline.rebatefrom END AS from_qty_value_1,
        CASE WHEN trline.reflinenum = 2 THEN trline.rebatefrom END AS from_qty_value_2,
        CASE WHEN trline.reflinenum = 3 THEN trline.rebatefrom END AS from_qty_value_3,
        CASE WHEN trline.reflinenum = 1 THEN trline.rebatelimit END AS to_qty_value_1,
        CASE WHEN trline.reflinenum = 2 THEN trline.rebatelimit END AS to_qty_value_2,
        CASE WHEN trline.reflinenum = 3 THEN trline.rebatelimit END AS to_qty_value_3,
        trdtrans.rebatefromdate AS from_date,
        trdtrans.rebateposted AS posted,
        trdtrans.rebatetransid AS rebate_transaction_number,
        trdtrans.remittanceaccount AS remittance_account,
        gom_4.LocalizedLabel AS transaction_type,
        trdtrans.fundid AS fund_id,
        trdtrans.processdate AS process_date,
        trdate.rebatefromdate AS claim_start_date,
        trdate.rebatetodate AS claim_end_date,
        trdeal.description AS rebate_code_description,
        trdeal.rebateactive AS active,
        gom_3.LocalizedLabel AS approval_status,
        trdeal.deal AS rebate_management_deal,
        trdeal.metvendaccount AS rebate_mgmt_deal_vendor_acc,
        trposting.description AS rebate_description,
        trpc.writeoffledgerdimension AS gl_account_number,
        trposting.metfollowtransitemgstgroup AS follow_trans_item_gst_grp,
        trposting.creditledgerdimension AS gl_account_credit,
        trpc.provisiondebitledgerdimension AS gl_account_debit,
        trposting.ledgerjournalnameid AS name_of_journal_provision,
        trposting.ledgerjournalnameidrebate AS name_of_journal_rebate,
        trtrans.refunitid AS units,
        trtrans.correctedamount AS corrected_amount,
        trtrans.currencycode AS currency,
        trtrans.rebaterefamount AS invoice_amount,
        trtrans.itemid AS item,
        trtrans.mettaxitemgroup AS item_gst_group,
        trtrans.rebaterefid AS po_so_number,
        trtrans.postingamount AS posted_amount,
        trtrans.provisionamount AS previously_posted,
        trtrans.rebateamount AS rebate_management_amount,
        trtrans.rebaterefqty AS rebate_quantity,
        trtrans.reductionamount AS reduction_amount,
        trtrans.rebaterefdate AS transaction_date,
        trtrans.rebatetransid AS transaction_number,
        trtrans.rebaterefaccount AS write_off_account,
        st.pdsrebateprogramtmagroup AS program_name,
        mst.deliveryinstructions AS special_instructions,
        (sl.salesqty * sl.salesprice) AS extended_gross_sales,
        msl.vendordealamount AS vendor_amount_per_case,
        id.inventsiteid AS transaction_site,
        id.inventlocationid AS rebate_location,
        il.branchnumber AS invent_location_id,
        il.rbodefaultwmslocationid AS loc_tracking_code,
        mcc.description AS allowance_name,
        mslpcd.code AS allowance_type_code,
        mppc.company AS company,
        mmvdh.variance AS price_variance_reconciliation,
        mmvdl.receiptedquantity AS recon_vari_weight,
        mmvdl.quantityvariance AS recon_vari_qty,
        mmvdl.receiptedcwquantity AS recon_vari_weight_extended,
        mmvdl.cwquantityvariance AS recon_vari_qty_extended,
        mmvdl.varianceamount AS recon_vari_price_extended,
        mmvdl.reasoncode AS recon_reason_code,
        mmvdl.itemdescription AS recon_reason_code_description,
        mmvdl.extcomment AS recon_reason_code_comment,
        vij. returnitemnum AS vendor_return,
        ljt.documentdate AS document_posted,
        ljt.journalnum AS journal_number,
        ljt.receiptdate_w AS receipt_date,
        ljt.transferredby AS trans_user,
        da_c.displayvalue AS cost_centre,
        da_p.displayvalue AS profit_centre,
        da_s.displayvalue AS section,
        da_d.displayvalue AS state_dimension_depart_num,
        cit.linecreationsequencenumber AS line_creation_sequence_number,
        mvrt.numbersequenceid AS vendor_rebate_attach_code,
        pt.purchid AS po_number,
        mpt.posentflag AS po_sent_flag,
        pl.purchprice AS purch_price,
        pl.purchreceivednow AS received,
        gibp.price AS proforma_cost,
        CASE WHEN trtrans.refunitid <> 'EA' THEN trtrans.rebaterefqty END AS cases_received,  -- ITR 2
        vij1.invoiceid AS invoice_number, -- ITR 2
        --------ITR 3---------
        trt.rebatedeal AS dsi_code,
        trtrans.excluderebatemanagement AS exclude_flag,
        trdate.rebateperiodcode AS fiscal_period,
        trtrans.mark AS handling_charge_flag,
        vij1.invoicedate AS invoice_date,
        vij1.ledgervoucher AS voucher,
        trtrans.metitemtypes AS item_types,
        trdtrans.rebatedeal AS manual_deal_sheet,
        trdtrans.rebatetransactiontype AS vendor_transaction_code,
        id.inventserialid AS vendor_tracking_code,
        davc1.displayvalue AS account_display_value,
        davc2.displayvalue AS gl_sub_account_number,
        -- PLATFORM FIELDS
        GREATEST(
            COALESCE(trt.sinkmodifiedon, TIMESTAMP('1900-01-01')),
            COALESCE(trdtrans.sinkmodifiedon, TIMESTAMP('1900-01-01')),
            COALESCE(trtrans.sinkmodifiedon, TIMESTAMP('1900-01-01')),
            COALESCE(cit.sinkmodifiedon, TIMESTAMP('1900-01-01'))
        )                                                                   AS sink_modified_on,
        CURRENT_TIMESTAMP()                                                 AS created_dt,
        CURRENT_TIMESTAMP()                                                 AS updated_dt,
        {{ var('platform_created_by_default') }}                            AS created_by,
        {{ var('platform_created_by_default') }}                            AS updated_by,
        {{ var('source_system_cd_d365') }}                                  AS source_system_cd,
        ( COALESCE(trt.isdelete, false) OR
        COALESCE(trdtrans.isdelete, false) OR
        COALESCE(trtrans.isdelete, false) OR
        COALESCE(cit.isdelete, false))                                    AS is_deleted
    FROM tamrebatetable AS trt
    INNER JOIN tamrebatedatetrans AS trdtrans
        ON trdtrans.rebateid = trt.rebateid
        AND trdtrans.rebatetransactiontype = 1
	LEFT JOIN metvendorrebatetype AS mvrt
	ON trt.metvendrebatetypeid = mvrt.typeid
	INNER JOIN tamrebatetrans AS trtrans
		ON trtrans.rebatetransid = trdtrans.rebatetransid
    INNER JOIN custinvoicetrans cit 
        ON trtrans.refcompanyid = cit.dataareaid
        AND trtrans.reftableid = cit.tableid
        AND trtrans.refrecid = cit.recid
	LEFT JOIN inventdim AS id
        ON trtrans.refcompanyid = id.dataareaid
        AND trtrans.inventdimid = id.inventdimid
    LEFT JOIN tamrebatedeal AS trdeal
        ON trt.rebatedeal = trdeal.recid
    LEFT JOIN tamrebatedate AS trdate
        ON trdate.rebateid = trt.rebateid
    LEFT JOIN tamrebateline AS trline
        ON trline.reflinenum = trdate.linenum
        AND trline.rebateid = trdate.rebateid
        AND trdtrans.rebateamount = trline.rebateamount
    LEFT JOIN GlobalOptionsetMetadata AS gom_1
        ON gom_1.EntityName = 'tamrebatetable' 
        AND gom_1.OptionSetName = 'sourcetype' 
        AND gom_1.Option = trt.sourcetype
    LEFT JOIN GlobalOptionsetMetadata AS gom_2
        ON gom_2.EntityName = 'tamrebatetable' 
        AND gom_2.OptionSetName = 'rebatetype' 
        AND gom_2.Option = trt.rebatetype
    LEFT JOIN GlobalOptionsetMetadata AS gom_3
        ON gom_3.EntityName = 'tamrebatedeal' 
        AND gom_3.OptionSetName = 'state' 
        AND gom_3.Option = trdeal.state
    LEFT JOIN GlobalOptionsetMetadata AS gom_4
        ON gom_4.EntityName = 'tamrebatedatetrans' 
        AND gom_4.OptionSetName = 'rebatetransactiontype' 
        AND gom_4.Option = trdtrans.rebatetransactiontype
    LEFT JOIN tamrebateposting AS trposting
        ON trdeal.rebatepostingid = trposting.rebatepostingid
        AND trdeal.moduleinventcustvend = trposting.moduleinventcustvend
        AND trdeal.rebatetype = trposting.rebatetype
    LEFT JOIN tamrebatepostingcompany AS trpc
        ON trpc.rebateposting = trposting.recid
        AND trpc.dataareaid = trposting.dataareaid
    LEFT JOIN custpackingsliptrans cpst --ADDED ITR 2
        ON trtrans.refcompanyid = cpst.dataareaid 
        AND trtrans.reftableid = cpst.tableid 
        AND trtrans.refrecid = cpst.recid
    LEFT JOIN salesline sl --CHANGED ITR 2
        ON (trtrans.reftableid = 1320 
			AND trtrans.refcompanyid = sl.dataareaid 
        	AND trtrans.reftableid = sl.tableid 
        	AND trtrans.refrecid = sl.recid) 
        OR (trtrans.reftableid = 6288 AND sl.inventtransid = cit.inventtransid)
        OR (trtrans.reftableid = 2611 AND sl.inventtransid = cpst.inventtransid)
    LEFT JOIN vendpackingsliptrans vpst -- ADDED ITR 2
        ON trtrans.refcompanyid = vpst.dataareaid 
        AND trtrans.reftableid = vpst.tableid 
        AND trtrans.refrecid = vpst.recid
    LEFT JOIN salestable AS st
        ON trdtrans.refcompanyid = st.dataareaid
        AND trdtrans.reftableid = st.tableid
        AND trdtrans.refrecid = st.recid
    LEFT JOIN metsalestable AS mst
        ON mst.salestable = st.recid 
        AND mst.dataareaid = st.dataareaid
    LEFT JOIN metsalesline AS msl
        ON msl.salesline = sl.recid 
        AND msl.dataareaid = sl.dataareaid
    LEFT JOIN inventlocation AS il
        ON il.inventlocationid = id.inventlocationid 
        AND id.dataareaid = il.dataareaid
    LEFT JOIN metsaleslinepricecomponentdetail_deduped AS mslpcd 
        ON mslpcd.inventtransid = sl.inventtransid
        AND mslpcd.dataareaid = sl.dataareaid
    LEFT JOIN metcomponentcode AS mcc 
        ON mslpcd.component = mcc.component
        AND mslpcd.dataareaid = mcc.dataareaid
    LEFT JOIN vendtable AS vt
        ON vt.accountnum = trt.metvendaccount
        AND vt.dataareaid = trt.dataareaid
    LEFT JOIN metpaypricingcondition AS mppc
        ON mppc.accountnum = vt.accountnum
        AND mppc.company = vt.dataareaid
    LEFT JOIN purchline AS pl 
        ON trtrans.refcompanyid = pl.dataareaid 
        AND trtrans.reftableid = pl.tableid 
        AND trtrans.refrecid = pl.recid
    LEFT JOIN vendinvoicetrans AS vit -- CHANGED ITR 2
        ON (trtrans.reftableid = 16755 
			AND trtrans.refcompanyid = vit.dataareaid 
			AND trtrans.reftableid = vit.tableid 
			AND trtrans.refrecid = vit.recid) 
        OR (trtrans.reftableid = 6511 AND vit.inventtransid = pl.inventtransid)
        OR (trtrans.reftableid = 10109 AND vit.inventtransid = vpst.inventtransid)
    LEFT JOIN purchline AS pl1 --ADDED ITR 2
        ON (trtrans.reftableid = 16755 AND vit.inventtransid = pl1.inventtransid ) 
        OR (trtrans.reftableid = 6511 
			AND trtrans.refcompanyid = pl1.dataareaid 
			AND trtrans.reftableid = pl1.tableid 
			AND trtrans.refrecid = pl1.recid)
        OR (trtrans.reftableid = 10109 AND pl.inventtransid = vpst.inventtransid)
    LEFT JOIN metmatchingvariancedetailsheader AS mmvdh
        ON mmvdh.invoicenumber = vit.invoiceid
    LEFT JOIN metmatchingvariancedetaillines AS mmvdl
        ON mmvdl.invoicenumber = vit.invoiceid
        AND mmvdl.invoicelinenumber = vit.linenum
        AND mmvdl.itemnumber = vit.itemid
    LEFT JOIN ledgerjournaltrans_v AS ljt 
		ON ljt.rebatedatetransrecid = trdtrans.recid
    LEFT JOIN dimensionattribute_v AS da_c 
		ON da_c.recid = trtrans.defaultdimension
		AND da_c.name = 'CostCentre'
    LEFT JOIN dimensionattribute_v AS da_p
		ON da_p.recid = trtrans.defaultdimension
		AND da_p.name = 'ProfitCentre'
    LEFT JOIN dimensionattribute_v AS da_s
		ON da_s.recid = trtrans.defaultdimension
		AND da_s.name = 'PillarValue'
    LEFT JOIN dimensionattribute_v AS da_d
		ON da_d.recid = trtrans.defaultdimension
		AND da_d.name = 'Department'
    LEFT JOIN mettierratetrans AS mtratet
	    -- Missing field in PBMSBIZ
        -- ON mtratet.rebateid = trt.rebateid  
        ON mtratet.tamrebatedealid = trdeal.deal
        AND mtratet.rebatetransactiontype = 1
    LEFT JOIN vendpackingslipjour AS vpsj  --ADDED ITR 2
        ON trdtrans.refcompanyid = vpsj.dataareaid 
        AND trdtrans.reftableid = vpsj.tableid 
        AND trdtrans.refrecid = vpsj.recid
    LEFT JOIN vendinvoicejour AS vij
        ON trdtrans.refcompanyid = vij.dataareaid
        AND trdtrans.reftableid = vij.tableid
        AND trdtrans.refrecid = vij.recid
    LEFT JOIN purchtable AS pt --CHANGED ITR 2
        ON (trdtrans.reftableid = 6427 AND vij.purchid = pt.purchid) 
        OR (trdtrans.reftableid = 20123 AND trdtrans.refcompanyid = pt.dataareaid 
			AND trdtrans.reftableid = pt.tableid 
			AND trdtrans.refrecid = pt.recid)
        OR (trdtrans.reftableid = 10109 AND vpsj.purchid = pt.purchid)
    LEFT JOIN vendinvoicejour AS vij1  --CHANGED ITR 2
        ON (trdtrans.reftableid = 6427 
			AND trdtrans.refcompanyid = vij1.dataareaid 
        	AND trdtrans.reftableid = vij1.tableid 
        	AND trdtrans.refrecid = vij1.recid) 
        OR (trdtrans.reftableid = 20123 AND vij1.purchid = pt.purchid)
        OR (trdtrans.reftableid = 10109 AND vij1.purchid = pt.purchid)
    LEFT JOIN metpurchtable AS mpt
        ON mpt.purchtable = pt.recid
    LEFT JOIN gupitembaseprice AS gibp
        ON gibp.itemid = trtrans.itemid 
        AND gibp.inventdimid = trtrans.inventdimid
        AND gibp.pricetype = 0
    -------ITR 3--------
    LEFT JOIN dimensionattributevaluecombination AS davc1
        ON trposting.rebateledgerdimension = davc1.recid
    LEFT JOIN dimensionattributevaluecombination AS davc2
        ON trposting.creditledgerdimension = davc2.recid
    -- JOINS TO DIM TABLES
    LEFT JOIN dim_location AS dl
        ON dl.branch_num = id.InventLocationId
    LEFT JOIN dim_customer AS dc
        ON dc.customer_cd like CONCAT('%%', trdtrans.remittanceaccount, '%%')
        AND dl.bus_pillar_cd = dc.bus_pillar_cd
    LEFT JOIN dim_item AS di
        ON trtrans.ItemId = di.product_cd
        AND id.inventlocationid = di.brch_num
        AND di.source_system_cd IN (1, 20)
    LEFT JOIN dim_vendor AS dv
        ON dv.assigned_wh = id.inventlocationid
        AND dv.supplier_cd = di.buyfrom_vendor
    LEFT JOIN dim_date AS dd
        ON dd.greg_date = ljt.documentdate
	-- FILTERS
    WHERE trt.moduleinventcustvend = 2 --VENDOR
        AND trt.sourcetype = 2         --INVOICE
        AND trdtrans.rebateposted = 1  --POSTED
 )

 SELECT *
 FROM final
 WHERE sink_modified_on >= COALESCE((SELECT DATE_SUB(MAX(sink_modified_on), 1) FROM {{ this }}), '1900-01-01')
