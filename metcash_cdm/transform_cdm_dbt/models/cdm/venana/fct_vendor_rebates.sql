{{
    config(
        materialized = 'incremental',
        incremental_strategy = 'merge',
        unique_key = ['pk_hash_sk'],
        merge_exclude_columns=['created_dt', 'created_by']
    )
}}

WITH 
dim_location AS (
    SELECT *
    FROM {{ ref('dim_location') }}
    WHERE active_flag = 'Y'
),

dim_item AS (
    SELECT *
    FROM {{ ref('dim_item') }}
    WHERE active_flag = 'Y'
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

metsaleslinepricecomponentdetail AS (
    SELECT 
        *,
        ROW_NUMBER () OVER (PARTITION BY inventtransid,component,pricecoderef, dataareaid ORDER BY sysrowversion DESC) as rownum
    FROM {{ source('lh_sc_d365', 'metsaleslinepricecomponentdetail') }}
 )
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
        'cit.linecreationsequencenumber'
    ]) }}                                  AS pk_hash_sk,
    COALESCE(dim_customer.customer_sk, -1) AS customer_sk,
    COALESCE(dim_item.item_sk, -1) AS item_sk,
    COALESCE(dim_location.location_sk, -1) AS location_sk,
    --NULL AS INVENTORY_SK, -- dropping not required
    COALESCE(dim_vendor.vendor_sk, -1) AS vendor_sk,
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
    trdate.rebatefromdate AS claim_start_date, --
    trdate.rebatetodate AS claim_end_date, --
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
    --trtrans.rebatenumber AS rebate_number, --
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
    mtrebatet.rebateamount AS rebate_amount,
    pt.purchid AS po_number,
    mpt.posentflag AS po_sent_flag,
    pl.purchprice AS purch_price,
    pl.purchreceivednow AS received,
    gibp.price AS proforma_cost,
    -- Platform fields
    GREATEST(
        COALESCE(trdeal.sinkmodifiedon, TIMESTAMP('1900-01-01')),
        COALESCE(trdtrans.sinkmodifiedon, TIMESTAMP('1900-01-01')),
        COALESCE(trdate.sinkmodifiedon, TIMESTAMP('1900-01-01')),
        COALESCE(trline.sinkmodifiedon, TIMESTAMP('1900-01-01')),
        COALESCE(trposting.sinkmodifiedon, TIMESTAMP('1900-01-01')),
        COALESCE(trpc.sinkmodifiedon, TIMESTAMP('1900-01-01')),
        COALESCE(trtrans.sinkmodifiedon, TIMESTAMP('1900-01-01')),
        COALESCE(st.sinkmodifiedon, TIMESTAMP('1900-01-01')),
        COALESCE(mst.sinkmodifiedon, TIMESTAMP('1900-01-01')),
        COALESCE(sl.sinkmodifiedon, TIMESTAMP('1900-01-01')),
        COALESCE(msl.sinkmodifiedon, TIMESTAMP('1900-01-01')),
        COALESCE(id.sinkmodifiedon, TIMESTAMP('1900-01-01')),
        COALESCE(il.sinkmodifiedon, TIMESTAMP('1900-01-01')),
        COALESCE(mslpcd.sinkmodifiedon, TIMESTAMP('1900-01-01')),
        COALESCE(mcc.sinkmodifiedon, TIMESTAMP('1900-01-01')),
        COALESCE(vt.sinkmodifiedon, TIMESTAMP('1900-01-01')),
        COALESCE(mppc.sinkmodifiedon, TIMESTAMP('1900-01-01')),
        COALESCE(vit.sinkmodifiedon, TIMESTAMP('1900-01-01')),
        COALESCE(mmvdh.sinkmodifiedon, TIMESTAMP('1900-01-01')),
        COALESCE(mmvdl.sinkmodifiedon, TIMESTAMP('1900-01-01')),
        COALESCE(vij.sinkmodifiedon, TIMESTAMP('1900-01-01')),
        COALESCE(cit.sinkmodifiedon, TIMESTAMP('1900-01-01')),
        COALESCE(mvrt.sinkmodifiedon, TIMESTAMP('1900-01-01')),
        COALESCE(mtratet.sinkmodifiedon, TIMESTAMP('1900-01-01')),
        COALESCE(mtrebatet.sinkmodifiedon, TIMESTAMP('1900-01-01')),
        COALESCE(pt.sinkmodifiedon, TIMESTAMP('1900-01-01')),
        COALESCE(mpt.sinkmodifiedon, TIMESTAMP('1900-01-01')),
        COALESCE(pl.sinkmodifiedon, TIMESTAMP('1900-01-01')),
        COALESCE(gibp.sinkmodifiedon, TIMESTAMP('1900-01-01'))
    )                                                                   AS sink_modified_on,
    CURRENT_TIMESTAMP()                                                 AS created_dt,
    CURRENT_TIMESTAMP()                                                 AS updated_dt,
    {{ var('platform_created_by_default') }}                            AS created_by,
    {{ var('platform_created_by_default') }}                            AS updated_by,
    {{ var('source_system_cd_d365') }}                                  AS source_system_cd,
    (COALESCE(trdeal.isdelete, false) OR
     COALESCE(trdtrans.isdelete, false) OR
     COALESCE(trdate.isdelete, false) OR
     COALESCE(trline.isdelete, false) OR
     COALESCE(trposting.isdelete, false) OR
     COALESCE(trpc.isdelete, false) OR
     COALESCE(trtrans.isdelete, false) OR
     COALESCE(st.isdelete, false) OR
     COALESCE(mst.isdelete, false) OR
     COALESCE(sl.isdelete, false) OR
     COALESCE(msl.isdelete, false) OR
     COALESCE(id.isdelete, false) OR
     COALESCE(il.isdelete, false) OR
     COALESCE(mslpcd.isdelete, false) OR
     COALESCE(mcc.isdelete, false) OR
     COALESCE(vt.isdelete, false) OR
     COALESCE(mppc.isdelete, false) OR
     COALESCE(vit.isdelete, false) OR
     COALESCE(mmvdh.isdelete, false) OR
     COALESCE(mmvdl.isdelete, false) OR
     COALESCE(vij.isdelete, false) OR
     COALESCE(cit.isdelete, false) OR
     COALESCE(mvrt.isdelete, false) OR
     COALESCE(mtratet.isdelete, false) OR
     COALESCE(mtrebatet.isdelete, false) OR
     COALESCE(pt.isdelete, false) OR
     COALESCE(mpt.isdelete, false) OR
     COALESCE(pl.isdelete, false) OR
     COALESCE(gibp.isdelete, false))   AS is_deleted

FROM
{{ source('lh_sc_d365', 'tamrebatetable') }} trt
LEFT JOIN {{ source('lh_sc_d365', 'GlobalOptionsetMetadata') }} gom_1 on gom_1.EntityName = 'tamrebatetable' AND gom_1.OptionSetName = 'sourcetype' AND gom_1.Option = trt.sourcetype
LEFT JOIN {{ source('lh_sc_d365', 'GlobalOptionsetMetadata') }} gom_2 on gom_2.EntityName = 'tamrebatetable' AND gom_2.OptionSetName = 'rebatetype' AND gom_2.Option = trt.rebatetype
LEFT JOIN {{ source('lh_sc_d365', 'tamrebatedeal') }} trdeal on trt.rebatedeal = trdeal.recid
LEFT JOIN {{ source('lh_sc_d365', 'GlobalOptionsetMetadata') }} gom_3 on gom_3.EntityName = 'tamrebatedeal' AND gom_3.OptionSetName = 'state' AND gom_3.Option = trdeal.state
INNER JOIN {{ source('lh_sc_d365', 'tamrebatedatetrans') }} trdtrans on trdtrans.rebateid = trt.rebateid
  AND trdtrans.rebatetransactiontype = 1
LEFT JOIN {{ source('lh_sc_d365', 'GlobalOptionsetMetadata') }} gom_4 on gom_4.EntityName = 'tamrebatedatetrans' AND gom_4.OptionSetName = 'rebatetransactiontype' AND gom_4.Option = trdtrans.rebatetransactiontype
LEFT JOIN {{ source('lh_sc_d365', 'tamrebatedate') }} trdate on trdate.rebateid = trt.rebateid
LEFT JOIN {{ source('lh_sc_d365', 'tamrebateline') }} trline on trline.reflinenum = trdate.linenum
  AND trline.rebateid = trdate.rebateid
  AND trdtrans.rebateamount = trline.rebateamount
LEFT JOIN {{ source('lh_sc_d365', 'tamrebateposting') }} trposting on trdeal.rebatepostingid = trposting.rebatepostingid
  AND trdeal.moduleinventcustvend = trposting.moduleinventcustvend
  and trdeal.rebatetype = trposting.rebatetype
LEFT JOIN {{ source('lh_sc_d365', 'tamrebatepostingcompany') }} trpc ON trpc.rebateposting = trposting.recid
INNER JOIN {{ source('lh_sc_d365', 'tamrebatetrans') }} trtrans on trtrans.rebatetransid = trdtrans.rebatetransid
LEFT JOIN {{ source('lh_sc_d365', 'salestable') }} st on trdtrans.refcompanyid = st.dataareaid 
  AND trdtrans.reftableid = st.tableid 
  AND trdtrans.refrecid = st.recid
LEFT JOIN {{ source('lh_sc_d365', 'metsalestable') }} mst on mst.salestable = st.recid and mst.dataareaid = st.dataareaid
LEFT JOIN {{ source('lh_sc_d365', 'salesline') }} sl on trtrans.refcompanyid = sl.dataareaid
  AND trtrans.reftableid = sl.tableid
  AND trtrans.refrecid = sl.recid
LEFT JOIN {{ source('lh_sc_d365', 'metsalesline') }} msl on msl.salesline = sl.recid and msl.dataareaid = sl.dataareaid
LEFT JOIN {{ source('lh_sc_d365', 'inventdim') }} id on trtrans.refcompanyid = id.dataareaid
  AND trtrans.inventdimid = id.inventdimid
LEFT JOIN {{ source('lh_sc_d365', 'inventlocation') }} il on il.inventlocationid = id.inventlocationid AND id.dataareaid = il.dataareaid
LEFT JOIN metsaleslinepricecomponentdetail mslpcd on mslpcd.inventtransid = sl.inventtransid
LEFT JOIN {{ source('lh_sc_d365', 'metcomponentcode') }} mcc on mslpcd.component = mcc.component
LEFT JOIN {{ source('lh_sc_d365', 'vendtable') }} vt on vt.accountnum = trt.metvendaccount
  AND vt.dataareaid = trt.dataareaid
LEFT JOIN {{ source('lh_sc_d365', 'metpaypricingcondition') }} mppc on mppc.accountnum = vt.accountnum
  AND mppc.company = vt.dataareaid
LEFT JOIN {{ source('lh_sc_d365', 'vendinvoicetrans') }} vit on trtrans.refcompanyid = vit.dataareaid
  AND trtrans.reftableid = vit.tableid
  AND trtrans.refrecid = vit.recid
LEFT JOIN {{ source('lh_sc_d365', 'metmatchingvariancedetailsheader') }} mmvdh on mmvdh.invoicenumber = vit.invoiceid
LEFT JOIN {{ source('lh_sc_d365', 'metmatchingvariancedetaillines') }} mmvdl on mmvdl.invoicenumber = vit.invoiceid
  AND mmvdl.invoicelinenumber = vit.linenum
  AND mmvdl.itemnumber = vit.itemid
LEFT JOIN {{ source('lh_sc_d365', 'vendinvoicejour') }} vij on trdtrans.refcompanyid = vij.dataareaid
  AND trdtrans.reftableid = vij.tableid
  AND trdtrans.refrecid = vij.recid
LEFT JOIN (SELECT DISTINCT trdtljt.rebatedatetransrecid,ljt.documentdate,ljt.journalnum,ljt.receiptdate_w,ljt.transferredby
           FROM {{ source('lh_sc_d365', 'tamrebatedatetransledgerjournaltrans') }} trdtljt 
           JOIN {{ source('lh_sc_d365', 'ledgerjournaltrans') }} ljt on trdtljt.ledgerjournaltransrecid = ljt.recid
          )ljt ON ljt.rebatedatetransrecid = trdtrans.recid
LEFT JOIN (SELECT davs.recid, da.name, davsi.displayvalue
           FROM {{ source('lh_sc_d365', 'dimensionattributevalueset') }} davs 
           INNER JOIN {{ source('lh_sc_d365', 'dimensionattributevaluesetitem') }} davsi on davsi.dimensionattributevalueset = davs.recid
           INNER JOIN {{ source('lh_sc_d365', 'dimensionattributevalue') }} dav on dav.recid = davsi.dimensionattributevalue
           INNER JOIN {{ source('lh_sc_d365', 'dimensionattribute') }} da on da.recid = dav.dimensionattribute
           WHERE da.name = 'CostCentre' ) da_c ON da_c.recid = trtrans.defaultdimension
LEFT JOIN (SELECT davs.recid, da.name, davsi.displayvalue
           FROM {{ source('lh_sc_d365', 'dimensionattributevalueset') }} davs 
           INNER JOIN {{ source('lh_sc_d365', 'dimensionattributevaluesetitem') }} davsi on davsi.dimensionattributevalueset = davs.recid
           INNER JOIN {{ source('lh_sc_d365', 'dimensionattributevalue') }} dav on dav.recid = davsi.dimensionattributevalue
           INNER JOIN {{ source('lh_sc_d365', 'dimensionattribute') }} da on da.recid = dav.dimensionattribute
           WHERE da.name = 'ProfitCentre' ) da_p ON da_p.recid = trtrans.defaultdimension
LEFT JOIN (SELECT davs.recid, da.name, davsi.displayvalue
           FROM {{ source('lh_sc_d365', 'dimensionattributevalueset') }} davs 
           INNER JOIN {{ source('lh_sc_d365', 'dimensionattributevaluesetitem') }} davsi on davsi.dimensionattributevalueset = davs.recid
           INNER JOIN {{ source('lh_sc_d365', 'dimensionattributevalue') }} dav on dav.recid = davsi.dimensionattributevalue
           INNER JOIN {{ source('lh_sc_d365', 'dimensionattribute') }} da on da.recid = dav.dimensionattribute
           WHERE da.name = 'PillarValue' ) da_s ON da_s.recid = trtrans.defaultdimension
LEFT JOIN (SELECT davs.recid, da.name, davsi.displayvalue
           FROM {{ source('lh_sc_d365', 'dimensionattributevalueset') }} davs 
           INNER JOIN {{ source('lh_sc_d365', 'dimensionattributevaluesetitem') }} davsi on davsi.dimensionattributevalueset = davs.recid
           INNER JOIN {{ source('lh_sc_d365', 'dimensionattributevalue') }} dav on dav.recid = davsi.dimensionattributevalue
           INNER JOIN {{ source('lh_sc_d365', 'dimensionattribute') }} da on da.recid = dav.dimensionattribute
           WHERE da.name = 'Department' ) da_d ON da_d.recid = trtrans.defaultdimension
INNER JOIN {{ source('lh_sc_d365', 'custinvoicetrans') }} cit on trtrans.refcompanyid = cit.dataareaid
  AND trtrans.reftableid = cit.tableid
  AND trtrans.refrecid = cit.recid
LEFT JOIN {{ source('lh_sc_d365', 'metvendorrebatetype') }} mvrt ON trt.metvendrebatetypeid = mvrt.typeid
LEFT JOIN {{ source('lh_sc_d365', 'mettierratetrans') }} mtratet on mtratet.rebateid = trt.rebateid
  AND mtratet.tamrebatedealid = trdeal.deal
  AND mtratet.rebatetransactiontype = 1
LEFT JOIN {{ source('lh_sc_d365', 'mettierrebatetrans') }} mtrebatet on mtrebatet.mettierratetransrecid = mtratet.recid
LEFT JOIN {{ source('lh_sc_d365', 'purchtable') }} pt on trdtrans.refcompanyid = pt.dataareaid 
  AND trdtrans.reftableid = pt.tableid 
  AND trdtrans.refrecid = pt.recid
LEFT JOIN {{ source('lh_sc_d365', 'metpurchtable') }} mpt on mpt.purchtable = pt.recid
LEFT JOIN {{ source('lh_sc_d365', 'purchline') }} pl on trtrans.refcompanyid = pl.dataareaid 
  AND trtrans.reftableid = pl.tableid 
  AND trtrans.refrecid = pl.recid
LEFT JOIN {{ source('lh_sc_d365', 'gupitembaseprice') }} gibp on gibp.itemid = trtrans.itemid 
  AND gibp.inventdimid = trtrans.inventdimid
  and gibp.pricetype = 0 

LEFT JOIN dim_customer ON trdtrans.RemittanceAccount = dim_customer.remittance_vendor_account AND trdtrans.ModuleInventCustVend = 1
LEFT JOIN dim_item ON trtrans.ItemId = dim_item.product_cd AND trtrans.RefCompanyId = dim_item.dataareaid AND id.inventlocationid = dim_item.BRCH_NUM  
LEFT JOIN dim_location ON dim_location.branch_num = id.InventLocationId
LEFT JOIN dim_vendor ON trdtrans.RemittanceAccount = dim_vendor.supplier_cd AND dim_vendor.assigned_wh = id.inventlocationid AND trdtrans.ModuleInventCustVend = 2 

WHERE trt.moduleinventcustvend = 2 --VENDOR
  AND trt.sourcetype = 2 --INVOICE
  AND trdtrans.rebateposted = 1  --POSTED