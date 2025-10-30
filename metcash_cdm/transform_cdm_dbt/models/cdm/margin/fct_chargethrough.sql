{{
    config(
        materialized = 'incremental',
        incremental_strategy = 'merge',
        unique_key = ['pk_hash_sk']
    )
}}

WITH deduped_mth AS (
    SELECT *
    FROM (
        SELECT 
        *, 
        row_number() OVER (PARTITION BY refsalesid ORDER BY SinkCreatedOn DESC) AS rn
        FROM {{ source('lh_sc_d365', 'metcbctinvoiceheadertable') }}
    ) k
    WHERE
        rn = 1
        AND 
        refsalesid IS NOT NULL
),
/*
non-deterministc join, multiple vendor_sks for same supplier_cd
this stops join explosions, although there are different vendor_sks for pillar_state_cd and bus_pillar_cd
so this won't accurately identify which state/business pillar the allocation is from.
*/
deduped_dim_vendor AS (
    SELECT *
    FROM (
        SELECT 
        *, 
        row_number() OVER (PARTITION BY supplier_cd ORDER BY vendor_sk) AS rn
        FROM {{ ref('dim_vendor') }}
        WHERE source_system_cd = 20
        AND dataarea_id = '1000'
    )
    WHERE 
        rn = 1
)

SELECT
    {{ 
        generate_hash_key([
            'mth.number',
            'mth.refsalesid',
            'mth.customeraccount',
            'mth.vendoraccount',
            'met_invc.taxitemgroup',
            'mth.transactiondate',
            'met_invc.itemid'
        ])
    }}                                                              AS pk_hash_sk,
    cdl_d.date_sk                                                   AS date_sk,
    cdl_l.location_sk                                               AS location_sk,
    cdl_c.customer_sk                                               AS customer_sk,
    cdl_v.vendor_sk                                                 AS vendor_sk,
    mth.number                                                      AS charge_through_transaction_number, -- CT-001, ChargeThroughTransactionNumber, Target Mapped, Biz Key
    mth.refsalesid                                                  AS sales_order, -- CT-033, SalesOrder, Target Mapped, Biz Key
    mth.customeraccount                                             AS customer_account, -- CT-002, CustomerAccount, Target Mapped, Biz Key
    mth.vendoraccount                                               AS vendor_account, -- CT-006, VendorAccount, Target Mapped, Biz Key
    met_invc.itemid                                                 AS default_service_item,
    met_invc.taxitemgroup                                           AS item_gst_group, -- CT-051, ItemGstGroup, Target Mapped, Biz Key
    mth.transactiondate                                             AS transaction_date, -- CT-010, TransactionDate, Target Mapped, Biz Key
    cdl_c.ban_grp_cd                                                AS banner_group_cd,
    cij.invoiceamount                                               AS extended_cust_amt, -- CT-055, invoice amount (header level)
    COALESCE(
        (
            SELECT SUM(taxtrans.taxamount)
            FROM {{ source('lh_sc_d365', 'custinvoicetrans') }}
            JOIN {{ source('lh_sc_d365', 'taxtrans') }}
                ON custinvoicetrans.inventtransid = taxtrans.inventtransid
                AND custinvoicetrans.dataareaid = taxtrans.dataareaid
            JOIN {{ source('lh_sc_d365', 'taxtable') }} 
                ON taxtrans.taxcode = taxtable.taxcode
                AND taxtrans.dataareaid = taxtable.dataareaid
            WHERE
                custinvoicetrans.invoiceid = cij.invoiceid
                AND custinvoicetrans.dataareaid = cij.dataareaid
                AND taxtable.taxaccountgroup = 'GST'
        ),
        0
    )                                                               AS ext_cust_gst_amt, -- add header to name (?)
    COALESCE(
        (
            SELECT SUM(taxtrans.taxamount)
            FROM {{ source('lh_sc_d365', 'custinvoicetrans') }}
            JOIN {{ source('lh_sc_d365', 'taxtrans') }}
                ON custinvoicetrans.inventtransid = taxtrans.inventtransid
                AND custinvoicetrans.dataareaid = taxtrans.dataareaid
            JOIN {{ source('lh_sc_d365', 'taxtable') }} 
                ON taxtrans.taxcode = taxtable.taxcode
                AND taxtrans.dataareaid = taxtable.dataareaid
            WHERE
                custinvoicetrans.invoiceid = cij.invoiceid
                AND custinvoicetrans.dataareaid = cij.dataareaid
                AND taxtable.taxaccountgroup = 'WET'
        ),
        0
    )                                                               AS ext_cust_wet_amt,
    cij.invoicedate                                                 AS dir_inv_ln_date_sk, -- CT-058, Mapped in another domain
    -- new fields (yllow)
    mth.custduedate                                                 AS customer_due_date, -- CT-003, CustomerDueDate, Target Mapped
    mth.documentdate                                                AS document_date, -- CT-004, DocumentDate, Target Mapped
    mth.custpaymtermid                                              AS terms_of_payment_customer, -- CT-005, TermsOfPaymentCustomer, Target Mapped
    mth.vendpaymtermid                                              AS terms_of_payment_vendor, -- CT-007, TermsOfPaymentVendor, Target Mapped
    mth.vendduedate                                                 AS vendor_due_date, -- CT-008, VendorDueDate, Target Mapped
    mth.taxinvoicenum                                               AS vendor_invoice_number, -- CT-009, VendorInvoiceNumber, Target Mapped
    mth.claimstatus                                                 AS salesforce_claim_status, -- CT-011, SalesforceClaimStatus, Target Mapped
    mth.claimreference                                              AS charge_through_reference, -- CT-012, ChargeThroughReference, Target Mapped
    mth.parentclaimid                                               AS parent_claim_id, -- CT-013, ParentClaimId, Target Mapped
    mth.claimreASoncodeid                                           AS claim_reason, -- CT-014, ClaimReASon, Target Mapped
    cdl_v.supplier_nm                                               AS vendor_name, -- CT-016, VendorName, Mapped in another domain, source FROM dim
    mth.reference                                                   AS invoice_reference, -- CT-018, InvoiceReference, Target Mapped
    mth.invoicetype                                                 AS invoice_type, -- CT-019, InvoiceType, Target Mapped
    mth.litreage                                                    AS litreage, -- CT-020, Litreage, Target Mapped
    mth.wetnetamountexclwetANDgst                                   AS net_invoice_cost, -- CT-022, NetInvoiceCost, Target Mapped
    mth.wettaxamount                                                AS wet_value, -- CT-023, WetValue, Target Mapped
    mth.vendinvoicegstamount                                        AS gst_value, -- CT-024, GstValue, Target Mapped
    mth.vendinvoiceamtinclgst                                       AS total_invoice_value, -- CT-025, TotalInvoiceValue, Target Mapped
    mth.wetnetamountexclgst                                         AS net_amount_no_wet, -- CT-026, NetAmountNoWet, Target Mapped
    cdl_c.customer_nm                                               AS customer_name, -- CT-030, CustomerName, Mapped in another domain, source FROM dim
    mth.refvendtaxinvoicejournalid                                  AS vendor_tax_invoice_journal, -- CT-034, VendorTaxInvoiceJournal, Target Mapped
    mth.refftiinvoiceid                                             AS free_text_invoice_id, -- CT-035, FreeTextInvoiceId, Target Mapped
    mth.status                                                      AS status, -- CT-036, Status, Target Mapped
    mth.manuallycreated                                             AS manually_created, -- CT-037, ManuallyCreated, Target Mapped
    mth.currencycode                                                AS currency, -- CT-039, Currency, Target Mapped
    mth.errordescription                                            AS error_description, -- CT-040, ErrorDescription, Target Mapped
    mth.error                                                       AS error, -- CT-041, Error, Target Mapped
    met_invc.vendcusttype                                           AS vendor_customer, -- CT-042, VendorCustomer, Target Mapped, Grain
    met_invc.ledgerdimension                                        AS main_account, -- CT-044, MainAccount, Target Mapped
    met_invc.qty                                                    AS quantity, -- CT-045, Quantity, Target Mapped
    met_invc.inventsiteid                                           AS site, -- CT-046, Site, Target Mapped
    met_invc.inventlocationid                                       AS warehouse, -- CT-047, Warehouse, Target Mapped
    met_invc.description                                            AS description, -- CT-048, Description, Target Mapped
    met_invc.amount                                                 AS amount, -- CT-049, Amount, Target Mapped
    met_invc.taxgroup                                               AS gst_group, -- CT-050, GstGroup, Target Mapped
    met_invc.headernumber                                           AS charge_through_invoice_number, -- CT-052, ChargeThroughInvoiceNumber, Target Mapped, Grain
    mal.allocationpct                                               AS allocation_pct,
    {{ var('source_system_cd_d365') }}                              AS source_system_cd,
    met_invc.createdby                                              AS erp_created_by, 
    met_invc.createddatetime                                        AS erp_created_dt 

FROM deduped_mth mth

LEFT JOIN {{ source('lh_sc_d365', 'metcbctinvoiceline') }} met_invc
    ON met_invc.headernumber = mth.number

LEFT JOIN {{ source('lh_sc_d365', 'metcbctdeptalloctable') }} mal
    ON mal.vendaccount = mth.vendoraccount
    AND mal.serviceitemid = met_invc.itemid

LEFT JOIN {{ source('lh_sc_d365', 'custinvoicejour') }} cij
    ON cij.salesid = mth.refsalesid

LEFT JOIN {{ ref('dim_date') }} cdl_d 
    ON cdl_d.greg_date = cij.invoicedate

LEFT JOIN {{ ref('dim_location') }} cdl_l 
    ON cdl_l.branch_num = met_invc.inventlocationid
    AND cdl_l.dataarea_id

LEFT JOIN {{ ref('dim_customer') }} cdl_c
    ON mth.customeraccount = cdl_c.customer_cd
    AND met_invc.inventlocationid = cdl_c.warehouse

LEFT JOIN deduped_dim_vendor cdl_v
    ON cdl_v.supplier_cd = mth.vendoraccount


WHERE
    mth.dataareaid = '1000'
    AND met_invc.dataareaid = '1000'
    AND cdl_l.dataarea_id = '1000'
    AND met_invc.vendcusttype = 1 -- filter for customer Charge Through lines
    AND cij.dataareaid = '1000'
    AND cij.invoiceid IS NOT NULL -- filter for posted Charge Throughs
