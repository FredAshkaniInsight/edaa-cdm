{{
    config(
        materialized = 'table'
    )
}}

/* 
left for iteration 2
temporary fix to prevent duplicate data coming in from d365
when source d365 is fixed, this can be safely removed
*/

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
deduped_cij AS (
    SELECT *
    FROM (
        SELECT 
        *, 
        row_number() OVER (PARTITION BY salesid ORDER BY recid DESC) AS rn
        FROM {{ source('lh_sc_d365', 'custinvoicejour') }}
    ) k
    WHERE
        rn = 1
        AND 
        salesid IS NOT NULL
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
            'met_invc.itemid',
            'met_invc.inventlocationid'
        ])
    }}                                                              AS pk_hash_sk,
    COALESCE(date_sk, -1)           AS date_sk,  
    COALESCE(location_sk, -1)         AS location_sk,   
    COALESCE(customer_sk, -1)       AS customer_sk,      
    COALESCE(vendor_sk, -1)       AS vendor_sk,   
    mth.number                                                      AS charge_through_transaction_number, -- CT-001, ChargeThroughTransactionNumber, Target Mapped, Biz Key
    mth.refsalesid                                                  AS sales_order, -- CT-033, SalesOrder, Target Mapped, Biz Key
    mth.customeraccount                                             AS customer_account, -- CT-002, CustomerAccount, Target Mapped, Biz Key
    mth.vendoraccount                                               AS vendor_account, -- CT-006, VendorAccount, Target Mapped, Biz Key
    met_invc.itemid                                                 AS default_service_item,
    met_invc.taxitemgroup                                           AS item_gst_group, -- CT-051, ItemGstGroup, Target Mapped, Biz Key
    mth.transactiondate                                             AS transaction_date, -- CT-010, TransactionDate, Target Mapped, Biz Key
    cdl_c.ban_grp_cd                                                AS banner_group_cd,
    cij.invoiceamount                                               AS extended_cust_amt, -- CT-055, invoice amount (header level)
    /*
    left for iteration 2
    design decision to be made on whether below statements are constructed
    as CTE's above this query, or left within this query
    */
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
    -- metadata
    met_invc.SinkModifiedOn                                         AS sink_modified_on,
    CURRENT_TIMESTAMP()                                             AS created_dt,
    CURRENT_TIMESTAMP()                                             AS updated_dt,
    {{ var('platform_created_by_default') }}                        AS created_by,
    {{ var('platform_created_by_default') }}                        AS updated_by,
    {{ var('source_system_cd_d365') }}                              AS source_system_cd

FROM deduped_mth mth

-- d365 joins
LEFT JOIN {{ source('lh_sc_d365', 'metcbctinvoiceline') }} met_invc
    ON met_invc.headernumber = mth.number

LEFT JOIN {{ source('lh_sc_d365', 'metcbctdeptalloctable') }} mal
    ON mal.vendaccount = mth.vendoraccount
    AND mal.serviceitemid = met_invc.itemid

LEFT JOIN deduped_cij cij
    ON cij.salesid = mth.refsalesid

-- masters joins
LEFT JOIN {{ ref('dim_date') }} cdl_d 
    ON cdl_d.greg_date = mth.transactiondate

LEFT JOIN {{ ref('dim_location') }} cdl_l 
    ON cdl_l.branch_num = met_invc.inventlocationid
    --AND cdl_l.dataarea_id = met_invc.dataareaid

LEFT JOIN {{ ref('dim_customer') }} cdl_c
    ON cdl_c.customer_cd = mth.customeraccount
    --AND cdl_c.dataareaid = met_invc.dataareaid
    AND cdl_c.bus_pillar_cd = cdl_l.bus_pillar_cd

LEFT JOIN {{ ref('dim_vendor') }} cdl_v
    ON cdl_v.supplier_cd = mth.vendoraccount
    AND cdl_v.assigned_wh = met_invc.inventlocationid
    --AND cdl_v.dataarea_id = met_invc.dataareaid


WHERE
    mth.dataareaid = '1000'
    AND met_invc.dataareaid = '1000'
    AND met_invc.vendcusttype = 1 -- filter for customer Charge Through lines
    AND cij.dataareaid = '1000'
    AND cij.invoiceid IS NOT NULL -- filter for posted Charge Throughs
    -- active_flags for dims
    AND cdl_l.dataarea_id = '1000'
    AND cdl_l.active_flag = 'Y'
    AND cdl_c.active_flag = 'Y'
    AND cdl_v.active_flag = 'Y'
-- throwaway comment to stop compilation of notebook failing due to query ending on apostrophe