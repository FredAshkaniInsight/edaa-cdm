{{
    config(
        materialized = 'table'
    )
}}
WITH custtable AS
(
    SELECT *
    FROM {{ source('lh_sc_d365', 'custtable')}}
),
metcusttable AS
(
    SELECT *
    FROM {{ source('lh_sc_d365', 'metcusttable')}}
),
met_industrykeysetup AS
(
    SELECT *
    FROM {{ source('lh_sc_d365', 'met_industrykeysetup')}}
),
custrecurrenceinvoice AS
(
    SELECT *
    FROM {{ source('lh_sc_d365', 'custrecurrenceinvoice')}}
),
custinvoicetemplate AS
(
    SELECT *
    FROM {{ source('lh_sc_d365', 'custinvoicetemplate')}}
),
custinvoicelinetemplate AS
(
    SELECT *
    FROM {{ source('lh_sc_d365', 'custinvoicelinetemplate')}}
),
custinvoicestandardlinetemplate AS
(
    SELECT *
    FROM {{ source('lh_sc_d365', 'custinvoicestandardlinetemplate')}}
),
dimensionattributevaluecombination AS
(
    SELECT *
    FROM {{ source('lh_sc_d365', 'dimensionattributevaluecombination')}}
)
SELECT 
    {{ generate_hash_key([
            'ct.accountnum',
            'miks.met_businesspillar',
            'cit.templatename',
            'cilt.linenum'                      
        ]) }}                                   AS customer_recurring_fee_sk, -- Added line number to the hash key to make it unique for each fee line
    ct.accountnum                               AS customer_cd,
    miks.met_businesspillar                     AS bus_pillar_cd, 
    cit.templatename                            AS fee_code, -- (PDM - Fee Code)
    cit.templatedescription                     AS fee_code_description, -- (PDM - Fee Code Description)
    davc.displayvalue                           AS acc_number_misc_billing, -- (PDM - Account Number Misc Billiing)
    davc.displayvalue                           AS sub_acc_number_misc_billing, -- (PDM - Sub-Account Number Misc Billiing)
    davc.displayvalue                           AS minor_sub_acc_number_misc_billing, -- (PDM - Minor Sub-Account Number Misc Billing)
    cilt.amountcur                              AS fee_amount, -- (PDM - Fee Amount)
    cilt.linenum                                AS line_number,
    -- Audit Fields
    GREATEST(
         COALESCE(ct.sinkmodifiedon, TIMESTAMP('1900-01-01')),
         COALESCE(cri.sinkmodifiedon, TIMESTAMP('1900-01-01')),
         COALESCE(cit.sinkmodifiedon, TIMESTAMP('1900-01-01')),  
         COALESCE(mct.sinkmodifiedon, TIMESTAMP('1900-01-01')),              
         COALESCE(miks.sinkmodifiedon, TIMESTAMP('1900-01-01'))        
    )                                           AS sink_modified_on,
    CURRENT_TIMESTAMP()                         AS created_dt,
    CURRENT_TIMESTAMP()                         AS updated_dt,
    {{ var('platform_created_by_default')}}     AS created_by,
    {{ var('platform_created_by_default') }}    AS updated_by,
    {{ var('source_system_cd_d365') }}          AS source_system_cd,
    (COALESCE(ct.isdelete, false) OR COALESCE(cri.isdelete, false)
    OR COALESCE(cit.isdelete, false) OR COALESCE(mct.isdelete, false)
    OR COALESCE(miks.isdelete, false) )         AS is_deleted
FROM custtable ct
JOIN custrecurrenceinvoice cri ON cri.custtable = ct.accountnum
JOIN custinvoicetemplate cit ON cri.custinvoicetemplate = cit.recid
JOIN metcusttable mct ON ct.accountnum = mct.accountnum AND ct.dataareaid = mct.dataareaid 
JOIN met_industrykeysetup miks ON miks.met_industrykey = mct.industrykey AND miks.met_companyname = mct.dataareaid
LEFT JOIN custinvoicelinetemplate cilt on cilt.custinvoicetemplate = cit.recid
LEFT JOIN custinvoicestandardlinetemplate cislt on cislt.recid = cilt.recid
LEFT JOIN dimensionattributevaluecombination davc on cislt.ledgerdimension = davc.recid
WHERE ct.dataareaid in ('1000','2000') 