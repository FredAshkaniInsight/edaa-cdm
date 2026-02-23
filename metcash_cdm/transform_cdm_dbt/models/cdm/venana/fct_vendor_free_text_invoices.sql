{{
    config(
        materialized = 'incremental',
        incremental_strategy = 'merge',
        unique_key = ['pk_hash_sk'],
        merge_exclude_columns=['created_dt', 'created_by']
    )
}}

WITH ledgerjournaltrans AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'ledgerjournaltrans') }}
),

ledgerjournaltable AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'ledgerjournaltable') }}
),

dimensionattributevaluecombination AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'dimensionattributevaluecombination') }}
    WHERE NOT COALESCE(IsDelete, False)
),

src_pe_coop_ref AS (
    SELECT *
    FROM {{ ref('src_pe_coop_ref') }}
),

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
                'ljtr.dataareaid',
                'ljtr.voucher',
                'ljtr.invoice',
                'ljtr.due'
                            ]) }} AS pk_hash_sk,
        COALESCE(dl.location_sk, -1) AS location_sk,
        COALESCE(di.item_sk, -1) AS item_sk,
        COALESCE(dv.vendor_sk, -1) AS vendor_sk, --vendor_sk based on vendor_number
        COALESCE(dd_doc.date_sk, -1) AS document_date_sk, --document_date_sk 
        COALESCE(dd_due.date_sk, -1) AS due_date_sk, --due date_sk
        ljtr.dataareaid AS dataareaid,
        ljtr.journalnum AS journal_number,
        ljtr.voucher AS voucher,
        ljtr.documentnum AS document_number,
        ljtr.invoice AS invoice_id,
        ljtr.amountcurcredit AS debit_amount,
        ljtr.amountcurdebit AS credit_amount,
        ljtr.currencycode AS currency,
        ljtr.defaultdimension AS defaultdimension,
        ljtr.documentdate AS document_date,
        ljtr.linenum AS line_number,
        ljtr.taxitemgroup AS tax_item_group,
        ljtr.due AS due_date,
        ljtr.payment AS payment_terms,
        ljtr.transdate AS transaction_date,
        ljt.createdby AS claim_created_by,
        ljt.createdon AS claim_created_on,
        ljt.modifiedby AS claim_modified_by,
        ljt.modifiedon AS claim_modified_on,
        ljt.journalname AS journal_name,
        ljt.posted AS is_posted,
        davc1.displayvalue AS display_value,
        davc1.mainaccountvalue AS main_account,
        davc1.costcentrevalue AS cost_centre,
        davc1.profitcentrevalue AS profit_centre,
        --davc1.statevalue AS state,
        davc1.pillarvalue AS pillar,
        davc1.departmentvalue AS department,
        davc2.displayvalue AS vendor_number,

        --, select * from PE_COOP_REF
        coop.journal_id AS journal_id,
        --coop.voucher AS voucher,
        coop.claim_number AS claim_number,
        coop.claim_status AS claim_status,
        coop.gst_amount AS gst_amount,
        coop.gross_amount AS gross_amount,
        coop.offset_account AS offset_account,
        coop.p_a_d_code AS p_a_d_code,
        coop.pad_description AS pad_description,
        to_date(coop.pad_date_record_created, 'yyyyMMdd') AS pad_date_record_created,
        to_date(coop.in_store_start_date, 'yyyyMMdd') AS in_store_start_date,
        to_date(coop.in_store_end_date, 'yyyyMMdd') AS in_store_end_date,
        coop.p_a_d_coop_amount AS p_a_d_coop_amount,
        coop.promotion_number AS promotion_number,
        coop.promo_plan_code AS promo_plan_code,
        coop.promo_plan_desc AS promo_plan_desc,
        coop.promo_plan_hdr_msg AS promo_plan_hdr_msg,
        --coop.vendor_number AS vendor_number,
        coop.vendor_name AS vendor_name,
        coop.national_state AS national_state,
        coop.allowance_type_code AS allowance_type_code,
        coop.allowance_type_desc AS allowance_type_desc,
        coop.deal_type_code AS deal_type_code,
        coop.deal_type_desc AS deal_type_desc,
        coop.customer_group AS customer_group,
        coop.customer_group_descr AS customer_group_descr,
        coop.division_number AS division_number,
        coop.branch_code AS branch_code,
        coop.state AS state,
        coop.item_no AS item_no,
        coop.item_description AS item_description,
        coop.billing_description AS billing_description,
        coop.calendar_year AS calendar_year,
        coop.week_number AS week_number,
        coop.category_manager_name AS category_manager_name,
        coop.category_manager_code AS category_manager_code,

        -- Platform Feilds --
        GREATEST(
            COALESCE(ljtr.sinkmodifiedon, TIMESTAMP('1900-01-01')),
            COALESCE(ljt.sinkmodifiedon, TIMESTAMP('1900-01-01'))
            )                                         AS sink_modified_on,
        CURRENT_TIMESTAMP()                           AS created_dt,
        CURRENT_TIMESTAMP()                           AS updated_dt,
        {{ var('platform_created_by_default')}}       AS created_by,
        {{ var('platform_created_by_default') }}      AS updated_by,
        {{ var('source_system_cd_d365') }}            AS source_system_cd,
        (COALESCE(ljtr.isdelete, false) 
        OR COALESCE(ljt.isdelete, false))            AS is_deleted
    FROM ledgerjournaltrans AS ljtr
    INNER JOIN ledgerjournaltable AS ljt 
        ON ljtr.dataareaid =  ljt.dataareaid
        AND ljtr.journalnum = ljt.journalnum
        AND ljt.journalname = 'VenInvCP'
    LEFT JOIN dimensionattributevaluecombination AS davc1 
        ON davc1.recid = ljtr.offsetledgerdimension
    LEFT JOIN dimensionattributevaluecombination AS davc2 
        ON davc2.recid = ljtr.ledgerdimension 
        AND ljtr.accounttype = 2
    LEFT JOIN src_pe_coop_ref AS coop 
        ON ljtr.journalnum = coop.journal_id
        AND ljtr.voucher = coop.voucher 
        AND ljtr.documentnum = coop.claim_number
     -- JOINS TO DIM TABLES --
        LEFT JOIN dim_location AS dl
        ON dl.branch_num = ( 
            CASE 
                WHEN LEN(coop.branch_code) >= 3 THEN coop.branch_code 
                WHEN LEN(coop.branch_code) = 2 THEN CONCAT('0', coop.branch_code)
                WHEN LEN(coop.branch_code) = 1 THEN CONCAT('00', coop.branch_code)
            END )
    LEFT JOIN dim_item AS di
        ON di.product_cd = coop.item_no
        AND di.brch_num = dl.branch_num
        AND di.source_system_cd IN (1, 20)
    LEFT JOIN dim_vendor AS dv
        ON dv.assigned_wh = dl.branch_num
        AND dv.supplier_cd = davc2.displayvalue
    LEFT JOIN dim_date AS dd_doc
        ON ljtr.documentdate = dd_doc.greg_date
    LEFT JOIN dim_date AS dd_due
        ON ljtr.due = dd_due.greg_date
)

SELECT * FROM final
WHERE sink_modified_on >= COALESCE((SELECT DATE_SUB(MAX(sink_modified_on), 1) FROM {{ this }}), '1900-01-01')