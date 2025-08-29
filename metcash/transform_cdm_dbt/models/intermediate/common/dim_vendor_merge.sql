{{
    config(
        materialized = 'incremental',
        incremental_strategy = 'merge',
        unique_key = ['supplier_cd', 'bus_pillar_cd', 'pillar_state_cd', 'vendor_hash_key', 'change_hash_key'],
    )
}}

WITH incoming_data AS (
    SELECT * FROM {{ ref('dim_vendor_base') }} WHERE  rn = 1
),

existing_data AS (
    SELECT * 
    FROM {{ this }}
),

scd_comparison AS (
    SELECT 
        inc.*,
        CASE 
            WHEN ex.supplier_cd IS NULL THEN 'INSERT'
            WHEN (
                IFNULL(inc.vendor_hash_key, '') <> IFNULL(ex.vendor_hash_key, '') 
                OR IFNULL(inc.change_hash_key, '') <> IFNULL(ex.change_hash_key, '')
            ) THEN 'UPDATE'
            ELSE 'NOCHANGE'
        END AS action_type
    FROM incoming_data inc
    LEFT JOIN existing_data ex
        ON IFNULL(inc.supplier_cd, '') = IFNULL(ex.supplier_cd, '')
        AND IFNULL(inc.dataarea_id, '') = IFNULL(ex.dataarea_id, '')
        AND IFNULL(inc.pillar_state_cd, '') = IFNULL(ex.pillar_state_cd, '')
        AND IFNULL(inc.bus_pillar_cd, '') = IFNULL(ex.bus_pillar_cd, '')
        AND IFNULL(inc.assigned_wh, '') = IFNULL(ex.assigned_wh, '')
        AND inc.active_flag = ex.active_flag
        AND inc.active_flag = 'Y'
)

SELECT vendor_sk,
    dataarea_id,
    supplier_cd,
    supplier_nm,
    supp_stat_cd,
    internal_supp_ind,
    contr_wh_supp_ind,
    aaw_supp_ind,
    main_address_line_1_txt,
    main_address_suburb_txt,
    main_address_post_code_txt,
    ord_phone_num,
    fax_num,
    alternate_address_line_1_txt,
    alternate_address_suburb_txt,
    alternate_address_post_cd_txt,
    parent_comp_nm,
    ws_ind,
    ret_ind,
    supp_grade_nm,
    supp_type_nm,
    ds_meth_nm,
    delete_dt,
    sa_cd,
    sa_nm,
    sa_main_address_line_1_txt,
    sa_main_address_suburb_txt,
    sa_main_address_post_code_txt,
    sa_supp_stat_cd,
    sa_auto_mkt_ind,
    sa_fax_num,
    sa_abn_num,
    sa_tfr_brch_num,
    sa_acct_phone_num,
    sa_create_dt,
    sa_delete_dt,
    main_address_line_2_txt,
    main_address_state_txt,
    main_address_country_txt,
    alternate_address_line_2_txt,
    alternate_address_country_txt,
    alternate_address_state_txt,
    sa_main_address_line_2_txt,
    sa_main_address_country_txt,
    sa_main_address_state_txt,
    supplier_status_effective_dt,
    supplier_conversion_cd,
    mega_supplier_cd,
    super_supplier_cd,
    data_supplied_competitor_ind,
    data_supplied_own_ind,
    super_vendor_cd,
    super_vendor_nm,
    mn_comp_cd,
    mn_comp_nm,
    country_cd,
    country_nm,
    country_formal_nm,
    comp_cd,
    comp_nm,
    bus_pillar_cd,
    bus_pillar_nm,
    pillar_state_cd,
    pillar_state_nm,
    pillar_state_num,
    edi_cd,
    edi_optn_ind,
    outbnd_po_ind,
    po_func_ack_ind,
    inbnd_po_ack_ind,
    adv_shp_ind,
    inbnd_inv_ind,
    etrade_ind,
    expr_rcpt_ind,
    royal_supp_ind,
    cds_sup_reg_num,
    buyer_num,
    payment_days,
    vend_account_grp_code,
    purch_pool_id,
    tax_group,
    is_tax_exempt,
    change_request_enabled,
    abn,
    credit_max,
    currency,
    delivery_term,
    hold_status,
    default_po_invent_location,
    default_po_invent_site_id,
    payment_day_id,
    payment_method,
    is_small_business,
    vend_group_name,
    vend_state_national,
    vend_delete_status_change_dt,
    vend_distribution_method,
    metpay_finance_tier,
    compliance_pgm,
    prom_claim_type,
    credit_paym_term_id,
    vend_private_label,
    po_sub_mode,
    default_backorder_setting,
    default_item_cover_lead_time,
    default_item_cover_wh,
    po_email_addresses,
    default_planned_order_type,
    asn_reject_email,
    asn_setting,
    e_invoice_reject_email,
    e_invoice_setting,
    e_trade_setting,
    express_receipt_setting,
    fa_setting,
    po_a_setting,
    po_chng_sub_mode,
    assigned_site,
    assigned_wh,
    vend_parent_company_id,
    vend_legal_entity_name,
    vend_legal_entity_abn,
    vend_legal_entity_acn,
    vend_legal_entity_type,
    vend_parent_company,
    vend_legal_entity_id,
    orderer_name,
    kpf_netting_active,
    known_as,
    name_alias,
    case_deal_admin_fee,
    remit_to_country,
    remit_to_suburb,
    remit_to_state,
    remit_to_postcode,
    remit_to_street,
    broker_fax,
    broker_phone,
    remit_advise_method,
    warehouse_email_address,
    eff_start_dt,
    eff_end_dt,
    active_flag,
    created_batch_no,
    updated_batch_no,
    created_dt,
    updated_dt,
    created_by,
    updated_by,
    source_system_cd,
    upsert_flag,
    vendor_hash_key,
    change_hash_key,
    action_type
FROM scd_comparison
WHERE action_type IN ('INSERT', 'UPDATE')
  AND vendor_sk <> '-1'
  AND supplier_cd IS NOT NULL 

