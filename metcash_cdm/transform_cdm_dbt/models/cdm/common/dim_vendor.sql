{{
    config(
        materialized = 'incremental',
        incremental_strategy = 'merge',
        unique_key = ['vendor_sk',
                    'supplier_cd', 
                    'dataarea_id', 
                    'pillar_state_cd', 
                    'bus_pillar_cd', 
                    'assigned_site', 
                    'assigned_wh',
                    'vendor_hash_key',
                    'active_flag'],
        incremental_predicates = ["DBT_INTERNAL_DEST.active_flag = 'Y'"],
    )
}}
WITH fabric_seq_start
AS (
    SELECT 2000000000 AS FABRICSEQSTART
),
    -- Get the current max ID from the target table
current_max_id
AS (
    SELECT COALESCE(MAX(VENDOR_SK), 0) AS CurrentMaxId FROM {{ this }}
),
new_max_id
AS (
    SELECT CASE 
            WHEN c.CurrentMaxId < f.FABRICSEQSTART
                THEN f.FABRICSEQSTART
            ELSE c.CurrentMaxId
            END AS NewMaxId
    FROM current_max_id c
    CROSS JOIN fabric_seq_start f
),

incoming_data 
AS (
    SELECT *
    FROM {{ ref('dim_vendor_base') }}
),

existing_data AS (
    SELECT * FROM {{ this }}
)

SELECT
    ROW_NUMBER() OVER ( ORDER BY (SELECT NULL)) + (SELECT NewMaxId FROM new_max_id) AS vendor_sk,
    id.dataarea_id,
    id.supplier_cd,
    id.supplier_nm,
    id.supp_stat_cd,
    id.internal_supp_ind,
    id.contr_wh_supp_ind,
    id.aaw_supp_ind,
    id.main_address_line_1_txt,
    id.main_address_suburb_txt,
    id.main_address_post_code_txt,
    id.ord_phone_num,
    id.fax_num,
    id.alternate_address_line_1_txt,
    id.alternate_address_suburb_txt,
    id.alternate_address_post_cd_txt,
    id.parent_comp_nm,
    id.ws_ind,
    id.ret_ind,
    id.supp_grade_nm,
    id.supp_type_nm,
    id.ds_meth_nm,
    id.delete_dt,
    id.sa_cd,
    id.sa_nm,
    id.sa_main_address_line_1_txt,
    id.sa_main_address_suburb_txt,
    id.sa_main_address_post_code_txt,
    id.sa_supp_stat_cd,
    id.sa_auto_mkt_ind,
    id.sa_fax_num,
    id.sa_abn_num,
    id.sa_tfr_brch_num,
    id.sa_acct_phone_num,
    id.sa_create_dt,
    id.sa_delete_dt,
    id.main_address_line_2_txt,
    id.main_address_state_txt,
    id.main_address_country_txt,
    id.alternate_address_line_2_txt,
    id.alternate_address_country_txt,
    id.alternate_address_state_txt,
    id.sa_main_address_line_2_txt,
    id.sa_main_address_country_txt,
    id.sa_main_address_state_txt,
    id.supplier_status_effective_dt,
    id.supplier_conversion_cd,
    id.mega_supplier_cd,
    id.super_supplier_cd,
    id.data_supplied_competitor_ind,
    id.data_supplied_own_ind,
    id.super_vendor_cd,
    id.super_vendor_nm,
    id.mn_comp_cd,
    id.mn_comp_nm,
    id.country_cd,
    id.country_nm,
    id.country_formal_nm,
    id.comp_cd,
    id.comp_nm,
    id.bus_pillar_cd,
    id.bus_pillar_nm,
    id.pillar_state_cd,
    id.pillar_state_nm,
    id.pillar_state_num,
    id.edi_cd,
    id.edi_optn_ind,
    id.outbnd_po_ind,
    id.po_func_ack_ind,
    id.inbnd_po_ack_ind,
    id.adv_shp_ind,
    id.inbnd_inv_ind,
    id.etrade_ind,
    id.expr_rcpt_ind,
    id.royal_supp_ind,
    id.cds_sup_reg_num,
    id.buyer_num,
    id.payment_days,
    id.vend_account_grp_code,
    id.purch_pool_id,
    id.tax_group,
    id.is_tax_exempt,
    id.change_request_enabled,
    id.abn,
    id.credit_max,
    id.currency,
    id.delivery_term,
    id.hold_status,
    id.default_po_invent_location,
    id.default_po_invent_site_id,
    id.payment_day_id,
    id.payment_method,
    id.is_small_business,
    id.vend_group_name,
    id.vend_state_national,
    id.vend_delete_status_change_dt,
    id.vend_distribution_method,
    id.metpay_finance_tier,
    id.compliance_pgm,
    id.prom_claim_type,
    id.credit_paym_term_id,
    id.vend_private_label,
    id.po_sub_mode,
    id.default_backorder_setting,
    id.default_item_cover_lead_time,
    id.default_item_cover_wh,
    id.po_email_addresses,
    id.default_planned_order_type,
    id.asn_reject_email,
    id.asn_setting,
    id.e_invoice_reject_email,
    id.e_invoice_setting,
    id.e_trade_setting,
    id.express_receipt_setting,
    id.fa_setting,
    id.po_a_setting,
    id.po_chng_sub_mode,
    id.assigned_site,
    id.assigned_wh,
    id.vend_parent_company_id,
    id.vend_legal_entity_name,
    id.vend_legal_entity_abn,
    id.vend_legal_entity_acn,
    id.vend_legal_entity_type,
    id.vend_parent_company,
    id.vend_legal_entity_id,
    id.orderer_name,
    id.kpf_netting_active,
    id.known_as,
    id.name_alias,
    id.case_deal_admin_fee,
    id.remit_to_country,
    id.remit_to_suburb,
    id.remit_to_state,
    id.remit_to_postcode,
    id.remit_to_street,
    id.broker_fax,
    id.broker_phone,
    id.remit_advise_method,
    id.warehouse_email_address,
    id.vendor_hash_key,
    id.eff_start_dt,
    id.eff_end_dt,
    id.active_flag,
    id.created_batch_no,
    id.updated_batch_no,
    CURRENT_TIMESTAMP() created_dt, -- replaced created_dt with CURRENT_TIMESTAMP(); action_type removed from base table.
    CURRENT_TIMESTAMP() updated_dt,
    id.created_by,
    id.updated_by,
    id.source_system_cd,
    id.upsert_flag
FROM incoming_data AS id
LEFT JOIN existing_data AS ed
    -- ON ed.vendor_sk = id.vendor_sk
    -- AND ed.vendor_sk = id.vendor_sk    AND -- removing vendor_sk from join condition; Incoming_data doesnt have vendor_sk.
    ed.supplier_cd = id.supplier_cd
    AND ed.dataarea_id = id.dataarea_id
    AND ed.pillar_state_cd = id.pillar_state_cd
    AND ed.bus_pillar_cd = id.bus_pillar_cd
    AND ed.assigned_site = id.assigned_site
    AND ed.assigned_wh = id.assigned_wh
    AND ed.vendor_hash_key = id.vendor_hash_key
    AND ed.active_flag = id.active_flag
--WHERE id.action_type <> 'NOCHANGE'        -- removing action type filter as action type is removed from base table. 
    --comment to stop syntax error