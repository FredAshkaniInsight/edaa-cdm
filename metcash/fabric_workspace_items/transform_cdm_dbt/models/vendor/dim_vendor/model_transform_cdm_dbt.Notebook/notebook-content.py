# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   }
# META }

# MARKDOWN ********************

# [comment]: # (Attach Default Lakehouse Markdown Cell)
# # 📌 Attach Default Lakehouse
# ❗**Note the code in the cell that follows is required to programatically attach the lakehouse and enable the running of spark.sql(). If this cell fails simply restart your session as this cell MUST be the first command executed on session start.**

# CELL ********************

# MAGIC %%configure
# MAGIC {
# MAGIC     "defaultLakehouse": {  
# MAGIC         "name": "lh_cdm_cmn",
# MAGIC     }
# MAGIC }

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# # 📦 Pip
# Pip installs reqired specifically for this template should occur here

# CELL ********************

# No pip installs needed for this notebook

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# # 🔗 Imports

# CELL ********************

from notebookutils import mssparkutils # type: ignore

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# # #️⃣ Functions

# CELL ********************

def pre_execute_notebook(notebook_file):

    try:
        mssparkutils.notebook.run(notebook_file, {{ notebook_timeout }})
        status = 'PreExecute Notebook Executed'
        error = None
    except Exception as e:
        status = 'No PreExecute Notebook Found'
        error = str(e)

    return status

def post_execute_notebook(notebook_file):

    try:
        mssparkutils.notebook.run(notebook_file, {{ notebook_timeout }})
        status = 'PostExecute Notebook Executed'
        error = None
    except Exception as e:
        status = 'No PostExecute Notebook Found'
        error = str(e)

    return status

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# # Pre-Execution Python Script

# MARKDOWN ********************

# # Declare and Execute Pre-Execution Notebook

# CELL ********************

#Read the context of the notebook
notebook_info = mssparkutils.runtime.context

# Extract the currentNotebookName from the dictionary
current_notebook_name = notebook_info.get("currentNotebookName")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Execute Pre-Execute Notebook
preexecute_notebook_name  = current_notebook_name+ ".preexecute"
pre_execute_notebook(preexecute_notebook_name)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# # Declare and Execute SQL Statements

# CELL ********************


sql = '''
        CREATE TABLE IF NOT EXISTS dim_vendor (
     vendor_sk bigint,
     dataarea_id string,
     supplier_cd string,
     supplier_nm string,
     supp_stat_cd string,
     internal_supp_ind string,
     contr_wh_supp_ind string,
     aaw_supp_ind string,
     main_address_line_1_txt string,
     main_address_suburb_txt string,
     main_address_post_code_txt string,
     ord_phone_num string,
     fax_num string,
     alternate_address_line_1_txt string,
     alternate_address_suburb_txt string,
     alternate_address_post_cd_txt string,
     parent_comp_nm string,
     ws_ind string,
     ret_ind string,
     supp_grade_nm string,
     supp_type_nm string,
     ds_meth_nm string,
     delete_dt timestamp,
     sa_cd string,
     sa_nm string,
     sa_main_address_line_1_txt string,
     sa_main_address_suburb_txt string,
     sa_main_address_post_code_txt string,
     sa_supp_stat_cd string,
     sa_auto_mkt_ind string,
     sa_fax_num string,
     sa_abn_num string,
     sa_tfr_brch_num decimal(10,0),
     sa_acct_phone_num string,
     sa_create_dt timestamp,
     sa_delete_dt timestamp,
     main_address_line_2_txt string,
     main_address_state_txt string,
     main_address_country_txt string,
     alternate_address_line_2_txt string,
     alternate_address_country_txt string,
     alternate_address_state_txt string,
     sa_main_address_line_2_txt string,
     sa_main_address_country_txt string,
     sa_main_address_state_txt string,
     supplier_status_effective_dt timestamp,
     supplier_conversion_cd string,
     mega_supplier_cd string,
     super_supplier_cd string,
     data_supplied_competitor_ind string,
     data_supplied_own_ind string,
     super_vendor_cd string,
     super_vendor_nm string,
     mn_comp_cd string,
     mn_comp_nm string,
     country_cd string,
     country_nm string,
     country_formal_nm string,
     comp_cd string,
     comp_nm string,
     bus_pillar_cd string,
     bus_pillar_nm string,
     pillar_state_cd string,
     pillar_state_nm string,
     pillar_state_num string,
     edi_cd string,
     edi_optn_ind string,
     outbnd_po_ind string,
     po_func_ack_ind string,
     inbnd_po_ack_ind string,
     adv_shp_ind string,
     inbnd_inv_ind string,
     etrade_ind string,
     expr_rcpt_ind string,
     royal_supp_ind string,
     cds_sup_reg_num string,
     buyer_num string,
     payment_days string,
     vend_account_grp_code string,
     purch_pool_id string,
     tax_group string,
     is_tax_exempt string,
     change_request_enabled bigint,
     abn string,
     credit_max decimal(38,6),
     currency string,
     delivery_term string,
     hold_status string,
     default_po_invent_location string,
     default_po_invent_site_id string,
     payment_day_id string,
     payment_method string,
     is_small_business bigint,
     vend_group_name string,
     vend_state_national bigint,
     vend_delete_status_change_dt timestamp,
     vend_distribution_method string,
     metpay_finance_tier bigint,
     compliance_pgm string,
     prom_claim_type bigint,
     credit_paym_term_id string,
     vend_private_label bigint,
     po_sub_mode string,
     default_backorder_setting bigint,
     default_item_cover_lead_time bigint,
     default_item_cover_wh string,
     po_email_addresses string,
     default_planned_order_type string,
     asn_reject_email string,
     asn_setting bigint,
     e_invoice_reject_email string,
     e_invoice_setting bigint,
     e_trade_setting bigint,
     express_receipt_setting bigint,
     fa_setting bigint,
     po_a_setting bigint,
     po_chng_sub_mode string,
     assigned_site string,
     assigned_wh string,
     vend_parent_company_id string,
     vend_legal_entity_name string,
     vend_legal_entity_abn string,
     vend_legal_entity_acn string,
     vend_legal_entity_type string,
     vend_parent_company bigint,
     vend_legal_entity_id string,
     orderer_name string,
     kpf_netting_active bigint,
     known_as string,
     name_alias string,
     case_deal_admin_fee decimal(38,6),
     remit_to_country string,
     remit_to_suburb string,
     remit_to_state string,
     remit_to_postcode string,
     remit_to_street string,
     broker_fax string,
     broker_phone string,
     remit_advise_method bigint,
     warehouse_email_address string,
     eff_start_dt timestamp,
     eff_end_dt timestamp,
     active_flag string,
     created_batch_no decimal(10,0),
     updated_batch_no decimal(10,0),
     created_dt timestamp,
     updated_dt timestamp,
     created_by string,
     updated_by string,
     source_system_cd int,
     upsert_flag decimal(10,0),
     vendor_hash_key string,
     change_hash_key string
 )'''

for s in sql.split(';\n'):
    spark.sql(s)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


sql = '''
    create or replace temporary view dim_vendor__dbt_tmp as
WITH merge_data AS (
    SELECT *
    FROM lh_cdm_cmn.dim_vendor_merge
),
existing_data AS (
    SELECT * 
    FROM lh_cdm_cmn.dim_vendor
    WHERE active_flag = 'Y'
),
records_to_update AS (
    SELECT 
        ex.*
    FROM existing_data ex
    INNER JOIN merge_data md
       ON ifnull(ex.supplier_cd, '') = ifnull(md.supplier_cd, '')
      AND ifnull(ex.dataarea_id, '') = ifnull(md.dataarea_id, '')
      AND ifnull(ex.pillar_state_cd, '') = ifnull(md.pillar_state_cd, '')
      AND ifnull(ex.bus_pillar_cd, '') = ifnull(md.bus_pillar_cd, '')
      AND ifnull(ex.assigned_wh, '') = ifnull(md.assigned_wh, '')
    WHERE md.action_type = 'UPDATE'
      AND (IFNULL(md.vendor_hash_key, '') <> IFNULL(ex.vendor_hash_key, '') 
                OR IFNULL(md.change_hash_key, '') <> IFNULL(ex.change_hash_key, '')
            ) 
       AND md.active_flag = ex.active_flag
),
records_to_insert AS (
    SELECT 
        md.*
    FROM merge_data md
    LEFT JOIN existing_data ex
       ON ifnull(ex.supplier_cd, '') = ifnull(md.supplier_cd, '')
      AND ifnull(ex.dataarea_id, '') = ifnull(md.dataarea_id, '')
      AND ifnull(ex.pillar_state_cd, '') = ifnull(md.pillar_state_cd, '')
      AND ifnull(ex.bus_pillar_cd, '') = ifnull(md.bus_pillar_cd, '')
      AND ifnull(ex.assigned_wh, '') = ifnull(md.assigned_wh, '')
    WHERE md.action_type IN ('INSERT','UPDATE')
      AND (ex.change_hash_key IS NULL OR IFNULL(ex.change_hash_key, '') <> IFNULL(md.change_hash_key, ''))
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
        CURRENT_TIMESTAMP() AS eff_end_dt,
        'N' AS active_flag,
        created_batch_no,
        updated_batch_no,
        created_dt,
        CURRENT_TIMESTAMP() AS updated_dt,
        created_by,
        updated_by,
        source_system_cd,
        upsert_flag,
        vendor_hash_key,
        change_hash_key
    FROM records_to_update
UNION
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
        '9999-12-31' AS eff_end_dt,
        'Y' AS active_flag,
        created_batch_no,
        updated_batch_no,
        created_dt,
        CURRENT_TIMESTAMP() AS updated_dt,
        created_by,
        updated_by,
        source_system_cd,
        upsert_flag,
        vendor_hash_key,
        change_hash_key
    FROM records_to_insert'''

for s in sql.split(';\n'):
    spark.sql(s)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


sql = '''
    -- back compat for old kwarg name
  merge into lh_cdm_cmn.dim_vendor as DBT_INTERNAL_DEST
      using dim_vendor__dbt_tmp as DBT_INTERNAL_SOURCE
      on 
                  DBT_INTERNAL_SOURCE.vendor_sk = DBT_INTERNAL_DEST.vendor_sk
               and 
                  DBT_INTERNAL_SOURCE.active_flag = DBT_INTERNAL_DEST.active_flag
      when matched then update set
         * 
      when not matched then insert *'''

for s in sql.split(';\n'):
    spark.sql(s)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# # 🛑 Execution Stop

# CELL ********************

# Execute Post-Execute Notebook
postexecute_notebook_name  = current_notebook_name + ".postexecute"
post_execute_notebook(postexecute_notebook_name)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

#Exit to prevent spark sql debug cell running 
mssparkutils.notebook.exit("value string")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# # SPARK SQL Cells for Debugging

# CELL ********************

# MAGIC %%sql
# MAGIC         CREATE TABLE IF NOT EXISTS dim_vendor (
# MAGIC      vendor_sk bigint,
# MAGIC      dataarea_id string,
# MAGIC      supplier_cd string,
# MAGIC      supplier_nm string,
# MAGIC      supp_stat_cd string,
# MAGIC      internal_supp_ind string,
# MAGIC      contr_wh_supp_ind string,
# MAGIC      aaw_supp_ind string,
# MAGIC      main_address_line_1_txt string,
# MAGIC      main_address_suburb_txt string,
# MAGIC      main_address_post_code_txt string,
# MAGIC      ord_phone_num string,
# MAGIC      fax_num string,
# MAGIC      alternate_address_line_1_txt string,
# MAGIC      alternate_address_suburb_txt string,
# MAGIC      alternate_address_post_cd_txt string,
# MAGIC      parent_comp_nm string,
# MAGIC      ws_ind string,
# MAGIC      ret_ind string,
# MAGIC      supp_grade_nm string,
# MAGIC      supp_type_nm string,
# MAGIC      ds_meth_nm string,
# MAGIC      delete_dt timestamp,
# MAGIC      sa_cd string,
# MAGIC      sa_nm string,
# MAGIC      sa_main_address_line_1_txt string,
# MAGIC      sa_main_address_suburb_txt string,
# MAGIC      sa_main_address_post_code_txt string,
# MAGIC      sa_supp_stat_cd string,
# MAGIC      sa_auto_mkt_ind string,
# MAGIC      sa_fax_num string,
# MAGIC      sa_abn_num string,
# MAGIC      sa_tfr_brch_num decimal(10,0),
# MAGIC      sa_acct_phone_num string,
# MAGIC      sa_create_dt timestamp,
# MAGIC      sa_delete_dt timestamp,
# MAGIC      main_address_line_2_txt string,
# MAGIC      main_address_state_txt string,
# MAGIC      main_address_country_txt string,
# MAGIC      alternate_address_line_2_txt string,
# MAGIC      alternate_address_country_txt string,
# MAGIC      alternate_address_state_txt string,
# MAGIC      sa_main_address_line_2_txt string,
# MAGIC      sa_main_address_country_txt string,
# MAGIC      sa_main_address_state_txt string,
# MAGIC      supplier_status_effective_dt timestamp,
# MAGIC      supplier_conversion_cd string,
# MAGIC      mega_supplier_cd string,
# MAGIC      super_supplier_cd string,
# MAGIC      data_supplied_competitor_ind string,
# MAGIC      data_supplied_own_ind string,
# MAGIC      super_vendor_cd string,
# MAGIC      super_vendor_nm string,
# MAGIC      mn_comp_cd string,
# MAGIC      mn_comp_nm string,
# MAGIC      country_cd string,
# MAGIC      country_nm string,
# MAGIC      country_formal_nm string,
# MAGIC      comp_cd string,
# MAGIC      comp_nm string,
# MAGIC      bus_pillar_cd string,
# MAGIC      bus_pillar_nm string,
# MAGIC      pillar_state_cd string,
# MAGIC      pillar_state_nm string,
# MAGIC      pillar_state_num string,
# MAGIC      edi_cd string,
# MAGIC      edi_optn_ind string,
# MAGIC      outbnd_po_ind string,
# MAGIC      po_func_ack_ind string,
# MAGIC      inbnd_po_ack_ind string,
# MAGIC      adv_shp_ind string,
# MAGIC      inbnd_inv_ind string,
# MAGIC      etrade_ind string,
# MAGIC      expr_rcpt_ind string,
# MAGIC      royal_supp_ind string,
# MAGIC      cds_sup_reg_num string,
# MAGIC      buyer_num string,
# MAGIC      payment_days string,
# MAGIC      vend_account_grp_code string,
# MAGIC      purch_pool_id string,
# MAGIC      tax_group string,
# MAGIC      is_tax_exempt string,
# MAGIC      change_request_enabled bigint,
# MAGIC      abn string,
# MAGIC      credit_max decimal(38,6),
# MAGIC      currency string,
# MAGIC      delivery_term string,
# MAGIC      hold_status string,
# MAGIC      default_po_invent_location string,
# MAGIC      default_po_invent_site_id string,
# MAGIC      payment_day_id string,
# MAGIC      payment_method string,
# MAGIC      is_small_business bigint,
# MAGIC      vend_group_name string,
# MAGIC      vend_state_national bigint,
# MAGIC      vend_delete_status_change_dt timestamp,
# MAGIC      vend_distribution_method string,
# MAGIC      metpay_finance_tier bigint,
# MAGIC      compliance_pgm string,
# MAGIC      prom_claim_type bigint,
# MAGIC      credit_paym_term_id string,
# MAGIC      vend_private_label bigint,
# MAGIC      po_sub_mode string,
# MAGIC      default_backorder_setting bigint,
# MAGIC      default_item_cover_lead_time bigint,
# MAGIC      default_item_cover_wh string,
# MAGIC      po_email_addresses string,
# MAGIC      default_planned_order_type string,
# MAGIC      asn_reject_email string,
# MAGIC      asn_setting bigint,
# MAGIC      e_invoice_reject_email string,
# MAGIC      e_invoice_setting bigint,
# MAGIC      e_trade_setting bigint,
# MAGIC      express_receipt_setting bigint,
# MAGIC      fa_setting bigint,
# MAGIC      po_a_setting bigint,
# MAGIC      po_chng_sub_mode string,
# MAGIC      assigned_site string,
# MAGIC      assigned_wh string,
# MAGIC      vend_parent_company_id string,
# MAGIC      vend_legal_entity_name string,
# MAGIC      vend_legal_entity_abn string,
# MAGIC      vend_legal_entity_acn string,
# MAGIC      vend_legal_entity_type string,
# MAGIC      vend_parent_company bigint,
# MAGIC      vend_legal_entity_id string,
# MAGIC      orderer_name string,
# MAGIC      kpf_netting_active bigint,
# MAGIC      known_as string,
# MAGIC      name_alias string,
# MAGIC      case_deal_admin_fee decimal(38,6),
# MAGIC      remit_to_country string,
# MAGIC      remit_to_suburb string,
# MAGIC      remit_to_state string,
# MAGIC      remit_to_postcode string,
# MAGIC      remit_to_street string,
# MAGIC      broker_fax string,
# MAGIC      broker_phone string,
# MAGIC      remit_advise_method bigint,
# MAGIC      warehouse_email_address string,
# MAGIC      eff_start_dt timestamp,
# MAGIC      eff_end_dt timestamp,
# MAGIC      active_flag string,
# MAGIC      created_batch_no decimal(10,0),
# MAGIC      updated_batch_no decimal(10,0),
# MAGIC      created_dt timestamp,
# MAGIC      updated_dt timestamp,
# MAGIC      created_by string,
# MAGIC      updated_by string,
# MAGIC      source_system_cd int,
# MAGIC      upsert_flag decimal(10,0),
# MAGIC      vendor_hash_key string,
# MAGIC      change_hash_key string
# MAGIC  )

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC     create or replace temporary view dim_vendor__dbt_tmp as
# MAGIC WITH merge_data AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_cdm_cmn.dim_vendor_merge
# MAGIC ),
# MAGIC existing_data AS (
# MAGIC     SELECT * 
# MAGIC     FROM lh_cdm_cmn.dim_vendor
# MAGIC     WHERE active_flag = 'Y'
# MAGIC ),
# MAGIC records_to_update AS (
# MAGIC     SELECT 
# MAGIC         ex.*
# MAGIC     FROM existing_data ex
# MAGIC     INNER JOIN merge_data md
# MAGIC        ON ifnull(ex.supplier_cd, '') = ifnull(md.supplier_cd, '')
# MAGIC       AND ifnull(ex.dataarea_id, '') = ifnull(md.dataarea_id, '')
# MAGIC       AND ifnull(ex.pillar_state_cd, '') = ifnull(md.pillar_state_cd, '')
# MAGIC       AND ifnull(ex.bus_pillar_cd, '') = ifnull(md.bus_pillar_cd, '')
# MAGIC       AND ifnull(ex.assigned_wh, '') = ifnull(md.assigned_wh, '')
# MAGIC     WHERE md.action_type = 'UPDATE'
# MAGIC       AND (IFNULL(md.vendor_hash_key, '') <> IFNULL(ex.vendor_hash_key, '') 
# MAGIC                 OR IFNULL(md.change_hash_key, '') <> IFNULL(ex.change_hash_key, '')
# MAGIC             ) 
# MAGIC        AND md.active_flag = ex.active_flag
# MAGIC ),
# MAGIC records_to_insert AS (
# MAGIC     SELECT 
# MAGIC         md.*
# MAGIC     FROM merge_data md
# MAGIC     LEFT JOIN existing_data ex
# MAGIC        ON ifnull(ex.supplier_cd, '') = ifnull(md.supplier_cd, '')
# MAGIC       AND ifnull(ex.dataarea_id, '') = ifnull(md.dataarea_id, '')
# MAGIC       AND ifnull(ex.pillar_state_cd, '') = ifnull(md.pillar_state_cd, '')
# MAGIC       AND ifnull(ex.bus_pillar_cd, '') = ifnull(md.bus_pillar_cd, '')
# MAGIC       AND ifnull(ex.assigned_wh, '') = ifnull(md.assigned_wh, '')
# MAGIC     WHERE md.action_type IN ('INSERT','UPDATE')
# MAGIC       AND (ex.change_hash_key IS NULL OR IFNULL(ex.change_hash_key, '') <> IFNULL(md.change_hash_key, ''))
# MAGIC )
# MAGIC SELECT vendor_sk,
# MAGIC         dataarea_id,
# MAGIC         supplier_cd,
# MAGIC         supplier_nm,
# MAGIC         supp_stat_cd,
# MAGIC         internal_supp_ind,
# MAGIC         contr_wh_supp_ind,
# MAGIC         aaw_supp_ind,
# MAGIC         main_address_line_1_txt,
# MAGIC         main_address_suburb_txt,
# MAGIC         main_address_post_code_txt,
# MAGIC         ord_phone_num,
# MAGIC         fax_num,
# MAGIC         alternate_address_line_1_txt,
# MAGIC         alternate_address_suburb_txt,
# MAGIC         alternate_address_post_cd_txt,
# MAGIC         parent_comp_nm,
# MAGIC         ws_ind,
# MAGIC         ret_ind,
# MAGIC         supp_grade_nm,
# MAGIC         supp_type_nm,
# MAGIC         ds_meth_nm,
# MAGIC         delete_dt,
# MAGIC         sa_cd,
# MAGIC         sa_nm,
# MAGIC         sa_main_address_line_1_txt,
# MAGIC         sa_main_address_suburb_txt,
# MAGIC         sa_main_address_post_code_txt,
# MAGIC         sa_supp_stat_cd,
# MAGIC         sa_auto_mkt_ind,
# MAGIC         sa_fax_num,
# MAGIC         sa_abn_num,
# MAGIC         sa_tfr_brch_num,
# MAGIC         sa_acct_phone_num,
# MAGIC         sa_create_dt,
# MAGIC         sa_delete_dt,
# MAGIC         main_address_line_2_txt,
# MAGIC         main_address_state_txt,
# MAGIC         main_address_country_txt,
# MAGIC         alternate_address_line_2_txt,
# MAGIC         alternate_address_country_txt,
# MAGIC         alternate_address_state_txt,
# MAGIC         sa_main_address_line_2_txt,
# MAGIC         sa_main_address_country_txt,
# MAGIC         sa_main_address_state_txt,
# MAGIC         supplier_status_effective_dt,
# MAGIC         supplier_conversion_cd,
# MAGIC         mega_supplier_cd,
# MAGIC         super_supplier_cd,
# MAGIC         data_supplied_competitor_ind,
# MAGIC         data_supplied_own_ind,
# MAGIC         super_vendor_cd,
# MAGIC         super_vendor_nm,
# MAGIC         mn_comp_cd,
# MAGIC         mn_comp_nm,
# MAGIC         country_cd,
# MAGIC         country_nm,
# MAGIC         country_formal_nm,
# MAGIC         comp_cd,
# MAGIC         comp_nm,
# MAGIC         bus_pillar_cd,
# MAGIC         bus_pillar_nm,
# MAGIC         pillar_state_cd,
# MAGIC         pillar_state_nm,
# MAGIC         pillar_state_num,
# MAGIC         edi_cd,
# MAGIC         edi_optn_ind,
# MAGIC         outbnd_po_ind,
# MAGIC         po_func_ack_ind,
# MAGIC         inbnd_po_ack_ind,
# MAGIC         adv_shp_ind,
# MAGIC         inbnd_inv_ind,
# MAGIC         etrade_ind,
# MAGIC         expr_rcpt_ind,
# MAGIC         royal_supp_ind,
# MAGIC         cds_sup_reg_num,
# MAGIC         buyer_num,
# MAGIC         payment_days,
# MAGIC         vend_account_grp_code,
# MAGIC         purch_pool_id,
# MAGIC         tax_group,
# MAGIC         is_tax_exempt,
# MAGIC         change_request_enabled,
# MAGIC         abn,
# MAGIC         credit_max,
# MAGIC         currency,
# MAGIC         delivery_term,
# MAGIC         hold_status,
# MAGIC         default_po_invent_location,
# MAGIC         default_po_invent_site_id,
# MAGIC         payment_day_id,
# MAGIC         payment_method,
# MAGIC         is_small_business,
# MAGIC         vend_group_name,
# MAGIC         vend_state_national,
# MAGIC         vend_delete_status_change_dt,
# MAGIC         vend_distribution_method,
# MAGIC         metpay_finance_tier,
# MAGIC         compliance_pgm,
# MAGIC         prom_claim_type,
# MAGIC         credit_paym_term_id,
# MAGIC         vend_private_label,
# MAGIC         po_sub_mode,
# MAGIC         default_backorder_setting,
# MAGIC         default_item_cover_lead_time,
# MAGIC         default_item_cover_wh,
# MAGIC         po_email_addresses,
# MAGIC         default_planned_order_type,
# MAGIC         asn_reject_email,
# MAGIC         asn_setting,
# MAGIC         e_invoice_reject_email,
# MAGIC         e_invoice_setting,
# MAGIC         e_trade_setting,
# MAGIC         express_receipt_setting,
# MAGIC         fa_setting,
# MAGIC         po_a_setting,
# MAGIC         po_chng_sub_mode,
# MAGIC         assigned_site,
# MAGIC         assigned_wh,
# MAGIC         vend_parent_company_id,
# MAGIC         vend_legal_entity_name,
# MAGIC         vend_legal_entity_abn,
# MAGIC         vend_legal_entity_acn,
# MAGIC         vend_legal_entity_type,
# MAGIC         vend_parent_company,
# MAGIC         vend_legal_entity_id,
# MAGIC         orderer_name,
# MAGIC         kpf_netting_active,
# MAGIC         known_as,
# MAGIC         name_alias,
# MAGIC         case_deal_admin_fee,
# MAGIC         remit_to_country,
# MAGIC         remit_to_suburb,
# MAGIC         remit_to_state,
# MAGIC         remit_to_postcode,
# MAGIC         remit_to_street,
# MAGIC         broker_fax,
# MAGIC         broker_phone,
# MAGIC         remit_advise_method,
# MAGIC         warehouse_email_address,
# MAGIC         eff_start_dt,
# MAGIC         CURRENT_TIMESTAMP() AS eff_end_dt,
# MAGIC         'N' AS active_flag,
# MAGIC         created_batch_no,
# MAGIC         updated_batch_no,
# MAGIC         created_dt,
# MAGIC         CURRENT_TIMESTAMP() AS updated_dt,
# MAGIC         created_by,
# MAGIC         updated_by,
# MAGIC         source_system_cd,
# MAGIC         upsert_flag,
# MAGIC         vendor_hash_key,
# MAGIC         change_hash_key
# MAGIC     FROM records_to_update
# MAGIC UNION
# MAGIC SELECT vendor_sk,
# MAGIC         dataarea_id,
# MAGIC         supplier_cd,
# MAGIC         supplier_nm,
# MAGIC         supp_stat_cd,
# MAGIC         internal_supp_ind,
# MAGIC         contr_wh_supp_ind,
# MAGIC         aaw_supp_ind,
# MAGIC         main_address_line_1_txt,
# MAGIC         main_address_suburb_txt,
# MAGIC         main_address_post_code_txt,
# MAGIC         ord_phone_num,
# MAGIC         fax_num,
# MAGIC         alternate_address_line_1_txt,
# MAGIC         alternate_address_suburb_txt,
# MAGIC         alternate_address_post_cd_txt,
# MAGIC         parent_comp_nm,
# MAGIC         ws_ind,
# MAGIC         ret_ind,
# MAGIC         supp_grade_nm,
# MAGIC         supp_type_nm,
# MAGIC         ds_meth_nm,
# MAGIC         delete_dt,
# MAGIC         sa_cd,
# MAGIC         sa_nm,
# MAGIC         sa_main_address_line_1_txt,
# MAGIC         sa_main_address_suburb_txt,
# MAGIC         sa_main_address_post_code_txt,
# MAGIC         sa_supp_stat_cd,
# MAGIC         sa_auto_mkt_ind,
# MAGIC         sa_fax_num,
# MAGIC         sa_abn_num,
# MAGIC         sa_tfr_brch_num,
# MAGIC         sa_acct_phone_num,
# MAGIC         sa_create_dt,
# MAGIC         sa_delete_dt,
# MAGIC         main_address_line_2_txt,
# MAGIC         main_address_state_txt,
# MAGIC         main_address_country_txt,
# MAGIC         alternate_address_line_2_txt,
# MAGIC         alternate_address_country_txt,
# MAGIC         alternate_address_state_txt,
# MAGIC         sa_main_address_line_2_txt,
# MAGIC         sa_main_address_country_txt,
# MAGIC         sa_main_address_state_txt,
# MAGIC         supplier_status_effective_dt,
# MAGIC         supplier_conversion_cd,
# MAGIC         mega_supplier_cd,
# MAGIC         super_supplier_cd,
# MAGIC         data_supplied_competitor_ind,
# MAGIC         data_supplied_own_ind,
# MAGIC         super_vendor_cd,
# MAGIC         super_vendor_nm,
# MAGIC         mn_comp_cd,
# MAGIC         mn_comp_nm,
# MAGIC         country_cd,
# MAGIC         country_nm,
# MAGIC         country_formal_nm,
# MAGIC         comp_cd,
# MAGIC         comp_nm,
# MAGIC         bus_pillar_cd,
# MAGIC         bus_pillar_nm,
# MAGIC         pillar_state_cd,
# MAGIC         pillar_state_nm,
# MAGIC         pillar_state_num,
# MAGIC         edi_cd,
# MAGIC         edi_optn_ind,
# MAGIC         outbnd_po_ind,
# MAGIC         po_func_ack_ind,
# MAGIC         inbnd_po_ack_ind,
# MAGIC         adv_shp_ind,
# MAGIC         inbnd_inv_ind,
# MAGIC         etrade_ind,
# MAGIC         expr_rcpt_ind,
# MAGIC         royal_supp_ind,
# MAGIC         cds_sup_reg_num,
# MAGIC         buyer_num,
# MAGIC         payment_days,
# MAGIC         vend_account_grp_code,
# MAGIC         purch_pool_id,
# MAGIC         tax_group,
# MAGIC         is_tax_exempt,
# MAGIC         change_request_enabled,
# MAGIC         abn,
# MAGIC         credit_max,
# MAGIC         currency,
# MAGIC         delivery_term,
# MAGIC         hold_status,
# MAGIC         default_po_invent_location,
# MAGIC         default_po_invent_site_id,
# MAGIC         payment_day_id,
# MAGIC         payment_method,
# MAGIC         is_small_business,
# MAGIC         vend_group_name,
# MAGIC         vend_state_national,
# MAGIC         vend_delete_status_change_dt,
# MAGIC         vend_distribution_method,
# MAGIC         metpay_finance_tier,
# MAGIC         compliance_pgm,
# MAGIC         prom_claim_type,
# MAGIC         credit_paym_term_id,
# MAGIC         vend_private_label,
# MAGIC         po_sub_mode,
# MAGIC         default_backorder_setting,
# MAGIC         default_item_cover_lead_time,
# MAGIC         default_item_cover_wh,
# MAGIC         po_email_addresses,
# MAGIC         default_planned_order_type,
# MAGIC         asn_reject_email,
# MAGIC         asn_setting,
# MAGIC         e_invoice_reject_email,
# MAGIC         e_invoice_setting,
# MAGIC         e_trade_setting,
# MAGIC         express_receipt_setting,
# MAGIC         fa_setting,
# MAGIC         po_a_setting,
# MAGIC         po_chng_sub_mode,
# MAGIC         assigned_site,
# MAGIC         assigned_wh,
# MAGIC         vend_parent_company_id,
# MAGIC         vend_legal_entity_name,
# MAGIC         vend_legal_entity_abn,
# MAGIC         vend_legal_entity_acn,
# MAGIC         vend_legal_entity_type,
# MAGIC         vend_parent_company,
# MAGIC         vend_legal_entity_id,
# MAGIC         orderer_name,
# MAGIC         kpf_netting_active,
# MAGIC         known_as,
# MAGIC         name_alias,
# MAGIC         case_deal_admin_fee,
# MAGIC         remit_to_country,
# MAGIC         remit_to_suburb,
# MAGIC         remit_to_state,
# MAGIC         remit_to_postcode,
# MAGIC         remit_to_street,
# MAGIC         broker_fax,
# MAGIC         broker_phone,
# MAGIC         remit_advise_method,
# MAGIC         warehouse_email_address,
# MAGIC         eff_start_dt,
# MAGIC         '9999-12-31' AS eff_end_dt,
# MAGIC         'Y' AS active_flag,
# MAGIC         created_batch_no,
# MAGIC         updated_batch_no,
# MAGIC         created_dt,
# MAGIC         CURRENT_TIMESTAMP() AS updated_dt,
# MAGIC         created_by,
# MAGIC         updated_by,
# MAGIC         source_system_cd,
# MAGIC         upsert_flag,
# MAGIC         vendor_hash_key,
# MAGIC         change_hash_key
# MAGIC     FROM records_to_insert

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC     -- back compat for old kwarg name
# MAGIC   merge into lh_cdm_cmn.dim_vendor as DBT_INTERNAL_DEST
# MAGIC       using dim_vendor__dbt_tmp as DBT_INTERNAL_SOURCE
# MAGIC       on 
# MAGIC                   DBT_INTERNAL_SOURCE.vendor_sk = DBT_INTERNAL_DEST.vendor_sk
# MAGIC                and 
# MAGIC                   DBT_INTERNAL_SOURCE.active_flag = DBT_INTERNAL_DEST.active_flag
# MAGIC       when matched then update set
# MAGIC          * 
# MAGIC       when not matched then insert *

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }
