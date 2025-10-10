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
CREATE TABLE IF NOT EXISTS lh_cdm_cmn.dim_vendor (
          vendor_sk BIGINT,
          dataarea_id STRING,
          supplier_cd STRING,
          supplier_nm STRING,
          supp_stat_cd STRING,
          internal_supp_ind STRING,
          contr_wh_supp_ind STRING,
          aaw_supp_ind STRING,
          main_address_line_1_txt STRING,
          main_address_suburb_txt STRING,
          main_address_post_code_txt STRING,
          ord_phone_num STRING,
          fax_num STRING,
          alternate_address_line_1_txt STRING,
          alternate_address_suburb_txt STRING,
          alternate_address_post_cd_txt STRING,
          parent_comp_nm STRING,
          ws_ind STRING,
          ret_ind STRING,
          supp_grade_nm STRING,
          supp_type_nm STRING,
          ds_meth_nm STRING,
          delete_dt TIMESTAMP,
          sa_cd STRING,
          sa_nm STRING,
          sa_main_address_line_1_txt STRING,
          sa_main_address_suburb_txt STRING,
          sa_main_address_post_code_txt STRING,
          sa_supp_stat_cd STRING,
          sa_auto_mkt_ind STRING,
          sa_fax_num STRING,
          sa_abn_num STRING,
          sa_tfr_brch_num DECIMAL(10,0),
          sa_acct_phone_num STRING,
          sa_create_dt TIMESTAMP,
          sa_delete_dt TIMESTAMP,
          main_address_line_2_txt STRING,
          main_address_state_txt STRING,
          main_address_country_txt STRING,
          alternate_address_line_2_txt STRING,
          alternate_address_country_txt STRING,
          alternate_address_state_txt STRING,
          sa_main_address_line_2_txt STRING,
          sa_main_address_country_txt STRING,
          sa_main_address_state_txt STRING,
          supplier_status_effective_dt TIMESTAMP,
          supplier_conversion_cd STRING,
          mega_supplier_cd STRING,
          super_supplier_cd STRING,
          data_supplied_competitor_ind STRING,
          data_supplied_own_ind STRING,
          super_vendor_cd STRING,
          super_vendor_nm STRING,
          mn_comp_cd STRING,
          mn_comp_nm STRING,
          country_cd STRING,
          country_nm STRING,
          country_formal_nm STRING,
          comp_cd STRING,
          comp_nm STRING,
          bus_pillar_cd STRING,
          bus_pillar_nm STRING,
          pillar_state_cd STRING,
          pillar_state_nm STRING,
          pillar_state_num STRING,
          edi_cd STRING,
          edi_optn_ind STRING,
          outbnd_po_ind STRING,
          po_func_ack_ind STRING,
          inbnd_po_ack_ind STRING,
          adv_shp_ind STRING,
          inbnd_inv_ind STRING,
          etrade_ind STRING,
          expr_rcpt_ind STRING,
          royal_supp_ind STRING,
          cds_sup_reg_num STRING,
          buyer_num STRING,
          payment_days STRING,
          vend_account_grp_code STRING,
          purch_pool_id STRING,
          tax_group STRING,
          is_tax_exempt STRING,
          change_request_enabled BIGINT,
          abn STRING,
          credit_max DECIMAL(38,6),
          currency STRING,
          delivery_term STRING,
          hold_status STRING,
          default_po_invent_location STRING,
          default_po_invent_site_id STRING,
          payment_day_id STRING,
          payment_method STRING,
          is_small_business BIGINT,
          vend_group_name STRING,
          vend_state_national BIGINT,
          vend_delete_status_change_dt TIMESTAMP,
          vend_distribution_method STRING,
          metpay_finance_tier BIGINT,
          compliance_pgm STRING,
          prom_claim_type BIGINT,
          credit_paym_term_id STRING,
          vend_private_label BIGINT,
          po_sub_mode STRING,
          default_backorder_setting BIGINT,
          default_item_cover_lead_time BIGINT,
          default_item_cover_wh STRING,
          po_email_addresses STRING,
          default_planned_order_type STRING,
          asn_reject_email STRING,
          asn_setting BIGINT,
          e_invoice_reject_email STRING,
          e_invoice_setting BIGINT,
          e_trade_setting BIGINT,
          express_receipt_setting BIGINT,
          fa_setting BIGINT,
          po_a_setting BIGINT,
          po_chng_sub_mode STRING,
          assigned_site STRING,
          assigned_wh STRING,
          vend_parent_company_id STRING,
          vend_legal_entity_name STRING,
          vend_legal_entity_abn STRING,
          vend_legal_entity_acn STRING,
          vend_legal_entity_type STRING,
          vend_parent_company BIGINT,
          vend_legal_entity_id STRING,
          orderer_name STRING,
          kpf_netting_active BIGINT,
          known_as STRING,
          name_alias STRING,
          case_deal_admin_fee DECIMAL(38,6),
          remit_to_country STRING,
          remit_to_suburb STRING,
          remit_to_state STRING,
          remit_to_postcode STRING,
          remit_to_street STRING,
          broker_fax STRING,
          broker_phone STRING,
          remit_advise_method BIGINT,
          warehouse_email_address STRING,
          vendor_hash_key STRING,
          eff_start_dt TIMESTAMP,
          eff_end_dt TIMESTAMP,
          active_flag STRING,
          created_batch_no DECIMAL(10,0),
          updated_batch_no DECIMAL(10,0),
          created_dt TIMESTAMP,
          updated_dt TIMESTAMP,
          created_by STRING,
          updated_by STRING,
          source_system_cd INT,
          upsert_flag DECIMAL(10,0)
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
WITH incoming_data AS (
    SELECT *
    FROM lh_cdm_int.dim_vendor_merge
),
existing_data AS (
    SELECT * FROM lh_cdm_cmn.dim_vendor
)
SELECT
    id.vendor_sk,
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
    CASE 
        WHEN id.action_type IN ('SCD_UPDATE', 'UPSERT')
            THEN ed.created_dt
        ELSE CURRENT_TIMESTAMP()
    END AS created_dt,
    CURRENT_TIMESTAMP() updated_dt,
    id.created_by,
    id.updated_by,
    id.source_system_cd,
    id.upsert_flag
FROM incoming_data AS id
LEFT JOIN existing_data AS ed
    ON ed.vendor_sk = id.vendor_sk
    AND ed.vendor_sk = id.vendor_sk
    AND ed.supplier_cd = id.supplier_cd
    AND ed.dataarea_id = id.dataarea_id
    AND ed.pillar_state_cd = id.pillar_state_cd
    AND ed.bus_pillar_cd = id.bus_pillar_cd
    AND ed.assigned_site = id.assigned_site
    AND ed.assigned_wh = id.assigned_wh
    AND ed.vendor_hash_key = id.vendor_hash_key
    AND ed.active_flag = id.active_flag
WHERE id.action_type <> 'NOCHANGE'
    --comment to stop syntax error'''

for s in sql.split(';\n'):
    spark.sql(s)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


sql = '''
  merge into lh_cdm_cmn.dim_vendor as DBT_INTERNAL_DEST
      using dim_vendor__dbt_tmp as DBT_INTERNAL_SOURCE
      on DBT_INTERNAL_DEST.active_flag = 'Y' and 
                  DBT_INTERNAL_SOURCE.vendor_sk = DBT_INTERNAL_DEST.vendor_sk
               and 
                  DBT_INTERNAL_SOURCE.supplier_cd = DBT_INTERNAL_DEST.supplier_cd
               and 
                  DBT_INTERNAL_SOURCE.dataarea_id = DBT_INTERNAL_DEST.dataarea_id
               and 
                  DBT_INTERNAL_SOURCE.pillar_state_cd = DBT_INTERNAL_DEST.pillar_state_cd
               and 
                  DBT_INTERNAL_SOURCE.bus_pillar_cd = DBT_INTERNAL_DEST.bus_pillar_cd
               and 
                  DBT_INTERNAL_SOURCE.assigned_site = DBT_INTERNAL_DEST.assigned_site
               and 
                  DBT_INTERNAL_SOURCE.assigned_wh = DBT_INTERNAL_DEST.assigned_wh
               and 
                  DBT_INTERNAL_SOURCE.vendor_hash_key = DBT_INTERNAL_DEST.vendor_hash_key
               and 
                  DBT_INTERNAL_SOURCE.active_flag = DBT_INTERNAL_DEST.active_flag
      when matched then update set
            vendor_sk = DBT_INTERNAL_SOURCE.vendor_sk,
            dataarea_id = DBT_INTERNAL_SOURCE.dataarea_id,
            supplier_cd = DBT_INTERNAL_SOURCE.supplier_cd,
            supplier_nm = DBT_INTERNAL_SOURCE.supplier_nm,
            supp_stat_cd = DBT_INTERNAL_SOURCE.supp_stat_cd,
            internal_supp_ind = DBT_INTERNAL_SOURCE.internal_supp_ind,
            contr_wh_supp_ind = DBT_INTERNAL_SOURCE.contr_wh_supp_ind,
            aaw_supp_ind = DBT_INTERNAL_SOURCE.aaw_supp_ind,
            main_address_line_1_txt = DBT_INTERNAL_SOURCE.main_address_line_1_txt,
            main_address_suburb_txt = DBT_INTERNAL_SOURCE.main_address_suburb_txt,
            main_address_post_code_txt = DBT_INTERNAL_SOURCE.main_address_post_code_txt,
            ord_phone_num = DBT_INTERNAL_SOURCE.ord_phone_num,
            fax_num = DBT_INTERNAL_SOURCE.fax_num,
            alternate_address_line_1_txt = DBT_INTERNAL_SOURCE.alternate_address_line_1_txt,
            alternate_address_suburb_txt = DBT_INTERNAL_SOURCE.alternate_address_suburb_txt,
            alternate_address_post_cd_txt = DBT_INTERNAL_SOURCE.alternate_address_post_cd_txt,
            parent_comp_nm = DBT_INTERNAL_SOURCE.parent_comp_nm,
            ws_ind = DBT_INTERNAL_SOURCE.ws_ind,
            ret_ind = DBT_INTERNAL_SOURCE.ret_ind,
            supp_grade_nm = DBT_INTERNAL_SOURCE.supp_grade_nm,
            supp_type_nm = DBT_INTERNAL_SOURCE.supp_type_nm,
            ds_meth_nm = DBT_INTERNAL_SOURCE.ds_meth_nm,
            delete_dt = DBT_INTERNAL_SOURCE.delete_dt,
            sa_cd = DBT_INTERNAL_SOURCE.sa_cd,
            sa_nm = DBT_INTERNAL_SOURCE.sa_nm,
            sa_main_address_line_1_txt = DBT_INTERNAL_SOURCE.sa_main_address_line_1_txt,
            sa_main_address_suburb_txt = DBT_INTERNAL_SOURCE.sa_main_address_suburb_txt,
            sa_main_address_post_code_txt = DBT_INTERNAL_SOURCE.sa_main_address_post_code_txt,
            sa_supp_stat_cd = DBT_INTERNAL_SOURCE.sa_supp_stat_cd,
            sa_auto_mkt_ind = DBT_INTERNAL_SOURCE.sa_auto_mkt_ind,
            sa_fax_num = DBT_INTERNAL_SOURCE.sa_fax_num,
            sa_abn_num = DBT_INTERNAL_SOURCE.sa_abn_num,
            sa_tfr_brch_num = DBT_INTERNAL_SOURCE.sa_tfr_brch_num,
            sa_acct_phone_num = DBT_INTERNAL_SOURCE.sa_acct_phone_num,
            sa_create_dt = DBT_INTERNAL_SOURCE.sa_create_dt,
            sa_delete_dt = DBT_INTERNAL_SOURCE.sa_delete_dt,
            main_address_line_2_txt = DBT_INTERNAL_SOURCE.main_address_line_2_txt,
            main_address_state_txt = DBT_INTERNAL_SOURCE.main_address_state_txt,
            main_address_country_txt = DBT_INTERNAL_SOURCE.main_address_country_txt,
            alternate_address_line_2_txt = DBT_INTERNAL_SOURCE.alternate_address_line_2_txt,
            alternate_address_country_txt = DBT_INTERNAL_SOURCE.alternate_address_country_txt,
            alternate_address_state_txt = DBT_INTERNAL_SOURCE.alternate_address_state_txt,
            sa_main_address_line_2_txt = DBT_INTERNAL_SOURCE.sa_main_address_line_2_txt,
            sa_main_address_country_txt = DBT_INTERNAL_SOURCE.sa_main_address_country_txt,
            sa_main_address_state_txt = DBT_INTERNAL_SOURCE.sa_main_address_state_txt,
            supplier_status_effective_dt = DBT_INTERNAL_SOURCE.supplier_status_effective_dt,
            supplier_conversion_cd = DBT_INTERNAL_SOURCE.supplier_conversion_cd,
            mega_supplier_cd = DBT_INTERNAL_SOURCE.mega_supplier_cd,
            super_supplier_cd = DBT_INTERNAL_SOURCE.super_supplier_cd,
            data_supplied_competitor_ind = DBT_INTERNAL_SOURCE.data_supplied_competitor_ind,
            data_supplied_own_ind = DBT_INTERNAL_SOURCE.data_supplied_own_ind,
            super_vendor_cd = DBT_INTERNAL_SOURCE.super_vendor_cd,
            super_vendor_nm = DBT_INTERNAL_SOURCE.super_vendor_nm,
            mn_comp_cd = DBT_INTERNAL_SOURCE.mn_comp_cd,
            mn_comp_nm = DBT_INTERNAL_SOURCE.mn_comp_nm,
            country_cd = DBT_INTERNAL_SOURCE.country_cd,
            country_nm = DBT_INTERNAL_SOURCE.country_nm,
            country_formal_nm = DBT_INTERNAL_SOURCE.country_formal_nm,
            comp_cd = DBT_INTERNAL_SOURCE.comp_cd,
            comp_nm = DBT_INTERNAL_SOURCE.comp_nm,
            bus_pillar_cd = DBT_INTERNAL_SOURCE.bus_pillar_cd,
            bus_pillar_nm = DBT_INTERNAL_SOURCE.bus_pillar_nm,
            pillar_state_cd = DBT_INTERNAL_SOURCE.pillar_state_cd,
            pillar_state_nm = DBT_INTERNAL_SOURCE.pillar_state_nm,
            pillar_state_num = DBT_INTERNAL_SOURCE.pillar_state_num,
            edi_cd = DBT_INTERNAL_SOURCE.edi_cd,
            edi_optn_ind = DBT_INTERNAL_SOURCE.edi_optn_ind,
            outbnd_po_ind = DBT_INTERNAL_SOURCE.outbnd_po_ind,
            po_func_ack_ind = DBT_INTERNAL_SOURCE.po_func_ack_ind,
            inbnd_po_ack_ind = DBT_INTERNAL_SOURCE.inbnd_po_ack_ind,
            adv_shp_ind = DBT_INTERNAL_SOURCE.adv_shp_ind,
            inbnd_inv_ind = DBT_INTERNAL_SOURCE.inbnd_inv_ind,
            etrade_ind = DBT_INTERNAL_SOURCE.etrade_ind,
            expr_rcpt_ind = DBT_INTERNAL_SOURCE.expr_rcpt_ind,
            royal_supp_ind = DBT_INTERNAL_SOURCE.royal_supp_ind,
            cds_sup_reg_num = DBT_INTERNAL_SOURCE.cds_sup_reg_num,
            buyer_num = DBT_INTERNAL_SOURCE.buyer_num,
            payment_days = DBT_INTERNAL_SOURCE.payment_days,
            vend_account_grp_code = DBT_INTERNAL_SOURCE.vend_account_grp_code,
            purch_pool_id = DBT_INTERNAL_SOURCE.purch_pool_id,
            tax_group = DBT_INTERNAL_SOURCE.tax_group,
            is_tax_exempt = DBT_INTERNAL_SOURCE.is_tax_exempt,
            change_request_enabled = DBT_INTERNAL_SOURCE.change_request_enabled,
            abn = DBT_INTERNAL_SOURCE.abn,
            credit_max = DBT_INTERNAL_SOURCE.credit_max,
            currency = DBT_INTERNAL_SOURCE.currency,
            delivery_term = DBT_INTERNAL_SOURCE.delivery_term,
            hold_status = DBT_INTERNAL_SOURCE.hold_status,
            default_po_invent_location = DBT_INTERNAL_SOURCE.default_po_invent_location,
            default_po_invent_site_id = DBT_INTERNAL_SOURCE.default_po_invent_site_id,
            payment_day_id = DBT_INTERNAL_SOURCE.payment_day_id,
            payment_method = DBT_INTERNAL_SOURCE.payment_method,
            is_small_business = DBT_INTERNAL_SOURCE.is_small_business,
            vend_group_name = DBT_INTERNAL_SOURCE.vend_group_name,
            vend_state_national = DBT_INTERNAL_SOURCE.vend_state_national,
            vend_delete_status_change_dt = DBT_INTERNAL_SOURCE.vend_delete_status_change_dt,
            vend_distribution_method = DBT_INTERNAL_SOURCE.vend_distribution_method,
            metpay_finance_tier = DBT_INTERNAL_SOURCE.metpay_finance_tier,
            compliance_pgm = DBT_INTERNAL_SOURCE.compliance_pgm,
            prom_claim_type = DBT_INTERNAL_SOURCE.prom_claim_type,
            credit_paym_term_id = DBT_INTERNAL_SOURCE.credit_paym_term_id,
            vend_private_label = DBT_INTERNAL_SOURCE.vend_private_label,
            po_sub_mode = DBT_INTERNAL_SOURCE.po_sub_mode,
            default_backorder_setting = DBT_INTERNAL_SOURCE.default_backorder_setting,
            default_item_cover_lead_time = DBT_INTERNAL_SOURCE.default_item_cover_lead_time,
            default_item_cover_wh = DBT_INTERNAL_SOURCE.default_item_cover_wh,
            po_email_addresses = DBT_INTERNAL_SOURCE.po_email_addresses,
            default_planned_order_type = DBT_INTERNAL_SOURCE.default_planned_order_type,
            asn_reject_email = DBT_INTERNAL_SOURCE.asn_reject_email,
            asn_setting = DBT_INTERNAL_SOURCE.asn_setting,
            e_invoice_reject_email = DBT_INTERNAL_SOURCE.e_invoice_reject_email,
            e_invoice_setting = DBT_INTERNAL_SOURCE.e_invoice_setting,
            e_trade_setting = DBT_INTERNAL_SOURCE.e_trade_setting,
            express_receipt_setting = DBT_INTERNAL_SOURCE.express_receipt_setting,
            fa_setting = DBT_INTERNAL_SOURCE.fa_setting,
            po_a_setting = DBT_INTERNAL_SOURCE.po_a_setting,
            po_chng_sub_mode = DBT_INTERNAL_SOURCE.po_chng_sub_mode,
            assigned_site = DBT_INTERNAL_SOURCE.assigned_site,
            assigned_wh = DBT_INTERNAL_SOURCE.assigned_wh,
            vend_parent_company_id = DBT_INTERNAL_SOURCE.vend_parent_company_id,
            vend_legal_entity_name = DBT_INTERNAL_SOURCE.vend_legal_entity_name,
            vend_legal_entity_abn = DBT_INTERNAL_SOURCE.vend_legal_entity_abn,
            vend_legal_entity_acn = DBT_INTERNAL_SOURCE.vend_legal_entity_acn,
            vend_legal_entity_type = DBT_INTERNAL_SOURCE.vend_legal_entity_type,
            vend_parent_company = DBT_INTERNAL_SOURCE.vend_parent_company,
            vend_legal_entity_id = DBT_INTERNAL_SOURCE.vend_legal_entity_id,
            orderer_name = DBT_INTERNAL_SOURCE.orderer_name,
            kpf_netting_active = DBT_INTERNAL_SOURCE.kpf_netting_active,
            known_as = DBT_INTERNAL_SOURCE.known_as,
            name_alias = DBT_INTERNAL_SOURCE.name_alias,
            case_deal_admin_fee = DBT_INTERNAL_SOURCE.case_deal_admin_fee,
            remit_to_country = DBT_INTERNAL_SOURCE.remit_to_country,
            remit_to_suburb = DBT_INTERNAL_SOURCE.remit_to_suburb,
            remit_to_state = DBT_INTERNAL_SOURCE.remit_to_state,
            remit_to_postcode = DBT_INTERNAL_SOURCE.remit_to_postcode,
            remit_to_street = DBT_INTERNAL_SOURCE.remit_to_street,
            broker_fax = DBT_INTERNAL_SOURCE.broker_fax,
            broker_phone = DBT_INTERNAL_SOURCE.broker_phone,
            remit_advise_method = DBT_INTERNAL_SOURCE.remit_advise_method,
            warehouse_email_address = DBT_INTERNAL_SOURCE.warehouse_email_address,
            vendor_hash_key = DBT_INTERNAL_SOURCE.vendor_hash_key,
            eff_start_dt = DBT_INTERNAL_SOURCE.eff_start_dt,
            eff_end_dt = DBT_INTERNAL_SOURCE.eff_end_dt,
            active_flag = DBT_INTERNAL_SOURCE.active_flag,
            created_batch_no = DBT_INTERNAL_SOURCE.created_batch_no,
            updated_batch_no = DBT_INTERNAL_SOURCE.updated_batch_no,
            created_dt = DBT_INTERNAL_SOURCE.created_dt,
            updated_dt = DBT_INTERNAL_SOURCE.updated_dt,
            created_by = DBT_INTERNAL_SOURCE.created_by,
            updated_by = DBT_INTERNAL_SOURCE.updated_by,
            source_system_cd = DBT_INTERNAL_SOURCE.source_system_cd,
            upsert_flag = DBT_INTERNAL_SOURCE.upsert_flag
      when not matched then insert (vendor_sk, dataarea_id, supplier_cd, supplier_nm, supp_stat_cd, internal_supp_ind, contr_wh_supp_ind, aaw_supp_ind, main_address_line_1_txt, main_address_suburb_txt, main_address_post_code_txt, ord_phone_num, fax_num, alternate_address_line_1_txt, alternate_address_suburb_txt, alternate_address_post_cd_txt, parent_comp_nm, ws_ind, ret_ind, supp_grade_nm, supp_type_nm, ds_meth_nm, delete_dt, sa_cd, sa_nm, sa_main_address_line_1_txt, sa_main_address_suburb_txt, sa_main_address_post_code_txt, sa_supp_stat_cd, sa_auto_mkt_ind, sa_fax_num, sa_abn_num, sa_tfr_brch_num, sa_acct_phone_num, sa_create_dt, sa_delete_dt, main_address_line_2_txt, main_address_state_txt, main_address_country_txt, alternate_address_line_2_txt, alternate_address_country_txt, alternate_address_state_txt, sa_main_address_line_2_txt, sa_main_address_country_txt, sa_main_address_state_txt, supplier_status_effective_dt, supplier_conversion_cd, mega_supplier_cd, super_supplier_cd, data_supplied_competitor_ind, data_supplied_own_ind, super_vendor_cd, super_vendor_nm, mn_comp_cd, mn_comp_nm, country_cd, country_nm, country_formal_nm, comp_cd, comp_nm, bus_pillar_cd, bus_pillar_nm, pillar_state_cd, pillar_state_nm, pillar_state_num, edi_cd, edi_optn_ind, outbnd_po_ind, po_func_ack_ind, inbnd_po_ack_ind, adv_shp_ind, inbnd_inv_ind, etrade_ind, expr_rcpt_ind, royal_supp_ind, cds_sup_reg_num, buyer_num, payment_days, vend_account_grp_code, purch_pool_id, tax_group, is_tax_exempt, change_request_enabled, abn, credit_max, currency, delivery_term, hold_status, default_po_invent_location, default_po_invent_site_id, payment_day_id, payment_method, is_small_business, vend_group_name, vend_state_national, vend_delete_status_change_dt, vend_distribution_method, metpay_finance_tier, compliance_pgm, prom_claim_type, credit_paym_term_id, vend_private_label, po_sub_mode, default_backorder_setting, default_item_cover_lead_time, default_item_cover_wh, po_email_addresses, default_planned_order_type, asn_reject_email, asn_setting, e_invoice_reject_email, e_invoice_setting, e_trade_setting, express_receipt_setting, fa_setting, po_a_setting, po_chng_sub_mode, assigned_site, assigned_wh, vend_parent_company_id, vend_legal_entity_name, vend_legal_entity_abn, vend_legal_entity_acn, vend_legal_entity_type, vend_parent_company, vend_legal_entity_id, orderer_name, kpf_netting_active, known_as, name_alias, case_deal_admin_fee, remit_to_country, remit_to_suburb, remit_to_state, remit_to_postcode, remit_to_street, broker_fax, broker_phone, remit_advise_method, warehouse_email_address, vendor_hash_key, eff_start_dt, eff_end_dt, active_flag, created_batch_no, updated_batch_no, created_dt, updated_dt, created_by, updated_by, source_system_cd, upsert_flag)
      values (DBT_INTERNAL_SOURCE.vendor_sk, DBT_INTERNAL_SOURCE.dataarea_id, DBT_INTERNAL_SOURCE.supplier_cd, DBT_INTERNAL_SOURCE.supplier_nm, DBT_INTERNAL_SOURCE.supp_stat_cd, DBT_INTERNAL_SOURCE.internal_supp_ind, DBT_INTERNAL_SOURCE.contr_wh_supp_ind, DBT_INTERNAL_SOURCE.aaw_supp_ind, DBT_INTERNAL_SOURCE.main_address_line_1_txt, DBT_INTERNAL_SOURCE.main_address_suburb_txt, DBT_INTERNAL_SOURCE.main_address_post_code_txt, DBT_INTERNAL_SOURCE.ord_phone_num, DBT_INTERNAL_SOURCE.fax_num, DBT_INTERNAL_SOURCE.alternate_address_line_1_txt, DBT_INTERNAL_SOURCE.alternate_address_suburb_txt, DBT_INTERNAL_SOURCE.alternate_address_post_cd_txt, DBT_INTERNAL_SOURCE.parent_comp_nm, DBT_INTERNAL_SOURCE.ws_ind, DBT_INTERNAL_SOURCE.ret_ind, DBT_INTERNAL_SOURCE.supp_grade_nm, DBT_INTERNAL_SOURCE.supp_type_nm, DBT_INTERNAL_SOURCE.ds_meth_nm, DBT_INTERNAL_SOURCE.delete_dt, DBT_INTERNAL_SOURCE.sa_cd, DBT_INTERNAL_SOURCE.sa_nm, DBT_INTERNAL_SOURCE.sa_main_address_line_1_txt, DBT_INTERNAL_SOURCE.sa_main_address_suburb_txt, DBT_INTERNAL_SOURCE.sa_main_address_post_code_txt, DBT_INTERNAL_SOURCE.sa_supp_stat_cd, DBT_INTERNAL_SOURCE.sa_auto_mkt_ind, DBT_INTERNAL_SOURCE.sa_fax_num, DBT_INTERNAL_SOURCE.sa_abn_num, DBT_INTERNAL_SOURCE.sa_tfr_brch_num, DBT_INTERNAL_SOURCE.sa_acct_phone_num, DBT_INTERNAL_SOURCE.sa_create_dt, DBT_INTERNAL_SOURCE.sa_delete_dt, DBT_INTERNAL_SOURCE.main_address_line_2_txt, DBT_INTERNAL_SOURCE.main_address_state_txt, DBT_INTERNAL_SOURCE.main_address_country_txt, DBT_INTERNAL_SOURCE.alternate_address_line_2_txt, DBT_INTERNAL_SOURCE.alternate_address_country_txt, DBT_INTERNAL_SOURCE.alternate_address_state_txt, DBT_INTERNAL_SOURCE.sa_main_address_line_2_txt, DBT_INTERNAL_SOURCE.sa_main_address_country_txt, DBT_INTERNAL_SOURCE.sa_main_address_state_txt, DBT_INTERNAL_SOURCE.supplier_status_effective_dt, DBT_INTERNAL_SOURCE.supplier_conversion_cd, DBT_INTERNAL_SOURCE.mega_supplier_cd, DBT_INTERNAL_SOURCE.super_supplier_cd, DBT_INTERNAL_SOURCE.data_supplied_competitor_ind, DBT_INTERNAL_SOURCE.data_supplied_own_ind, DBT_INTERNAL_SOURCE.super_vendor_cd, DBT_INTERNAL_SOURCE.super_vendor_nm, DBT_INTERNAL_SOURCE.mn_comp_cd, DBT_INTERNAL_SOURCE.mn_comp_nm, DBT_INTERNAL_SOURCE.country_cd, DBT_INTERNAL_SOURCE.country_nm, DBT_INTERNAL_SOURCE.country_formal_nm, DBT_INTERNAL_SOURCE.comp_cd, DBT_INTERNAL_SOURCE.comp_nm, DBT_INTERNAL_SOURCE.bus_pillar_cd, DBT_INTERNAL_SOURCE.bus_pillar_nm, DBT_INTERNAL_SOURCE.pillar_state_cd, DBT_INTERNAL_SOURCE.pillar_state_nm, DBT_INTERNAL_SOURCE.pillar_state_num, DBT_INTERNAL_SOURCE.edi_cd, DBT_INTERNAL_SOURCE.edi_optn_ind, DBT_INTERNAL_SOURCE.outbnd_po_ind, DBT_INTERNAL_SOURCE.po_func_ack_ind, DBT_INTERNAL_SOURCE.inbnd_po_ack_ind, DBT_INTERNAL_SOURCE.adv_shp_ind, DBT_INTERNAL_SOURCE.inbnd_inv_ind, DBT_INTERNAL_SOURCE.etrade_ind, DBT_INTERNAL_SOURCE.expr_rcpt_ind, DBT_INTERNAL_SOURCE.royal_supp_ind, DBT_INTERNAL_SOURCE.cds_sup_reg_num, DBT_INTERNAL_SOURCE.buyer_num, DBT_INTERNAL_SOURCE.payment_days, DBT_INTERNAL_SOURCE.vend_account_grp_code, DBT_INTERNAL_SOURCE.purch_pool_id, DBT_INTERNAL_SOURCE.tax_group, DBT_INTERNAL_SOURCE.is_tax_exempt, DBT_INTERNAL_SOURCE.change_request_enabled, DBT_INTERNAL_SOURCE.abn, DBT_INTERNAL_SOURCE.credit_max, DBT_INTERNAL_SOURCE.currency, DBT_INTERNAL_SOURCE.delivery_term, DBT_INTERNAL_SOURCE.hold_status, DBT_INTERNAL_SOURCE.default_po_invent_location, DBT_INTERNAL_SOURCE.default_po_invent_site_id, DBT_INTERNAL_SOURCE.payment_day_id, DBT_INTERNAL_SOURCE.payment_method, DBT_INTERNAL_SOURCE.is_small_business, DBT_INTERNAL_SOURCE.vend_group_name, DBT_INTERNAL_SOURCE.vend_state_national, DBT_INTERNAL_SOURCE.vend_delete_status_change_dt, DBT_INTERNAL_SOURCE.vend_distribution_method, DBT_INTERNAL_SOURCE.metpay_finance_tier, DBT_INTERNAL_SOURCE.compliance_pgm, DBT_INTERNAL_SOURCE.prom_claim_type, DBT_INTERNAL_SOURCE.credit_paym_term_id, DBT_INTERNAL_SOURCE.vend_private_label, DBT_INTERNAL_SOURCE.po_sub_mode, DBT_INTERNAL_SOURCE.default_backorder_setting, DBT_INTERNAL_SOURCE.default_item_cover_lead_time, DBT_INTERNAL_SOURCE.default_item_cover_wh, DBT_INTERNAL_SOURCE.po_email_addresses, DBT_INTERNAL_SOURCE.default_planned_order_type, DBT_INTERNAL_SOURCE.asn_reject_email, DBT_INTERNAL_SOURCE.asn_setting, DBT_INTERNAL_SOURCE.e_invoice_reject_email, DBT_INTERNAL_SOURCE.e_invoice_setting, DBT_INTERNAL_SOURCE.e_trade_setting, DBT_INTERNAL_SOURCE.express_receipt_setting, DBT_INTERNAL_SOURCE.fa_setting, DBT_INTERNAL_SOURCE.po_a_setting, DBT_INTERNAL_SOURCE.po_chng_sub_mode, DBT_INTERNAL_SOURCE.assigned_site, DBT_INTERNAL_SOURCE.assigned_wh, DBT_INTERNAL_SOURCE.vend_parent_company_id, DBT_INTERNAL_SOURCE.vend_legal_entity_name, DBT_INTERNAL_SOURCE.vend_legal_entity_abn, DBT_INTERNAL_SOURCE.vend_legal_entity_acn, DBT_INTERNAL_SOURCE.vend_legal_entity_type, DBT_INTERNAL_SOURCE.vend_parent_company, DBT_INTERNAL_SOURCE.vend_legal_entity_id, DBT_INTERNAL_SOURCE.orderer_name, DBT_INTERNAL_SOURCE.kpf_netting_active, DBT_INTERNAL_SOURCE.known_as, DBT_INTERNAL_SOURCE.name_alias, DBT_INTERNAL_SOURCE.case_deal_admin_fee, DBT_INTERNAL_SOURCE.remit_to_country, DBT_INTERNAL_SOURCE.remit_to_suburb, DBT_INTERNAL_SOURCE.remit_to_state, DBT_INTERNAL_SOURCE.remit_to_postcode, DBT_INTERNAL_SOURCE.remit_to_street, DBT_INTERNAL_SOURCE.broker_fax, DBT_INTERNAL_SOURCE.broker_phone, DBT_INTERNAL_SOURCE.remit_advise_method, DBT_INTERNAL_SOURCE.warehouse_email_address, DBT_INTERNAL_SOURCE.vendor_hash_key, DBT_INTERNAL_SOURCE.eff_start_dt, DBT_INTERNAL_SOURCE.eff_end_dt, DBT_INTERNAL_SOURCE.active_flag, DBT_INTERNAL_SOURCE.created_batch_no, DBT_INTERNAL_SOURCE.updated_batch_no, DBT_INTERNAL_SOURCE.created_dt, DBT_INTERNAL_SOURCE.updated_dt, DBT_INTERNAL_SOURCE.created_by, DBT_INTERNAL_SOURCE.updated_by, DBT_INTERNAL_SOURCE.source_system_cd, DBT_INTERNAL_SOURCE.upsert_flag)'''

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
# MAGIC CREATE TABLE IF NOT EXISTS lh_cdm_cmn.dim_vendor (
# MAGIC           vendor_sk BIGINT,
# MAGIC           dataarea_id STRING,
# MAGIC           supplier_cd STRING,
# MAGIC           supplier_nm STRING,
# MAGIC           supp_stat_cd STRING,
# MAGIC           internal_supp_ind STRING,
# MAGIC           contr_wh_supp_ind STRING,
# MAGIC           aaw_supp_ind STRING,
# MAGIC           main_address_line_1_txt STRING,
# MAGIC           main_address_suburb_txt STRING,
# MAGIC           main_address_post_code_txt STRING,
# MAGIC           ord_phone_num STRING,
# MAGIC           fax_num STRING,
# MAGIC           alternate_address_line_1_txt STRING,
# MAGIC           alternate_address_suburb_txt STRING,
# MAGIC           alternate_address_post_cd_txt STRING,
# MAGIC           parent_comp_nm STRING,
# MAGIC           ws_ind STRING,
# MAGIC           ret_ind STRING,
# MAGIC           supp_grade_nm STRING,
# MAGIC           supp_type_nm STRING,
# MAGIC           ds_meth_nm STRING,
# MAGIC           delete_dt TIMESTAMP,
# MAGIC           sa_cd STRING,
# MAGIC           sa_nm STRING,
# MAGIC           sa_main_address_line_1_txt STRING,
# MAGIC           sa_main_address_suburb_txt STRING,
# MAGIC           sa_main_address_post_code_txt STRING,
# MAGIC           sa_supp_stat_cd STRING,
# MAGIC           sa_auto_mkt_ind STRING,
# MAGIC           sa_fax_num STRING,
# MAGIC           sa_abn_num STRING,
# MAGIC           sa_tfr_brch_num DECIMAL(10,0),
# MAGIC           sa_acct_phone_num STRING,
# MAGIC           sa_create_dt TIMESTAMP,
# MAGIC           sa_delete_dt TIMESTAMP,
# MAGIC           main_address_line_2_txt STRING,
# MAGIC           main_address_state_txt STRING,
# MAGIC           main_address_country_txt STRING,
# MAGIC           alternate_address_line_2_txt STRING,
# MAGIC           alternate_address_country_txt STRING,
# MAGIC           alternate_address_state_txt STRING,
# MAGIC           sa_main_address_line_2_txt STRING,
# MAGIC           sa_main_address_country_txt STRING,
# MAGIC           sa_main_address_state_txt STRING,
# MAGIC           supplier_status_effective_dt TIMESTAMP,
# MAGIC           supplier_conversion_cd STRING,
# MAGIC           mega_supplier_cd STRING,
# MAGIC           super_supplier_cd STRING,
# MAGIC           data_supplied_competitor_ind STRING,
# MAGIC           data_supplied_own_ind STRING,
# MAGIC           super_vendor_cd STRING,
# MAGIC           super_vendor_nm STRING,
# MAGIC           mn_comp_cd STRING,
# MAGIC           mn_comp_nm STRING,
# MAGIC           country_cd STRING,
# MAGIC           country_nm STRING,
# MAGIC           country_formal_nm STRING,
# MAGIC           comp_cd STRING,
# MAGIC           comp_nm STRING,
# MAGIC           bus_pillar_cd STRING,
# MAGIC           bus_pillar_nm STRING,
# MAGIC           pillar_state_cd STRING,
# MAGIC           pillar_state_nm STRING,
# MAGIC           pillar_state_num STRING,
# MAGIC           edi_cd STRING,
# MAGIC           edi_optn_ind STRING,
# MAGIC           outbnd_po_ind STRING,
# MAGIC           po_func_ack_ind STRING,
# MAGIC           inbnd_po_ack_ind STRING,
# MAGIC           adv_shp_ind STRING,
# MAGIC           inbnd_inv_ind STRING,
# MAGIC           etrade_ind STRING,
# MAGIC           expr_rcpt_ind STRING,
# MAGIC           royal_supp_ind STRING,
# MAGIC           cds_sup_reg_num STRING,
# MAGIC           buyer_num STRING,
# MAGIC           payment_days STRING,
# MAGIC           vend_account_grp_code STRING,
# MAGIC           purch_pool_id STRING,
# MAGIC           tax_group STRING,
# MAGIC           is_tax_exempt STRING,
# MAGIC           change_request_enabled BIGINT,
# MAGIC           abn STRING,
# MAGIC           credit_max DECIMAL(38,6),
# MAGIC           currency STRING,
# MAGIC           delivery_term STRING,
# MAGIC           hold_status STRING,
# MAGIC           default_po_invent_location STRING,
# MAGIC           default_po_invent_site_id STRING,
# MAGIC           payment_day_id STRING,
# MAGIC           payment_method STRING,
# MAGIC           is_small_business BIGINT,
# MAGIC           vend_group_name STRING,
# MAGIC           vend_state_national BIGINT,
# MAGIC           vend_delete_status_change_dt TIMESTAMP,
# MAGIC           vend_distribution_method STRING,
# MAGIC           metpay_finance_tier BIGINT,
# MAGIC           compliance_pgm STRING,
# MAGIC           prom_claim_type BIGINT,
# MAGIC           credit_paym_term_id STRING,
# MAGIC           vend_private_label BIGINT,
# MAGIC           po_sub_mode STRING,
# MAGIC           default_backorder_setting BIGINT,
# MAGIC           default_item_cover_lead_time BIGINT,
# MAGIC           default_item_cover_wh STRING,
# MAGIC           po_email_addresses STRING,
# MAGIC           default_planned_order_type STRING,
# MAGIC           asn_reject_email STRING,
# MAGIC           asn_setting BIGINT,
# MAGIC           e_invoice_reject_email STRING,
# MAGIC           e_invoice_setting BIGINT,
# MAGIC           e_trade_setting BIGINT,
# MAGIC           express_receipt_setting BIGINT,
# MAGIC           fa_setting BIGINT,
# MAGIC           po_a_setting BIGINT,
# MAGIC           po_chng_sub_mode STRING,
# MAGIC           assigned_site STRING,
# MAGIC           assigned_wh STRING,
# MAGIC           vend_parent_company_id STRING,
# MAGIC           vend_legal_entity_name STRING,
# MAGIC           vend_legal_entity_abn STRING,
# MAGIC           vend_legal_entity_acn STRING,
# MAGIC           vend_legal_entity_type STRING,
# MAGIC           vend_parent_company BIGINT,
# MAGIC           vend_legal_entity_id STRING,
# MAGIC           orderer_name STRING,
# MAGIC           kpf_netting_active BIGINT,
# MAGIC           known_as STRING,
# MAGIC           name_alias STRING,
# MAGIC           case_deal_admin_fee DECIMAL(38,6),
# MAGIC           remit_to_country STRING,
# MAGIC           remit_to_suburb STRING,
# MAGIC           remit_to_state STRING,
# MAGIC           remit_to_postcode STRING,
# MAGIC           remit_to_street STRING,
# MAGIC           broker_fax STRING,
# MAGIC           broker_phone STRING,
# MAGIC           remit_advise_method BIGINT,
# MAGIC           warehouse_email_address STRING,
# MAGIC           vendor_hash_key STRING,
# MAGIC           eff_start_dt TIMESTAMP,
# MAGIC           eff_end_dt TIMESTAMP,
# MAGIC           active_flag STRING,
# MAGIC           created_batch_no DECIMAL(10,0),
# MAGIC           updated_batch_no DECIMAL(10,0),
# MAGIC           created_dt TIMESTAMP,
# MAGIC           updated_dt TIMESTAMP,
# MAGIC           created_by STRING,
# MAGIC           updated_by STRING,
# MAGIC           source_system_cd INT,
# MAGIC           upsert_flag DECIMAL(10,0)
# MAGIC       )

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC     create or replace temporary view dim_vendor__dbt_tmp as
# MAGIC WITH incoming_data AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_cdm_int.dim_vendor_merge
# MAGIC ),
# MAGIC existing_data AS (
# MAGIC     SELECT * FROM lh_cdm_cmn.dim_vendor
# MAGIC )
# MAGIC SELECT
# MAGIC     id.vendor_sk,
# MAGIC     id.dataarea_id,
# MAGIC     id.supplier_cd,
# MAGIC     id.supplier_nm,
# MAGIC     id.supp_stat_cd,
# MAGIC     id.internal_supp_ind,
# MAGIC     id.contr_wh_supp_ind,
# MAGIC     id.aaw_supp_ind,
# MAGIC     id.main_address_line_1_txt,
# MAGIC     id.main_address_suburb_txt,
# MAGIC     id.main_address_post_code_txt,
# MAGIC     id.ord_phone_num,
# MAGIC     id.fax_num,
# MAGIC     id.alternate_address_line_1_txt,
# MAGIC     id.alternate_address_suburb_txt,
# MAGIC     id.alternate_address_post_cd_txt,
# MAGIC     id.parent_comp_nm,
# MAGIC     id.ws_ind,
# MAGIC     id.ret_ind,
# MAGIC     id.supp_grade_nm,
# MAGIC     id.supp_type_nm,
# MAGIC     id.ds_meth_nm,
# MAGIC     id.delete_dt,
# MAGIC     id.sa_cd,
# MAGIC     id.sa_nm,
# MAGIC     id.sa_main_address_line_1_txt,
# MAGIC     id.sa_main_address_suburb_txt,
# MAGIC     id.sa_main_address_post_code_txt,
# MAGIC     id.sa_supp_stat_cd,
# MAGIC     id.sa_auto_mkt_ind,
# MAGIC     id.sa_fax_num,
# MAGIC     id.sa_abn_num,
# MAGIC     id.sa_tfr_brch_num,
# MAGIC     id.sa_acct_phone_num,
# MAGIC     id.sa_create_dt,
# MAGIC     id.sa_delete_dt,
# MAGIC     id.main_address_line_2_txt,
# MAGIC     id.main_address_state_txt,
# MAGIC     id.main_address_country_txt,
# MAGIC     id.alternate_address_line_2_txt,
# MAGIC     id.alternate_address_country_txt,
# MAGIC     id.alternate_address_state_txt,
# MAGIC     id.sa_main_address_line_2_txt,
# MAGIC     id.sa_main_address_country_txt,
# MAGIC     id.sa_main_address_state_txt,
# MAGIC     id.supplier_status_effective_dt,
# MAGIC     id.supplier_conversion_cd,
# MAGIC     id.mega_supplier_cd,
# MAGIC     id.super_supplier_cd,
# MAGIC     id.data_supplied_competitor_ind,
# MAGIC     id.data_supplied_own_ind,
# MAGIC     id.super_vendor_cd,
# MAGIC     id.super_vendor_nm,
# MAGIC     id.mn_comp_cd,
# MAGIC     id.mn_comp_nm,
# MAGIC     id.country_cd,
# MAGIC     id.country_nm,
# MAGIC     id.country_formal_nm,
# MAGIC     id.comp_cd,
# MAGIC     id.comp_nm,
# MAGIC     id.bus_pillar_cd,
# MAGIC     id.bus_pillar_nm,
# MAGIC     id.pillar_state_cd,
# MAGIC     id.pillar_state_nm,
# MAGIC     id.pillar_state_num,
# MAGIC     id.edi_cd,
# MAGIC     id.edi_optn_ind,
# MAGIC     id.outbnd_po_ind,
# MAGIC     id.po_func_ack_ind,
# MAGIC     id.inbnd_po_ack_ind,
# MAGIC     id.adv_shp_ind,
# MAGIC     id.inbnd_inv_ind,
# MAGIC     id.etrade_ind,
# MAGIC     id.expr_rcpt_ind,
# MAGIC     id.royal_supp_ind,
# MAGIC     id.cds_sup_reg_num,
# MAGIC     id.buyer_num,
# MAGIC     id.payment_days,
# MAGIC     id.vend_account_grp_code,
# MAGIC     id.purch_pool_id,
# MAGIC     id.tax_group,
# MAGIC     id.is_tax_exempt,
# MAGIC     id.change_request_enabled,
# MAGIC     id.abn,
# MAGIC     id.credit_max,
# MAGIC     id.currency,
# MAGIC     id.delivery_term,
# MAGIC     id.hold_status,
# MAGIC     id.default_po_invent_location,
# MAGIC     id.default_po_invent_site_id,
# MAGIC     id.payment_day_id,
# MAGIC     id.payment_method,
# MAGIC     id.is_small_business,
# MAGIC     id.vend_group_name,
# MAGIC     id.vend_state_national,
# MAGIC     id.vend_delete_status_change_dt,
# MAGIC     id.vend_distribution_method,
# MAGIC     id.metpay_finance_tier,
# MAGIC     id.compliance_pgm,
# MAGIC     id.prom_claim_type,
# MAGIC     id.credit_paym_term_id,
# MAGIC     id.vend_private_label,
# MAGIC     id.po_sub_mode,
# MAGIC     id.default_backorder_setting,
# MAGIC     id.default_item_cover_lead_time,
# MAGIC     id.default_item_cover_wh,
# MAGIC     id.po_email_addresses,
# MAGIC     id.default_planned_order_type,
# MAGIC     id.asn_reject_email,
# MAGIC     id.asn_setting,
# MAGIC     id.e_invoice_reject_email,
# MAGIC     id.e_invoice_setting,
# MAGIC     id.e_trade_setting,
# MAGIC     id.express_receipt_setting,
# MAGIC     id.fa_setting,
# MAGIC     id.po_a_setting,
# MAGIC     id.po_chng_sub_mode,
# MAGIC     id.assigned_site,
# MAGIC     id.assigned_wh,
# MAGIC     id.vend_parent_company_id,
# MAGIC     id.vend_legal_entity_name,
# MAGIC     id.vend_legal_entity_abn,
# MAGIC     id.vend_legal_entity_acn,
# MAGIC     id.vend_legal_entity_type,
# MAGIC     id.vend_parent_company,
# MAGIC     id.vend_legal_entity_id,
# MAGIC     id.orderer_name,
# MAGIC     id.kpf_netting_active,
# MAGIC     id.known_as,
# MAGIC     id.name_alias,
# MAGIC     id.case_deal_admin_fee,
# MAGIC     id.remit_to_country,
# MAGIC     id.remit_to_suburb,
# MAGIC     id.remit_to_state,
# MAGIC     id.remit_to_postcode,
# MAGIC     id.remit_to_street,
# MAGIC     id.broker_fax,
# MAGIC     id.broker_phone,
# MAGIC     id.remit_advise_method,
# MAGIC     id.warehouse_email_address,
# MAGIC     id.vendor_hash_key,
# MAGIC     id.eff_start_dt,
# MAGIC     id.eff_end_dt,
# MAGIC     id.active_flag,
# MAGIC     id.created_batch_no,
# MAGIC     id.updated_batch_no,
# MAGIC     CASE 
# MAGIC         WHEN id.action_type IN ('SCD_UPDATE', 'UPSERT')
# MAGIC             THEN ed.created_dt
# MAGIC         ELSE CURRENT_TIMESTAMP()
# MAGIC     END AS created_dt,
# MAGIC     CURRENT_TIMESTAMP() updated_dt,
# MAGIC     id.created_by,
# MAGIC     id.updated_by,
# MAGIC     id.source_system_cd,
# MAGIC     id.upsert_flag
# MAGIC FROM incoming_data AS id
# MAGIC LEFT JOIN existing_data AS ed
# MAGIC     ON ed.vendor_sk = id.vendor_sk
# MAGIC     AND ed.vendor_sk = id.vendor_sk
# MAGIC     AND ed.supplier_cd = id.supplier_cd
# MAGIC     AND ed.dataarea_id = id.dataarea_id
# MAGIC     AND ed.pillar_state_cd = id.pillar_state_cd
# MAGIC     AND ed.bus_pillar_cd = id.bus_pillar_cd
# MAGIC     AND ed.assigned_site = id.assigned_site
# MAGIC     AND ed.assigned_wh = id.assigned_wh
# MAGIC     AND ed.vendor_hash_key = id.vendor_hash_key
# MAGIC     AND ed.active_flag = id.active_flag
# MAGIC WHERE id.action_type <> 'NOCHANGE'
# MAGIC     --comment to stop syntax error

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC   merge into lh_cdm_cmn.dim_vendor as DBT_INTERNAL_DEST
# MAGIC       using dim_vendor__dbt_tmp as DBT_INTERNAL_SOURCE
# MAGIC       on DBT_INTERNAL_DEST.active_flag = 'Y' and 
# MAGIC                   DBT_INTERNAL_SOURCE.vendor_sk = DBT_INTERNAL_DEST.vendor_sk
# MAGIC                and 
# MAGIC                   DBT_INTERNAL_SOURCE.supplier_cd = DBT_INTERNAL_DEST.supplier_cd
# MAGIC                and 
# MAGIC                   DBT_INTERNAL_SOURCE.dataarea_id = DBT_INTERNAL_DEST.dataarea_id
# MAGIC                and 
# MAGIC                   DBT_INTERNAL_SOURCE.pillar_state_cd = DBT_INTERNAL_DEST.pillar_state_cd
# MAGIC                and 
# MAGIC                   DBT_INTERNAL_SOURCE.bus_pillar_cd = DBT_INTERNAL_DEST.bus_pillar_cd
# MAGIC                and 
# MAGIC                   DBT_INTERNAL_SOURCE.assigned_site = DBT_INTERNAL_DEST.assigned_site
# MAGIC                and 
# MAGIC                   DBT_INTERNAL_SOURCE.assigned_wh = DBT_INTERNAL_DEST.assigned_wh
# MAGIC                and 
# MAGIC                   DBT_INTERNAL_SOURCE.vendor_hash_key = DBT_INTERNAL_DEST.vendor_hash_key
# MAGIC                and 
# MAGIC                   DBT_INTERNAL_SOURCE.active_flag = DBT_INTERNAL_DEST.active_flag
# MAGIC       when matched then update set
# MAGIC             vendor_sk = DBT_INTERNAL_SOURCE.vendor_sk,
# MAGIC             dataarea_id = DBT_INTERNAL_SOURCE.dataarea_id,
# MAGIC             supplier_cd = DBT_INTERNAL_SOURCE.supplier_cd,
# MAGIC             supplier_nm = DBT_INTERNAL_SOURCE.supplier_nm,
# MAGIC             supp_stat_cd = DBT_INTERNAL_SOURCE.supp_stat_cd,
# MAGIC             internal_supp_ind = DBT_INTERNAL_SOURCE.internal_supp_ind,
# MAGIC             contr_wh_supp_ind = DBT_INTERNAL_SOURCE.contr_wh_supp_ind,
# MAGIC             aaw_supp_ind = DBT_INTERNAL_SOURCE.aaw_supp_ind,
# MAGIC             main_address_line_1_txt = DBT_INTERNAL_SOURCE.main_address_line_1_txt,
# MAGIC             main_address_suburb_txt = DBT_INTERNAL_SOURCE.main_address_suburb_txt,
# MAGIC             main_address_post_code_txt = DBT_INTERNAL_SOURCE.main_address_post_code_txt,
# MAGIC             ord_phone_num = DBT_INTERNAL_SOURCE.ord_phone_num,
# MAGIC             fax_num = DBT_INTERNAL_SOURCE.fax_num,
# MAGIC             alternate_address_line_1_txt = DBT_INTERNAL_SOURCE.alternate_address_line_1_txt,
# MAGIC             alternate_address_suburb_txt = DBT_INTERNAL_SOURCE.alternate_address_suburb_txt,
# MAGIC             alternate_address_post_cd_txt = DBT_INTERNAL_SOURCE.alternate_address_post_cd_txt,
# MAGIC             parent_comp_nm = DBT_INTERNAL_SOURCE.parent_comp_nm,
# MAGIC             ws_ind = DBT_INTERNAL_SOURCE.ws_ind,
# MAGIC             ret_ind = DBT_INTERNAL_SOURCE.ret_ind,
# MAGIC             supp_grade_nm = DBT_INTERNAL_SOURCE.supp_grade_nm,
# MAGIC             supp_type_nm = DBT_INTERNAL_SOURCE.supp_type_nm,
# MAGIC             ds_meth_nm = DBT_INTERNAL_SOURCE.ds_meth_nm,
# MAGIC             delete_dt = DBT_INTERNAL_SOURCE.delete_dt,
# MAGIC             sa_cd = DBT_INTERNAL_SOURCE.sa_cd,
# MAGIC             sa_nm = DBT_INTERNAL_SOURCE.sa_nm,
# MAGIC             sa_main_address_line_1_txt = DBT_INTERNAL_SOURCE.sa_main_address_line_1_txt,
# MAGIC             sa_main_address_suburb_txt = DBT_INTERNAL_SOURCE.sa_main_address_suburb_txt,
# MAGIC             sa_main_address_post_code_txt = DBT_INTERNAL_SOURCE.sa_main_address_post_code_txt,
# MAGIC             sa_supp_stat_cd = DBT_INTERNAL_SOURCE.sa_supp_stat_cd,
# MAGIC             sa_auto_mkt_ind = DBT_INTERNAL_SOURCE.sa_auto_mkt_ind,
# MAGIC             sa_fax_num = DBT_INTERNAL_SOURCE.sa_fax_num,
# MAGIC             sa_abn_num = DBT_INTERNAL_SOURCE.sa_abn_num,
# MAGIC             sa_tfr_brch_num = DBT_INTERNAL_SOURCE.sa_tfr_brch_num,
# MAGIC             sa_acct_phone_num = DBT_INTERNAL_SOURCE.sa_acct_phone_num,
# MAGIC             sa_create_dt = DBT_INTERNAL_SOURCE.sa_create_dt,
# MAGIC             sa_delete_dt = DBT_INTERNAL_SOURCE.sa_delete_dt,
# MAGIC             main_address_line_2_txt = DBT_INTERNAL_SOURCE.main_address_line_2_txt,
# MAGIC             main_address_state_txt = DBT_INTERNAL_SOURCE.main_address_state_txt,
# MAGIC             main_address_country_txt = DBT_INTERNAL_SOURCE.main_address_country_txt,
# MAGIC             alternate_address_line_2_txt = DBT_INTERNAL_SOURCE.alternate_address_line_2_txt,
# MAGIC             alternate_address_country_txt = DBT_INTERNAL_SOURCE.alternate_address_country_txt,
# MAGIC             alternate_address_state_txt = DBT_INTERNAL_SOURCE.alternate_address_state_txt,
# MAGIC             sa_main_address_line_2_txt = DBT_INTERNAL_SOURCE.sa_main_address_line_2_txt,
# MAGIC             sa_main_address_country_txt = DBT_INTERNAL_SOURCE.sa_main_address_country_txt,
# MAGIC             sa_main_address_state_txt = DBT_INTERNAL_SOURCE.sa_main_address_state_txt,
# MAGIC             supplier_status_effective_dt = DBT_INTERNAL_SOURCE.supplier_status_effective_dt,
# MAGIC             supplier_conversion_cd = DBT_INTERNAL_SOURCE.supplier_conversion_cd,
# MAGIC             mega_supplier_cd = DBT_INTERNAL_SOURCE.mega_supplier_cd,
# MAGIC             super_supplier_cd = DBT_INTERNAL_SOURCE.super_supplier_cd,
# MAGIC             data_supplied_competitor_ind = DBT_INTERNAL_SOURCE.data_supplied_competitor_ind,
# MAGIC             data_supplied_own_ind = DBT_INTERNAL_SOURCE.data_supplied_own_ind,
# MAGIC             super_vendor_cd = DBT_INTERNAL_SOURCE.super_vendor_cd,
# MAGIC             super_vendor_nm = DBT_INTERNAL_SOURCE.super_vendor_nm,
# MAGIC             mn_comp_cd = DBT_INTERNAL_SOURCE.mn_comp_cd,
# MAGIC             mn_comp_nm = DBT_INTERNAL_SOURCE.mn_comp_nm,
# MAGIC             country_cd = DBT_INTERNAL_SOURCE.country_cd,
# MAGIC             country_nm = DBT_INTERNAL_SOURCE.country_nm,
# MAGIC             country_formal_nm = DBT_INTERNAL_SOURCE.country_formal_nm,
# MAGIC             comp_cd = DBT_INTERNAL_SOURCE.comp_cd,
# MAGIC             comp_nm = DBT_INTERNAL_SOURCE.comp_nm,
# MAGIC             bus_pillar_cd = DBT_INTERNAL_SOURCE.bus_pillar_cd,
# MAGIC             bus_pillar_nm = DBT_INTERNAL_SOURCE.bus_pillar_nm,
# MAGIC             pillar_state_cd = DBT_INTERNAL_SOURCE.pillar_state_cd,
# MAGIC             pillar_state_nm = DBT_INTERNAL_SOURCE.pillar_state_nm,
# MAGIC             pillar_state_num = DBT_INTERNAL_SOURCE.pillar_state_num,
# MAGIC             edi_cd = DBT_INTERNAL_SOURCE.edi_cd,
# MAGIC             edi_optn_ind = DBT_INTERNAL_SOURCE.edi_optn_ind,
# MAGIC             outbnd_po_ind = DBT_INTERNAL_SOURCE.outbnd_po_ind,
# MAGIC             po_func_ack_ind = DBT_INTERNAL_SOURCE.po_func_ack_ind,
# MAGIC             inbnd_po_ack_ind = DBT_INTERNAL_SOURCE.inbnd_po_ack_ind,
# MAGIC             adv_shp_ind = DBT_INTERNAL_SOURCE.adv_shp_ind,
# MAGIC             inbnd_inv_ind = DBT_INTERNAL_SOURCE.inbnd_inv_ind,
# MAGIC             etrade_ind = DBT_INTERNAL_SOURCE.etrade_ind,
# MAGIC             expr_rcpt_ind = DBT_INTERNAL_SOURCE.expr_rcpt_ind,
# MAGIC             royal_supp_ind = DBT_INTERNAL_SOURCE.royal_supp_ind,
# MAGIC             cds_sup_reg_num = DBT_INTERNAL_SOURCE.cds_sup_reg_num,
# MAGIC             buyer_num = DBT_INTERNAL_SOURCE.buyer_num,
# MAGIC             payment_days = DBT_INTERNAL_SOURCE.payment_days,
# MAGIC             vend_account_grp_code = DBT_INTERNAL_SOURCE.vend_account_grp_code,
# MAGIC             purch_pool_id = DBT_INTERNAL_SOURCE.purch_pool_id,
# MAGIC             tax_group = DBT_INTERNAL_SOURCE.tax_group,
# MAGIC             is_tax_exempt = DBT_INTERNAL_SOURCE.is_tax_exempt,
# MAGIC             change_request_enabled = DBT_INTERNAL_SOURCE.change_request_enabled,
# MAGIC             abn = DBT_INTERNAL_SOURCE.abn,
# MAGIC             credit_max = DBT_INTERNAL_SOURCE.credit_max,
# MAGIC             currency = DBT_INTERNAL_SOURCE.currency,
# MAGIC             delivery_term = DBT_INTERNAL_SOURCE.delivery_term,
# MAGIC             hold_status = DBT_INTERNAL_SOURCE.hold_status,
# MAGIC             default_po_invent_location = DBT_INTERNAL_SOURCE.default_po_invent_location,
# MAGIC             default_po_invent_site_id = DBT_INTERNAL_SOURCE.default_po_invent_site_id,
# MAGIC             payment_day_id = DBT_INTERNAL_SOURCE.payment_day_id,
# MAGIC             payment_method = DBT_INTERNAL_SOURCE.payment_method,
# MAGIC             is_small_business = DBT_INTERNAL_SOURCE.is_small_business,
# MAGIC             vend_group_name = DBT_INTERNAL_SOURCE.vend_group_name,
# MAGIC             vend_state_national = DBT_INTERNAL_SOURCE.vend_state_national,
# MAGIC             vend_delete_status_change_dt = DBT_INTERNAL_SOURCE.vend_delete_status_change_dt,
# MAGIC             vend_distribution_method = DBT_INTERNAL_SOURCE.vend_distribution_method,
# MAGIC             metpay_finance_tier = DBT_INTERNAL_SOURCE.metpay_finance_tier,
# MAGIC             compliance_pgm = DBT_INTERNAL_SOURCE.compliance_pgm,
# MAGIC             prom_claim_type = DBT_INTERNAL_SOURCE.prom_claim_type,
# MAGIC             credit_paym_term_id = DBT_INTERNAL_SOURCE.credit_paym_term_id,
# MAGIC             vend_private_label = DBT_INTERNAL_SOURCE.vend_private_label,
# MAGIC             po_sub_mode = DBT_INTERNAL_SOURCE.po_sub_mode,
# MAGIC             default_backorder_setting = DBT_INTERNAL_SOURCE.default_backorder_setting,
# MAGIC             default_item_cover_lead_time = DBT_INTERNAL_SOURCE.default_item_cover_lead_time,
# MAGIC             default_item_cover_wh = DBT_INTERNAL_SOURCE.default_item_cover_wh,
# MAGIC             po_email_addresses = DBT_INTERNAL_SOURCE.po_email_addresses,
# MAGIC             default_planned_order_type = DBT_INTERNAL_SOURCE.default_planned_order_type,
# MAGIC             asn_reject_email = DBT_INTERNAL_SOURCE.asn_reject_email,
# MAGIC             asn_setting = DBT_INTERNAL_SOURCE.asn_setting,
# MAGIC             e_invoice_reject_email = DBT_INTERNAL_SOURCE.e_invoice_reject_email,
# MAGIC             e_invoice_setting = DBT_INTERNAL_SOURCE.e_invoice_setting,
# MAGIC             e_trade_setting = DBT_INTERNAL_SOURCE.e_trade_setting,
# MAGIC             express_receipt_setting = DBT_INTERNAL_SOURCE.express_receipt_setting,
# MAGIC             fa_setting = DBT_INTERNAL_SOURCE.fa_setting,
# MAGIC             po_a_setting = DBT_INTERNAL_SOURCE.po_a_setting,
# MAGIC             po_chng_sub_mode = DBT_INTERNAL_SOURCE.po_chng_sub_mode,
# MAGIC             assigned_site = DBT_INTERNAL_SOURCE.assigned_site,
# MAGIC             assigned_wh = DBT_INTERNAL_SOURCE.assigned_wh,
# MAGIC             vend_parent_company_id = DBT_INTERNAL_SOURCE.vend_parent_company_id,
# MAGIC             vend_legal_entity_name = DBT_INTERNAL_SOURCE.vend_legal_entity_name,
# MAGIC             vend_legal_entity_abn = DBT_INTERNAL_SOURCE.vend_legal_entity_abn,
# MAGIC             vend_legal_entity_acn = DBT_INTERNAL_SOURCE.vend_legal_entity_acn,
# MAGIC             vend_legal_entity_type = DBT_INTERNAL_SOURCE.vend_legal_entity_type,
# MAGIC             vend_parent_company = DBT_INTERNAL_SOURCE.vend_parent_company,
# MAGIC             vend_legal_entity_id = DBT_INTERNAL_SOURCE.vend_legal_entity_id,
# MAGIC             orderer_name = DBT_INTERNAL_SOURCE.orderer_name,
# MAGIC             kpf_netting_active = DBT_INTERNAL_SOURCE.kpf_netting_active,
# MAGIC             known_as = DBT_INTERNAL_SOURCE.known_as,
# MAGIC             name_alias = DBT_INTERNAL_SOURCE.name_alias,
# MAGIC             case_deal_admin_fee = DBT_INTERNAL_SOURCE.case_deal_admin_fee,
# MAGIC             remit_to_country = DBT_INTERNAL_SOURCE.remit_to_country,
# MAGIC             remit_to_suburb = DBT_INTERNAL_SOURCE.remit_to_suburb,
# MAGIC             remit_to_state = DBT_INTERNAL_SOURCE.remit_to_state,
# MAGIC             remit_to_postcode = DBT_INTERNAL_SOURCE.remit_to_postcode,
# MAGIC             remit_to_street = DBT_INTERNAL_SOURCE.remit_to_street,
# MAGIC             broker_fax = DBT_INTERNAL_SOURCE.broker_fax,
# MAGIC             broker_phone = DBT_INTERNAL_SOURCE.broker_phone,
# MAGIC             remit_advise_method = DBT_INTERNAL_SOURCE.remit_advise_method,
# MAGIC             warehouse_email_address = DBT_INTERNAL_SOURCE.warehouse_email_address,
# MAGIC             vendor_hash_key = DBT_INTERNAL_SOURCE.vendor_hash_key,
# MAGIC             eff_start_dt = DBT_INTERNAL_SOURCE.eff_start_dt,
# MAGIC             eff_end_dt = DBT_INTERNAL_SOURCE.eff_end_dt,
# MAGIC             active_flag = DBT_INTERNAL_SOURCE.active_flag,
# MAGIC             created_batch_no = DBT_INTERNAL_SOURCE.created_batch_no,
# MAGIC             updated_batch_no = DBT_INTERNAL_SOURCE.updated_batch_no,
# MAGIC             created_dt = DBT_INTERNAL_SOURCE.created_dt,
# MAGIC             updated_dt = DBT_INTERNAL_SOURCE.updated_dt,
# MAGIC             created_by = DBT_INTERNAL_SOURCE.created_by,
# MAGIC             updated_by = DBT_INTERNAL_SOURCE.updated_by,
# MAGIC             source_system_cd = DBT_INTERNAL_SOURCE.source_system_cd,
# MAGIC             upsert_flag = DBT_INTERNAL_SOURCE.upsert_flag
# MAGIC       when not matched then insert (vendor_sk, dataarea_id, supplier_cd, supplier_nm, supp_stat_cd, internal_supp_ind, contr_wh_supp_ind, aaw_supp_ind, main_address_line_1_txt, main_address_suburb_txt, main_address_post_code_txt, ord_phone_num, fax_num, alternate_address_line_1_txt, alternate_address_suburb_txt, alternate_address_post_cd_txt, parent_comp_nm, ws_ind, ret_ind, supp_grade_nm, supp_type_nm, ds_meth_nm, delete_dt, sa_cd, sa_nm, sa_main_address_line_1_txt, sa_main_address_suburb_txt, sa_main_address_post_code_txt, sa_supp_stat_cd, sa_auto_mkt_ind, sa_fax_num, sa_abn_num, sa_tfr_brch_num, sa_acct_phone_num, sa_create_dt, sa_delete_dt, main_address_line_2_txt, main_address_state_txt, main_address_country_txt, alternate_address_line_2_txt, alternate_address_country_txt, alternate_address_state_txt, sa_main_address_line_2_txt, sa_main_address_country_txt, sa_main_address_state_txt, supplier_status_effective_dt, supplier_conversion_cd, mega_supplier_cd, super_supplier_cd, data_supplied_competitor_ind, data_supplied_own_ind, super_vendor_cd, super_vendor_nm, mn_comp_cd, mn_comp_nm, country_cd, country_nm, country_formal_nm, comp_cd, comp_nm, bus_pillar_cd, bus_pillar_nm, pillar_state_cd, pillar_state_nm, pillar_state_num, edi_cd, edi_optn_ind, outbnd_po_ind, po_func_ack_ind, inbnd_po_ack_ind, adv_shp_ind, inbnd_inv_ind, etrade_ind, expr_rcpt_ind, royal_supp_ind, cds_sup_reg_num, buyer_num, payment_days, vend_account_grp_code, purch_pool_id, tax_group, is_tax_exempt, change_request_enabled, abn, credit_max, currency, delivery_term, hold_status, default_po_invent_location, default_po_invent_site_id, payment_day_id, payment_method, is_small_business, vend_group_name, vend_state_national, vend_delete_status_change_dt, vend_distribution_method, metpay_finance_tier, compliance_pgm, prom_claim_type, credit_paym_term_id, vend_private_label, po_sub_mode, default_backorder_setting, default_item_cover_lead_time, default_item_cover_wh, po_email_addresses, default_planned_order_type, asn_reject_email, asn_setting, e_invoice_reject_email, e_invoice_setting, e_trade_setting, express_receipt_setting, fa_setting, po_a_setting, po_chng_sub_mode, assigned_site, assigned_wh, vend_parent_company_id, vend_legal_entity_name, vend_legal_entity_abn, vend_legal_entity_acn, vend_legal_entity_type, vend_parent_company, vend_legal_entity_id, orderer_name, kpf_netting_active, known_as, name_alias, case_deal_admin_fee, remit_to_country, remit_to_suburb, remit_to_state, remit_to_postcode, remit_to_street, broker_fax, broker_phone, remit_advise_method, warehouse_email_address, vendor_hash_key, eff_start_dt, eff_end_dt, active_flag, created_batch_no, updated_batch_no, created_dt, updated_dt, created_by, updated_by, source_system_cd, upsert_flag)
# MAGIC       values (DBT_INTERNAL_SOURCE.vendor_sk, DBT_INTERNAL_SOURCE.dataarea_id, DBT_INTERNAL_SOURCE.supplier_cd, DBT_INTERNAL_SOURCE.supplier_nm, DBT_INTERNAL_SOURCE.supp_stat_cd, DBT_INTERNAL_SOURCE.internal_supp_ind, DBT_INTERNAL_SOURCE.contr_wh_supp_ind, DBT_INTERNAL_SOURCE.aaw_supp_ind, DBT_INTERNAL_SOURCE.main_address_line_1_txt, DBT_INTERNAL_SOURCE.main_address_suburb_txt, DBT_INTERNAL_SOURCE.main_address_post_code_txt, DBT_INTERNAL_SOURCE.ord_phone_num, DBT_INTERNAL_SOURCE.fax_num, DBT_INTERNAL_SOURCE.alternate_address_line_1_txt, DBT_INTERNAL_SOURCE.alternate_address_suburb_txt, DBT_INTERNAL_SOURCE.alternate_address_post_cd_txt, DBT_INTERNAL_SOURCE.parent_comp_nm, DBT_INTERNAL_SOURCE.ws_ind, DBT_INTERNAL_SOURCE.ret_ind, DBT_INTERNAL_SOURCE.supp_grade_nm, DBT_INTERNAL_SOURCE.supp_type_nm, DBT_INTERNAL_SOURCE.ds_meth_nm, DBT_INTERNAL_SOURCE.delete_dt, DBT_INTERNAL_SOURCE.sa_cd, DBT_INTERNAL_SOURCE.sa_nm, DBT_INTERNAL_SOURCE.sa_main_address_line_1_txt, DBT_INTERNAL_SOURCE.sa_main_address_suburb_txt, DBT_INTERNAL_SOURCE.sa_main_address_post_code_txt, DBT_INTERNAL_SOURCE.sa_supp_stat_cd, DBT_INTERNAL_SOURCE.sa_auto_mkt_ind, DBT_INTERNAL_SOURCE.sa_fax_num, DBT_INTERNAL_SOURCE.sa_abn_num, DBT_INTERNAL_SOURCE.sa_tfr_brch_num, DBT_INTERNAL_SOURCE.sa_acct_phone_num, DBT_INTERNAL_SOURCE.sa_create_dt, DBT_INTERNAL_SOURCE.sa_delete_dt, DBT_INTERNAL_SOURCE.main_address_line_2_txt, DBT_INTERNAL_SOURCE.main_address_state_txt, DBT_INTERNAL_SOURCE.main_address_country_txt, DBT_INTERNAL_SOURCE.alternate_address_line_2_txt, DBT_INTERNAL_SOURCE.alternate_address_country_txt, DBT_INTERNAL_SOURCE.alternate_address_state_txt, DBT_INTERNAL_SOURCE.sa_main_address_line_2_txt, DBT_INTERNAL_SOURCE.sa_main_address_country_txt, DBT_INTERNAL_SOURCE.sa_main_address_state_txt, DBT_INTERNAL_SOURCE.supplier_status_effective_dt, DBT_INTERNAL_SOURCE.supplier_conversion_cd, DBT_INTERNAL_SOURCE.mega_supplier_cd, DBT_INTERNAL_SOURCE.super_supplier_cd, DBT_INTERNAL_SOURCE.data_supplied_competitor_ind, DBT_INTERNAL_SOURCE.data_supplied_own_ind, DBT_INTERNAL_SOURCE.super_vendor_cd, DBT_INTERNAL_SOURCE.super_vendor_nm, DBT_INTERNAL_SOURCE.mn_comp_cd, DBT_INTERNAL_SOURCE.mn_comp_nm, DBT_INTERNAL_SOURCE.country_cd, DBT_INTERNAL_SOURCE.country_nm, DBT_INTERNAL_SOURCE.country_formal_nm, DBT_INTERNAL_SOURCE.comp_cd, DBT_INTERNAL_SOURCE.comp_nm, DBT_INTERNAL_SOURCE.bus_pillar_cd, DBT_INTERNAL_SOURCE.bus_pillar_nm, DBT_INTERNAL_SOURCE.pillar_state_cd, DBT_INTERNAL_SOURCE.pillar_state_nm, DBT_INTERNAL_SOURCE.pillar_state_num, DBT_INTERNAL_SOURCE.edi_cd, DBT_INTERNAL_SOURCE.edi_optn_ind, DBT_INTERNAL_SOURCE.outbnd_po_ind, DBT_INTERNAL_SOURCE.po_func_ack_ind, DBT_INTERNAL_SOURCE.inbnd_po_ack_ind, DBT_INTERNAL_SOURCE.adv_shp_ind, DBT_INTERNAL_SOURCE.inbnd_inv_ind, DBT_INTERNAL_SOURCE.etrade_ind, DBT_INTERNAL_SOURCE.expr_rcpt_ind, DBT_INTERNAL_SOURCE.royal_supp_ind, DBT_INTERNAL_SOURCE.cds_sup_reg_num, DBT_INTERNAL_SOURCE.buyer_num, DBT_INTERNAL_SOURCE.payment_days, DBT_INTERNAL_SOURCE.vend_account_grp_code, DBT_INTERNAL_SOURCE.purch_pool_id, DBT_INTERNAL_SOURCE.tax_group, DBT_INTERNAL_SOURCE.is_tax_exempt, DBT_INTERNAL_SOURCE.change_request_enabled, DBT_INTERNAL_SOURCE.abn, DBT_INTERNAL_SOURCE.credit_max, DBT_INTERNAL_SOURCE.currency, DBT_INTERNAL_SOURCE.delivery_term, DBT_INTERNAL_SOURCE.hold_status, DBT_INTERNAL_SOURCE.default_po_invent_location, DBT_INTERNAL_SOURCE.default_po_invent_site_id, DBT_INTERNAL_SOURCE.payment_day_id, DBT_INTERNAL_SOURCE.payment_method, DBT_INTERNAL_SOURCE.is_small_business, DBT_INTERNAL_SOURCE.vend_group_name, DBT_INTERNAL_SOURCE.vend_state_national, DBT_INTERNAL_SOURCE.vend_delete_status_change_dt, DBT_INTERNAL_SOURCE.vend_distribution_method, DBT_INTERNAL_SOURCE.metpay_finance_tier, DBT_INTERNAL_SOURCE.compliance_pgm, DBT_INTERNAL_SOURCE.prom_claim_type, DBT_INTERNAL_SOURCE.credit_paym_term_id, DBT_INTERNAL_SOURCE.vend_private_label, DBT_INTERNAL_SOURCE.po_sub_mode, DBT_INTERNAL_SOURCE.default_backorder_setting, DBT_INTERNAL_SOURCE.default_item_cover_lead_time, DBT_INTERNAL_SOURCE.default_item_cover_wh, DBT_INTERNAL_SOURCE.po_email_addresses, DBT_INTERNAL_SOURCE.default_planned_order_type, DBT_INTERNAL_SOURCE.asn_reject_email, DBT_INTERNAL_SOURCE.asn_setting, DBT_INTERNAL_SOURCE.e_invoice_reject_email, DBT_INTERNAL_SOURCE.e_invoice_setting, DBT_INTERNAL_SOURCE.e_trade_setting, DBT_INTERNAL_SOURCE.express_receipt_setting, DBT_INTERNAL_SOURCE.fa_setting, DBT_INTERNAL_SOURCE.po_a_setting, DBT_INTERNAL_SOURCE.po_chng_sub_mode, DBT_INTERNAL_SOURCE.assigned_site, DBT_INTERNAL_SOURCE.assigned_wh, DBT_INTERNAL_SOURCE.vend_parent_company_id, DBT_INTERNAL_SOURCE.vend_legal_entity_name, DBT_INTERNAL_SOURCE.vend_legal_entity_abn, DBT_INTERNAL_SOURCE.vend_legal_entity_acn, DBT_INTERNAL_SOURCE.vend_legal_entity_type, DBT_INTERNAL_SOURCE.vend_parent_company, DBT_INTERNAL_SOURCE.vend_legal_entity_id, DBT_INTERNAL_SOURCE.orderer_name, DBT_INTERNAL_SOURCE.kpf_netting_active, DBT_INTERNAL_SOURCE.known_as, DBT_INTERNAL_SOURCE.name_alias, DBT_INTERNAL_SOURCE.case_deal_admin_fee, DBT_INTERNAL_SOURCE.remit_to_country, DBT_INTERNAL_SOURCE.remit_to_suburb, DBT_INTERNAL_SOURCE.remit_to_state, DBT_INTERNAL_SOURCE.remit_to_postcode, DBT_INTERNAL_SOURCE.remit_to_street, DBT_INTERNAL_SOURCE.broker_fax, DBT_INTERNAL_SOURCE.broker_phone, DBT_INTERNAL_SOURCE.remit_advise_method, DBT_INTERNAL_SOURCE.warehouse_email_address, DBT_INTERNAL_SOURCE.vendor_hash_key, DBT_INTERNAL_SOURCE.eff_start_dt, DBT_INTERNAL_SOURCE.eff_end_dt, DBT_INTERNAL_SOURCE.active_flag, DBT_INTERNAL_SOURCE.created_batch_no, DBT_INTERNAL_SOURCE.updated_batch_no, DBT_INTERNAL_SOURCE.created_dt, DBT_INTERNAL_SOURCE.updated_dt, DBT_INTERNAL_SOURCE.created_by, DBT_INTERNAL_SOURCE.updated_by, DBT_INTERNAL_SOURCE.source_system_cd, DBT_INTERNAL_SOURCE.upsert_flag)

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }
