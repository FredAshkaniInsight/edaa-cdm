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
CREATE TABLE IF NOT EXISTS lh_cdm_int.dim_vendor_base (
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
    create or replace temporary view dim_vendor_base__dbt_tmp as
WITH fabric_seq_start
AS (
    SELECT 2000000000 AS FABRICSEQSTART
),
    -- Get the current max ID from the target table
current_max_id
AS (
    SELECT COALESCE(MAX(VENDOR_SK), 0) AS CurrentMaxId FROM lh_cdm_int.dim_vendor_base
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
CTE_INVOICE
AS (
    SELECT party,
        street,
        countryregionid,
        city,
        STATE,
        zipcode
    FROM (
        SELECT ROW_NUMBER() OVER (
                PARTITION BY invpartyLocation.party ORDER BY invpartyLocation.party
                ) AS rn,
            invpartyLocation.party AS party,
            invlogisticsPostalAddress.street AS street,
            invlogisticsPostalAddress.countryregionid AS countryregionid,
            invlogisticsPostalAddress.city AS city,
            invlogisticsPostalAddress.STATE AS STATE,
            invlogisticsPostalAddress.zipcode AS zipcode
        FROM lh_sc_d365.logisticspostaladdress AS invlogisticsPostalAddress
        LEFT JOIN lh_sc_d365.logisticslocation AS invlocation ON invlocation.recid = invlogisticsPostalAddress.location
        JOIN lh_sc_d365.dirpartylocation AS invpartyLocation ON invpartyLocation.location = invlocation.recid
        LEFT JOIN lh_sc_d365.dirpartylocationrole AS invpartyLocationRole ON invpartyLocationRole.partylocation = invpartyLocation.recid
            AND invpartyLocationRole.locationrole = invpartyLocation.recid
        LEFT JOIN (
            SELECT dplrii.*,
                llri.name AS llri_name,
                llri.type AS llri_type
            FROM lh_sc_d365.dirpartylocationrole AS dplrii
            INNER JOIN lh_sc_d365.logisticslocationrole AS llri ON llri.recid = dplrii.locationrole
                AND llri.type = 1
            ) dplri ON dplri.partylocation = invpartyLocation.recid
        WHERE invlogisticsPostalAddress.validfrom <= CURRENT_TIMESTAMP()
            AND invlogisticsPostalAddress.validto >= CURRENT_TIMESTAMP()
            AND llri_type = 1
        ) D
    WHERE rn = 1
    ),
CTE_DELIVERY
AS (
    SELECT party,
        street,
        countryregionid,
        city,
        state,
        zipcode
    FROM (
        SELECT ROW_NUMBER() OVER (
                PARTITION BY dlvpartyLocation.party ORDER BY dlvpartyLocation.party
                ) AS rn,
            dlvpartyLocation.party AS party,
            dlvlogisticsPostalAddress.street AS street,
            dlvlogisticsPostalAddress.countryregionid AS countryregionid,
            dlvlogisticsPostalAddress.city AS city,
            dlvlogisticsPostalAddress.state AS state,
            dlvlogisticsPostalAddress.zipcode AS zipcode
        FROM lh_sc_d365.logisticspostaladdress AS dlvlogisticsPostalAddress
        LEFT JOIN lh_sc_d365.logisticslocation AS dlvlocation ON dlvlocation.recid = dlvlogisticsPostalAddress.location
        JOIN lh_sc_d365.dirpartylocation AS dlvpartyLocation ON dlvpartyLocation.location = dlvlocation.recid
        LEFT JOIN lh_sc_d365.dirpartylocationrole AS dlvpartyLocationRole ON dlvpartyLocationRole.partylocation = dlvpartyLocation.recid
            AND dlvpartyLocationRole.locationrole = dlvpartyLocation.recid
        LEFT JOIN (
            SELECT dplrii.*,
                llri.name AS llri_name,
                llri.type AS llri_type
            FROM lh_sc_d365.dirpartylocationrole AS dplrii
            INNER JOIN lh_sc_d365.logisticslocationrole AS llri ON llri.recid = dplrii.locationrole
                AND llri.type = 2
            ) dplri ON dplri.partylocation = dlvpartyLocation.recid
        WHERE dlvlogisticsPostalAddress.validfrom <= CURRENT_TIMESTAMP()
            AND dlvlogisticsPostalAddress.validto >= CURRENT_TIMESTAMP()
            AND llri_type = 2
        ) D
    WHERE rn = 1
    ),
CTE_BUS_PILLAR
AS (
    SELECT DISTINCT il.dataareaid AS DATAAREAID,
        mik.met_businesspillar AS BUS_PILLAR_CD,
        lpa.STATE AS PILLAR_STATE_CD
    FROM lh_sc_d365.inventlocation AS il
    LEFT JOIN lh_sc_d365.met_industrykeysetup AS mik ON il.metwhsubentity = mik.met_industrykey
    LEFT JOIN lh_sc_d365.inventlocationlogisticslocation AS illl ON il.recid = illl.inventlocation
    LEFT JOIN lh_sc_d365.logisticslocation AS ll ON illl.location = ll.recid
    LEFT JOIN lh_sc_d365.logisticspostaladdress AS lpa ON ll.recid = lpa.location
        AND lpa.validfrom <= CURRENT_TIMESTAMP()
        AND lpa.validto   >= CURRENT_TIMESTAMP()
    WHERE mik.met_businesspillar IS NOT NULL
    ),
CTE_WAREHOUSE 
AS (
SELECT 
    vt.dataareaid AS dataarea_id,
    vt.accountnum AS supplier_cd,
    miks.met_businesspillar AS bus_pillar_cd,
    CASE 
        WHEN vt.accountnum LIKE '11%'
            THEN 'NSW'
        WHEN vt.accountnum LIKE '12%'
            THEN 'VIC'
        WHEN vt.accountnum LIKE '13%'
            THEN 'QLD'
        WHEN vt.accountnum LIKE '14%'
            THEN 'WA'
        WHEN vt.accountnum LIKE '15%'
            THEN 'SA'
        WHEN vt.accountnum LIKE '16%'
            THEN 'NT'
        WHEN vt.accountnum LIKE '17%'
            THEN 'TAS'
        WHEN vt.accountnum LIKE '18%'
            THEN 'ACT'
        END AS pillar_statae_cd,
    mvss.assignedsite AS assigned_site,
    mvss.assignedwh AS assigned_wh,
    ROW_NUMBER() OVER (
        PARTITION BY vt.accountnum,
        miks.met_businesspillar
        ORDER BY mvss.assignedwh -- Added to align the granularity of records as the grabularity in D365 is two level below HANA.
        ) AS rn
    FROM lh_sc_d365.vendtable AS vt
    LEFT JOIN lh_sc_d365.metvendsitesettingssetup AS mvss ON vt.accountnum = mvss.assignedvendoraccount
        AND vt.dataareaid = mvss.dataareaid
    LEFT JOIN lh_sc_d365.inventsite AS isite ON mvss.assignedsite = isite.siteid
        AND isite.dataareaid = vt.dataareaid
    LEFT JOIN lh_sc_d365.inventlocation AS iloc ON mvss.assignedwh = iloc.inventlocationid
        AND iloc.dataareaid = vt.dataareaid
        AND iloc.inventlocationtype = '0' -- Ensure the location type is '0'
    LEFT JOIN lh_sc_d365.met_industrykeysetup AS miks ON iloc.metwhsubentity = miks.met_industrykey
    WHERE vt.vendgroup = 'TVBF'
        AND vt.dataareaid IN (1000, 2000)
    ),
CTE_D365
AS (
    SELECT 
        ROW_NUMBER() OVER ( ORDER BY (SELECT NULL)) + (SELECT NewMaxId FROM new_max_id) AS VENDOR_SK,
        vt.dataareaid AS DATAAREA_ID,
        vt.accountnum AS SUPPLIER_CD,
        dpt.name AS SUPPLIER_NM,
        CASE 
            WHEN mvt.vendstatus = 0
                THEN 'Active'
            WHEN mvt.vendstatus = 1
                THEN 'Pending Delete'
            WHEN mvt.vendstatus = 2
                THEN 'Suspended'
            WHEN mvt.vendstatus = 3
                THEN 'Delete'
            WHEN mvt.vendstatus = 4
                THEN 'Blank'
            ELSE 'Unknown'
            END AS SUPP_STAT_CD,
        NULL AS INTERNAL_SUPP_IND,
        NULL AS CONTR_WH_SUPP_IND,
        NULL AS AAW_SUPP_IND,
        NULL AS MAIN_ADDRESS_LINE_1_TXT,
        NULL AS MAIN_ADDRESS_SUBURB_TXT,
        NULL AS MAIN_ADDRESS_POST_CODE_TXT,
        NULL AS ORD_PHONE_NUM,
        NULL AS FAX_NUM,
        NULL AS ALTERNATE_ADDRESS_LINE_1_TXT,
        NULL AS ALTERNATE_ADDRESS_SUBURB_TXT,
        NULL AS ALTERNATE_ADDRESS_POST_CD_TXT,
        mvpc.vendparentcompanyname AS PARENT_COMP_NM,
        NULL AS WS_IND,
        NULL AS RET_IND,
        NULL AS SUPP_GRADE_NM,
        NULL AS SUPP_TYPE_NM,
        NULL AS DS_METH_NM,
        NULL AS DELETE_DT,
        CASE 
            WHEN vt.vendgroup = 'ZTV1'
                THEN vt.accountnum
            ELSE invoiceaccount
            END AS SA_CD,
        dpt.name AS SA_NM,
        NULL AS SA_MAIN_ADDRESS_LINE_1_TXT,
        NULL AS SA_MAIN_ADDRESS_SUBURB_TXT,
        NULL AS SA_MAIN_ADDRESS_POST_CODE_TXT,
        NULL AS SA_SUPP_STAT_CD,
        NULL AS SA_AUTO_MKT_IND,
        NULL AS SA_FAX_NUM,
        NULL AS SA_ABN_NUM,
        NULL AS SA_TFR_BRCH_NUM,
        NULL AS SA_ACCT_PHONE_NUM,
        NULL AS SA_CREATE_DT,
        NULL AS SA_DELETE_DT,
        NULL AS MAIN_ADDRESS_LINE_2_TXT,
        NULL AS MAIN_ADDRESS_STATE_TXT,
        NULL AS MAIN_ADDRESS_COUNTRY_TXT,
        NULL AS ALTERNATE_ADDRESS_LINE_2_TXT,
        NULL AS ALTERNATE_ADDRESS_COUNTRY_TXT,
        NULL AS ALTERNATE_ADDRESS_STATE_TXT,
        NULL AS SA_MAIN_ADDRESS_LINE_2_TXT,
        NULL AS SA_MAIN_ADDRESS_COUNTRY_TXT,
        NULL AS SA_MAIN_ADDRESS_STATE_TXT,
        NULL AS SUPPLIER_STATUS_EFFECTIVE_DT,
        NULL AS SUPPLIER_CONVERSION_CD,
        NULL AS MEGA_SUPPLIER_CD,
        NULL AS SUPER_SUPPLIER_CD,
        NULL AS DATA_SUPPLIED_COMPETITOR_IND,
        NULL AS DATA_SUPPLIED_OWN_IND,
        NULL AS SUPER_VENDOR_CD,
        NULL AS SUPER_VENDOR_NM,
        NULL AS MN_COMP_CD,
        NULL AS MN_COMP_NM,
        NULL AS COUNTRY_CD,
        NULL AS COUNTRY_NM,
        NULL AS COUNTRY_FORMAL_NM,
        NULL AS COMP_CD,
        NULL AS COMP_NM,
        CASE 
            WHEN vt.vendgroup = 'ZTV1'
                THEN cbp.BUS_PILLAR_CD
            ELSE miks.met_businesspillar
            END AS BUS_PILLAR_CD,
        -- miks.met_businesspillar AS BUS_PILLAR_CD,
        NULL AS BUS_PILLAR_NM,
        CASE 
            WHEN vt.accountnum LIKE '11%'
                THEN 'NSW'
            WHEN vt.accountnum LIKE '12%'
                THEN 'VIC'
            WHEN vt.accountnum LIKE '13%'
                THEN 'QLD'
            WHEN vt.accountnum LIKE '14%'
                THEN 'WA'
            WHEN vt.accountnum LIKE '15%'
                THEN 'SA'
            WHEN vt.accountnum LIKE '16%'
                THEN 'NT'
            WHEN vt.accountnum LIKE '17%'
                THEN 'TAS'
            WHEN vt.accountnum LIKE '18%'
                THEN 'ACT'
            WHEN vt.vendgroup = 'ZTV1'
                THEN cbp.PILLAR_STATE_CD
            ELSE cin.STATE
            END AS PILLAR_STATE_CD,
        NULL AS PILLAR_STATE_NM,
        NULL AS PILLAR_STATE_NUM,
        NULL AS EDI_CD,
        NULL AS EDI_OPTN_IND,
        NULL AS OUTBND_PO_IND,
        NULL AS PO_FUNC_ACK_IND,
        NULL AS INBND_PO_ACK_IND,
        NULL AS ADV_SHP_IND,
        NULL AS INBND_INV_IND,
        NULL AS ETRADE_IND,
        NULL AS EXPR_RCPT_IND,
        NULL AS ROYAL_SUPP_IND,
        tr.registrationnumber AS CDS_SUP_REG_NUM,
        mvss.itembuyergroupid AS BUYER_NUM,
        -- New fields from D365
        --vendtable
        vt.paymtermid AS PAYMENT_DAYS,
        vt.vendgroup AS VEND_ACCOUNT_GRP_CODE,
        vt.purchpoolid AS PURCH_POOL_ID,
        vt.taxgroup AS TAX_GROUP,
        CASE 
            WHEN vt.taxgroup = 'EXEMPT'
                THEN 'Y'
            ELSE 'N'
            END AS IS_TAX_EXEMPT,
        vt.changerequestenabled AS CHANGE_REQUEST_ENABLED,
        vt.vatnum AS ABN,
        vt.creditmax AS CREDIT_MAX,
        vt.currency AS CURRENCY,
        vt.dlvterm AS DELIVERY_TERM,
        CASE 
            WHEN vt.blocked = 0
                THEN 'No'
            WHEN vt.blocked = 1
                THEN 'Tax Invoice'
            WHEN vt.blocked = 2
                THEN 'All'
            WHEN vt.blocked = 3
                THEN 'Payment'
            WHEN vt.blocked = 4
                THEN 'Requisition'
            WHEN vt.blocked = 5
                THEN 'Never'
            ELSE 'Unknown'
            END AS HOLD_STATUS,
        vt.inventlocation AS DEFAULT_PO_INVENT_LOCATION,
        vt.inventsiteid AS DEFAULT_PO_INVENT_SITE_ID,
        vt.paymdayid AS PAYMENT_DAY_ID,
        vt.paymmode AS PAYMENT_METHOD,
        vt.smallbusiness AS IS_SMALL_BUSINESS,
        --vendgroup
        vgrp.name AS VEND_GROUP_NAME,
        --metvend
        mvt.vendstatenationalsuppliersetting AS VEND_STATE_NATIONAL,
        mvt.vendstatuschangedate AS VEND_DELETE_STATUS_CHANGE_DT,
        mvt.venddistributionmethod AS VEND_DISTRIBUTION_METHOD,
        mvt.metpayfinancetier AS METPAY_FINANCE_TIER,
        mvt.compliancepgm AS COMPLIANCE_PGM,
        mvt.promclaimtype AS PROM_CLAIM_TYPE,
        mvt.creditpaymtermid AS CREDIT_PAYM_TERM_ID,
        mvt.vendprivatelabel AS VEND_PRIVATE_LABEL,
        --metvendsitesettingsetup
        mvss.posubmode AS PO_SUB_MODE,
        mvss.defaultbackordersetting AS DEFAULT_BACKORDER_SETTING,
        mvss.defaultitemcovleadtime AS DEFAULT_ITEM_COVER_LEAD_TIME,
        mvss.defaultitemcoverwh AS DEFAULT_ITEM_COVER_WH,
        mvss.poemailaddresses AS PO_EMAIL_ADDRESSES,
        CASE 
            WHEN mvss.defaultplannedordertype = 0
                THEN NULL
            WHEN mvss.defaultplannedordertype = 1
                THEN 'Transfer'
            WHEN mvss.defaultplannedordertype = 2
                THEN 'Purchase order'
            ELSE 'Unknown'
            END AS DEFAULT_PLANNED_ORDER_TYPE,
        mvss.asnrejectemail AS ASN_REJECT_EMAIL,
        mvss.asnsetting AS ASN_SETTING,
        mvss.einvoicerejectemail AS E_INVOICE_REJECT_EMAIL,
        mvss.einvoicesetting AS E_INVOICE_SETTING,
        mvss.etradesetting AS E_TRADE_SETTING,
        mvss.expressreceiptsetting AS EXPRESS_RECEIPT_SETTING,
        mvss.fasetting AS FA_SETTING,
        mvss.poasetting AS PO_A_SETTING,
        mvss.pochngsubmode AS PO_CHNG_SUB_MODE,
        CASE 
            WHEN vt.vendgroup = 'ZNIC'
                THEN vt.inventsiteid
            WHEN vt.vendgroup = 'TVBF'
                THEN mvss.assignedsite
            ELSE NULL
            END AS ASSIGNED_SITE,
        CASE 
            WHEN vt.vendgroup = 'ZNIC'
                THEN vt.inventlocation
            WHEN vt.vendgroup = 'TVBF'
                THEN mvss.assignedwh
            ELSE NULL
            END AS ASSIGNED_WH,
        --metvendorparentcompany
        mvpc.vendparentcompanyid AS VEND_PARENT_COMPANY_ID,
        --metvendlegalentity
        mvle.vendlegalentityname AS VEND_LEGAL_ENTITY_NAME,
        mvle.vendlegalentityabn AS VEND_LEGAL_ENTITY_ABN,
        mvle.vendlegalentityacn AS VEND_LEGAL_ENTITY_ACN,
        mvle.vendlegalentitytype AS VEND_LEGAL_ENTITY_TYPE,
        mvle.vendparentcompany AS VEND_PARENT_COMPANY,
        mvle.vendlegalentityid AS VEND_LEGAL_ENTITY_ID,
        --dirpartytable
        dpt.name AS ORDERER_NAME,
        dpt.kpfnettingactive AS KPF_NETTING_ACTIVE,
        dpt.knownas AS KNOWN_AS,
        dpt.namealias AS NAME_ALIAS,
        -- metclaimsetup
        mcs.adminfee AS CASE_DEAL_ADMIN_FEE,
        -- logisticspostaladdress
        cd.countryregionid AS REMIT_TO_COUNTRY,
        cd.city AS REMIT_TO_SUBURB,
        cd.state AS REMIT_TO_STATE,
        cd.zipcode AS REMIT_TO_POSTCODE,
        cd.street AS REMIT_TO_STREET,
        -- logisticselectronicaddress
        broker_fax.locator AS BROKER_FAX,
        broker_phone.locator AS BROKER_PHONE,
        remit_method.type AS REMIT_ADVISE_METHOD,
        wh_email.locator AS WAREHOUSE_EMAIL_ADDRESS,
        --PLATFORM FIELDS
        CURRENT_TIMESTAMP() AS EFF_START_DT,
        '9999-12-31' AS EFF_END_DT,
        'Y' AS ACTIVE_FLAG,
        NULL AS CREATED_BATCH_NO,
        NULL AS UPDATED_BATCH_NO,
        CURRENT_TIMESTAMP() AS CREATED_DT,
        CURRENT_TIMESTAMP() AS UPDATED_DT,
        'EDAA_DBT_ETL' AS CREATED_BY,
        'EDAA_DBT_ETL' AS UPDATED_BY,
        20 AS SOURCE_SYSTEM_CD,
        NULL AS UPSERT_FLAG,
        ROW_NUMBER() OVER (
            PARTITION BY vt.dataareaid,
            vt.accountnum,
            miks.met_businesspillar,
            mvss.assignedsite ORDER BY mvss.assignedwh 
            ) AS rn
    FROM lh_sc_d365.vendtable AS vt -- Main vendor table
        -- Join to get the vendor name; the join condition is corrected in the comment
    LEFT JOIN lh_sc_d365.dirpartytable AS dpt 
        ON vt.party = dpt.recid -- Join on the party ID to get vendor details
        -- Join to get vendor status information
    LEFT JOIN lh_sc_d365.metvendtable AS mvt 
        ON vt.accountnum = mvt.accountnum
        AND mvt.dataareaid = vt.dataareaid -- Ensure data area matches
        -- Join to get legal entity attributes; vendlegalentityid is a key but may not be populated
    LEFT JOIN lh_sc_d365.metvendlegalentity AS mvle 
        ON mvt.vendlegalentityid = mvle.vendlegalentityid
    -- Join to get the vendor's parent company information
    LEFT JOIN lh_sc_d365.metvendparentcompany AS mvpc 
        ON mvle.vendparentcompany = mvpc.recid
    -- Join to get buyer group information; this may increase row count, check join conditions
    LEFT JOIN lh_sc_d365.metvendsitesettingssetup AS mvss 
        ON vt.accountnum = mvss.assignedvendoraccount
        AND vt.dataareaid = mvss.dataareaid
    -- Join to get site and warehouse information to retrieve state and business pillar
    LEFT JOIN lh_sc_d365.inventsite AS isite 
        ON mvss.assignedsite = isite.siteid
        AND isite.dataareaid = vt.dataareaid
    LEFT JOIN lh_sc_d365.inventlocation AS iloc 
        ON mvss.assignedwh = iloc.inventlocationid
        AND iloc.dataareaid = vt.dataareaid
        AND iloc.inventlocationtype = '0' -- Ensure the location type is '0'
    LEFT JOIN lh_sc_d365.met_industrykeysetup AS miks 
        ON iloc.metwhsubentity = miks.met_industrykey -- Join to get industry key setup
    -- Join to get the primary warehouse address
    LEFT JOIN lh_sc_d365.inventlocationlogisticslocation AS illl 
        ON iloc.recid = illl.inventlocation
        AND illl.isprimary = '1' -- Ensure it's the primary address
    LEFT JOIN lh_sc_d365.logisticslocation AS ll 
        ON illl.location = ll.recid
        AND ll.ispostaladdress = '1' -- Ensure it's a postal address
    --LEFT JOIN lh_sc_d365.logisticspostaladdress AS lpa 
    --     ON ll.recid = lpa.location   -- Join to get the postal address details
    --     AND lpa.validfrom <= CURRENT_TIMESTAMP()
    --     AND lpa.validto   >= CURRENT_TIMESTAMP()
    LEFT JOIN lh_sc_d365.dirpartylocation AS dpl 
        ON dpl.location = ll.recid -- Updated the join condition 08/09/2025
    -- Join to get tax registration information
    LEFT JOIN lh_sc_d365.taxregistration AS tr 
        ON dpl.recid = tr.dirpartylocation
    LEFT JOIN lh_sc_d365.taxregistrationtypeapplicabilityrule AS trta 
        ON tr.taxregistrationtypeapplicabilityrule = trta.recid
    LEFT JOIN lh_sc_d365.taxregistrationtype AS trt 
        ON trta.taxregistrationtype = trt.recid
        AND trt.taxregstrationtype = 'CDS' -- Filter for CDS registration type
    LEFT JOIN lh_sc_d365.vendgroup AS vgrp 
        ON vt.vendgroup = vgrp.vendgroup
        AND vt.dataareaid = vgrp.dataareaid
    --LEFT JOIN lh_sc_d365.metclaimsetup AS mcs 
    --    ON vt.accountnum = mcs.supplier
    --    AND mcs.dataareaid = vt.dataareaid
    LEFT JOIN (
        SELECT 
            SUM(adminfee) AS adminfee,            -- Updated the join condition 08/09/2025
            supplier,
            dataareaid,
            siteid
        FROM lh_sc_d365.metclaimsetup
        WHERE IFNULL(siteid,'') <> '' 
        GROUP BY 
            supplier,
            dataareaid,
            siteid
        ) AS mcs 
        ON vt.accountnum = mcs.supplier
        AND mcs.dataareaid = vt.dataareaid
        AND isite.siteid = mcs.siteid
    LEFT JOIN lh_sc_d365.dirpartylocationrole AS dplr 
        ON dpl.recid = dplr.partylocation
    LEFT JOIN ( -- Broker Phone
        SELECT 
            locator,
            electronicaddressroles,
            location,
            ROW_NUMBER() OVER ( partition by location ORDER BY modifieddatetime desc ) as rn
        FROM lh_sc_d365.logisticselectronicaddress
        WHERE type = 1
            AND electronicaddressroles = 'Broker'
        ) AS broker_phone 
        ON dpl.location = broker_phone.location
        AND broker_phone.rn = 1
    LEFT JOIN ( -- Broker Fax        
        SELECT 
            locator,
            electronicaddressroles,
            location,
            ROW_NUMBER() OVER (partition by location ORDER BY modifieddatetime desc) as rn
        FROM lh_sc_d365.logisticselectronicaddress
        WHERE type = 5
            AND electronicaddressroles = 'Broker'
        ) AS broker_fax 
        ON dpl.location = broker_fax.location
        AND broker_fax.rn = 1
    LEFT JOIN ( -- Warehouse Email Address    
        SELECT 
            locator,
            electronicaddressroles,
            location,
            ROW_NUMBER() OVER (partition by location ORDER BY modifieddatetime desc) as rn
        FROM lh_sc_d365.logisticselectronicaddress
        WHERE type = 2
            AND electronicaddressroles = 'Supply Chain'
        ) AS wh_email 
        ON dpl.location = wh_email.location
        AND wh_email.rn = 1
    LEFT JOIN ( -- Remit Advise Method
        SELECT 
            type,
            location,
            ROW_NUMBER() OVER (partition by location ORDER BY modifieddatetime desc) as rn
        FROM lh_sc_d365.logisticselectronicaddress
        WHERE electronicaddressroles = 'Remit to'
        ) remit_method ON dpl.location = remit_method.location
        AND remit_method.rn = 1
    -- LEFT JOIN logisticslocationrole AS llr ON llr.recid = dplr.locationrole
    LEFT JOIN CTE_DELIVERY cd ON cd.party = dpt.recid
    LEFT JOIN CTE_INVOICE cin ON cin.party = dpt.recid
    LEFT JOIN CTE_BUS_PILLAR cbp ON cbp.DATAAREAID = vt.dataareaid
        AND vt.accountnum LIKE '10%'
    WHERE vt.dataareaid IN (1000, 2000)
        AND vt.vendgroup IN ('ZNIC', 'ZTV1', 'TVBF')
        AND vt.IsDelete IS NULL
        --AND dpl.ispostaladdress = 0
),
CTE_HANA
AS (
    SELECT SUPPLIER_SK AS VENDOR_SK,
        NULL AS DATAAREA_ID, -- Placeholder for DataAreaId, not used in HANA
        hds.SUPPLIER_CD,
        SUPPLIER_NM,
        SUPP_STAT_CD,
        INTERNAL_SUPP_IND,
        CONTR_WH_SUPP_IND,
        AAW_SUPP_IND,
        MAIN_ADDRESS_LINE_1_TXT,
        MAIN_ADDRESS_SUBURB_TXT,
        MAIN_ADDRESS_POST_CODE_TXT,
        ORD_PHONE_NUM,
        FAX_NUM,
        ALTERNATE_ADDRESS_LINE_1_TXT,
        ALTERNATE_ADDRESS_SUBURB_TXT,
        ALTERNATE_ADDRESS_POST_CD_TXT,
        PARENT_COMP_NM,
        WS_IND,
        RET_IND,
        SUPP_GRADE_NM,
        SUPP_TYPE_NM,
        DS_METH_NM,
        DELETE_DT,
        SA_CD,
        SA_NM,
        SA_MAIN_ADDRESS_LINE_1_TXT,
        SA_MAIN_ADDRESS_SUBURB_TXT,
        SA_MAIN_ADDRESS_POST_CODE_TXT,
        SA_SUPP_STAT_CD,
        SA_AUTO_MKT_IND,
        SA_FAX_NUM,
        SA_ABN_NUM,
        SA_TFR_BRCH_NUM,
        SA_ACCT_PHONE_NUM,
        SA_CREATE_DT,
        SA_DELETE_DT,
        MAIN_ADDRESS_LINE_2_TXT,
        MAIN_ADDRESS_STATE_TXT,
        MAIN_ADDRESS_COUNTRY_TXT,
        ALTERNATE_ADDRESS_LINE_2_TXT,
        ALTERNATE_ADDRESS_COUNTRY_TXT,
        ALTERNATE_ADDRESS_STATE_TXT,
        SA_MAIN_ADDRESS_LINE_2_TXT,
        SA_MAIN_ADDRESS_COUNTRY_TXT,
        SA_MAIN_ADDRESS_STATE_TXT,
        SUPPLIER_STATUS_EFFECTIVE_DT,
        SUPPLIER_CONVERSION_CD,
        MEGA_SUPPLIER_CD,
        SUPER_SUPPLIER_CD,
        DATA_SUPPLIED_COMPETITOR_IND,
        DATA_SUPPLIED_OWN_IND,
        SUPER_VENDOR_CD,
        SUPER_VENDOR_NM,
        MN_COMP_CD,
        MN_COMP_NM,
        COUNTRY_CD,
        COUNTRY_NM,
        COUNTRY_FORMAL_NM,
        COMP_CD,
        COMP_NM,
        hds.BUS_PILLAR_CD,
        BUS_PILLAR_NM,
        hds.PILLAR_STATE_CD,
        PILLAR_STATE_NM,
        PILLAR_STATE_NUM,
        EDI_CD,
        EDI_OPTN_IND,
        OUTBND_PO_IND,
        PO_FUNC_ACK_IND,
        INBND_PO_ACK_IND,
        ADV_SHP_IND,
        INBND_INV_IND,
        ETRADE_IND,
        EXPR_RCPT_IND,
        ROYAL_SUPP_IND,
        CDS_SUP_REG_NUM,
        BUYER_NUM,
        NULL AS PAYMENT_DAYS,
        NULL AS VEND_ACCOUNT_GRP_CODE,
        NULL AS PURCH_POOL_ID,
        NULL AS TAX_GROUP,
        NULL AS IS_TAX_EXEMPT,
        NULL AS CHANGE_REQUEST_ENABLED,
        NULL AS ABN,
        NULL AS CREDIT_MAX,
        NULL AS CURRENCY,
        NULL AS DELIVERY_TERM,
        NULL AS HOLD_STATUS,
        NULL AS DEFAULT_PO_INVENT_LOCATION,
        NULL AS DEFAULT_PO_INVENT_SITE_ID,
        NULL AS PAYMENT_DAY_ID,
        NULL AS PAYMENT_METHOD,
        NULL AS IS_SMALL_BUSINESS,
        NULL AS VEND_GROUP_NAME,
        NULL AS VEND_STATE_NATIONAL,
        NULL AS VEND_DELETE_STATUS_CHANGE_DT,
        NULL AS VEND_DISTRIBUTION_METHOD,
        NULL AS METPAY_FINANCE_TIER,
        NULL AS COMPLIANCE_PGM,
        NULL AS PROM_CLAIM_TYPE,
        NULL AS CREDIT_PAYM_TERM_ID,
        NULL AS VEND_PRIVATE_LABEL,
        NULL AS PO_SUB_MODE,
        NULL AS DEFAULT_BACKORDER_SETTING,
        NULL AS DEFAULT_ITEM_COVER_LEAD_TIME,
        NULL AS DEFAULT_ITEM_COVER_WH,
        NULL AS PO_EMAIL_ADDRESSES,
        NULL AS DEFAULT_PLANNED_ORDER_TYPE,
        NULL AS ASN_REJECT_EMAIL,
        NULL AS ASN_SETTING,
        NULL AS E_INVOICE_REJECT_EMAIL,
        NULL AS E_INVOICE_SETTING,
        NULL AS E_TRADE_SETTING,
        NULL AS EXPRESS_RECEIPT_SETTING,
        NULL AS FA_SETTING,
        NULL AS PO_A_SETTING,
        NULL AS PO_CHNG_SUB_MODE,
        cwh.assigned_site AS ASSIGNED_SITE,
        cwh.assigned_wh AS ASSIGNED_WH,
        NULL AS VEND_PARENT_COMPANY_ID,
        NULL AS VEND_LEGAL_ENTITY_NAME,
        NULL AS VEND_LEGAL_ENTITY_ABN,
        NULL AS VEND_LEGAL_ENTITY_ACN,
        NULL AS VEND_LEGAL_ENTITY_TYPE,
        NULL AS VEND_PARENT_COMPANY,
        NULL AS VEND_LEGAL_ENTITY_ID,
        NULL AS ORDERER_NAME,
        NULL AS KPF_NETTING_ACTIVE,
        NULL AS KNOWN_AS,
        NULL AS NAME_ALIAS,
        NULL AS CASE_DEAL_ADMIN_FEE,
        NULL AS REMIT_TO_COUNTRY,
        NULL AS REMIT_TO_SUBURB,
        NULL AS REMIT_TO_STATE,
        NULL AS REMIT_TO_POSTCODE,
        NULL AS REMIT_TO_STREET,
        NULL AS BROKER_FAX,
        NULL AS BROKER_PHONE,
        NULL AS REMIT_ADVISE_METHOD,
        NULL AS WAREHOUSE_EMAIL_ADDRESS,
        EFF_START_DT,
        EFF_END_DT,
        ACTIVE_FLAG,
        CREATED_BATCH_NO,
        UPDATED_BATCH_NO,
        CREATED_DT,
        UPDATED_DT,
        CREATED_BY,
        UPDATED_BY,
        SOURCE_SYSTEM_CD,
        UPSERT_FLAG,
        cwh.rn
    FROM lh_cdm_stg.HANA_DIM_SUPPLIER AS hds
    LEFT JOIN CTE_WAREHOUSE AS cwh
        ON cwh.supplier_cd = hds.SUPPLIER_CD
        AND cwh.bus_pillar_cd = hds.BUS_PILLAR_CD
        AND cwh.pillar_statae_cd = hds.PILLAR_STATE_CD
        AND cwh.rn = 1  -- As the granularity of D365 is onto warehouse level whereas for HANA it is state level, we assign Vendor_SK same as Supplier for the lowest warehouse number (rn =1). 
    -- WHERE hds.SUPPLIER_CD = '1377250'
    ),
CTE_FINAL
AS (
    -- Get new records from D365
    SELECT d.VENDOR_SK as VENDOR_SK,
        d.DATAAREA_ID AS DATAAREA_ID,
        COALESCE(d.SUPPLIER_CD, h.SUPPLIER_CD) AS SUPPLIER_CD,
        COALESCE(d.SUPPLIER_NM, h.SUPPLIER_NM) AS SUPPLIER_NM,
        COALESCE(d.SUPP_STAT_CD, h.SUPP_STAT_CD) AS SUPP_STAT_CD,
        COALESCE(d.INTERNAL_SUPP_IND, h.INTERNAL_SUPP_IND) AS INTERNAL_SUPP_IND,
        COALESCE(d.CONTR_WH_SUPP_IND, h.CONTR_WH_SUPP_IND) AS CONTR_WH_SUPP_IND,
        COALESCE(d.AAW_SUPP_IND, h.AAW_SUPP_IND) AS AAW_SUPP_IND,
        COALESCE(d.MAIN_ADDRESS_LINE_1_TXT, h.MAIN_ADDRESS_LINE_1_TXT) AS MAIN_ADDRESS_LINE_1_TXT,
        COALESCE(d.MAIN_ADDRESS_SUBURB_TXT, h.MAIN_ADDRESS_SUBURB_TXT) AS MAIN_ADDRESS_SUBURB_TXT,
        COALESCE(d.MAIN_ADDRESS_POST_CODE_TXT, h.MAIN_ADDRESS_POST_CODE_TXT) AS MAIN_ADDRESS_POST_CODE_TXT,
        COALESCE(d.ORD_PHONE_NUM, h.ORD_PHONE_NUM) AS ORD_PHONE_NUM,
        COALESCE(d.FAX_NUM, h.FAX_NUM) AS FAX_NUM,
        COALESCE(d.ALTERNATE_ADDRESS_LINE_1_TXT, h.ALTERNATE_ADDRESS_LINE_1_TXT) AS ALTERNATE_ADDRESS_LINE_1_TXT,
        COALESCE(d.ALTERNATE_ADDRESS_SUBURB_TXT, h.ALTERNATE_ADDRESS_SUBURB_TXT) AS ALTERNATE_ADDRESS_SUBURB_TXT,
        COALESCE(d.ALTERNATE_ADDRESS_POST_CD_TXT, h.ALTERNATE_ADDRESS_POST_CD_TXT) AS ALTERNATE_ADDRESS_POST_CD_TXT,
        COALESCE(d.PARENT_COMP_NM, h.PARENT_COMP_NM) AS PARENT_COMP_NM,
        COALESCE(d.WS_IND, h.WS_IND) AS WS_IND,
        COALESCE(d.RET_IND, h.RET_IND) AS RET_IND,
        COALESCE(d.SUPP_GRADE_NM, h.SUPP_GRADE_NM) AS SUPP_GRADE_NM,
        COALESCE(d.SUPP_TYPE_NM, h.SUPP_TYPE_NM) AS SUPP_TYPE_NM,
        COALESCE(d.DS_METH_NM, h.DS_METH_NM) AS DS_METH_NM,
        COALESCE(d.DELETE_DT, h.DELETE_DT) AS DELETE_DT,
        COALESCE(d.SA_CD, h.SA_CD) AS SA_CD,
        COALESCE(d.SA_NM, h.SA_NM) AS SA_NM,
        COALESCE(d.SA_MAIN_ADDRESS_LINE_1_TXT, h.SA_MAIN_ADDRESS_LINE_1_TXT) AS SA_MAIN_ADDRESS_LINE_1_TXT,
        COALESCE(d.SA_MAIN_ADDRESS_SUBURB_TXT, h.SA_MAIN_ADDRESS_SUBURB_TXT) AS SA_MAIN_ADDRESS_SUBURB_TXT,
        COALESCE(d.SA_MAIN_ADDRESS_POST_CODE_TXT, h.SA_MAIN_ADDRESS_POST_CODE_TXT) AS SA_MAIN_ADDRESS_POST_CODE_TXT,
        COALESCE(d.SA_SUPP_STAT_CD, h.SA_SUPP_STAT_CD) AS SA_SUPP_STAT_CD,
        COALESCE(d.SA_AUTO_MKT_IND, h.SA_AUTO_MKT_IND) AS SA_AUTO_MKT_IND,
        COALESCE(d.SA_FAX_NUM, h.SA_FAX_NUM) AS SA_FAX_NUM,
        COALESCE(d.SA_ABN_NUM, h.SA_ABN_NUM) AS SA_ABN_NUM,
        COALESCE(d.SA_TFR_BRCH_NUM, h.SA_TFR_BRCH_NUM) AS SA_TFR_BRCH_NUM,
        COALESCE(d.SA_ACCT_PHONE_NUM, h.SA_ACCT_PHONE_NUM) AS SA_ACCT_PHONE_NUM,
        COALESCE(d.SA_CREATE_DT, h.SA_CREATE_DT) AS SA_CREATE_DT,
        COALESCE(d.SA_DELETE_DT, h.SA_DELETE_DT) AS SA_DELETE_DT,
        COALESCE(d.MAIN_ADDRESS_LINE_2_TXT, h.MAIN_ADDRESS_LINE_2_TXT) AS MAIN_ADDRESS_LINE_2_TXT,
        COALESCE(d.MAIN_ADDRESS_STATE_TXT, h.MAIN_ADDRESS_STATE_TXT) AS MAIN_ADDRESS_STATE_TXT,
        COALESCE(d.MAIN_ADDRESS_COUNTRY_TXT, h.MAIN_ADDRESS_COUNTRY_TXT) AS MAIN_ADDRESS_COUNTRY_TXT,
        COALESCE(d.ALTERNATE_ADDRESS_LINE_2_TXT, h.ALTERNATE_ADDRESS_LINE_2_TXT) AS ALTERNATE_ADDRESS_LINE_2_TXT,
        COALESCE(d.ALTERNATE_ADDRESS_COUNTRY_TXT, h.ALTERNATE_ADDRESS_COUNTRY_TXT) AS ALTERNATE_ADDRESS_COUNTRY_TXT,
        COALESCE(d.ALTERNATE_ADDRESS_STATE_TXT, h.ALTERNATE_ADDRESS_STATE_TXT) AS ALTERNATE_ADDRESS_STATE_TXT,
        COALESCE(d.SA_MAIN_ADDRESS_LINE_2_TXT, h.SA_MAIN_ADDRESS_LINE_2_TXT) AS SA_MAIN_ADDRESS_LINE_2_TXT,
        COALESCE(d.SA_MAIN_ADDRESS_COUNTRY_TXT, h.SA_MAIN_ADDRESS_COUNTRY_TXT) AS SA_MAIN_ADDRESS_COUNTRY_TXT,
        COALESCE(d.SA_MAIN_ADDRESS_STATE_TXT, h.SA_MAIN_ADDRESS_STATE_TXT) AS SA_MAIN_ADDRESS_STATE_TXT,
        COALESCE(d.SUPPLIER_STATUS_EFFECTIVE_DT, h.SUPPLIER_STATUS_EFFECTIVE_DT) AS SUPPLIER_STATUS_EFFECTIVE_DT,
        COALESCE(d.SUPPLIER_CONVERSION_CD, h.SUPPLIER_CONVERSION_CD) AS SUPPLIER_CONVERSION_CD,
        COALESCE(d.MEGA_SUPPLIER_CD, h.MEGA_SUPPLIER_CD) AS MEGA_SUPPLIER_CD,
        COALESCE(d.SUPER_SUPPLIER_CD, h.SUPER_SUPPLIER_CD) AS SUPER_SUPPLIER_CD,
        COALESCE(d.DATA_SUPPLIED_COMPETITOR_IND, h.DATA_SUPPLIED_COMPETITOR_IND) AS DATA_SUPPLIED_COMPETITOR_IND,
        COALESCE(d.DATA_SUPPLIED_OWN_IND, h.DATA_SUPPLIED_OWN_IND) AS DATA_SUPPLIED_OWN_IND,
        COALESCE(d.SUPER_VENDOR_CD, h.SUPER_VENDOR_CD) AS SUPER_VENDOR_CD,
        COALESCE(d.SUPER_VENDOR_NM, h.SUPER_VENDOR_NM) AS SUPER_VENDOR_NM,
        COALESCE(d.MN_COMP_CD, h.MN_COMP_CD) AS MN_COMP_CD,
        COALESCE(d.MN_COMP_NM, h.MN_COMP_NM) AS MN_COMP_NM,
        COALESCE(d.COUNTRY_CD, h.COUNTRY_CD) AS COUNTRY_CD,
        COALESCE(d.COUNTRY_NM, h.COUNTRY_NM) AS COUNTRY_NM,
        COALESCE(d.COUNTRY_FORMAL_NM, h.COUNTRY_FORMAL_NM) AS COUNTRY_FORMAL_NM,
        COALESCE(d.COMP_CD, h.COMP_CD) AS COMP_CD,
        COALESCE(d.COMP_NM, h.COMP_NM) AS COMP_NM,
        COALESCE(d.BUS_PILLAR_CD, h.BUS_PILLAR_CD) AS BUS_PILLAR_CD,
        COALESCE(d.BUS_PILLAR_NM, h.BUS_PILLAR_NM) AS BUS_PILLAR_NM,
        COALESCE(d.PILLAR_STATE_CD, h.PILLAR_STATE_CD) AS PILLAR_STATE_CD,
        COALESCE(d.PILLAR_STATE_NM, h.PILLAR_STATE_NM) AS PILLAR_STATE_NM,
        COALESCE(d.PILLAR_STATE_NUM, h.PILLAR_STATE_NUM) AS PILLAR_STATE_NUM,
        COALESCE(d.EDI_CD, h.EDI_CD) AS EDI_CD,
        COALESCE(d.EDI_OPTN_IND, h.EDI_OPTN_IND) AS EDI_OPTN_IND,
        COALESCE(d.OUTBND_PO_IND, h.OUTBND_PO_IND) AS OUTBND_PO_IND,
        COALESCE(d.PO_FUNC_ACK_IND, h.PO_FUNC_ACK_IND) AS PO_FUNC_ACK_IND,
        COALESCE(d.INBND_PO_ACK_IND, h.INBND_PO_ACK_IND) AS INBND_PO_ACK_IND,
        COALESCE(d.ADV_SHP_IND, h.ADV_SHP_IND) AS ADV_SHP_IND,
        COALESCE(d.INBND_INV_IND, h.INBND_INV_IND) AS INBND_INV_IND,
        COALESCE(d.ETRADE_IND, h.ETRADE_IND) AS ETRADE_IND,
        COALESCE(d.EXPR_RCPT_IND, h.EXPR_RCPT_IND) AS EXPR_RCPT_IND,
        COALESCE(d.ROYAL_SUPP_IND, h.ROYAL_SUPP_IND) AS ROYAL_SUPP_IND,
        COALESCE(d.CDS_SUP_REG_NUM, h.CDS_SUP_REG_NUM) AS CDS_SUP_REG_NUM,
        COALESCE(d.BUYER_NUM, h.BUYER_NUM) AS BUYER_NUM,
        d.PAYMENT_DAYS,
        d.VEND_ACCOUNT_GRP_CODE,
        d.PURCH_POOL_ID,
        d.TAX_GROUP,
        d.IS_TAX_EXEMPT,
        d.CHANGE_REQUEST_ENABLED,
        d.ABN,
        d.CREDIT_MAX,
        d.CURRENCY,
        d.DELIVERY_TERM,
        d.HOLD_STATUS,
        d.DEFAULT_PO_INVENT_LOCATION, 
        d.DEFAULT_PO_INVENT_SITE_ID,
        d.PAYMENT_DAY_ID,
        d.PAYMENT_METHOD, 
        d.IS_SMALL_BUSINESS,
        d.VEND_GROUP_NAME,
        d.VEND_STATE_NATIONAL,
        d.VEND_DELETE_STATUS_CHANGE_DT,
        d.VEND_DISTRIBUTION_METHOD,
        d.METPAY_FINANCE_TIER,
        d.COMPLIANCE_PGM,
        d.PROM_CLAIM_TYPE,
        d.CREDIT_PAYM_TERM_ID,
        d.VEND_PRIVATE_LABEL,
        d.PO_SUB_MODE,
        d.DEFAULT_BACKORDER_SETTING,
        d.DEFAULT_ITEM_COVER_LEAD_TIME,
        d.DEFAULT_ITEM_COVER_WH,
        d.PO_EMAIL_ADDRESSES,
        d.DEFAULT_PLANNED_ORDER_TYPE,
        d.ASN_REJECT_EMAIL,
        d.ASN_SETTING,
        d.E_INVOICE_REJECT_EMAIL,
        d.E_INVOICE_SETTING,
        d.E_TRADE_SETTING,
        d.EXPRESS_RECEIPT_SETTING,
        d.FA_SETTING,
        d.PO_A_SETTING,
        d.PO_CHNG_SUB_MODE,
        d.ASSIGNED_SITE,
        d.ASSIGNED_WH,
        d.VEND_PARENT_COMPANY_ID,
        d.VEND_LEGAL_ENTITY_NAME,
        d.VEND_LEGAL_ENTITY_ABN,
        d.VEND_LEGAL_ENTITY_ACN,
        d.VEND_LEGAL_ENTITY_TYPE,
        d.VEND_PARENT_COMPANY,
        d.VEND_LEGAL_ENTITY_ID,
        d.ORDERER_NAME,
        d.KPF_NETTING_ACTIVE,
        d.KNOWN_AS,
        d.NAME_ALIAS,
        d.CASE_DEAL_ADMIN_FEE,
        d.REMIT_TO_COUNTRY,
        d.REMIT_TO_SUBURB,
        d.REMIT_TO_STATE,
        d.REMIT_TO_POSTCODE,
        d.REMIT_TO_STREET,
        d.BROKER_FAX,
        d.BROKER_PHONE,
        d.REMIT_ADVISE_METHOD,
        d.WAREHOUSE_EMAIL_ADDRESS,
        d.EFF_START_DT,
        d.EFF_END_DT,
        d.ACTIVE_FLAG,
        d.CREATED_BATCH_NO,
        d.UPDATED_BATCH_NO,
        d.CREATED_DT,
        d.UPDATED_DT,
        d.CREATED_BY,
        d.UPDATED_BY,
        d.SOURCE_SYSTEM_CD,
        d.UPSERT_FLAG
    FROM CTE_D365 d
    LEFT JOIN CTE_HANA h ON d.SUPPLIER_CD = h.SUPPLIER_CD
        AND d.BUS_PILLAR_CD = h.BUS_PILLAR_CD
        AND d.PILLAR_STATE_CD = h.PILLAR_STATE_CD
        AND d.ASSIGNED_SITE = h.ASSIGNED_SITE
        AND d.ASSIGNED_WH = h.ASSIGNED_WH
    WHERE ( h.SUPPLIER_CD IS NULL
        AND d.BUS_PILLAR_CD IS NOT NULL )
        OR d.rn <> 1                        -- As the granularity of D365 is onto warehouse level whereas for HANA it is state level, it will results in 1:M relation. We are considering rn > 1 records as new records and assigning SK logic same as new records from D365.
    --
    UNION
    -- Get records that exist in both D365 and HANA and enrich with D365 data
    SELECT h1.VENDOR_SK AS VENDOR_SK,
        d1.DATAAREA_ID AS DATAAREA_ID,
        COALESCE(d1.SUPPLIER_CD, h1.SUPPLIER_CD) AS SUPPLIER_CD,
        COALESCE(d1.SUPPLIER_NM, h1.SUPPLIER_NM) AS SUPPLIER_NM,
        COALESCE(d1.SUPP_STAT_CD, h1.SUPP_STAT_CD) AS SUPP_STAT_CD,
        COALESCE(d1.INTERNAL_SUPP_IND, h1.INTERNAL_SUPP_IND) AS INTERNAL_SUPP_IND,
        COALESCE(d1.CONTR_WH_SUPP_IND, h1.CONTR_WH_SUPP_IND) AS CONTR_WH_SUPP_IND,
        COALESCE(d1.AAW_SUPP_IND, h1.AAW_SUPP_IND) AS AAW_SUPP_IND,
        COALESCE(d1.MAIN_ADDRESS_LINE_1_TXT, h1.MAIN_ADDRESS_LINE_1_TXT) AS MAIN_ADDRESS_LINE_1_TXT,
        COALESCE(d1.MAIN_ADDRESS_SUBURB_TXT, h1.MAIN_ADDRESS_SUBURB_TXT) AS MAIN_ADDRESS_SUBURB_TXT,
        COALESCE(d1.MAIN_ADDRESS_POST_CODE_TXT, h1.MAIN_ADDRESS_POST_CODE_TXT) AS MAIN_ADDRESS_POST_CODE_TXT,
        COALESCE(d1.ORD_PHONE_NUM, h1.ORD_PHONE_NUM) AS ORD_PHONE_NUM,
        COALESCE(d1.FAX_NUM, h1.FAX_NUM) AS FAX_NUM,
        COALESCE(d1.ALTERNATE_ADDRESS_LINE_1_TXT, h1.ALTERNATE_ADDRESS_LINE_1_TXT) AS ALTERNATE_ADDRESS_LINE_1_TXT,
        COALESCE(d1.ALTERNATE_ADDRESS_SUBURB_TXT, h1.ALTERNATE_ADDRESS_SUBURB_TXT) AS ALTERNATE_ADDRESS_SUBURB_TXT,
        COALESCE(d1.ALTERNATE_ADDRESS_POST_CD_TXT, h1.ALTERNATE_ADDRESS_POST_CD_TXT) AS ALTERNATE_ADDRESS_POST_CD_TXT,
        COALESCE(d1.PARENT_COMP_NM, h1.PARENT_COMP_NM) AS PARENT_COMP_NM,
        COALESCE(d1.WS_IND, h1.WS_IND) AS WS_IND,
        COALESCE(d1.RET_IND, h1.RET_IND) AS RET_IND,
        COALESCE(d1.SUPP_GRADE_NM, h1.SUPP_GRADE_NM) AS SUPP_GRADE_NM,
        COALESCE(d1.SUPP_TYPE_NM, h1.SUPP_TYPE_NM) AS SUPP_TYPE_NM,
        COALESCE(d1.DS_METH_NM, h1.DS_METH_NM) AS DS_METH_NM,
        COALESCE(d1.DELETE_DT, h1.DELETE_DT) AS DELETE_DT,
        COALESCE(d1.SA_CD, h1.SA_CD) AS SA_CD,
        COALESCE(d1.SA_NM, h1.SA_NM) AS SA_NM,
        COALESCE(d1.SA_MAIN_ADDRESS_LINE_1_TXT, h1.SA_MAIN_ADDRESS_LINE_1_TXT) AS SA_MAIN_ADDRESS_LINE_1_TXT,
        COALESCE(d1.SA_MAIN_ADDRESS_SUBURB_TXT, h1.SA_MAIN_ADDRESS_SUBURB_TXT) AS SA_MAIN_ADDRESS_SUBURB_TXT,
        COALESCE(d1.SA_MAIN_ADDRESS_POST_CODE_TXT, h1.SA_MAIN_ADDRESS_POST_CODE_TXT) AS SA_MAIN_ADDRESS_POST_CODE_TXT,
        COALESCE(d1.SA_SUPP_STAT_CD, h1.SA_SUPP_STAT_CD) AS SA_SUPP_STAT_CD,
        COALESCE(d1.SA_AUTO_MKT_IND, h1.SA_AUTO_MKT_IND) AS SA_AUTO_MKT_IND,
        COALESCE(d1.SA_FAX_NUM, h1.SA_FAX_NUM) AS SA_FAX_NUM,
        COALESCE(d1.SA_ABN_NUM, h1.SA_ABN_NUM) AS SA_ABN_NUM,
        COALESCE(d1.SA_TFR_BRCH_NUM, h1.SA_TFR_BRCH_NUM) AS SA_TFR_BRCH_NUM,
        COALESCE(d1.SA_ACCT_PHONE_NUM, h1.SA_ACCT_PHONE_NUM) AS SA_ACCT_PHONE_NUM,
        COALESCE(d1.SA_CREATE_DT, h1.SA_CREATE_DT) AS SA_CREATE_DT,
        COALESCE(d1.SA_DELETE_DT, h1.SA_DELETE_DT) AS SA_DELETE_DT,
        COALESCE(d1.MAIN_ADDRESS_LINE_2_TXT, h1.MAIN_ADDRESS_LINE_2_TXT) AS MAIN_ADDRESS_LINE_2_TXT,
        COALESCE(d1.MAIN_ADDRESS_STATE_TXT, h1.MAIN_ADDRESS_STATE_TXT) AS MAIN_ADDRESS_STATE_TXT,
        COALESCE(d1.MAIN_ADDRESS_COUNTRY_TXT, h1.MAIN_ADDRESS_COUNTRY_TXT) AS MAIN_ADDRESS_COUNTRY_TXT,
        COALESCE(d1.ALTERNATE_ADDRESS_LINE_2_TXT, h1.ALTERNATE_ADDRESS_LINE_2_TXT) AS ALTERNATE_ADDRESS_LINE_2_TXT,
        COALESCE(d1.ALTERNATE_ADDRESS_COUNTRY_TXT, h1.ALTERNATE_ADDRESS_COUNTRY_TXT) AS ALTERNATE_ADDRESS_COUNTRY_TXT,
        COALESCE(d1.ALTERNATE_ADDRESS_STATE_TXT, h1.ALTERNATE_ADDRESS_STATE_TXT) AS ALTERNATE_ADDRESS_STATE_TXT,
        COALESCE(d1.SA_MAIN_ADDRESS_LINE_2_TXT, h1.SA_MAIN_ADDRESS_LINE_2_TXT) AS SA_MAIN_ADDRESS_LINE_2_TXT,
        COALESCE(d1.SA_MAIN_ADDRESS_COUNTRY_TXT, h1.SA_MAIN_ADDRESS_COUNTRY_TXT) AS SA_MAIN_ADDRESS_COUNTRY_TXT,
        COALESCE(d1.SA_MAIN_ADDRESS_STATE_TXT, h1.SA_MAIN_ADDRESS_STATE_TXT) AS SA_MAIN_ADDRESS_STATE_TXT,
        COALESCE(d1.SUPPLIER_STATUS_EFFECTIVE_DT, h1.SUPPLIER_STATUS_EFFECTIVE_DT) AS SUPPLIER_STATUS_EFFECTIVE_DT,
        COALESCE(d1.SUPPLIER_CONVERSION_CD, h1.SUPPLIER_CONVERSION_CD) AS SUPPLIER_CONVERSION_CD,
        COALESCE(d1.MEGA_SUPPLIER_CD, h1.MEGA_SUPPLIER_CD) AS MEGA_SUPPLIER_CD,
        COALESCE(d1.SUPER_SUPPLIER_CD, h1.SUPER_SUPPLIER_CD) AS SUPER_SUPPLIER_CD,
        COALESCE(d1.DATA_SUPPLIED_COMPETITOR_IND, h1.DATA_SUPPLIED_COMPETITOR_IND) AS DATA_SUPPLIED_COMPETITOR_IND,
        COALESCE(d1.DATA_SUPPLIED_OWN_IND, h1.DATA_SUPPLIED_OWN_IND) AS DATA_SUPPLIED_OWN_IND,
        COALESCE(d1.SUPER_VENDOR_CD, h1.SUPER_VENDOR_CD) AS SUPER_VENDOR_CD,
        COALESCE(d1.SUPER_VENDOR_NM, h1.SUPER_VENDOR_NM) AS SUPER_VENDOR_NM,
        COALESCE(d1.MN_COMP_CD, h1.MN_COMP_CD) AS MN_COMP_CD,
        COALESCE(d1.MN_COMP_NM, h1.MN_COMP_NM) AS MN_COMP_NM,
        COALESCE(d1.COUNTRY_CD, h1.COUNTRY_CD) AS COUNTRY_CD,
        COALESCE(d1.COUNTRY_NM, h1.COUNTRY_NM) AS COUNTRY_NM,
        COALESCE(d1.COUNTRY_FORMAL_NM, h1.COUNTRY_FORMAL_NM) AS COUNTRY_FORMAL_NM,
        COALESCE(d1.COMP_CD, h1.COMP_CD) AS COMP_CD,
        COALESCE(d1.COMP_NM, h1.COMP_NM) AS COMP_NM,
        COALESCE(d1.BUS_PILLAR_CD, h1.BUS_PILLAR_CD) AS BUS_PILLAR_CD,
        COALESCE(d1.BUS_PILLAR_NM, h1.BUS_PILLAR_NM) AS BUS_PILLAR_NM,
        COALESCE(d1.PILLAR_STATE_CD, h1.PILLAR_STATE_CD) AS PILLAR_STATE_CD,
        COALESCE(d1.PILLAR_STATE_NM, h1.PILLAR_STATE_NM) AS PILLAR_STATE_NM,
        COALESCE(d1.PILLAR_STATE_NUM, h1.PILLAR_STATE_NUM) AS PILLAR_STATE_NUM,
        COALESCE(d1.EDI_CD, h1.EDI_CD) AS EDI_CD,
        COALESCE(d1.EDI_OPTN_IND, h1.EDI_OPTN_IND) AS EDI_OPTN_IND,
        COALESCE(d1.OUTBND_PO_IND, h1.OUTBND_PO_IND) AS OUTBND_PO_IND,
        COALESCE(d1.PO_FUNC_ACK_IND, h1.PO_FUNC_ACK_IND) AS PO_FUNC_ACK_IND,
        COALESCE(d1.INBND_PO_ACK_IND, h1.INBND_PO_ACK_IND) AS INBND_PO_ACK_IND,
        COALESCE(d1.ADV_SHP_IND, h1.ADV_SHP_IND) AS ADV_SHP_IND,
        COALESCE(d1.INBND_INV_IND, h1.INBND_INV_IND) AS INBND_INV_IND,
        COALESCE(d1.ETRADE_IND, h1.ETRADE_IND) AS ETRADE_IND,
        COALESCE(d1.EXPR_RCPT_IND, h1.EXPR_RCPT_IND) AS EXPR_RCPT_IND,
        COALESCE(d1.ROYAL_SUPP_IND, h1.ROYAL_SUPP_IND) AS ROYAL_SUPP_IND,
        COALESCE(d1.CDS_SUP_REG_NUM, h1.CDS_SUP_REG_NUM) AS CDS_SUP_REG_NUM,
        COALESCE(d1.BUYER_NUM, h1.BUYER_NUM) AS BUYER_NUM,
        d1.PAYMENT_DAYS,
        d1.VEND_ACCOUNT_GRP_CODE,
        d1.PURCH_POOL_ID,
        d1.TAX_GROUP,
        d1.IS_TAX_EXEMPT,
        d1.CHANGE_REQUEST_ENABLED,
        d1.ABN,
        d1.CREDIT_MAX,
        d1.CURRENCY,
        d1.DELIVERY_TERM,
        d1.HOLD_STATUS,
        d1.DEFAULT_PO_INVENT_LOCATION, 
        d1.DEFAULT_PO_INVENT_SITE_ID,
        d1.PAYMENT_DAY_ID,
        d1.PAYMENT_METHOD, 
        d1.IS_SMALL_BUSINESS,
        d1.VEND_GROUP_NAME,
        d1.VEND_STATE_NATIONAL,
        d1.VEND_DELETE_STATUS_CHANGE_DT,
        d1.VEND_DISTRIBUTION_METHOD,
        d1.METPAY_FINANCE_TIER,
        d1.COMPLIANCE_PGM,
        d1.PROM_CLAIM_TYPE,
        d1.CREDIT_PAYM_TERM_ID,
        d1.VEND_PRIVATE_LABEL,
        d1.PO_SUB_MODE,
        d1.DEFAULT_BACKORDER_SETTING,
        d1.DEFAULT_ITEM_COVER_LEAD_TIME,
        d1.DEFAULT_ITEM_COVER_WH,
        d1.PO_EMAIL_ADDRESSES,
        d1.DEFAULT_PLANNED_ORDER_TYPE,
        d1.ASN_REJECT_EMAIL,
        d1.ASN_SETTING,
        d1.E_INVOICE_REJECT_EMAIL,
        d1.E_INVOICE_SETTING,
        d1.E_TRADE_SETTING,
        d1.EXPRESS_RECEIPT_SETTING,
        d1.FA_SETTING,
        d1.PO_A_SETTING,
        d1.PO_CHNG_SUB_MODE,
        d1.ASSIGNED_SITE,
        d1.ASSIGNED_WH,
        d1.VEND_PARENT_COMPANY_ID,
        d1.VEND_LEGAL_ENTITY_NAME,
        d1.VEND_LEGAL_ENTITY_ABN,
        d1.VEND_LEGAL_ENTITY_ACN,
        d1.VEND_LEGAL_ENTITY_TYPE,
        d1.VEND_PARENT_COMPANY,
        d1.VEND_LEGAL_ENTITY_ID,
        d1.ORDERER_NAME,
        d1.KPF_NETTING_ACTIVE,
        d1.KNOWN_AS,
        d1.NAME_ALIAS,
        d1.CASE_DEAL_ADMIN_FEE,
        d1.REMIT_TO_COUNTRY,
        d1.REMIT_TO_SUBURB,
        d1.REMIT_TO_STATE,
        d1.REMIT_TO_POSTCODE,
        d1.REMIT_TO_STREET,
        d1.BROKER_FAX,
        d1.BROKER_PHONE,
        d1.REMIT_ADVISE_METHOD,
        d1.WAREHOUSE_EMAIL_ADDRESS,
        h1.EFF_START_DT AS EFF_START_DT,
        h1.EFF_END_DT AS EFF_END_DT,
        h1.ACTIVE_FLAG AS ACTIVE_FLAG,
        h1.CREATED_BATCH_NO AS CREATED_BATCH_NO,
        h1.UPDATED_BATCH_NO AS UPDATED_BATCH_NO,
        h1.CREATED_DT AS CREATED_DT,
        h1.UPDATED_DT AS UPDATED_DT,
        h1.CREATED_BY AS CREATED_BY,
        h1.UPDATED_BY AS UPDATED_BY,
        h1.SOURCE_SYSTEM_CD AS SOURCE_SYSTEM_CD,
        h1.UPSERT_FLAG AS UPSERT_FLAG
    FROM CTE_D365 d1
    INNER JOIN (
        SELECT * 
        FROM CTE_HANA
        WHERE ACTIVE_FLAG = 'Y' AND SOURCE_SYSTEM_CD = 1
        ) h1 ON d1.SUPPLIER_CD = h1.SUPPLIER_CD
        AND d1.BUS_PILLAR_CD = h1.BUS_PILLAR_CD
        AND d1.PILLAR_STATE_CD = h1.PILLAR_STATE_CD
        AND d1.ASSIGNED_SITE = h1.ASSIGNED_SITE
        AND d1.ASSIGNED_WH = h1.ASSIGNED_WH
        AND d1.rn = 1
    UNION
    -- Get Inactive records from HANA for the vendor accounts that exist in D365
    SELECT h2.VENDOR_SK,
        h2.DATAAREA_ID,
        h2.SUPPLIER_CD,
        h2.SUPPLIER_NM,
        h2.SUPP_STAT_CD,
        h2.INTERNAL_SUPP_IND,
        h2.CONTR_WH_SUPP_IND,
        h2.AAW_SUPP_IND,
        h2.MAIN_ADDRESS_LINE_1_TXT,
        h2.MAIN_ADDRESS_SUBURB_TXT,
        h2.MAIN_ADDRESS_POST_CODE_TXT,
        h2.ORD_PHONE_NUM,
        h2.FAX_NUM,
        h2.ALTERNATE_ADDRESS_LINE_1_TXT,
        h2.ALTERNATE_ADDRESS_SUBURB_TXT,
        h2.ALTERNATE_ADDRESS_POST_CD_TXT,
        h2.PARENT_COMP_NM,
        h2.WS_IND,
        h2.RET_IND,
        h2.SUPP_GRADE_NM,
        h2.SUPP_TYPE_NM,
        h2.DS_METH_NM,
        h2.DELETE_DT,
        h2.SA_CD,
        h2.SA_NM,
        h2.SA_MAIN_ADDRESS_LINE_1_TXT,
        h2.SA_MAIN_ADDRESS_SUBURB_TXT,
        h2.SA_MAIN_ADDRESS_POST_CODE_TXT,
        h2.SA_SUPP_STAT_CD,
        h2.SA_AUTO_MKT_IND,
        h2.SA_FAX_NUM,
        h2.SA_ABN_NUM,
        h2.SA_TFR_BRCH_NUM,
        h2.SA_ACCT_PHONE_NUM,
        h2.SA_CREATE_DT,
        h2.SA_DELETE_DT,
        h2.MAIN_ADDRESS_LINE_2_TXT,
        h2.MAIN_ADDRESS_STATE_TXT,
        h2.MAIN_ADDRESS_COUNTRY_TXT,
        h2.ALTERNATE_ADDRESS_LINE_2_TXT,
        h2.ALTERNATE_ADDRESS_COUNTRY_TXT,
        h2.ALTERNATE_ADDRESS_STATE_TXT,
        h2.SA_MAIN_ADDRESS_LINE_2_TXT,
        h2.SA_MAIN_ADDRESS_COUNTRY_TXT,
        h2.SA_MAIN_ADDRESS_STATE_TXT,
        h2.SUPPLIER_STATUS_EFFECTIVE_DT,
        h2.SUPPLIER_CONVERSION_CD,
        h2.MEGA_SUPPLIER_CD,
        h2.SUPER_SUPPLIER_CD,
        h2.DATA_SUPPLIED_COMPETITOR_IND,
        h2.DATA_SUPPLIED_OWN_IND,
        h2.SUPER_VENDOR_CD,
        h2.SUPER_VENDOR_NM,
        h2.MN_COMP_CD,
        h2.MN_COMP_NM,
        h2.COUNTRY_CD,
        h2.COUNTRY_NM,
        h2.COUNTRY_FORMAL_NM,
        h2.COMP_CD,
        h2.COMP_NM,
        h2.BUS_PILLAR_CD,
        h2.BUS_PILLAR_NM,
        h2.PILLAR_STATE_CD,
        h2.PILLAR_STATE_NM,
        h2.PILLAR_STATE_NUM,
        h2.EDI_CD,
        h2.EDI_OPTN_IND,
        h2.OUTBND_PO_IND,
        h2.PO_FUNC_ACK_IND,
        h2.INBND_PO_ACK_IND,
        h2.ADV_SHP_IND,
        h2.INBND_INV_IND,
        h2.ETRADE_IND,
        h2.EXPR_RCPT_IND,
        h2.ROYAL_SUPP_IND,
        h2.CDS_SUP_REG_NUM,
        h2.BUYER_NUM,
        h2.PAYMENT_DAYS,
        h2.VEND_ACCOUNT_GRP_CODE,
        h2.PURCH_POOL_ID,
        h2.TAX_GROUP,
        h2.IS_TAX_EXEMPT,
        h2.CHANGE_REQUEST_ENABLED,
        h2.ABN,
        h2.CREDIT_MAX,
        h2.CURRENCY,
        h2.DELIVERY_TERM,
        h2.HOLD_STATUS,
        h2.DEFAULT_PO_INVENT_LOCATION,
        h2.DEFAULT_PO_INVENT_SITE_ID,
        h2.PAYMENT_DAY_ID,
        h2.PAYMENT_METHOD,
        h2.IS_SMALL_BUSINESS,
        h2.VEND_GROUP_NAME,
        h2.VEND_STATE_NATIONAL,
        h2.VEND_DELETE_STATUS_CHANGE_DT,
        h2.VEND_DISTRIBUTION_METHOD,
        h2.METPAY_FINANCE_TIER,
        h2.COMPLIANCE_PGM,
        h2.PROM_CLAIM_TYPE,
        h2.CREDIT_PAYM_TERM_ID,
        h2.VEND_PRIVATE_LABEL,
        h2.PO_SUB_MODE,
        h2.DEFAULT_BACKORDER_SETTING,
        h2.DEFAULT_ITEM_COVER_LEAD_TIME,
        h2.DEFAULT_ITEM_COVER_WH,
        h2.PO_EMAIL_ADDRESSES,
        h2.DEFAULT_PLANNED_ORDER_TYPE,
        h2.ASN_REJECT_EMAIL,
        h2.ASN_SETTING,
        h2.E_INVOICE_REJECT_EMAIL,
        h2.E_INVOICE_SETTING,
        h2.E_TRADE_SETTING,
        h2.EXPRESS_RECEIPT_SETTING,
        h2.FA_SETTING,
        h2.PO_A_SETTING,
        h2.PO_CHNG_SUB_MODE,
        h2.ASSIGNED_SITE,
        h2.ASSIGNED_WH,
        h2.VEND_PARENT_COMPANY_ID,
        h2.VEND_LEGAL_ENTITY_NAME,
        h2.VEND_LEGAL_ENTITY_ABN,
        h2.VEND_LEGAL_ENTITY_ACN,
        h2.VEND_LEGAL_ENTITY_TYPE,
        h2.VEND_PARENT_COMPANY,
        h2.VEND_LEGAL_ENTITY_ID,
        h2.ORDERER_NAME,
        h2.KPF_NETTING_ACTIVE,
        h2.KNOWN_AS,
        h2.NAME_ALIAS,
        h2.CASE_DEAL_ADMIN_FEE,
        h2.REMIT_TO_COUNTRY,
        h2.REMIT_TO_SUBURB,
        h2.REMIT_TO_STATE,
        h2.REMIT_TO_POSTCODE,
        h2.REMIT_TO_STREET,
        h2.BROKER_FAX,
        h2.BROKER_PHONE,
        h2.REMIT_ADVISE_METHOD,
        h2.WAREHOUSE_EMAIL_ADDRESS,
        h2.EFF_START_DT,
        h2.EFF_END_DT,
        h2.ACTIVE_FLAG,
        h2.CREATED_BATCH_NO,
        h2.UPDATED_BATCH_NO,
        h2.CREATED_DT,
        h2.UPDATED_DT,
        h2.CREATED_BY,
        h2.UPDATED_BY,
        h2.SOURCE_SYSTEM_CD,
        h2.UPSERT_FLAG
    FROM CTE_D365 d2
    INNER JOIN (
        SELECT *
        FROM CTE_HANA
        WHERE ACTIVE_FLAG = 'N' AND SOURCE_SYSTEM_CD = 1
        ) h2 ON h2.SUPPLIER_CD = d2.SUPPLIER_CD
        AND d2.PILLAR_STATE_CD = h2.PILLAR_STATE_CD
        AND d2.BUS_PILLAR_CD = h2.BUS_PILLAR_CD
    UNION
    -- Get records that exist ONLY in HANA
    SELECT h3.VENDOR_SK,
        h3.DATAAREA_ID,
        h3.SUPPLIER_CD,
        h3.SUPPLIER_NM,
        h3.SUPP_STAT_CD,
        h3.INTERNAL_SUPP_IND,
        h3.CONTR_WH_SUPP_IND,
        h3.AAW_SUPP_IND,
        h3.MAIN_ADDRESS_LINE_1_TXT,
        h3.MAIN_ADDRESS_SUBURB_TXT,
        h3.MAIN_ADDRESS_POST_CODE_TXT,
        h3.ORD_PHONE_NUM,
        h3.FAX_NUM,
        h3.ALTERNATE_ADDRESS_LINE_1_TXT,
        h3.ALTERNATE_ADDRESS_SUBURB_TXT,
        h3.ALTERNATE_ADDRESS_POST_CD_TXT,
        h3.PARENT_COMP_NM,
        h3.WS_IND,
        h3.RET_IND,
        h3.SUPP_GRADE_NM,
        h3.SUPP_TYPE_NM,
        h3.DS_METH_NM,
        h3.DELETE_DT,
        h3.SA_CD,
        h3.SA_NM,
        h3.SA_MAIN_ADDRESS_LINE_1_TXT,
        h3.SA_MAIN_ADDRESS_SUBURB_TXT,
        h3.SA_MAIN_ADDRESS_POST_CODE_TXT,
        h3.SA_SUPP_STAT_CD,
        h3.SA_AUTO_MKT_IND,
        h3.SA_FAX_NUM,
        h3.SA_ABN_NUM,
        h3.SA_TFR_BRCH_NUM,
        h3.SA_ACCT_PHONE_NUM,
        h3.SA_CREATE_DT,
        h3.SA_DELETE_DT,
        h3.MAIN_ADDRESS_LINE_2_TXT,
        h3.MAIN_ADDRESS_STATE_TXT,
        h3.MAIN_ADDRESS_COUNTRY_TXT,
        h3.ALTERNATE_ADDRESS_LINE_2_TXT,
        h3.ALTERNATE_ADDRESS_COUNTRY_TXT,
        h3.ALTERNATE_ADDRESS_STATE_TXT,
        h3.SA_MAIN_ADDRESS_LINE_2_TXT,
        h3.SA_MAIN_ADDRESS_COUNTRY_TXT,
        h3.SA_MAIN_ADDRESS_STATE_TXT,
        h3.SUPPLIER_STATUS_EFFECTIVE_DT,
        h3.SUPPLIER_CONVERSION_CD,
        h3.MEGA_SUPPLIER_CD,
        h3.SUPER_SUPPLIER_CD,
        h3.DATA_SUPPLIED_COMPETITOR_IND,
        h3.DATA_SUPPLIED_OWN_IND,
        h3.SUPER_VENDOR_CD,
        h3.SUPER_VENDOR_NM,
        h3.MN_COMP_CD,
        h3.MN_COMP_NM,
        h3.COUNTRY_CD,
        h3.COUNTRY_NM,
        h3.COUNTRY_FORMAL_NM,
        h3.COMP_CD,
        h3.COMP_NM,
        h3.BUS_PILLAR_CD,
        h3.BUS_PILLAR_NM,
        h3.PILLAR_STATE_CD,
        h3.PILLAR_STATE_NM,
        h3.PILLAR_STATE_NUM,
        h3.EDI_CD,
        h3.EDI_OPTN_IND,
        h3.OUTBND_PO_IND,
        h3.PO_FUNC_ACK_IND,
        h3.INBND_PO_ACK_IND,
        h3.ADV_SHP_IND,
        h3.INBND_INV_IND,
        h3.ETRADE_IND,
        h3.EXPR_RCPT_IND,
        h3.ROYAL_SUPP_IND,
        h3.CDS_SUP_REG_NUM,
        h3.BUYER_NUM,
        h3.PAYMENT_DAYS,
        h3.VEND_ACCOUNT_GRP_CODE,
        h3.PURCH_POOL_ID,
        h3.TAX_GROUP,
        h3.IS_TAX_EXEMPT,
        h3.CHANGE_REQUEST_ENABLED,
        h3.ABN,
        h3.CREDIT_MAX,
        h3.CURRENCY,
        h3.DELIVERY_TERM,
        h3.HOLD_STATUS,
        h3.DEFAULT_PO_INVENT_LOCATION,
        h3.DEFAULT_PO_INVENT_SITE_ID,
        h3.PAYMENT_DAY_ID,
        h3.PAYMENT_METHOD,
        h3.IS_SMALL_BUSINESS,
        h3.VEND_GROUP_NAME,
        h3.VEND_STATE_NATIONAL,
        h3.VEND_DELETE_STATUS_CHANGE_DT,
        h3.VEND_DISTRIBUTION_METHOD,
        h3.METPAY_FINANCE_TIER,
        h3.COMPLIANCE_PGM,
        h3.PROM_CLAIM_TYPE,
        h3.CREDIT_PAYM_TERM_ID,
        h3.VEND_PRIVATE_LABEL,
        h3.PO_SUB_MODE,
        h3.DEFAULT_BACKORDER_SETTING,
        h3.DEFAULT_ITEM_COVER_LEAD_TIME,
        h3.DEFAULT_ITEM_COVER_WH,
        h3.PO_EMAIL_ADDRESSES,
        h3.DEFAULT_PLANNED_ORDER_TYPE,
        h3.ASN_REJECT_EMAIL,
        h3.ASN_SETTING,
        h3.E_INVOICE_REJECT_EMAIL,
        h3.E_INVOICE_SETTING,
        h3.E_TRADE_SETTING,
        h3.EXPRESS_RECEIPT_SETTING,
        h3.FA_SETTING,
        h3.PO_A_SETTING,
        h3.PO_CHNG_SUB_MODE,
        h3.ASSIGNED_SITE,
        h3.ASSIGNED_WH,
        h3.VEND_PARENT_COMPANY_ID,
        h3.VEND_LEGAL_ENTITY_NAME,
        h3.VEND_LEGAL_ENTITY_ABN,
        h3.VEND_LEGAL_ENTITY_ACN,
        h3.VEND_LEGAL_ENTITY_TYPE,
        h3.VEND_PARENT_COMPANY,
        h3.VEND_LEGAL_ENTITY_ID,
        h3.ORDERER_NAME,
        h3.KPF_NETTING_ACTIVE,
        h3.KNOWN_AS,
        h3.NAME_ALIAS,
        h3.CASE_DEAL_ADMIN_FEE,
        h3.REMIT_TO_COUNTRY,
        h3.REMIT_TO_SUBURB,
        h3.REMIT_TO_STATE,
        h3.REMIT_TO_POSTCODE,
        h3.REMIT_TO_STREET,
        h3.BROKER_FAX,
        h3.BROKER_PHONE,
        h3.REMIT_ADVISE_METHOD,
        h3.WAREHOUSE_EMAIL_ADDRESS,
        h3.EFF_START_DT,
        h3.EFF_END_DT,
        h3.ACTIVE_FLAG,
        h3.CREATED_BATCH_NO,
        h3.UPDATED_BATCH_NO,
        h3.CREATED_DT,
        h3.UPDATED_DT,
        h3.CREATED_BY,
        h3.UPDATED_BY,
        h3.SOURCE_SYSTEM_CD,
        h3.UPSERT_FLAG
    FROM CTE_HANA h3
    LEFT JOIN CTE_D365 d ON h3.SUPPLIER_CD = d.SUPPLIER_CD
        AND h3.PILLAR_STATE_CD = d.PILLAR_STATE_CD
        AND h3.BUS_PILLAR_CD = d.BUS_PILLAR_CD
    WHERE d.SUPPLIER_CD IS NULL
)
SELECT 
    VENDOR_SK AS vendor_sk,
    DATAAREA_ID AS dataarea_id,
    SUPPLIER_CD AS supplier_cd,
    SUPPLIER_NM AS supplier_nm,
    SUPP_STAT_CD AS supp_stat_cd,
    INTERNAL_SUPP_IND AS internal_supp_ind,
    CONTR_WH_SUPP_IND AS contr_wh_supp_ind,
    AAW_SUPP_IND AS aaw_supp_ind,
    MAIN_ADDRESS_LINE_1_TXT AS main_address_line_1_txt,
    MAIN_ADDRESS_SUBURB_TXT AS main_address_suburb_txt,
    MAIN_ADDRESS_POST_CODE_TXT AS main_address_post_code_txt,
    ORD_PHONE_NUM AS ord_phone_num,
    FAX_NUM AS fax_num,
    ALTERNATE_ADDRESS_LINE_1_TXT AS alternate_address_line_1_txt,
    ALTERNATE_ADDRESS_SUBURB_TXT AS alternate_address_suburb_txt,
    ALTERNATE_ADDRESS_POST_CD_TXT AS alternate_address_post_cd_txt,
    PARENT_COMP_NM AS parent_comp_nm,
    WS_IND AS ws_ind,
    RET_IND AS ret_ind,
    SUPP_GRADE_NM AS supp_grade_nm,
    SUPP_TYPE_NM AS supp_type_nm,
    DS_METH_NM AS ds_meth_nm,
    DELETE_DT AS delete_dt,
    SA_CD AS sa_cd,
    SA_NM AS sa_nm,
    SA_MAIN_ADDRESS_LINE_1_TXT AS sa_main_address_line_1_txt,
    SA_MAIN_ADDRESS_SUBURB_TXT AS sa_main_address_suburb_txt,
    SA_MAIN_ADDRESS_POST_CODE_TXT AS sa_main_address_post_code_txt,
    SA_SUPP_STAT_CD AS sa_supp_stat_cd,
    SA_AUTO_MKT_IND AS sa_auto_mkt_ind,
    SA_FAX_NUM AS sa_fax_num,
    SA_ABN_NUM AS sa_abn_num,
    SA_TFR_BRCH_NUM AS sa_tfr_brch_num,
    SA_ACCT_PHONE_NUM AS sa_acct_phone_num,
    SA_CREATE_DT AS sa_create_dt,
    SA_DELETE_DT AS sa_delete_dt,
    MAIN_ADDRESS_LINE_2_TXT AS main_address_line_2_txt,
    MAIN_ADDRESS_STATE_TXT AS main_address_state_txt,
    MAIN_ADDRESS_COUNTRY_TXT AS main_address_country_txt,
    ALTERNATE_ADDRESS_LINE_2_TXT AS alternate_address_line_2_txt,
    ALTERNATE_ADDRESS_COUNTRY_TXT AS alternate_address_country_txt,
    ALTERNATE_ADDRESS_STATE_TXT AS alternate_address_state_txt,
    SA_MAIN_ADDRESS_LINE_2_TXT AS sa_main_address_line_2_txt,
    SA_MAIN_ADDRESS_COUNTRY_TXT AS sa_main_address_country_txt,
    SA_MAIN_ADDRESS_STATE_TXT AS sa_main_address_state_txt,
    SUPPLIER_STATUS_EFFECTIVE_DT AS supplier_status_effective_dt,
    SUPPLIER_CONVERSION_CD AS supplier_conversion_cd,
    MEGA_SUPPLIER_CD AS mega_supplier_cd,
    SUPER_SUPPLIER_CD AS super_supplier_cd,
    DATA_SUPPLIED_COMPETITOR_IND AS data_supplied_competitor_ind,
    DATA_SUPPLIED_OWN_IND AS data_supplied_own_ind,
    SUPER_VENDOR_CD AS super_vendor_cd,
    SUPER_VENDOR_NM AS super_vendor_nm,
    MN_COMP_CD AS mn_comp_cd,
    MN_COMP_NM AS mn_comp_nm,
    COUNTRY_CD AS country_cd,
    COUNTRY_NM AS country_nm,
    COUNTRY_FORMAL_NM AS country_formal_nm,
    COMP_CD AS comp_cd,
    COMP_NM AS comp_nm,
    BUS_PILLAR_CD AS bus_pillar_cd,
    BUS_PILLAR_NM AS bus_pillar_nm,
    PILLAR_STATE_CD AS pillar_state_cd,
    PILLAR_STATE_NM AS pillar_state_nm,
    PILLAR_STATE_NUM AS pillar_state_num,
    EDI_CD AS edi_cd,
    EDI_OPTN_IND AS edi_optn_ind,
    OUTBND_PO_IND AS outbnd_po_ind,
    PO_FUNC_ACK_IND AS po_func_ack_ind,
    INBND_PO_ACK_IND AS inbnd_po_ack_ind,
    ADV_SHP_IND AS adv_shp_ind,
    INBND_INV_IND AS inbnd_inv_ind,
    ETRADE_IND AS etrade_ind,
    EXPR_RCPT_IND AS expr_rcpt_ind,
    ROYAL_SUPP_IND AS royal_supp_ind,
    CDS_SUP_REG_NUM AS cds_sup_reg_num,
    BUYER_NUM AS buyer_num,
    PAYMENT_DAYS AS payment_days,
    VEND_ACCOUNT_GRP_CODE AS vend_account_grp_code,
    PURCH_POOL_ID AS purch_pool_id,
    TAX_GROUP AS tax_group,
    IS_TAX_EXEMPT AS is_tax_exempt,
    CHANGE_REQUEST_ENABLED AS change_request_enabled,
    ABN AS abn,
    CREDIT_MAX AS credit_max,
    CURRENCY AS currency,
    DELIVERY_TERM AS delivery_term,
    HOLD_STATUS AS hold_status,
    DEFAULT_PO_INVENT_LOCATION AS default_po_invent_location,
    DEFAULT_PO_INVENT_SITE_ID AS default_po_invent_site_id,
    PAYMENT_DAY_ID AS payment_day_id,
    PAYMENT_METHOD AS payment_method,
    IS_SMALL_BUSINESS AS is_small_business,
    VEND_GROUP_NAME AS vend_group_name,
    VEND_STATE_NATIONAL AS vend_state_national,
    VEND_DELETE_STATUS_CHANGE_DT AS vend_delete_status_change_dt,
    VEND_DISTRIBUTION_METHOD AS vend_distribution_method,
    METPAY_FINANCE_TIER AS metpay_finance_tier,
    COMPLIANCE_PGM AS compliance_pgm,
    PROM_CLAIM_TYPE AS prom_claim_type,
    CREDIT_PAYM_TERM_ID AS credit_paym_term_id,
    VEND_PRIVATE_LABEL AS vend_private_label,
    PO_SUB_MODE AS po_sub_mode,
    DEFAULT_BACKORDER_SETTING AS default_backorder_setting,
    DEFAULT_ITEM_COVER_LEAD_TIME AS default_item_cover_lead_time,
    DEFAULT_ITEM_COVER_WH AS default_item_cover_wh,
    PO_EMAIL_ADDRESSES AS po_email_addresses,
    DEFAULT_PLANNED_ORDER_TYPE AS default_planned_order_type,
    ASN_REJECT_EMAIL AS asn_reject_email,
    ASN_SETTING AS asn_setting,
    E_INVOICE_REJECT_EMAIL AS e_invoice_reject_email,
    E_INVOICE_SETTING AS e_invoice_setting,
    E_TRADE_SETTING AS e_trade_setting,
    EXPRESS_RECEIPT_SETTING AS express_receipt_setting,
    FA_SETTING AS fa_setting,
    PO_A_SETTING AS po_a_setting,
    PO_CHNG_SUB_MODE AS po_chng_sub_mode,
    ASSIGNED_SITE AS assigned_site,
    ASSIGNED_WH AS assigned_wh,
    VEND_PARENT_COMPANY_ID AS vend_parent_company_id,
    VEND_LEGAL_ENTITY_NAME AS vend_legal_entity_name,
    VEND_LEGAL_ENTITY_ABN AS vend_legal_entity_abn,
    VEND_LEGAL_ENTITY_ACN AS vend_legal_entity_acn,
    VEND_LEGAL_ENTITY_TYPE AS vend_legal_entity_type,
    VEND_PARENT_COMPANY AS vend_parent_company,
    VEND_LEGAL_ENTITY_ID AS vend_legal_entity_id,
    ORDERER_NAME AS orderer_name,
    KPF_NETTING_ACTIVE AS kpf_netting_active,
    KNOWN_AS AS known_as,
    NAME_ALIAS AS name_alias,
    CASE_DEAL_ADMIN_FEE AS case_deal_admin_fee,
    REMIT_TO_COUNTRY AS remit_to_country,
    REMIT_TO_SUBURB AS remit_to_suburb,
    REMIT_TO_STATE AS remit_to_state,
    REMIT_TO_POSTCODE AS remit_to_postcode,
    REMIT_TO_STREET AS remit_to_street,
    BROKER_FAX AS broker_fax,
    BROKER_PHONE AS broker_phone,
    REMIT_ADVISE_METHOD AS remit_advise_method,
    WAREHOUSE_EMAIL_ADDRESS AS warehouse_email_address,
    SHA2( CONCAT_WS('||',
        COALESCE(trim(DATAAREA_ID),'<NULL>'),
        COALESCE(trim(SUPPLIER_NM),'<NULL>'),
        COALESCE(trim(SUPP_STAT_CD),'<NULL>'),
        COALESCE(trim(INTERNAL_SUPP_IND),'<NULL>'),
        COALESCE(trim(CONTR_WH_SUPP_IND),'<NULL>'),
        COALESCE(trim(AAW_SUPP_IND),'<NULL>'),
        COALESCE(trim(MAIN_ADDRESS_LINE_1_TXT),'<NULL>'),
        COALESCE(trim(MAIN_ADDRESS_SUBURB_TXT),'<NULL>'),
        COALESCE(trim(MAIN_ADDRESS_POST_CODE_TXT),'<NULL>'),
        COALESCE(trim(ORD_PHONE_NUM),'<NULL>'),
        COALESCE(trim(FAX_NUM),'<NULL>'),
        COALESCE(trim(ALTERNATE_ADDRESS_LINE_1_TXT),'<NULL>'),
        COALESCE(trim(ALTERNATE_ADDRESS_SUBURB_TXT),'<NULL>'),
        COALESCE(trim(ALTERNATE_ADDRESS_POST_CD_TXT),'<NULL>'),
        COALESCE(trim(PARENT_COMP_NM),'<NULL>'),
        COALESCE(trim(WS_IND),'<NULL>'),
        COALESCE(trim(RET_IND),'<NULL>'),
        COALESCE(trim(SUPP_GRADE_NM),'<NULL>'),
        COALESCE(trim(SUPP_TYPE_NM),'<NULL>'),
        COALESCE(trim(DS_METH_NM),'<NULL>'),
        COALESCE(trim(DELETE_DT),'<NULL>'),
        COALESCE(trim(SA_CD),'<NULL>'),
        COALESCE(trim(SA_NM),'<NULL>'),
        COALESCE(trim(SA_MAIN_ADDRESS_LINE_1_TXT),'<NULL>'),
        COALESCE(trim(SA_MAIN_ADDRESS_SUBURB_TXT),'<NULL>'),
        COALESCE(trim(SA_MAIN_ADDRESS_POST_CODE_TXT),'<NULL>'),
        COALESCE(trim(SA_SUPP_STAT_CD),'<NULL>'),
        COALESCE(trim(SA_AUTO_MKT_IND),'<NULL>'),
        COALESCE(trim(SA_FAX_NUM),'<NULL>'),
        COALESCE(trim(SA_ABN_NUM),'<NULL>'),
        COALESCE(trim(SA_TFR_BRCH_NUM),'<NULL>'),
        COALESCE(trim(SA_ACCT_PHONE_NUM),'<NULL>'),
        COALESCE(trim(SA_CREATE_DT),'<NULL>'),
        COALESCE(trim(SA_DELETE_DT),'<NULL>'),
        COALESCE(trim(MAIN_ADDRESS_LINE_2_TXT),'<NULL>'),
        COALESCE(trim(MAIN_ADDRESS_STATE_TXT),'<NULL>'),
        COALESCE(trim(MAIN_ADDRESS_COUNTRY_TXT),'<NULL>'),
        COALESCE(trim(ALTERNATE_ADDRESS_LINE_2_TXT),'<NULL>'),
        COALESCE(trim(ALTERNATE_ADDRESS_COUNTRY_TXT),'<NULL>'),
        COALESCE(trim(ALTERNATE_ADDRESS_STATE_TXT),'<NULL>'),
        COALESCE(trim(SA_MAIN_ADDRESS_LINE_2_TXT),'<NULL>'),
        COALESCE(trim(SA_MAIN_ADDRESS_COUNTRY_TXT),'<NULL>'),
        COALESCE(trim(SA_MAIN_ADDRESS_STATE_TXT),'<NULL>'),
        COALESCE(trim(SUPPLIER_STATUS_EFFECTIVE_DT),'<NULL>'),
        COALESCE(trim(SUPPLIER_CONVERSION_CD),'<NULL>'),
        COALESCE(trim(MEGA_SUPPLIER_CD),'<NULL>'),
        COALESCE(trim(SUPER_SUPPLIER_CD),'<NULL>'),
        COALESCE(trim(DATA_SUPPLIED_COMPETITOR_IND),'<NULL>'),
        COALESCE(trim(DATA_SUPPLIED_OWN_IND),'<NULL>'),
        COALESCE(trim(SUPER_VENDOR_CD),'<NULL>'),
        COALESCE(trim(SUPER_VENDOR_NM),'<NULL>'),
        COALESCE(trim(MN_COMP_CD),'<NULL>'),
        COALESCE(trim(MN_COMP_NM),'<NULL>'),
        COALESCE(trim(COUNTRY_CD),'<NULL>'),
        COALESCE(trim(COUNTRY_NM),'<NULL>'),
        COALESCE(trim(COUNTRY_FORMAL_NM),'<NULL>'),
        COALESCE(trim(COMP_CD),'<NULL>'),
        COALESCE(trim(COMP_NM),'<NULL>'),
        COALESCE(trim(BUS_PILLAR_CD),'<NULL>'),
        COALESCE(trim(BUS_PILLAR_NM),'<NULL>'),
        COALESCE(trim(PILLAR_STATE_CD),'<NULL>'),
        COALESCE(trim(PILLAR_STATE_NM),'<NULL>'),
        COALESCE(trim(PILLAR_STATE_NUM),'<NULL>'),
        COALESCE(trim(EDI_CD),'<NULL>'),
        COALESCE(trim(EDI_OPTN_IND),'<NULL>'),
        COALESCE(trim(OUTBND_PO_IND),'<NULL>'),
        COALESCE(trim(PO_FUNC_ACK_IND),'<NULL>'),
        COALESCE(trim(INBND_PO_ACK_IND),'<NULL>'),
        COALESCE(trim(ADV_SHP_IND),'<NULL>'),
        COALESCE(trim(INBND_INV_IND),'<NULL>'),
        COALESCE(trim(ETRADE_IND),'<NULL>'),
        COALESCE(trim(EXPR_RCPT_IND),'<NULL>'),
        COALESCE(trim(ROYAL_SUPP_IND),'<NULL>'),
        COALESCE(trim(CDS_SUP_REG_NUM),'<NULL>'),
        COALESCE(trim(BUYER_NUM),'<NULL>'),
        COALESCE(trim(PAYMENT_DAYS),'<NULL>'),
        COALESCE(trim(VEND_ACCOUNT_GRP_CODE),'<NULL>'),
        COALESCE(trim(PURCH_POOL_ID),'<NULL>'),
        COALESCE(trim(TAX_GROUP),'<NULL>'),
        COALESCE(trim(IS_TAX_EXEMPT),'<NULL>'),
        COALESCE(trim(CHANGE_REQUEST_ENABLED),'<NULL>'),
        COALESCE(trim(ABN),'<NULL>'),
        COALESCE(trim(CREDIT_MAX),'<NULL>'),
        COALESCE(trim(CURRENCY),'<NULL>'),
        COALESCE(trim(DELIVERY_TERM),'<NULL>'),
        COALESCE(trim(HOLD_STATUS),'<NULL>'),
        COALESCE(trim(DEFAULT_PO_INVENT_LOCATION),'<NULL>'),
        COALESCE(trim(DEFAULT_PO_INVENT_SITE_ID),'<NULL>'),
        COALESCE(trim(PAYMENT_DAY_ID),'<NULL>'),
        COALESCE(trim(PAYMENT_METHOD),'<NULL>'),
        COALESCE(trim(IS_SMALL_BUSINESS),'<NULL>'),
        COALESCE(trim(VEND_GROUP_NAME),'<NULL>'),
        COALESCE(trim(VEND_STATE_NATIONAL),'<NULL>'),
        COALESCE(trim(VEND_DELETE_STATUS_CHANGE_DT),'<NULL>'),
        COALESCE(trim(VEND_DISTRIBUTION_METHOD),'<NULL>'),
        COALESCE(trim(METPAY_FINANCE_TIER),'<NULL>'),
        COALESCE(trim(COMPLIANCE_PGM),'<NULL>'),
        COALESCE(trim(PROM_CLAIM_TYPE),'<NULL>'),
        COALESCE(trim(CREDIT_PAYM_TERM_ID),'<NULL>'),
        COALESCE(trim(VEND_PRIVATE_LABEL),'<NULL>'),
        COALESCE(trim(PO_SUB_MODE),'<NULL>'),
        COALESCE(trim(DEFAULT_BACKORDER_SETTING),'<NULL>'),
        COALESCE(trim(DEFAULT_ITEM_COVER_LEAD_TIME),'<NULL>'),
        COALESCE(trim(DEFAULT_ITEM_COVER_WH),'<NULL>'),
        COALESCE(trim(PO_EMAIL_ADDRESSES),'<NULL>'),
        COALESCE(trim(DEFAULT_PLANNED_ORDER_TYPE),'<NULL>'),
        COALESCE(trim(ASN_REJECT_EMAIL),'<NULL>'),
        COALESCE(trim(ASN_SETTING),'<NULL>'),
        COALESCE(trim(E_INVOICE_REJECT_EMAIL),'<NULL>'),
        COALESCE(trim(E_INVOICE_SETTING),'<NULL>'),
        COALESCE(trim(E_TRADE_SETTING),'<NULL>'),
        COALESCE(trim(EXPRESS_RECEIPT_SETTING),'<NULL>'),
        COALESCE(trim(FA_SETTING),'<NULL>'),
        COALESCE(trim(PO_A_SETTING),'<NULL>'),
        COALESCE(trim(PO_CHNG_SUB_MODE),'<NULL>'),
        COALESCE(trim(ASSIGNED_SITE),'<NULL>'),
        COALESCE(trim(ASSIGNED_WH),'<NULL>'),
        COALESCE(trim(VEND_PARENT_COMPANY_ID),'<NULL>'),
        COALESCE(trim(VEND_LEGAL_ENTITY_NAME),'<NULL>'),
        COALESCE(trim(VEND_LEGAL_ENTITY_ABN),'<NULL>'),
        COALESCE(trim(VEND_LEGAL_ENTITY_ACN),'<NULL>'),
        COALESCE(trim(VEND_LEGAL_ENTITY_TYPE),'<NULL>'),
        COALESCE(trim(VEND_PARENT_COMPANY),'<NULL>'),
        COALESCE(trim(VEND_LEGAL_ENTITY_ID),'<NULL>'),
        COALESCE(trim(ORDERER_NAME),'<NULL>'),
        COALESCE(trim(KPF_NETTING_ACTIVE),'<NULL>'),
        COALESCE(trim(KNOWN_AS),'<NULL>'),
        COALESCE(trim(NAME_ALIAS),'<NULL>'),
        COALESCE(trim(CASE_DEAL_ADMIN_FEE),'<NULL>'),
        COALESCE(trim(REMIT_TO_COUNTRY),'<NULL>'),
        COALESCE(trim(REMIT_TO_SUBURB),'<NULL>'),
        COALESCE(trim(REMIT_TO_STATE),'<NULL>'),
        COALESCE(trim(REMIT_TO_POSTCODE),'<NULL>'),
        COALESCE(trim(REMIT_TO_STREET),'<NULL>'),
        COALESCE(trim(BROKER_FAX),'<NULL>'),
        COALESCE(trim(BROKER_PHONE),'<NULL>'),
        COALESCE(trim(REMIT_ADVISE_METHOD),'<NULL>'),
        COALESCE(trim(WAREHOUSE_EMAIL_ADDRESS),'<NULL>'),
        COALESCE(trim(SOURCE_SYSTEM_CD),'<NULL>'),
        COALESCE(trim(EFF_START_DT),'<NULL>'),
        COALESCE(trim(EFF_END_DT),'<NULL>')
    ), 256) AS vendor_hash_key,
    EFF_START_DT AS eff_start_dt,
    EFF_END_DT AS eff_end_dt,
    ACTIVE_FLAG AS active_flag,
    CREATED_BATCH_NO AS created_batch_no,
    UPDATED_BATCH_NO AS updated_batch_no,
    CREATED_DT AS created_dt,
    UPDATED_DT AS updated_dt,
    CREATED_BY AS created_by,
    UPDATED_BY AS updated_by,
    SOURCE_SYSTEM_CD AS source_system_cd,
    UPSERT_FLAG AS upsert_flag
FROM CTE_FINAL'''

for s in sql.split(';\n'):
    spark.sql(s)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


sql = '''
  merge into lh_cdm_int.dim_vendor_base as DBT_INTERNAL_DEST
      using dim_vendor_base__dbt_tmp as DBT_INTERNAL_SOURCE
      on 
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
# MAGIC CREATE TABLE IF NOT EXISTS lh_cdm_int.dim_vendor_base (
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
# MAGIC     create or replace temporary view dim_vendor_base__dbt_tmp as
# MAGIC WITH fabric_seq_start
# MAGIC AS (
# MAGIC     SELECT 2000000000 AS FABRICSEQSTART
# MAGIC ),
# MAGIC     -- Get the current max ID from the target table
# MAGIC current_max_id
# MAGIC AS (
# MAGIC     SELECT COALESCE(MAX(VENDOR_SK), 0) AS CurrentMaxId FROM lh_cdm_int.dim_vendor_base
# MAGIC ),
# MAGIC new_max_id
# MAGIC AS (
# MAGIC     SELECT CASE 
# MAGIC             WHEN c.CurrentMaxId < f.FABRICSEQSTART
# MAGIC                 THEN f.FABRICSEQSTART
# MAGIC             ELSE c.CurrentMaxId
# MAGIC             END AS NewMaxId
# MAGIC     FROM current_max_id c
# MAGIC     CROSS JOIN fabric_seq_start f
# MAGIC ),
# MAGIC CTE_INVOICE
# MAGIC AS (
# MAGIC     SELECT party,
# MAGIC         street,
# MAGIC         countryregionid,
# MAGIC         city,
# MAGIC         STATE,
# MAGIC         zipcode
# MAGIC     FROM (
# MAGIC         SELECT ROW_NUMBER() OVER (
# MAGIC                 PARTITION BY invpartyLocation.party ORDER BY invpartyLocation.party
# MAGIC                 ) AS rn,
# MAGIC             invpartyLocation.party AS party,
# MAGIC             invlogisticsPostalAddress.street AS street,
# MAGIC             invlogisticsPostalAddress.countryregionid AS countryregionid,
# MAGIC             invlogisticsPostalAddress.city AS city,
# MAGIC             invlogisticsPostalAddress.STATE AS STATE,
# MAGIC             invlogisticsPostalAddress.zipcode AS zipcode
# MAGIC         FROM lh_sc_d365.logisticspostaladdress AS invlogisticsPostalAddress
# MAGIC         LEFT JOIN lh_sc_d365.logisticslocation AS invlocation ON invlocation.recid = invlogisticsPostalAddress.location
# MAGIC         JOIN lh_sc_d365.dirpartylocation AS invpartyLocation ON invpartyLocation.location = invlocation.recid
# MAGIC         LEFT JOIN lh_sc_d365.dirpartylocationrole AS invpartyLocationRole ON invpartyLocationRole.partylocation = invpartyLocation.recid
# MAGIC             AND invpartyLocationRole.locationrole = invpartyLocation.recid
# MAGIC         LEFT JOIN (
# MAGIC             SELECT dplrii.*,
# MAGIC                 llri.name AS llri_name,
# MAGIC                 llri.type AS llri_type
# MAGIC             FROM lh_sc_d365.dirpartylocationrole AS dplrii
# MAGIC             INNER JOIN lh_sc_d365.logisticslocationrole AS llri ON llri.recid = dplrii.locationrole
# MAGIC                 AND llri.type = 1
# MAGIC             ) dplri ON dplri.partylocation = invpartyLocation.recid
# MAGIC         WHERE invlogisticsPostalAddress.validfrom <= CURRENT_TIMESTAMP()
# MAGIC             AND invlogisticsPostalAddress.validto >= CURRENT_TIMESTAMP()
# MAGIC             AND llri_type = 1
# MAGIC         ) D
# MAGIC     WHERE rn = 1
# MAGIC     ),
# MAGIC CTE_DELIVERY
# MAGIC AS (
# MAGIC     SELECT party,
# MAGIC         street,
# MAGIC         countryregionid,
# MAGIC         city,
# MAGIC         state,
# MAGIC         zipcode
# MAGIC     FROM (
# MAGIC         SELECT ROW_NUMBER() OVER (
# MAGIC                 PARTITION BY dlvpartyLocation.party ORDER BY dlvpartyLocation.party
# MAGIC                 ) AS rn,
# MAGIC             dlvpartyLocation.party AS party,
# MAGIC             dlvlogisticsPostalAddress.street AS street,
# MAGIC             dlvlogisticsPostalAddress.countryregionid AS countryregionid,
# MAGIC             dlvlogisticsPostalAddress.city AS city,
# MAGIC             dlvlogisticsPostalAddress.state AS state,
# MAGIC             dlvlogisticsPostalAddress.zipcode AS zipcode
# MAGIC         FROM lh_sc_d365.logisticspostaladdress AS dlvlogisticsPostalAddress
# MAGIC         LEFT JOIN lh_sc_d365.logisticslocation AS dlvlocation ON dlvlocation.recid = dlvlogisticsPostalAddress.location
# MAGIC         JOIN lh_sc_d365.dirpartylocation AS dlvpartyLocation ON dlvpartyLocation.location = dlvlocation.recid
# MAGIC         LEFT JOIN lh_sc_d365.dirpartylocationrole AS dlvpartyLocationRole ON dlvpartyLocationRole.partylocation = dlvpartyLocation.recid
# MAGIC             AND dlvpartyLocationRole.locationrole = dlvpartyLocation.recid
# MAGIC         LEFT JOIN (
# MAGIC             SELECT dplrii.*,
# MAGIC                 llri.name AS llri_name,
# MAGIC                 llri.type AS llri_type
# MAGIC             FROM lh_sc_d365.dirpartylocationrole AS dplrii
# MAGIC             INNER JOIN lh_sc_d365.logisticslocationrole AS llri ON llri.recid = dplrii.locationrole
# MAGIC                 AND llri.type = 2
# MAGIC             ) dplri ON dplri.partylocation = dlvpartyLocation.recid
# MAGIC         WHERE dlvlogisticsPostalAddress.validfrom <= CURRENT_TIMESTAMP()
# MAGIC             AND dlvlogisticsPostalAddress.validto >= CURRENT_TIMESTAMP()
# MAGIC             AND llri_type = 2
# MAGIC         ) D
# MAGIC     WHERE rn = 1
# MAGIC     ),
# MAGIC CTE_BUS_PILLAR
# MAGIC AS (
# MAGIC     SELECT DISTINCT il.dataareaid AS DATAAREAID,
# MAGIC         mik.met_businesspillar AS BUS_PILLAR_CD,
# MAGIC         lpa.STATE AS PILLAR_STATE_CD
# MAGIC     FROM lh_sc_d365.inventlocation AS il
# MAGIC     LEFT JOIN lh_sc_d365.met_industrykeysetup AS mik ON il.metwhsubentity = mik.met_industrykey
# MAGIC     LEFT JOIN lh_sc_d365.inventlocationlogisticslocation AS illl ON il.recid = illl.inventlocation
# MAGIC     LEFT JOIN lh_sc_d365.logisticslocation AS ll ON illl.location = ll.recid
# MAGIC     LEFT JOIN lh_sc_d365.logisticspostaladdress AS lpa ON ll.recid = lpa.location
# MAGIC         AND lpa.validfrom <= CURRENT_TIMESTAMP()
# MAGIC         AND lpa.validto   >= CURRENT_TIMESTAMP()
# MAGIC     WHERE mik.met_businesspillar IS NOT NULL
# MAGIC     ),
# MAGIC CTE_WAREHOUSE 
# MAGIC AS (
# MAGIC SELECT 
# MAGIC     vt.dataareaid AS dataarea_id,
# MAGIC     vt.accountnum AS supplier_cd,
# MAGIC     miks.met_businesspillar AS bus_pillar_cd,
# MAGIC     CASE 
# MAGIC         WHEN vt.accountnum LIKE '11%'
# MAGIC             THEN 'NSW'
# MAGIC         WHEN vt.accountnum LIKE '12%'
# MAGIC             THEN 'VIC'
# MAGIC         WHEN vt.accountnum LIKE '13%'
# MAGIC             THEN 'QLD'
# MAGIC         WHEN vt.accountnum LIKE '14%'
# MAGIC             THEN 'WA'
# MAGIC         WHEN vt.accountnum LIKE '15%'
# MAGIC             THEN 'SA'
# MAGIC         WHEN vt.accountnum LIKE '16%'
# MAGIC             THEN 'NT'
# MAGIC         WHEN vt.accountnum LIKE '17%'
# MAGIC             THEN 'TAS'
# MAGIC         WHEN vt.accountnum LIKE '18%'
# MAGIC             THEN 'ACT'
# MAGIC         END AS pillar_statae_cd,
# MAGIC     mvss.assignedsite AS assigned_site,
# MAGIC     mvss.assignedwh AS assigned_wh,
# MAGIC     ROW_NUMBER() OVER (
# MAGIC         PARTITION BY vt.accountnum,
# MAGIC         miks.met_businesspillar
# MAGIC         ORDER BY mvss.assignedwh -- Added to align the granularity of records as the grabularity in D365 is two level below HANA.
# MAGIC         ) AS rn
# MAGIC     FROM lh_sc_d365.vendtable AS vt
# MAGIC     LEFT JOIN lh_sc_d365.metvendsitesettingssetup AS mvss ON vt.accountnum = mvss.assignedvendoraccount
# MAGIC         AND vt.dataareaid = mvss.dataareaid
# MAGIC     LEFT JOIN lh_sc_d365.inventsite AS isite ON mvss.assignedsite = isite.siteid
# MAGIC         AND isite.dataareaid = vt.dataareaid
# MAGIC     LEFT JOIN lh_sc_d365.inventlocation AS iloc ON mvss.assignedwh = iloc.inventlocationid
# MAGIC         AND iloc.dataareaid = vt.dataareaid
# MAGIC         AND iloc.inventlocationtype = '0' -- Ensure the location type is '0'
# MAGIC     LEFT JOIN lh_sc_d365.met_industrykeysetup AS miks ON iloc.metwhsubentity = miks.met_industrykey
# MAGIC     WHERE vt.vendgroup = 'TVBF'
# MAGIC         AND vt.dataareaid IN (1000, 2000)
# MAGIC     ),
# MAGIC CTE_D365
# MAGIC AS (
# MAGIC     SELECT 
# MAGIC         ROW_NUMBER() OVER ( ORDER BY (SELECT NULL)) + (SELECT NewMaxId FROM new_max_id) AS VENDOR_SK,
# MAGIC         vt.dataareaid AS DATAAREA_ID,
# MAGIC         vt.accountnum AS SUPPLIER_CD,
# MAGIC         dpt.name AS SUPPLIER_NM,
# MAGIC         CASE 
# MAGIC             WHEN mvt.vendstatus = 0
# MAGIC                 THEN 'Active'
# MAGIC             WHEN mvt.vendstatus = 1
# MAGIC                 THEN 'Pending Delete'
# MAGIC             WHEN mvt.vendstatus = 2
# MAGIC                 THEN 'Suspended'
# MAGIC             WHEN mvt.vendstatus = 3
# MAGIC                 THEN 'Delete'
# MAGIC             WHEN mvt.vendstatus = 4
# MAGIC                 THEN 'Blank'
# MAGIC             ELSE 'Unknown'
# MAGIC             END AS SUPP_STAT_CD,
# MAGIC         NULL AS INTERNAL_SUPP_IND,
# MAGIC         NULL AS CONTR_WH_SUPP_IND,
# MAGIC         NULL AS AAW_SUPP_IND,
# MAGIC         NULL AS MAIN_ADDRESS_LINE_1_TXT,
# MAGIC         NULL AS MAIN_ADDRESS_SUBURB_TXT,
# MAGIC         NULL AS MAIN_ADDRESS_POST_CODE_TXT,
# MAGIC         NULL AS ORD_PHONE_NUM,
# MAGIC         NULL AS FAX_NUM,
# MAGIC         NULL AS ALTERNATE_ADDRESS_LINE_1_TXT,
# MAGIC         NULL AS ALTERNATE_ADDRESS_SUBURB_TXT,
# MAGIC         NULL AS ALTERNATE_ADDRESS_POST_CD_TXT,
# MAGIC         mvpc.vendparentcompanyname AS PARENT_COMP_NM,
# MAGIC         NULL AS WS_IND,
# MAGIC         NULL AS RET_IND,
# MAGIC         NULL AS SUPP_GRADE_NM,
# MAGIC         NULL AS SUPP_TYPE_NM,
# MAGIC         NULL AS DS_METH_NM,
# MAGIC         NULL AS DELETE_DT,
# MAGIC         CASE 
# MAGIC             WHEN vt.vendgroup = 'ZTV1'
# MAGIC                 THEN vt.accountnum
# MAGIC             ELSE invoiceaccount
# MAGIC             END AS SA_CD,
# MAGIC         dpt.name AS SA_NM,
# MAGIC         NULL AS SA_MAIN_ADDRESS_LINE_1_TXT,
# MAGIC         NULL AS SA_MAIN_ADDRESS_SUBURB_TXT,
# MAGIC         NULL AS SA_MAIN_ADDRESS_POST_CODE_TXT,
# MAGIC         NULL AS SA_SUPP_STAT_CD,
# MAGIC         NULL AS SA_AUTO_MKT_IND,
# MAGIC         NULL AS SA_FAX_NUM,
# MAGIC         NULL AS SA_ABN_NUM,
# MAGIC         NULL AS SA_TFR_BRCH_NUM,
# MAGIC         NULL AS SA_ACCT_PHONE_NUM,
# MAGIC         NULL AS SA_CREATE_DT,
# MAGIC         NULL AS SA_DELETE_DT,
# MAGIC         NULL AS MAIN_ADDRESS_LINE_2_TXT,
# MAGIC         NULL AS MAIN_ADDRESS_STATE_TXT,
# MAGIC         NULL AS MAIN_ADDRESS_COUNTRY_TXT,
# MAGIC         NULL AS ALTERNATE_ADDRESS_LINE_2_TXT,
# MAGIC         NULL AS ALTERNATE_ADDRESS_COUNTRY_TXT,
# MAGIC         NULL AS ALTERNATE_ADDRESS_STATE_TXT,
# MAGIC         NULL AS SA_MAIN_ADDRESS_LINE_2_TXT,
# MAGIC         NULL AS SA_MAIN_ADDRESS_COUNTRY_TXT,
# MAGIC         NULL AS SA_MAIN_ADDRESS_STATE_TXT,
# MAGIC         NULL AS SUPPLIER_STATUS_EFFECTIVE_DT,
# MAGIC         NULL AS SUPPLIER_CONVERSION_CD,
# MAGIC         NULL AS MEGA_SUPPLIER_CD,
# MAGIC         NULL AS SUPER_SUPPLIER_CD,
# MAGIC         NULL AS DATA_SUPPLIED_COMPETITOR_IND,
# MAGIC         NULL AS DATA_SUPPLIED_OWN_IND,
# MAGIC         NULL AS SUPER_VENDOR_CD,
# MAGIC         NULL AS SUPER_VENDOR_NM,
# MAGIC         NULL AS MN_COMP_CD,
# MAGIC         NULL AS MN_COMP_NM,
# MAGIC         NULL AS COUNTRY_CD,
# MAGIC         NULL AS COUNTRY_NM,
# MAGIC         NULL AS COUNTRY_FORMAL_NM,
# MAGIC         NULL AS COMP_CD,
# MAGIC         NULL AS COMP_NM,
# MAGIC         CASE 
# MAGIC             WHEN vt.vendgroup = 'ZTV1'
# MAGIC                 THEN cbp.BUS_PILLAR_CD
# MAGIC             ELSE miks.met_businesspillar
# MAGIC             END AS BUS_PILLAR_CD,
# MAGIC         -- miks.met_businesspillar AS BUS_PILLAR_CD,
# MAGIC         NULL AS BUS_PILLAR_NM,
# MAGIC         CASE 
# MAGIC             WHEN vt.accountnum LIKE '11%'
# MAGIC                 THEN 'NSW'
# MAGIC             WHEN vt.accountnum LIKE '12%'
# MAGIC                 THEN 'VIC'
# MAGIC             WHEN vt.accountnum LIKE '13%'
# MAGIC                 THEN 'QLD'
# MAGIC             WHEN vt.accountnum LIKE '14%'
# MAGIC                 THEN 'WA'
# MAGIC             WHEN vt.accountnum LIKE '15%'
# MAGIC                 THEN 'SA'
# MAGIC             WHEN vt.accountnum LIKE '16%'
# MAGIC                 THEN 'NT'
# MAGIC             WHEN vt.accountnum LIKE '17%'
# MAGIC                 THEN 'TAS'
# MAGIC             WHEN vt.accountnum LIKE '18%'
# MAGIC                 THEN 'ACT'
# MAGIC             WHEN vt.vendgroup = 'ZTV1'
# MAGIC                 THEN cbp.PILLAR_STATE_CD
# MAGIC             ELSE cin.STATE
# MAGIC             END AS PILLAR_STATE_CD,
# MAGIC         NULL AS PILLAR_STATE_NM,
# MAGIC         NULL AS PILLAR_STATE_NUM,
# MAGIC         NULL AS EDI_CD,
# MAGIC         NULL AS EDI_OPTN_IND,
# MAGIC         NULL AS OUTBND_PO_IND,
# MAGIC         NULL AS PO_FUNC_ACK_IND,
# MAGIC         NULL AS INBND_PO_ACK_IND,
# MAGIC         NULL AS ADV_SHP_IND,
# MAGIC         NULL AS INBND_INV_IND,
# MAGIC         NULL AS ETRADE_IND,
# MAGIC         NULL AS EXPR_RCPT_IND,
# MAGIC         NULL AS ROYAL_SUPP_IND,
# MAGIC         tr.registrationnumber AS CDS_SUP_REG_NUM,
# MAGIC         mvss.itembuyergroupid AS BUYER_NUM,
# MAGIC         -- New fields from D365
# MAGIC         --vendtable
# MAGIC         vt.paymtermid AS PAYMENT_DAYS,
# MAGIC         vt.vendgroup AS VEND_ACCOUNT_GRP_CODE,
# MAGIC         vt.purchpoolid AS PURCH_POOL_ID,
# MAGIC         vt.taxgroup AS TAX_GROUP,
# MAGIC         CASE 
# MAGIC             WHEN vt.taxgroup = 'EXEMPT'
# MAGIC                 THEN 'Y'
# MAGIC             ELSE 'N'
# MAGIC             END AS IS_TAX_EXEMPT,
# MAGIC         vt.changerequestenabled AS CHANGE_REQUEST_ENABLED,
# MAGIC         vt.vatnum AS ABN,
# MAGIC         vt.creditmax AS CREDIT_MAX,
# MAGIC         vt.currency AS CURRENCY,
# MAGIC         vt.dlvterm AS DELIVERY_TERM,
# MAGIC         CASE 
# MAGIC             WHEN vt.blocked = 0
# MAGIC                 THEN 'No'
# MAGIC             WHEN vt.blocked = 1
# MAGIC                 THEN 'Tax Invoice'
# MAGIC             WHEN vt.blocked = 2
# MAGIC                 THEN 'All'
# MAGIC             WHEN vt.blocked = 3
# MAGIC                 THEN 'Payment'
# MAGIC             WHEN vt.blocked = 4
# MAGIC                 THEN 'Requisition'
# MAGIC             WHEN vt.blocked = 5
# MAGIC                 THEN 'Never'
# MAGIC             ELSE 'Unknown'
# MAGIC             END AS HOLD_STATUS,
# MAGIC         vt.inventlocation AS DEFAULT_PO_INVENT_LOCATION,
# MAGIC         vt.inventsiteid AS DEFAULT_PO_INVENT_SITE_ID,
# MAGIC         vt.paymdayid AS PAYMENT_DAY_ID,
# MAGIC         vt.paymmode AS PAYMENT_METHOD,
# MAGIC         vt.smallbusiness AS IS_SMALL_BUSINESS,
# MAGIC         --vendgroup
# MAGIC         vgrp.name AS VEND_GROUP_NAME,
# MAGIC         --metvend
# MAGIC         mvt.vendstatenationalsuppliersetting AS VEND_STATE_NATIONAL,
# MAGIC         mvt.vendstatuschangedate AS VEND_DELETE_STATUS_CHANGE_DT,
# MAGIC         mvt.venddistributionmethod AS VEND_DISTRIBUTION_METHOD,
# MAGIC         mvt.metpayfinancetier AS METPAY_FINANCE_TIER,
# MAGIC         mvt.compliancepgm AS COMPLIANCE_PGM,
# MAGIC         mvt.promclaimtype AS PROM_CLAIM_TYPE,
# MAGIC         mvt.creditpaymtermid AS CREDIT_PAYM_TERM_ID,
# MAGIC         mvt.vendprivatelabel AS VEND_PRIVATE_LABEL,
# MAGIC         --metvendsitesettingsetup
# MAGIC         mvss.posubmode AS PO_SUB_MODE,
# MAGIC         mvss.defaultbackordersetting AS DEFAULT_BACKORDER_SETTING,
# MAGIC         mvss.defaultitemcovleadtime AS DEFAULT_ITEM_COVER_LEAD_TIME,
# MAGIC         mvss.defaultitemcoverwh AS DEFAULT_ITEM_COVER_WH,
# MAGIC         mvss.poemailaddresses AS PO_EMAIL_ADDRESSES,
# MAGIC         CASE 
# MAGIC             WHEN mvss.defaultplannedordertype = 0
# MAGIC                 THEN NULL
# MAGIC             WHEN mvss.defaultplannedordertype = 1
# MAGIC                 THEN 'Transfer'
# MAGIC             WHEN mvss.defaultplannedordertype = 2
# MAGIC                 THEN 'Purchase order'
# MAGIC             ELSE 'Unknown'
# MAGIC             END AS DEFAULT_PLANNED_ORDER_TYPE,
# MAGIC         mvss.asnrejectemail AS ASN_REJECT_EMAIL,
# MAGIC         mvss.asnsetting AS ASN_SETTING,
# MAGIC         mvss.einvoicerejectemail AS E_INVOICE_REJECT_EMAIL,
# MAGIC         mvss.einvoicesetting AS E_INVOICE_SETTING,
# MAGIC         mvss.etradesetting AS E_TRADE_SETTING,
# MAGIC         mvss.expressreceiptsetting AS EXPRESS_RECEIPT_SETTING,
# MAGIC         mvss.fasetting AS FA_SETTING,
# MAGIC         mvss.poasetting AS PO_A_SETTING,
# MAGIC         mvss.pochngsubmode AS PO_CHNG_SUB_MODE,
# MAGIC         CASE 
# MAGIC             WHEN vt.vendgroup = 'ZNIC'
# MAGIC                 THEN vt.inventsiteid
# MAGIC             WHEN vt.vendgroup = 'TVBF'
# MAGIC                 THEN mvss.assignedsite
# MAGIC             ELSE NULL
# MAGIC             END AS ASSIGNED_SITE,
# MAGIC         CASE 
# MAGIC             WHEN vt.vendgroup = 'ZNIC'
# MAGIC                 THEN vt.inventlocation
# MAGIC             WHEN vt.vendgroup = 'TVBF'
# MAGIC                 THEN mvss.assignedwh
# MAGIC             ELSE NULL
# MAGIC             END AS ASSIGNED_WH,
# MAGIC         --metvendorparentcompany
# MAGIC         mvpc.vendparentcompanyid AS VEND_PARENT_COMPANY_ID,
# MAGIC         --metvendlegalentity
# MAGIC         mvle.vendlegalentityname AS VEND_LEGAL_ENTITY_NAME,
# MAGIC         mvle.vendlegalentityabn AS VEND_LEGAL_ENTITY_ABN,
# MAGIC         mvle.vendlegalentityacn AS VEND_LEGAL_ENTITY_ACN,
# MAGIC         mvle.vendlegalentitytype AS VEND_LEGAL_ENTITY_TYPE,
# MAGIC         mvle.vendparentcompany AS VEND_PARENT_COMPANY,
# MAGIC         mvle.vendlegalentityid AS VEND_LEGAL_ENTITY_ID,
# MAGIC         --dirpartytable
# MAGIC         dpt.name AS ORDERER_NAME,
# MAGIC         dpt.kpfnettingactive AS KPF_NETTING_ACTIVE,
# MAGIC         dpt.knownas AS KNOWN_AS,
# MAGIC         dpt.namealias AS NAME_ALIAS,
# MAGIC         -- metclaimsetup
# MAGIC         mcs.adminfee AS CASE_DEAL_ADMIN_FEE,
# MAGIC         -- logisticspostaladdress
# MAGIC         cd.countryregionid AS REMIT_TO_COUNTRY,
# MAGIC         cd.city AS REMIT_TO_SUBURB,
# MAGIC         cd.state AS REMIT_TO_STATE,
# MAGIC         cd.zipcode AS REMIT_TO_POSTCODE,
# MAGIC         cd.street AS REMIT_TO_STREET,
# MAGIC         -- logisticselectronicaddress
# MAGIC         broker_fax.locator AS BROKER_FAX,
# MAGIC         broker_phone.locator AS BROKER_PHONE,
# MAGIC         remit_method.type AS REMIT_ADVISE_METHOD,
# MAGIC         wh_email.locator AS WAREHOUSE_EMAIL_ADDRESS,
# MAGIC         --PLATFORM FIELDS
# MAGIC         CURRENT_TIMESTAMP() AS EFF_START_DT,
# MAGIC         '9999-12-31' AS EFF_END_DT,
# MAGIC         'Y' AS ACTIVE_FLAG,
# MAGIC         NULL AS CREATED_BATCH_NO,
# MAGIC         NULL AS UPDATED_BATCH_NO,
# MAGIC         CURRENT_TIMESTAMP() AS CREATED_DT,
# MAGIC         CURRENT_TIMESTAMP() AS UPDATED_DT,
# MAGIC         'EDAA_DBT_ETL' AS CREATED_BY,
# MAGIC         'EDAA_DBT_ETL' AS UPDATED_BY,
# MAGIC         20 AS SOURCE_SYSTEM_CD,
# MAGIC         NULL AS UPSERT_FLAG,
# MAGIC         ROW_NUMBER() OVER (
# MAGIC             PARTITION BY vt.dataareaid,
# MAGIC             vt.accountnum,
# MAGIC             miks.met_businesspillar,
# MAGIC             mvss.assignedsite ORDER BY mvss.assignedwh 
# MAGIC             ) AS rn
# MAGIC     FROM lh_sc_d365.vendtable AS vt -- Main vendor table
# MAGIC         -- Join to get the vendor name; the join condition is corrected in the comment
# MAGIC     LEFT JOIN lh_sc_d365.dirpartytable AS dpt 
# MAGIC         ON vt.party = dpt.recid -- Join on the party ID to get vendor details
# MAGIC         -- Join to get vendor status information
# MAGIC     LEFT JOIN lh_sc_d365.metvendtable AS mvt 
# MAGIC         ON vt.accountnum = mvt.accountnum
# MAGIC         AND mvt.dataareaid = vt.dataareaid -- Ensure data area matches
# MAGIC         -- Join to get legal entity attributes; vendlegalentityid is a key but may not be populated
# MAGIC     LEFT JOIN lh_sc_d365.metvendlegalentity AS mvle 
# MAGIC         ON mvt.vendlegalentityid = mvle.vendlegalentityid
# MAGIC     -- Join to get the vendor's parent company information
# MAGIC     LEFT JOIN lh_sc_d365.metvendparentcompany AS mvpc 
# MAGIC         ON mvle.vendparentcompany = mvpc.recid
# MAGIC     -- Join to get buyer group information; this may increase row count, check join conditions
# MAGIC     LEFT JOIN lh_sc_d365.metvendsitesettingssetup AS mvss 
# MAGIC         ON vt.accountnum = mvss.assignedvendoraccount
# MAGIC         AND vt.dataareaid = mvss.dataareaid
# MAGIC     -- Join to get site and warehouse information to retrieve state and business pillar
# MAGIC     LEFT JOIN lh_sc_d365.inventsite AS isite 
# MAGIC         ON mvss.assignedsite = isite.siteid
# MAGIC         AND isite.dataareaid = vt.dataareaid
# MAGIC     LEFT JOIN lh_sc_d365.inventlocation AS iloc 
# MAGIC         ON mvss.assignedwh = iloc.inventlocationid
# MAGIC         AND iloc.dataareaid = vt.dataareaid
# MAGIC         AND iloc.inventlocationtype = '0' -- Ensure the location type is '0'
# MAGIC     LEFT JOIN lh_sc_d365.met_industrykeysetup AS miks 
# MAGIC         ON iloc.metwhsubentity = miks.met_industrykey -- Join to get industry key setup
# MAGIC     -- Join to get the primary warehouse address
# MAGIC     LEFT JOIN lh_sc_d365.inventlocationlogisticslocation AS illl 
# MAGIC         ON iloc.recid = illl.inventlocation
# MAGIC         AND illl.isprimary = '1' -- Ensure it's the primary address
# MAGIC     LEFT JOIN lh_sc_d365.logisticslocation AS ll 
# MAGIC         ON illl.location = ll.recid
# MAGIC         AND ll.ispostaladdress = '1' -- Ensure it's a postal address
# MAGIC     --LEFT JOIN lh_sc_d365.logisticspostaladdress AS lpa 
# MAGIC     --     ON ll.recid = lpa.location   -- Join to get the postal address details
# MAGIC     --     AND lpa.validfrom <= CURRENT_TIMESTAMP()
# MAGIC     --     AND lpa.validto   >= CURRENT_TIMESTAMP()
# MAGIC     LEFT JOIN lh_sc_d365.dirpartylocation AS dpl 
# MAGIC         ON dpl.location = ll.recid -- Updated the join condition 08/09/2025
# MAGIC     -- Join to get tax registration information
# MAGIC     LEFT JOIN lh_sc_d365.taxregistration AS tr 
# MAGIC         ON dpl.recid = tr.dirpartylocation
# MAGIC     LEFT JOIN lh_sc_d365.taxregistrationtypeapplicabilityrule AS trta 
# MAGIC         ON tr.taxregistrationtypeapplicabilityrule = trta.recid
# MAGIC     LEFT JOIN lh_sc_d365.taxregistrationtype AS trt 
# MAGIC         ON trta.taxregistrationtype = trt.recid
# MAGIC         AND trt.taxregstrationtype = 'CDS' -- Filter for CDS registration type
# MAGIC     LEFT JOIN lh_sc_d365.vendgroup AS vgrp 
# MAGIC         ON vt.vendgroup = vgrp.vendgroup
# MAGIC         AND vt.dataareaid = vgrp.dataareaid
# MAGIC     --LEFT JOIN lh_sc_d365.metclaimsetup AS mcs 
# MAGIC     --    ON vt.accountnum = mcs.supplier
# MAGIC     --    AND mcs.dataareaid = vt.dataareaid
# MAGIC     LEFT JOIN (
# MAGIC         SELECT 
# MAGIC             SUM(adminfee) AS adminfee,            -- Updated the join condition 08/09/2025
# MAGIC             supplier,
# MAGIC             dataareaid,
# MAGIC             siteid
# MAGIC         FROM lh_sc_d365.metclaimsetup
# MAGIC         WHERE IFNULL(siteid,'') <> '' 
# MAGIC         GROUP BY 
# MAGIC             supplier,
# MAGIC             dataareaid,
# MAGIC             siteid
# MAGIC         ) AS mcs 
# MAGIC         ON vt.accountnum = mcs.supplier
# MAGIC         AND mcs.dataareaid = vt.dataareaid
# MAGIC         AND isite.siteid = mcs.siteid
# MAGIC     LEFT JOIN lh_sc_d365.dirpartylocationrole AS dplr 
# MAGIC         ON dpl.recid = dplr.partylocation
# MAGIC     LEFT JOIN ( -- Broker Phone
# MAGIC         SELECT 
# MAGIC             locator,
# MAGIC             electronicaddressroles,
# MAGIC             location,
# MAGIC             ROW_NUMBER() OVER ( partition by location ORDER BY modifieddatetime desc ) as rn
# MAGIC         FROM lh_sc_d365.logisticselectronicaddress
# MAGIC         WHERE type = 1
# MAGIC             AND electronicaddressroles = 'Broker'
# MAGIC         ) AS broker_phone 
# MAGIC         ON dpl.location = broker_phone.location
# MAGIC         AND broker_phone.rn = 1
# MAGIC     LEFT JOIN ( -- Broker Fax        
# MAGIC         SELECT 
# MAGIC             locator,
# MAGIC             electronicaddressroles,
# MAGIC             location,
# MAGIC             ROW_NUMBER() OVER (partition by location ORDER BY modifieddatetime desc) as rn
# MAGIC         FROM lh_sc_d365.logisticselectronicaddress
# MAGIC         WHERE type = 5
# MAGIC             AND electronicaddressroles = 'Broker'
# MAGIC         ) AS broker_fax 
# MAGIC         ON dpl.location = broker_fax.location
# MAGIC         AND broker_fax.rn = 1
# MAGIC     LEFT JOIN ( -- Warehouse Email Address    
# MAGIC         SELECT 
# MAGIC             locator,
# MAGIC             electronicaddressroles,
# MAGIC             location,
# MAGIC             ROW_NUMBER() OVER (partition by location ORDER BY modifieddatetime desc) as rn
# MAGIC         FROM lh_sc_d365.logisticselectronicaddress
# MAGIC         WHERE type = 2
# MAGIC             AND electronicaddressroles = 'Supply Chain'
# MAGIC         ) AS wh_email 
# MAGIC         ON dpl.location = wh_email.location
# MAGIC         AND wh_email.rn = 1
# MAGIC     LEFT JOIN ( -- Remit Advise Method
# MAGIC         SELECT 
# MAGIC             type,
# MAGIC             location,
# MAGIC             ROW_NUMBER() OVER (partition by location ORDER BY modifieddatetime desc) as rn
# MAGIC         FROM lh_sc_d365.logisticselectronicaddress
# MAGIC         WHERE electronicaddressroles = 'Remit to'
# MAGIC         ) remit_method ON dpl.location = remit_method.location
# MAGIC         AND remit_method.rn = 1
# MAGIC     -- LEFT JOIN logisticslocationrole AS llr ON llr.recid = dplr.locationrole
# MAGIC     LEFT JOIN CTE_DELIVERY cd ON cd.party = dpt.recid
# MAGIC     LEFT JOIN CTE_INVOICE cin ON cin.party = dpt.recid
# MAGIC     LEFT JOIN CTE_BUS_PILLAR cbp ON cbp.DATAAREAID = vt.dataareaid
# MAGIC         AND vt.accountnum LIKE '10%'
# MAGIC     WHERE vt.dataareaid IN (1000, 2000)
# MAGIC         AND vt.vendgroup IN ('ZNIC', 'ZTV1', 'TVBF')
# MAGIC         AND vt.IsDelete IS NULL
# MAGIC         --AND dpl.ispostaladdress = 0
# MAGIC ),
# MAGIC CTE_HANA
# MAGIC AS (
# MAGIC     SELECT SUPPLIER_SK AS VENDOR_SK,
# MAGIC         NULL AS DATAAREA_ID, -- Placeholder for DataAreaId, not used in HANA
# MAGIC         hds.SUPPLIER_CD,
# MAGIC         SUPPLIER_NM,
# MAGIC         SUPP_STAT_CD,
# MAGIC         INTERNAL_SUPP_IND,
# MAGIC         CONTR_WH_SUPP_IND,
# MAGIC         AAW_SUPP_IND,
# MAGIC         MAIN_ADDRESS_LINE_1_TXT,
# MAGIC         MAIN_ADDRESS_SUBURB_TXT,
# MAGIC         MAIN_ADDRESS_POST_CODE_TXT,
# MAGIC         ORD_PHONE_NUM,
# MAGIC         FAX_NUM,
# MAGIC         ALTERNATE_ADDRESS_LINE_1_TXT,
# MAGIC         ALTERNATE_ADDRESS_SUBURB_TXT,
# MAGIC         ALTERNATE_ADDRESS_POST_CD_TXT,
# MAGIC         PARENT_COMP_NM,
# MAGIC         WS_IND,
# MAGIC         RET_IND,
# MAGIC         SUPP_GRADE_NM,
# MAGIC         SUPP_TYPE_NM,
# MAGIC         DS_METH_NM,
# MAGIC         DELETE_DT,
# MAGIC         SA_CD,
# MAGIC         SA_NM,
# MAGIC         SA_MAIN_ADDRESS_LINE_1_TXT,
# MAGIC         SA_MAIN_ADDRESS_SUBURB_TXT,
# MAGIC         SA_MAIN_ADDRESS_POST_CODE_TXT,
# MAGIC         SA_SUPP_STAT_CD,
# MAGIC         SA_AUTO_MKT_IND,
# MAGIC         SA_FAX_NUM,
# MAGIC         SA_ABN_NUM,
# MAGIC         SA_TFR_BRCH_NUM,
# MAGIC         SA_ACCT_PHONE_NUM,
# MAGIC         SA_CREATE_DT,
# MAGIC         SA_DELETE_DT,
# MAGIC         MAIN_ADDRESS_LINE_2_TXT,
# MAGIC         MAIN_ADDRESS_STATE_TXT,
# MAGIC         MAIN_ADDRESS_COUNTRY_TXT,
# MAGIC         ALTERNATE_ADDRESS_LINE_2_TXT,
# MAGIC         ALTERNATE_ADDRESS_COUNTRY_TXT,
# MAGIC         ALTERNATE_ADDRESS_STATE_TXT,
# MAGIC         SA_MAIN_ADDRESS_LINE_2_TXT,
# MAGIC         SA_MAIN_ADDRESS_COUNTRY_TXT,
# MAGIC         SA_MAIN_ADDRESS_STATE_TXT,
# MAGIC         SUPPLIER_STATUS_EFFECTIVE_DT,
# MAGIC         SUPPLIER_CONVERSION_CD,
# MAGIC         MEGA_SUPPLIER_CD,
# MAGIC         SUPER_SUPPLIER_CD,
# MAGIC         DATA_SUPPLIED_COMPETITOR_IND,
# MAGIC         DATA_SUPPLIED_OWN_IND,
# MAGIC         SUPER_VENDOR_CD,
# MAGIC         SUPER_VENDOR_NM,
# MAGIC         MN_COMP_CD,
# MAGIC         MN_COMP_NM,
# MAGIC         COUNTRY_CD,
# MAGIC         COUNTRY_NM,
# MAGIC         COUNTRY_FORMAL_NM,
# MAGIC         COMP_CD,
# MAGIC         COMP_NM,
# MAGIC         hds.BUS_PILLAR_CD,
# MAGIC         BUS_PILLAR_NM,
# MAGIC         hds.PILLAR_STATE_CD,
# MAGIC         PILLAR_STATE_NM,
# MAGIC         PILLAR_STATE_NUM,
# MAGIC         EDI_CD,
# MAGIC         EDI_OPTN_IND,
# MAGIC         OUTBND_PO_IND,
# MAGIC         PO_FUNC_ACK_IND,
# MAGIC         INBND_PO_ACK_IND,
# MAGIC         ADV_SHP_IND,
# MAGIC         INBND_INV_IND,
# MAGIC         ETRADE_IND,
# MAGIC         EXPR_RCPT_IND,
# MAGIC         ROYAL_SUPP_IND,
# MAGIC         CDS_SUP_REG_NUM,
# MAGIC         BUYER_NUM,
# MAGIC         NULL AS PAYMENT_DAYS,
# MAGIC         NULL AS VEND_ACCOUNT_GRP_CODE,
# MAGIC         NULL AS PURCH_POOL_ID,
# MAGIC         NULL AS TAX_GROUP,
# MAGIC         NULL AS IS_TAX_EXEMPT,
# MAGIC         NULL AS CHANGE_REQUEST_ENABLED,
# MAGIC         NULL AS ABN,
# MAGIC         NULL AS CREDIT_MAX,
# MAGIC         NULL AS CURRENCY,
# MAGIC         NULL AS DELIVERY_TERM,
# MAGIC         NULL AS HOLD_STATUS,
# MAGIC         NULL AS DEFAULT_PO_INVENT_LOCATION,
# MAGIC         NULL AS DEFAULT_PO_INVENT_SITE_ID,
# MAGIC         NULL AS PAYMENT_DAY_ID,
# MAGIC         NULL AS PAYMENT_METHOD,
# MAGIC         NULL AS IS_SMALL_BUSINESS,
# MAGIC         NULL AS VEND_GROUP_NAME,
# MAGIC         NULL AS VEND_STATE_NATIONAL,
# MAGIC         NULL AS VEND_DELETE_STATUS_CHANGE_DT,
# MAGIC         NULL AS VEND_DISTRIBUTION_METHOD,
# MAGIC         NULL AS METPAY_FINANCE_TIER,
# MAGIC         NULL AS COMPLIANCE_PGM,
# MAGIC         NULL AS PROM_CLAIM_TYPE,
# MAGIC         NULL AS CREDIT_PAYM_TERM_ID,
# MAGIC         NULL AS VEND_PRIVATE_LABEL,
# MAGIC         NULL AS PO_SUB_MODE,
# MAGIC         NULL AS DEFAULT_BACKORDER_SETTING,
# MAGIC         NULL AS DEFAULT_ITEM_COVER_LEAD_TIME,
# MAGIC         NULL AS DEFAULT_ITEM_COVER_WH,
# MAGIC         NULL AS PO_EMAIL_ADDRESSES,
# MAGIC         NULL AS DEFAULT_PLANNED_ORDER_TYPE,
# MAGIC         NULL AS ASN_REJECT_EMAIL,
# MAGIC         NULL AS ASN_SETTING,
# MAGIC         NULL AS E_INVOICE_REJECT_EMAIL,
# MAGIC         NULL AS E_INVOICE_SETTING,
# MAGIC         NULL AS E_TRADE_SETTING,
# MAGIC         NULL AS EXPRESS_RECEIPT_SETTING,
# MAGIC         NULL AS FA_SETTING,
# MAGIC         NULL AS PO_A_SETTING,
# MAGIC         NULL AS PO_CHNG_SUB_MODE,
# MAGIC         cwh.assigned_site AS ASSIGNED_SITE,
# MAGIC         cwh.assigned_wh AS ASSIGNED_WH,
# MAGIC         NULL AS VEND_PARENT_COMPANY_ID,
# MAGIC         NULL AS VEND_LEGAL_ENTITY_NAME,
# MAGIC         NULL AS VEND_LEGAL_ENTITY_ABN,
# MAGIC         NULL AS VEND_LEGAL_ENTITY_ACN,
# MAGIC         NULL AS VEND_LEGAL_ENTITY_TYPE,
# MAGIC         NULL AS VEND_PARENT_COMPANY,
# MAGIC         NULL AS VEND_LEGAL_ENTITY_ID,
# MAGIC         NULL AS ORDERER_NAME,
# MAGIC         NULL AS KPF_NETTING_ACTIVE,
# MAGIC         NULL AS KNOWN_AS,
# MAGIC         NULL AS NAME_ALIAS,
# MAGIC         NULL AS CASE_DEAL_ADMIN_FEE,
# MAGIC         NULL AS REMIT_TO_COUNTRY,
# MAGIC         NULL AS REMIT_TO_SUBURB,
# MAGIC         NULL AS REMIT_TO_STATE,
# MAGIC         NULL AS REMIT_TO_POSTCODE,
# MAGIC         NULL AS REMIT_TO_STREET,
# MAGIC         NULL AS BROKER_FAX,
# MAGIC         NULL AS BROKER_PHONE,
# MAGIC         NULL AS REMIT_ADVISE_METHOD,
# MAGIC         NULL AS WAREHOUSE_EMAIL_ADDRESS,
# MAGIC         EFF_START_DT,
# MAGIC         EFF_END_DT,
# MAGIC         ACTIVE_FLAG,
# MAGIC         CREATED_BATCH_NO,
# MAGIC         UPDATED_BATCH_NO,
# MAGIC         CREATED_DT,
# MAGIC         UPDATED_DT,
# MAGIC         CREATED_BY,
# MAGIC         UPDATED_BY,
# MAGIC         SOURCE_SYSTEM_CD,
# MAGIC         UPSERT_FLAG,
# MAGIC         cwh.rn
# MAGIC     FROM lh_cdm_stg.HANA_DIM_SUPPLIER AS hds
# MAGIC     LEFT JOIN CTE_WAREHOUSE AS cwh
# MAGIC         ON cwh.supplier_cd = hds.SUPPLIER_CD
# MAGIC         AND cwh.bus_pillar_cd = hds.BUS_PILLAR_CD
# MAGIC         AND cwh.pillar_statae_cd = hds.PILLAR_STATE_CD
# MAGIC         AND cwh.rn = 1  -- As the granularity of D365 is onto warehouse level whereas for HANA it is state level, we assign Vendor_SK same as Supplier for the lowest warehouse number (rn =1). 
# MAGIC     -- WHERE hds.SUPPLIER_CD = '1377250'
# MAGIC     ),
# MAGIC CTE_FINAL
# MAGIC AS (
# MAGIC     -- Get new records from D365
# MAGIC     SELECT d.VENDOR_SK as VENDOR_SK,
# MAGIC         d.DATAAREA_ID AS DATAAREA_ID,
# MAGIC         COALESCE(d.SUPPLIER_CD, h.SUPPLIER_CD) AS SUPPLIER_CD,
# MAGIC         COALESCE(d.SUPPLIER_NM, h.SUPPLIER_NM) AS SUPPLIER_NM,
# MAGIC         COALESCE(d.SUPP_STAT_CD, h.SUPP_STAT_CD) AS SUPP_STAT_CD,
# MAGIC         COALESCE(d.INTERNAL_SUPP_IND, h.INTERNAL_SUPP_IND) AS INTERNAL_SUPP_IND,
# MAGIC         COALESCE(d.CONTR_WH_SUPP_IND, h.CONTR_WH_SUPP_IND) AS CONTR_WH_SUPP_IND,
# MAGIC         COALESCE(d.AAW_SUPP_IND, h.AAW_SUPP_IND) AS AAW_SUPP_IND,
# MAGIC         COALESCE(d.MAIN_ADDRESS_LINE_1_TXT, h.MAIN_ADDRESS_LINE_1_TXT) AS MAIN_ADDRESS_LINE_1_TXT,
# MAGIC         COALESCE(d.MAIN_ADDRESS_SUBURB_TXT, h.MAIN_ADDRESS_SUBURB_TXT) AS MAIN_ADDRESS_SUBURB_TXT,
# MAGIC         COALESCE(d.MAIN_ADDRESS_POST_CODE_TXT, h.MAIN_ADDRESS_POST_CODE_TXT) AS MAIN_ADDRESS_POST_CODE_TXT,
# MAGIC         COALESCE(d.ORD_PHONE_NUM, h.ORD_PHONE_NUM) AS ORD_PHONE_NUM,
# MAGIC         COALESCE(d.FAX_NUM, h.FAX_NUM) AS FAX_NUM,
# MAGIC         COALESCE(d.ALTERNATE_ADDRESS_LINE_1_TXT, h.ALTERNATE_ADDRESS_LINE_1_TXT) AS ALTERNATE_ADDRESS_LINE_1_TXT,
# MAGIC         COALESCE(d.ALTERNATE_ADDRESS_SUBURB_TXT, h.ALTERNATE_ADDRESS_SUBURB_TXT) AS ALTERNATE_ADDRESS_SUBURB_TXT,
# MAGIC         COALESCE(d.ALTERNATE_ADDRESS_POST_CD_TXT, h.ALTERNATE_ADDRESS_POST_CD_TXT) AS ALTERNATE_ADDRESS_POST_CD_TXT,
# MAGIC         COALESCE(d.PARENT_COMP_NM, h.PARENT_COMP_NM) AS PARENT_COMP_NM,
# MAGIC         COALESCE(d.WS_IND, h.WS_IND) AS WS_IND,
# MAGIC         COALESCE(d.RET_IND, h.RET_IND) AS RET_IND,
# MAGIC         COALESCE(d.SUPP_GRADE_NM, h.SUPP_GRADE_NM) AS SUPP_GRADE_NM,
# MAGIC         COALESCE(d.SUPP_TYPE_NM, h.SUPP_TYPE_NM) AS SUPP_TYPE_NM,
# MAGIC         COALESCE(d.DS_METH_NM, h.DS_METH_NM) AS DS_METH_NM,
# MAGIC         COALESCE(d.DELETE_DT, h.DELETE_DT) AS DELETE_DT,
# MAGIC         COALESCE(d.SA_CD, h.SA_CD) AS SA_CD,
# MAGIC         COALESCE(d.SA_NM, h.SA_NM) AS SA_NM,
# MAGIC         COALESCE(d.SA_MAIN_ADDRESS_LINE_1_TXT, h.SA_MAIN_ADDRESS_LINE_1_TXT) AS SA_MAIN_ADDRESS_LINE_1_TXT,
# MAGIC         COALESCE(d.SA_MAIN_ADDRESS_SUBURB_TXT, h.SA_MAIN_ADDRESS_SUBURB_TXT) AS SA_MAIN_ADDRESS_SUBURB_TXT,
# MAGIC         COALESCE(d.SA_MAIN_ADDRESS_POST_CODE_TXT, h.SA_MAIN_ADDRESS_POST_CODE_TXT) AS SA_MAIN_ADDRESS_POST_CODE_TXT,
# MAGIC         COALESCE(d.SA_SUPP_STAT_CD, h.SA_SUPP_STAT_CD) AS SA_SUPP_STAT_CD,
# MAGIC         COALESCE(d.SA_AUTO_MKT_IND, h.SA_AUTO_MKT_IND) AS SA_AUTO_MKT_IND,
# MAGIC         COALESCE(d.SA_FAX_NUM, h.SA_FAX_NUM) AS SA_FAX_NUM,
# MAGIC         COALESCE(d.SA_ABN_NUM, h.SA_ABN_NUM) AS SA_ABN_NUM,
# MAGIC         COALESCE(d.SA_TFR_BRCH_NUM, h.SA_TFR_BRCH_NUM) AS SA_TFR_BRCH_NUM,
# MAGIC         COALESCE(d.SA_ACCT_PHONE_NUM, h.SA_ACCT_PHONE_NUM) AS SA_ACCT_PHONE_NUM,
# MAGIC         COALESCE(d.SA_CREATE_DT, h.SA_CREATE_DT) AS SA_CREATE_DT,
# MAGIC         COALESCE(d.SA_DELETE_DT, h.SA_DELETE_DT) AS SA_DELETE_DT,
# MAGIC         COALESCE(d.MAIN_ADDRESS_LINE_2_TXT, h.MAIN_ADDRESS_LINE_2_TXT) AS MAIN_ADDRESS_LINE_2_TXT,
# MAGIC         COALESCE(d.MAIN_ADDRESS_STATE_TXT, h.MAIN_ADDRESS_STATE_TXT) AS MAIN_ADDRESS_STATE_TXT,
# MAGIC         COALESCE(d.MAIN_ADDRESS_COUNTRY_TXT, h.MAIN_ADDRESS_COUNTRY_TXT) AS MAIN_ADDRESS_COUNTRY_TXT,
# MAGIC         COALESCE(d.ALTERNATE_ADDRESS_LINE_2_TXT, h.ALTERNATE_ADDRESS_LINE_2_TXT) AS ALTERNATE_ADDRESS_LINE_2_TXT,
# MAGIC         COALESCE(d.ALTERNATE_ADDRESS_COUNTRY_TXT, h.ALTERNATE_ADDRESS_COUNTRY_TXT) AS ALTERNATE_ADDRESS_COUNTRY_TXT,
# MAGIC         COALESCE(d.ALTERNATE_ADDRESS_STATE_TXT, h.ALTERNATE_ADDRESS_STATE_TXT) AS ALTERNATE_ADDRESS_STATE_TXT,
# MAGIC         COALESCE(d.SA_MAIN_ADDRESS_LINE_2_TXT, h.SA_MAIN_ADDRESS_LINE_2_TXT) AS SA_MAIN_ADDRESS_LINE_2_TXT,
# MAGIC         COALESCE(d.SA_MAIN_ADDRESS_COUNTRY_TXT, h.SA_MAIN_ADDRESS_COUNTRY_TXT) AS SA_MAIN_ADDRESS_COUNTRY_TXT,
# MAGIC         COALESCE(d.SA_MAIN_ADDRESS_STATE_TXT, h.SA_MAIN_ADDRESS_STATE_TXT) AS SA_MAIN_ADDRESS_STATE_TXT,
# MAGIC         COALESCE(d.SUPPLIER_STATUS_EFFECTIVE_DT, h.SUPPLIER_STATUS_EFFECTIVE_DT) AS SUPPLIER_STATUS_EFFECTIVE_DT,
# MAGIC         COALESCE(d.SUPPLIER_CONVERSION_CD, h.SUPPLIER_CONVERSION_CD) AS SUPPLIER_CONVERSION_CD,
# MAGIC         COALESCE(d.MEGA_SUPPLIER_CD, h.MEGA_SUPPLIER_CD) AS MEGA_SUPPLIER_CD,
# MAGIC         COALESCE(d.SUPER_SUPPLIER_CD, h.SUPER_SUPPLIER_CD) AS SUPER_SUPPLIER_CD,
# MAGIC         COALESCE(d.DATA_SUPPLIED_COMPETITOR_IND, h.DATA_SUPPLIED_COMPETITOR_IND) AS DATA_SUPPLIED_COMPETITOR_IND,
# MAGIC         COALESCE(d.DATA_SUPPLIED_OWN_IND, h.DATA_SUPPLIED_OWN_IND) AS DATA_SUPPLIED_OWN_IND,
# MAGIC         COALESCE(d.SUPER_VENDOR_CD, h.SUPER_VENDOR_CD) AS SUPER_VENDOR_CD,
# MAGIC         COALESCE(d.SUPER_VENDOR_NM, h.SUPER_VENDOR_NM) AS SUPER_VENDOR_NM,
# MAGIC         COALESCE(d.MN_COMP_CD, h.MN_COMP_CD) AS MN_COMP_CD,
# MAGIC         COALESCE(d.MN_COMP_NM, h.MN_COMP_NM) AS MN_COMP_NM,
# MAGIC         COALESCE(d.COUNTRY_CD, h.COUNTRY_CD) AS COUNTRY_CD,
# MAGIC         COALESCE(d.COUNTRY_NM, h.COUNTRY_NM) AS COUNTRY_NM,
# MAGIC         COALESCE(d.COUNTRY_FORMAL_NM, h.COUNTRY_FORMAL_NM) AS COUNTRY_FORMAL_NM,
# MAGIC         COALESCE(d.COMP_CD, h.COMP_CD) AS COMP_CD,
# MAGIC         COALESCE(d.COMP_NM, h.COMP_NM) AS COMP_NM,
# MAGIC         COALESCE(d.BUS_PILLAR_CD, h.BUS_PILLAR_CD) AS BUS_PILLAR_CD,
# MAGIC         COALESCE(d.BUS_PILLAR_NM, h.BUS_PILLAR_NM) AS BUS_PILLAR_NM,
# MAGIC         COALESCE(d.PILLAR_STATE_CD, h.PILLAR_STATE_CD) AS PILLAR_STATE_CD,
# MAGIC         COALESCE(d.PILLAR_STATE_NM, h.PILLAR_STATE_NM) AS PILLAR_STATE_NM,
# MAGIC         COALESCE(d.PILLAR_STATE_NUM, h.PILLAR_STATE_NUM) AS PILLAR_STATE_NUM,
# MAGIC         COALESCE(d.EDI_CD, h.EDI_CD) AS EDI_CD,
# MAGIC         COALESCE(d.EDI_OPTN_IND, h.EDI_OPTN_IND) AS EDI_OPTN_IND,
# MAGIC         COALESCE(d.OUTBND_PO_IND, h.OUTBND_PO_IND) AS OUTBND_PO_IND,
# MAGIC         COALESCE(d.PO_FUNC_ACK_IND, h.PO_FUNC_ACK_IND) AS PO_FUNC_ACK_IND,
# MAGIC         COALESCE(d.INBND_PO_ACK_IND, h.INBND_PO_ACK_IND) AS INBND_PO_ACK_IND,
# MAGIC         COALESCE(d.ADV_SHP_IND, h.ADV_SHP_IND) AS ADV_SHP_IND,
# MAGIC         COALESCE(d.INBND_INV_IND, h.INBND_INV_IND) AS INBND_INV_IND,
# MAGIC         COALESCE(d.ETRADE_IND, h.ETRADE_IND) AS ETRADE_IND,
# MAGIC         COALESCE(d.EXPR_RCPT_IND, h.EXPR_RCPT_IND) AS EXPR_RCPT_IND,
# MAGIC         COALESCE(d.ROYAL_SUPP_IND, h.ROYAL_SUPP_IND) AS ROYAL_SUPP_IND,
# MAGIC         COALESCE(d.CDS_SUP_REG_NUM, h.CDS_SUP_REG_NUM) AS CDS_SUP_REG_NUM,
# MAGIC         COALESCE(d.BUYER_NUM, h.BUYER_NUM) AS BUYER_NUM,
# MAGIC         d.PAYMENT_DAYS,
# MAGIC         d.VEND_ACCOUNT_GRP_CODE,
# MAGIC         d.PURCH_POOL_ID,
# MAGIC         d.TAX_GROUP,
# MAGIC         d.IS_TAX_EXEMPT,
# MAGIC         d.CHANGE_REQUEST_ENABLED,
# MAGIC         d.ABN,
# MAGIC         d.CREDIT_MAX,
# MAGIC         d.CURRENCY,
# MAGIC         d.DELIVERY_TERM,
# MAGIC         d.HOLD_STATUS,
# MAGIC         d.DEFAULT_PO_INVENT_LOCATION, 
# MAGIC         d.DEFAULT_PO_INVENT_SITE_ID,
# MAGIC         d.PAYMENT_DAY_ID,
# MAGIC         d.PAYMENT_METHOD, 
# MAGIC         d.IS_SMALL_BUSINESS,
# MAGIC         d.VEND_GROUP_NAME,
# MAGIC         d.VEND_STATE_NATIONAL,
# MAGIC         d.VEND_DELETE_STATUS_CHANGE_DT,
# MAGIC         d.VEND_DISTRIBUTION_METHOD,
# MAGIC         d.METPAY_FINANCE_TIER,
# MAGIC         d.COMPLIANCE_PGM,
# MAGIC         d.PROM_CLAIM_TYPE,
# MAGIC         d.CREDIT_PAYM_TERM_ID,
# MAGIC         d.VEND_PRIVATE_LABEL,
# MAGIC         d.PO_SUB_MODE,
# MAGIC         d.DEFAULT_BACKORDER_SETTING,
# MAGIC         d.DEFAULT_ITEM_COVER_LEAD_TIME,
# MAGIC         d.DEFAULT_ITEM_COVER_WH,
# MAGIC         d.PO_EMAIL_ADDRESSES,
# MAGIC         d.DEFAULT_PLANNED_ORDER_TYPE,
# MAGIC         d.ASN_REJECT_EMAIL,
# MAGIC         d.ASN_SETTING,
# MAGIC         d.E_INVOICE_REJECT_EMAIL,
# MAGIC         d.E_INVOICE_SETTING,
# MAGIC         d.E_TRADE_SETTING,
# MAGIC         d.EXPRESS_RECEIPT_SETTING,
# MAGIC         d.FA_SETTING,
# MAGIC         d.PO_A_SETTING,
# MAGIC         d.PO_CHNG_SUB_MODE,
# MAGIC         d.ASSIGNED_SITE,
# MAGIC         d.ASSIGNED_WH,
# MAGIC         d.VEND_PARENT_COMPANY_ID,
# MAGIC         d.VEND_LEGAL_ENTITY_NAME,
# MAGIC         d.VEND_LEGAL_ENTITY_ABN,
# MAGIC         d.VEND_LEGAL_ENTITY_ACN,
# MAGIC         d.VEND_LEGAL_ENTITY_TYPE,
# MAGIC         d.VEND_PARENT_COMPANY,
# MAGIC         d.VEND_LEGAL_ENTITY_ID,
# MAGIC         d.ORDERER_NAME,
# MAGIC         d.KPF_NETTING_ACTIVE,
# MAGIC         d.KNOWN_AS,
# MAGIC         d.NAME_ALIAS,
# MAGIC         d.CASE_DEAL_ADMIN_FEE,
# MAGIC         d.REMIT_TO_COUNTRY,
# MAGIC         d.REMIT_TO_SUBURB,
# MAGIC         d.REMIT_TO_STATE,
# MAGIC         d.REMIT_TO_POSTCODE,
# MAGIC         d.REMIT_TO_STREET,
# MAGIC         d.BROKER_FAX,
# MAGIC         d.BROKER_PHONE,
# MAGIC         d.REMIT_ADVISE_METHOD,
# MAGIC         d.WAREHOUSE_EMAIL_ADDRESS,
# MAGIC         d.EFF_START_DT,
# MAGIC         d.EFF_END_DT,
# MAGIC         d.ACTIVE_FLAG,
# MAGIC         d.CREATED_BATCH_NO,
# MAGIC         d.UPDATED_BATCH_NO,
# MAGIC         d.CREATED_DT,
# MAGIC         d.UPDATED_DT,
# MAGIC         d.CREATED_BY,
# MAGIC         d.UPDATED_BY,
# MAGIC         d.SOURCE_SYSTEM_CD,
# MAGIC         d.UPSERT_FLAG
# MAGIC     FROM CTE_D365 d
# MAGIC     LEFT JOIN CTE_HANA h ON d.SUPPLIER_CD = h.SUPPLIER_CD
# MAGIC         AND d.BUS_PILLAR_CD = h.BUS_PILLAR_CD
# MAGIC         AND d.PILLAR_STATE_CD = h.PILLAR_STATE_CD
# MAGIC         AND d.ASSIGNED_SITE = h.ASSIGNED_SITE
# MAGIC         AND d.ASSIGNED_WH = h.ASSIGNED_WH
# MAGIC     WHERE ( h.SUPPLIER_CD IS NULL
# MAGIC         AND d.BUS_PILLAR_CD IS NOT NULL )
# MAGIC         OR d.rn <> 1                        -- As the granularity of D365 is onto warehouse level whereas for HANA it is state level, it will results in 1:M relation. We are considering rn > 1 records as new records and assigning SK logic same as new records from D365.
# MAGIC     --
# MAGIC     UNION
# MAGIC     -- Get records that exist in both D365 and HANA and enrich with D365 data
# MAGIC     SELECT h1.VENDOR_SK AS VENDOR_SK,
# MAGIC         d1.DATAAREA_ID AS DATAAREA_ID,
# MAGIC         COALESCE(d1.SUPPLIER_CD, h1.SUPPLIER_CD) AS SUPPLIER_CD,
# MAGIC         COALESCE(d1.SUPPLIER_NM, h1.SUPPLIER_NM) AS SUPPLIER_NM,
# MAGIC         COALESCE(d1.SUPP_STAT_CD, h1.SUPP_STAT_CD) AS SUPP_STAT_CD,
# MAGIC         COALESCE(d1.INTERNAL_SUPP_IND, h1.INTERNAL_SUPP_IND) AS INTERNAL_SUPP_IND,
# MAGIC         COALESCE(d1.CONTR_WH_SUPP_IND, h1.CONTR_WH_SUPP_IND) AS CONTR_WH_SUPP_IND,
# MAGIC         COALESCE(d1.AAW_SUPP_IND, h1.AAW_SUPP_IND) AS AAW_SUPP_IND,
# MAGIC         COALESCE(d1.MAIN_ADDRESS_LINE_1_TXT, h1.MAIN_ADDRESS_LINE_1_TXT) AS MAIN_ADDRESS_LINE_1_TXT,
# MAGIC         COALESCE(d1.MAIN_ADDRESS_SUBURB_TXT, h1.MAIN_ADDRESS_SUBURB_TXT) AS MAIN_ADDRESS_SUBURB_TXT,
# MAGIC         COALESCE(d1.MAIN_ADDRESS_POST_CODE_TXT, h1.MAIN_ADDRESS_POST_CODE_TXT) AS MAIN_ADDRESS_POST_CODE_TXT,
# MAGIC         COALESCE(d1.ORD_PHONE_NUM, h1.ORD_PHONE_NUM) AS ORD_PHONE_NUM,
# MAGIC         COALESCE(d1.FAX_NUM, h1.FAX_NUM) AS FAX_NUM,
# MAGIC         COALESCE(d1.ALTERNATE_ADDRESS_LINE_1_TXT, h1.ALTERNATE_ADDRESS_LINE_1_TXT) AS ALTERNATE_ADDRESS_LINE_1_TXT,
# MAGIC         COALESCE(d1.ALTERNATE_ADDRESS_SUBURB_TXT, h1.ALTERNATE_ADDRESS_SUBURB_TXT) AS ALTERNATE_ADDRESS_SUBURB_TXT,
# MAGIC         COALESCE(d1.ALTERNATE_ADDRESS_POST_CD_TXT, h1.ALTERNATE_ADDRESS_POST_CD_TXT) AS ALTERNATE_ADDRESS_POST_CD_TXT,
# MAGIC         COALESCE(d1.PARENT_COMP_NM, h1.PARENT_COMP_NM) AS PARENT_COMP_NM,
# MAGIC         COALESCE(d1.WS_IND, h1.WS_IND) AS WS_IND,
# MAGIC         COALESCE(d1.RET_IND, h1.RET_IND) AS RET_IND,
# MAGIC         COALESCE(d1.SUPP_GRADE_NM, h1.SUPP_GRADE_NM) AS SUPP_GRADE_NM,
# MAGIC         COALESCE(d1.SUPP_TYPE_NM, h1.SUPP_TYPE_NM) AS SUPP_TYPE_NM,
# MAGIC         COALESCE(d1.DS_METH_NM, h1.DS_METH_NM) AS DS_METH_NM,
# MAGIC         COALESCE(d1.DELETE_DT, h1.DELETE_DT) AS DELETE_DT,
# MAGIC         COALESCE(d1.SA_CD, h1.SA_CD) AS SA_CD,
# MAGIC         COALESCE(d1.SA_NM, h1.SA_NM) AS SA_NM,
# MAGIC         COALESCE(d1.SA_MAIN_ADDRESS_LINE_1_TXT, h1.SA_MAIN_ADDRESS_LINE_1_TXT) AS SA_MAIN_ADDRESS_LINE_1_TXT,
# MAGIC         COALESCE(d1.SA_MAIN_ADDRESS_SUBURB_TXT, h1.SA_MAIN_ADDRESS_SUBURB_TXT) AS SA_MAIN_ADDRESS_SUBURB_TXT,
# MAGIC         COALESCE(d1.SA_MAIN_ADDRESS_POST_CODE_TXT, h1.SA_MAIN_ADDRESS_POST_CODE_TXT) AS SA_MAIN_ADDRESS_POST_CODE_TXT,
# MAGIC         COALESCE(d1.SA_SUPP_STAT_CD, h1.SA_SUPP_STAT_CD) AS SA_SUPP_STAT_CD,
# MAGIC         COALESCE(d1.SA_AUTO_MKT_IND, h1.SA_AUTO_MKT_IND) AS SA_AUTO_MKT_IND,
# MAGIC         COALESCE(d1.SA_FAX_NUM, h1.SA_FAX_NUM) AS SA_FAX_NUM,
# MAGIC         COALESCE(d1.SA_ABN_NUM, h1.SA_ABN_NUM) AS SA_ABN_NUM,
# MAGIC         COALESCE(d1.SA_TFR_BRCH_NUM, h1.SA_TFR_BRCH_NUM) AS SA_TFR_BRCH_NUM,
# MAGIC         COALESCE(d1.SA_ACCT_PHONE_NUM, h1.SA_ACCT_PHONE_NUM) AS SA_ACCT_PHONE_NUM,
# MAGIC         COALESCE(d1.SA_CREATE_DT, h1.SA_CREATE_DT) AS SA_CREATE_DT,
# MAGIC         COALESCE(d1.SA_DELETE_DT, h1.SA_DELETE_DT) AS SA_DELETE_DT,
# MAGIC         COALESCE(d1.MAIN_ADDRESS_LINE_2_TXT, h1.MAIN_ADDRESS_LINE_2_TXT) AS MAIN_ADDRESS_LINE_2_TXT,
# MAGIC         COALESCE(d1.MAIN_ADDRESS_STATE_TXT, h1.MAIN_ADDRESS_STATE_TXT) AS MAIN_ADDRESS_STATE_TXT,
# MAGIC         COALESCE(d1.MAIN_ADDRESS_COUNTRY_TXT, h1.MAIN_ADDRESS_COUNTRY_TXT) AS MAIN_ADDRESS_COUNTRY_TXT,
# MAGIC         COALESCE(d1.ALTERNATE_ADDRESS_LINE_2_TXT, h1.ALTERNATE_ADDRESS_LINE_2_TXT) AS ALTERNATE_ADDRESS_LINE_2_TXT,
# MAGIC         COALESCE(d1.ALTERNATE_ADDRESS_COUNTRY_TXT, h1.ALTERNATE_ADDRESS_COUNTRY_TXT) AS ALTERNATE_ADDRESS_COUNTRY_TXT,
# MAGIC         COALESCE(d1.ALTERNATE_ADDRESS_STATE_TXT, h1.ALTERNATE_ADDRESS_STATE_TXT) AS ALTERNATE_ADDRESS_STATE_TXT,
# MAGIC         COALESCE(d1.SA_MAIN_ADDRESS_LINE_2_TXT, h1.SA_MAIN_ADDRESS_LINE_2_TXT) AS SA_MAIN_ADDRESS_LINE_2_TXT,
# MAGIC         COALESCE(d1.SA_MAIN_ADDRESS_COUNTRY_TXT, h1.SA_MAIN_ADDRESS_COUNTRY_TXT) AS SA_MAIN_ADDRESS_COUNTRY_TXT,
# MAGIC         COALESCE(d1.SA_MAIN_ADDRESS_STATE_TXT, h1.SA_MAIN_ADDRESS_STATE_TXT) AS SA_MAIN_ADDRESS_STATE_TXT,
# MAGIC         COALESCE(d1.SUPPLIER_STATUS_EFFECTIVE_DT, h1.SUPPLIER_STATUS_EFFECTIVE_DT) AS SUPPLIER_STATUS_EFFECTIVE_DT,
# MAGIC         COALESCE(d1.SUPPLIER_CONVERSION_CD, h1.SUPPLIER_CONVERSION_CD) AS SUPPLIER_CONVERSION_CD,
# MAGIC         COALESCE(d1.MEGA_SUPPLIER_CD, h1.MEGA_SUPPLIER_CD) AS MEGA_SUPPLIER_CD,
# MAGIC         COALESCE(d1.SUPER_SUPPLIER_CD, h1.SUPER_SUPPLIER_CD) AS SUPER_SUPPLIER_CD,
# MAGIC         COALESCE(d1.DATA_SUPPLIED_COMPETITOR_IND, h1.DATA_SUPPLIED_COMPETITOR_IND) AS DATA_SUPPLIED_COMPETITOR_IND,
# MAGIC         COALESCE(d1.DATA_SUPPLIED_OWN_IND, h1.DATA_SUPPLIED_OWN_IND) AS DATA_SUPPLIED_OWN_IND,
# MAGIC         COALESCE(d1.SUPER_VENDOR_CD, h1.SUPER_VENDOR_CD) AS SUPER_VENDOR_CD,
# MAGIC         COALESCE(d1.SUPER_VENDOR_NM, h1.SUPER_VENDOR_NM) AS SUPER_VENDOR_NM,
# MAGIC         COALESCE(d1.MN_COMP_CD, h1.MN_COMP_CD) AS MN_COMP_CD,
# MAGIC         COALESCE(d1.MN_COMP_NM, h1.MN_COMP_NM) AS MN_COMP_NM,
# MAGIC         COALESCE(d1.COUNTRY_CD, h1.COUNTRY_CD) AS COUNTRY_CD,
# MAGIC         COALESCE(d1.COUNTRY_NM, h1.COUNTRY_NM) AS COUNTRY_NM,
# MAGIC         COALESCE(d1.COUNTRY_FORMAL_NM, h1.COUNTRY_FORMAL_NM) AS COUNTRY_FORMAL_NM,
# MAGIC         COALESCE(d1.COMP_CD, h1.COMP_CD) AS COMP_CD,
# MAGIC         COALESCE(d1.COMP_NM, h1.COMP_NM) AS COMP_NM,
# MAGIC         COALESCE(d1.BUS_PILLAR_CD, h1.BUS_PILLAR_CD) AS BUS_PILLAR_CD,
# MAGIC         COALESCE(d1.BUS_PILLAR_NM, h1.BUS_PILLAR_NM) AS BUS_PILLAR_NM,
# MAGIC         COALESCE(d1.PILLAR_STATE_CD, h1.PILLAR_STATE_CD) AS PILLAR_STATE_CD,
# MAGIC         COALESCE(d1.PILLAR_STATE_NM, h1.PILLAR_STATE_NM) AS PILLAR_STATE_NM,
# MAGIC         COALESCE(d1.PILLAR_STATE_NUM, h1.PILLAR_STATE_NUM) AS PILLAR_STATE_NUM,
# MAGIC         COALESCE(d1.EDI_CD, h1.EDI_CD) AS EDI_CD,
# MAGIC         COALESCE(d1.EDI_OPTN_IND, h1.EDI_OPTN_IND) AS EDI_OPTN_IND,
# MAGIC         COALESCE(d1.OUTBND_PO_IND, h1.OUTBND_PO_IND) AS OUTBND_PO_IND,
# MAGIC         COALESCE(d1.PO_FUNC_ACK_IND, h1.PO_FUNC_ACK_IND) AS PO_FUNC_ACK_IND,
# MAGIC         COALESCE(d1.INBND_PO_ACK_IND, h1.INBND_PO_ACK_IND) AS INBND_PO_ACK_IND,
# MAGIC         COALESCE(d1.ADV_SHP_IND, h1.ADV_SHP_IND) AS ADV_SHP_IND,
# MAGIC         COALESCE(d1.INBND_INV_IND, h1.INBND_INV_IND) AS INBND_INV_IND,
# MAGIC         COALESCE(d1.ETRADE_IND, h1.ETRADE_IND) AS ETRADE_IND,
# MAGIC         COALESCE(d1.EXPR_RCPT_IND, h1.EXPR_RCPT_IND) AS EXPR_RCPT_IND,
# MAGIC         COALESCE(d1.ROYAL_SUPP_IND, h1.ROYAL_SUPP_IND) AS ROYAL_SUPP_IND,
# MAGIC         COALESCE(d1.CDS_SUP_REG_NUM, h1.CDS_SUP_REG_NUM) AS CDS_SUP_REG_NUM,
# MAGIC         COALESCE(d1.BUYER_NUM, h1.BUYER_NUM) AS BUYER_NUM,
# MAGIC         d1.PAYMENT_DAYS,
# MAGIC         d1.VEND_ACCOUNT_GRP_CODE,
# MAGIC         d1.PURCH_POOL_ID,
# MAGIC         d1.TAX_GROUP,
# MAGIC         d1.IS_TAX_EXEMPT,
# MAGIC         d1.CHANGE_REQUEST_ENABLED,
# MAGIC         d1.ABN,
# MAGIC         d1.CREDIT_MAX,
# MAGIC         d1.CURRENCY,
# MAGIC         d1.DELIVERY_TERM,
# MAGIC         d1.HOLD_STATUS,
# MAGIC         d1.DEFAULT_PO_INVENT_LOCATION, 
# MAGIC         d1.DEFAULT_PO_INVENT_SITE_ID,
# MAGIC         d1.PAYMENT_DAY_ID,
# MAGIC         d1.PAYMENT_METHOD, 
# MAGIC         d1.IS_SMALL_BUSINESS,
# MAGIC         d1.VEND_GROUP_NAME,
# MAGIC         d1.VEND_STATE_NATIONAL,
# MAGIC         d1.VEND_DELETE_STATUS_CHANGE_DT,
# MAGIC         d1.VEND_DISTRIBUTION_METHOD,
# MAGIC         d1.METPAY_FINANCE_TIER,
# MAGIC         d1.COMPLIANCE_PGM,
# MAGIC         d1.PROM_CLAIM_TYPE,
# MAGIC         d1.CREDIT_PAYM_TERM_ID,
# MAGIC         d1.VEND_PRIVATE_LABEL,
# MAGIC         d1.PO_SUB_MODE,
# MAGIC         d1.DEFAULT_BACKORDER_SETTING,
# MAGIC         d1.DEFAULT_ITEM_COVER_LEAD_TIME,
# MAGIC         d1.DEFAULT_ITEM_COVER_WH,
# MAGIC         d1.PO_EMAIL_ADDRESSES,
# MAGIC         d1.DEFAULT_PLANNED_ORDER_TYPE,
# MAGIC         d1.ASN_REJECT_EMAIL,
# MAGIC         d1.ASN_SETTING,
# MAGIC         d1.E_INVOICE_REJECT_EMAIL,
# MAGIC         d1.E_INVOICE_SETTING,
# MAGIC         d1.E_TRADE_SETTING,
# MAGIC         d1.EXPRESS_RECEIPT_SETTING,
# MAGIC         d1.FA_SETTING,
# MAGIC         d1.PO_A_SETTING,
# MAGIC         d1.PO_CHNG_SUB_MODE,
# MAGIC         d1.ASSIGNED_SITE,
# MAGIC         d1.ASSIGNED_WH,
# MAGIC         d1.VEND_PARENT_COMPANY_ID,
# MAGIC         d1.VEND_LEGAL_ENTITY_NAME,
# MAGIC         d1.VEND_LEGAL_ENTITY_ABN,
# MAGIC         d1.VEND_LEGAL_ENTITY_ACN,
# MAGIC         d1.VEND_LEGAL_ENTITY_TYPE,
# MAGIC         d1.VEND_PARENT_COMPANY,
# MAGIC         d1.VEND_LEGAL_ENTITY_ID,
# MAGIC         d1.ORDERER_NAME,
# MAGIC         d1.KPF_NETTING_ACTIVE,
# MAGIC         d1.KNOWN_AS,
# MAGIC         d1.NAME_ALIAS,
# MAGIC         d1.CASE_DEAL_ADMIN_FEE,
# MAGIC         d1.REMIT_TO_COUNTRY,
# MAGIC         d1.REMIT_TO_SUBURB,
# MAGIC         d1.REMIT_TO_STATE,
# MAGIC         d1.REMIT_TO_POSTCODE,
# MAGIC         d1.REMIT_TO_STREET,
# MAGIC         d1.BROKER_FAX,
# MAGIC         d1.BROKER_PHONE,
# MAGIC         d1.REMIT_ADVISE_METHOD,
# MAGIC         d1.WAREHOUSE_EMAIL_ADDRESS,
# MAGIC         h1.EFF_START_DT AS EFF_START_DT,
# MAGIC         h1.EFF_END_DT AS EFF_END_DT,
# MAGIC         h1.ACTIVE_FLAG AS ACTIVE_FLAG,
# MAGIC         h1.CREATED_BATCH_NO AS CREATED_BATCH_NO,
# MAGIC         h1.UPDATED_BATCH_NO AS UPDATED_BATCH_NO,
# MAGIC         h1.CREATED_DT AS CREATED_DT,
# MAGIC         h1.UPDATED_DT AS UPDATED_DT,
# MAGIC         h1.CREATED_BY AS CREATED_BY,
# MAGIC         h1.UPDATED_BY AS UPDATED_BY,
# MAGIC         h1.SOURCE_SYSTEM_CD AS SOURCE_SYSTEM_CD,
# MAGIC         h1.UPSERT_FLAG AS UPSERT_FLAG
# MAGIC     FROM CTE_D365 d1
# MAGIC     INNER JOIN (
# MAGIC         SELECT * 
# MAGIC         FROM CTE_HANA
# MAGIC         WHERE ACTIVE_FLAG = 'Y' AND SOURCE_SYSTEM_CD = 1
# MAGIC         ) h1 ON d1.SUPPLIER_CD = h1.SUPPLIER_CD
# MAGIC         AND d1.BUS_PILLAR_CD = h1.BUS_PILLAR_CD
# MAGIC         AND d1.PILLAR_STATE_CD = h1.PILLAR_STATE_CD
# MAGIC         AND d1.ASSIGNED_SITE = h1.ASSIGNED_SITE
# MAGIC         AND d1.ASSIGNED_WH = h1.ASSIGNED_WH
# MAGIC         AND d1.rn = 1
# MAGIC     UNION
# MAGIC     -- Get Inactive records from HANA for the vendor accounts that exist in D365
# MAGIC     SELECT h2.VENDOR_SK,
# MAGIC         h2.DATAAREA_ID,
# MAGIC         h2.SUPPLIER_CD,
# MAGIC         h2.SUPPLIER_NM,
# MAGIC         h2.SUPP_STAT_CD,
# MAGIC         h2.INTERNAL_SUPP_IND,
# MAGIC         h2.CONTR_WH_SUPP_IND,
# MAGIC         h2.AAW_SUPP_IND,
# MAGIC         h2.MAIN_ADDRESS_LINE_1_TXT,
# MAGIC         h2.MAIN_ADDRESS_SUBURB_TXT,
# MAGIC         h2.MAIN_ADDRESS_POST_CODE_TXT,
# MAGIC         h2.ORD_PHONE_NUM,
# MAGIC         h2.FAX_NUM,
# MAGIC         h2.ALTERNATE_ADDRESS_LINE_1_TXT,
# MAGIC         h2.ALTERNATE_ADDRESS_SUBURB_TXT,
# MAGIC         h2.ALTERNATE_ADDRESS_POST_CD_TXT,
# MAGIC         h2.PARENT_COMP_NM,
# MAGIC         h2.WS_IND,
# MAGIC         h2.RET_IND,
# MAGIC         h2.SUPP_GRADE_NM,
# MAGIC         h2.SUPP_TYPE_NM,
# MAGIC         h2.DS_METH_NM,
# MAGIC         h2.DELETE_DT,
# MAGIC         h2.SA_CD,
# MAGIC         h2.SA_NM,
# MAGIC         h2.SA_MAIN_ADDRESS_LINE_1_TXT,
# MAGIC         h2.SA_MAIN_ADDRESS_SUBURB_TXT,
# MAGIC         h2.SA_MAIN_ADDRESS_POST_CODE_TXT,
# MAGIC         h2.SA_SUPP_STAT_CD,
# MAGIC         h2.SA_AUTO_MKT_IND,
# MAGIC         h2.SA_FAX_NUM,
# MAGIC         h2.SA_ABN_NUM,
# MAGIC         h2.SA_TFR_BRCH_NUM,
# MAGIC         h2.SA_ACCT_PHONE_NUM,
# MAGIC         h2.SA_CREATE_DT,
# MAGIC         h2.SA_DELETE_DT,
# MAGIC         h2.MAIN_ADDRESS_LINE_2_TXT,
# MAGIC         h2.MAIN_ADDRESS_STATE_TXT,
# MAGIC         h2.MAIN_ADDRESS_COUNTRY_TXT,
# MAGIC         h2.ALTERNATE_ADDRESS_LINE_2_TXT,
# MAGIC         h2.ALTERNATE_ADDRESS_COUNTRY_TXT,
# MAGIC         h2.ALTERNATE_ADDRESS_STATE_TXT,
# MAGIC         h2.SA_MAIN_ADDRESS_LINE_2_TXT,
# MAGIC         h2.SA_MAIN_ADDRESS_COUNTRY_TXT,
# MAGIC         h2.SA_MAIN_ADDRESS_STATE_TXT,
# MAGIC         h2.SUPPLIER_STATUS_EFFECTIVE_DT,
# MAGIC         h2.SUPPLIER_CONVERSION_CD,
# MAGIC         h2.MEGA_SUPPLIER_CD,
# MAGIC         h2.SUPER_SUPPLIER_CD,
# MAGIC         h2.DATA_SUPPLIED_COMPETITOR_IND,
# MAGIC         h2.DATA_SUPPLIED_OWN_IND,
# MAGIC         h2.SUPER_VENDOR_CD,
# MAGIC         h2.SUPER_VENDOR_NM,
# MAGIC         h2.MN_COMP_CD,
# MAGIC         h2.MN_COMP_NM,
# MAGIC         h2.COUNTRY_CD,
# MAGIC         h2.COUNTRY_NM,
# MAGIC         h2.COUNTRY_FORMAL_NM,
# MAGIC         h2.COMP_CD,
# MAGIC         h2.COMP_NM,
# MAGIC         h2.BUS_PILLAR_CD,
# MAGIC         h2.BUS_PILLAR_NM,
# MAGIC         h2.PILLAR_STATE_CD,
# MAGIC         h2.PILLAR_STATE_NM,
# MAGIC         h2.PILLAR_STATE_NUM,
# MAGIC         h2.EDI_CD,
# MAGIC         h2.EDI_OPTN_IND,
# MAGIC         h2.OUTBND_PO_IND,
# MAGIC         h2.PO_FUNC_ACK_IND,
# MAGIC         h2.INBND_PO_ACK_IND,
# MAGIC         h2.ADV_SHP_IND,
# MAGIC         h2.INBND_INV_IND,
# MAGIC         h2.ETRADE_IND,
# MAGIC         h2.EXPR_RCPT_IND,
# MAGIC         h2.ROYAL_SUPP_IND,
# MAGIC         h2.CDS_SUP_REG_NUM,
# MAGIC         h2.BUYER_NUM,
# MAGIC         h2.PAYMENT_DAYS,
# MAGIC         h2.VEND_ACCOUNT_GRP_CODE,
# MAGIC         h2.PURCH_POOL_ID,
# MAGIC         h2.TAX_GROUP,
# MAGIC         h2.IS_TAX_EXEMPT,
# MAGIC         h2.CHANGE_REQUEST_ENABLED,
# MAGIC         h2.ABN,
# MAGIC         h2.CREDIT_MAX,
# MAGIC         h2.CURRENCY,
# MAGIC         h2.DELIVERY_TERM,
# MAGIC         h2.HOLD_STATUS,
# MAGIC         h2.DEFAULT_PO_INVENT_LOCATION,
# MAGIC         h2.DEFAULT_PO_INVENT_SITE_ID,
# MAGIC         h2.PAYMENT_DAY_ID,
# MAGIC         h2.PAYMENT_METHOD,
# MAGIC         h2.IS_SMALL_BUSINESS,
# MAGIC         h2.VEND_GROUP_NAME,
# MAGIC         h2.VEND_STATE_NATIONAL,
# MAGIC         h2.VEND_DELETE_STATUS_CHANGE_DT,
# MAGIC         h2.VEND_DISTRIBUTION_METHOD,
# MAGIC         h2.METPAY_FINANCE_TIER,
# MAGIC         h2.COMPLIANCE_PGM,
# MAGIC         h2.PROM_CLAIM_TYPE,
# MAGIC         h2.CREDIT_PAYM_TERM_ID,
# MAGIC         h2.VEND_PRIVATE_LABEL,
# MAGIC         h2.PO_SUB_MODE,
# MAGIC         h2.DEFAULT_BACKORDER_SETTING,
# MAGIC         h2.DEFAULT_ITEM_COVER_LEAD_TIME,
# MAGIC         h2.DEFAULT_ITEM_COVER_WH,
# MAGIC         h2.PO_EMAIL_ADDRESSES,
# MAGIC         h2.DEFAULT_PLANNED_ORDER_TYPE,
# MAGIC         h2.ASN_REJECT_EMAIL,
# MAGIC         h2.ASN_SETTING,
# MAGIC         h2.E_INVOICE_REJECT_EMAIL,
# MAGIC         h2.E_INVOICE_SETTING,
# MAGIC         h2.E_TRADE_SETTING,
# MAGIC         h2.EXPRESS_RECEIPT_SETTING,
# MAGIC         h2.FA_SETTING,
# MAGIC         h2.PO_A_SETTING,
# MAGIC         h2.PO_CHNG_SUB_MODE,
# MAGIC         h2.ASSIGNED_SITE,
# MAGIC         h2.ASSIGNED_WH,
# MAGIC         h2.VEND_PARENT_COMPANY_ID,
# MAGIC         h2.VEND_LEGAL_ENTITY_NAME,
# MAGIC         h2.VEND_LEGAL_ENTITY_ABN,
# MAGIC         h2.VEND_LEGAL_ENTITY_ACN,
# MAGIC         h2.VEND_LEGAL_ENTITY_TYPE,
# MAGIC         h2.VEND_PARENT_COMPANY,
# MAGIC         h2.VEND_LEGAL_ENTITY_ID,
# MAGIC         h2.ORDERER_NAME,
# MAGIC         h2.KPF_NETTING_ACTIVE,
# MAGIC         h2.KNOWN_AS,
# MAGIC         h2.NAME_ALIAS,
# MAGIC         h2.CASE_DEAL_ADMIN_FEE,
# MAGIC         h2.REMIT_TO_COUNTRY,
# MAGIC         h2.REMIT_TO_SUBURB,
# MAGIC         h2.REMIT_TO_STATE,
# MAGIC         h2.REMIT_TO_POSTCODE,
# MAGIC         h2.REMIT_TO_STREET,
# MAGIC         h2.BROKER_FAX,
# MAGIC         h2.BROKER_PHONE,
# MAGIC         h2.REMIT_ADVISE_METHOD,
# MAGIC         h2.WAREHOUSE_EMAIL_ADDRESS,
# MAGIC         h2.EFF_START_DT,
# MAGIC         h2.EFF_END_DT,
# MAGIC         h2.ACTIVE_FLAG,
# MAGIC         h2.CREATED_BATCH_NO,
# MAGIC         h2.UPDATED_BATCH_NO,
# MAGIC         h2.CREATED_DT,
# MAGIC         h2.UPDATED_DT,
# MAGIC         h2.CREATED_BY,
# MAGIC         h2.UPDATED_BY,
# MAGIC         h2.SOURCE_SYSTEM_CD,
# MAGIC         h2.UPSERT_FLAG
# MAGIC     FROM CTE_D365 d2
# MAGIC     INNER JOIN (
# MAGIC         SELECT *
# MAGIC         FROM CTE_HANA
# MAGIC         WHERE ACTIVE_FLAG = 'N' AND SOURCE_SYSTEM_CD = 1
# MAGIC         ) h2 ON h2.SUPPLIER_CD = d2.SUPPLIER_CD
# MAGIC         AND d2.PILLAR_STATE_CD = h2.PILLAR_STATE_CD
# MAGIC         AND d2.BUS_PILLAR_CD = h2.BUS_PILLAR_CD
# MAGIC     UNION
# MAGIC     -- Get records that exist ONLY in HANA
# MAGIC     SELECT h3.VENDOR_SK,
# MAGIC         h3.DATAAREA_ID,
# MAGIC         h3.SUPPLIER_CD,
# MAGIC         h3.SUPPLIER_NM,
# MAGIC         h3.SUPP_STAT_CD,
# MAGIC         h3.INTERNAL_SUPP_IND,
# MAGIC         h3.CONTR_WH_SUPP_IND,
# MAGIC         h3.AAW_SUPP_IND,
# MAGIC         h3.MAIN_ADDRESS_LINE_1_TXT,
# MAGIC         h3.MAIN_ADDRESS_SUBURB_TXT,
# MAGIC         h3.MAIN_ADDRESS_POST_CODE_TXT,
# MAGIC         h3.ORD_PHONE_NUM,
# MAGIC         h3.FAX_NUM,
# MAGIC         h3.ALTERNATE_ADDRESS_LINE_1_TXT,
# MAGIC         h3.ALTERNATE_ADDRESS_SUBURB_TXT,
# MAGIC         h3.ALTERNATE_ADDRESS_POST_CD_TXT,
# MAGIC         h3.PARENT_COMP_NM,
# MAGIC         h3.WS_IND,
# MAGIC         h3.RET_IND,
# MAGIC         h3.SUPP_GRADE_NM,
# MAGIC         h3.SUPP_TYPE_NM,
# MAGIC         h3.DS_METH_NM,
# MAGIC         h3.DELETE_DT,
# MAGIC         h3.SA_CD,
# MAGIC         h3.SA_NM,
# MAGIC         h3.SA_MAIN_ADDRESS_LINE_1_TXT,
# MAGIC         h3.SA_MAIN_ADDRESS_SUBURB_TXT,
# MAGIC         h3.SA_MAIN_ADDRESS_POST_CODE_TXT,
# MAGIC         h3.SA_SUPP_STAT_CD,
# MAGIC         h3.SA_AUTO_MKT_IND,
# MAGIC         h3.SA_FAX_NUM,
# MAGIC         h3.SA_ABN_NUM,
# MAGIC         h3.SA_TFR_BRCH_NUM,
# MAGIC         h3.SA_ACCT_PHONE_NUM,
# MAGIC         h3.SA_CREATE_DT,
# MAGIC         h3.SA_DELETE_DT,
# MAGIC         h3.MAIN_ADDRESS_LINE_2_TXT,
# MAGIC         h3.MAIN_ADDRESS_STATE_TXT,
# MAGIC         h3.MAIN_ADDRESS_COUNTRY_TXT,
# MAGIC         h3.ALTERNATE_ADDRESS_LINE_2_TXT,
# MAGIC         h3.ALTERNATE_ADDRESS_COUNTRY_TXT,
# MAGIC         h3.ALTERNATE_ADDRESS_STATE_TXT,
# MAGIC         h3.SA_MAIN_ADDRESS_LINE_2_TXT,
# MAGIC         h3.SA_MAIN_ADDRESS_COUNTRY_TXT,
# MAGIC         h3.SA_MAIN_ADDRESS_STATE_TXT,
# MAGIC         h3.SUPPLIER_STATUS_EFFECTIVE_DT,
# MAGIC         h3.SUPPLIER_CONVERSION_CD,
# MAGIC         h3.MEGA_SUPPLIER_CD,
# MAGIC         h3.SUPER_SUPPLIER_CD,
# MAGIC         h3.DATA_SUPPLIED_COMPETITOR_IND,
# MAGIC         h3.DATA_SUPPLIED_OWN_IND,
# MAGIC         h3.SUPER_VENDOR_CD,
# MAGIC         h3.SUPER_VENDOR_NM,
# MAGIC         h3.MN_COMP_CD,
# MAGIC         h3.MN_COMP_NM,
# MAGIC         h3.COUNTRY_CD,
# MAGIC         h3.COUNTRY_NM,
# MAGIC         h3.COUNTRY_FORMAL_NM,
# MAGIC         h3.COMP_CD,
# MAGIC         h3.COMP_NM,
# MAGIC         h3.BUS_PILLAR_CD,
# MAGIC         h3.BUS_PILLAR_NM,
# MAGIC         h3.PILLAR_STATE_CD,
# MAGIC         h3.PILLAR_STATE_NM,
# MAGIC         h3.PILLAR_STATE_NUM,
# MAGIC         h3.EDI_CD,
# MAGIC         h3.EDI_OPTN_IND,
# MAGIC         h3.OUTBND_PO_IND,
# MAGIC         h3.PO_FUNC_ACK_IND,
# MAGIC         h3.INBND_PO_ACK_IND,
# MAGIC         h3.ADV_SHP_IND,
# MAGIC         h3.INBND_INV_IND,
# MAGIC         h3.ETRADE_IND,
# MAGIC         h3.EXPR_RCPT_IND,
# MAGIC         h3.ROYAL_SUPP_IND,
# MAGIC         h3.CDS_SUP_REG_NUM,
# MAGIC         h3.BUYER_NUM,
# MAGIC         h3.PAYMENT_DAYS,
# MAGIC         h3.VEND_ACCOUNT_GRP_CODE,
# MAGIC         h3.PURCH_POOL_ID,
# MAGIC         h3.TAX_GROUP,
# MAGIC         h3.IS_TAX_EXEMPT,
# MAGIC         h3.CHANGE_REQUEST_ENABLED,
# MAGIC         h3.ABN,
# MAGIC         h3.CREDIT_MAX,
# MAGIC         h3.CURRENCY,
# MAGIC         h3.DELIVERY_TERM,
# MAGIC         h3.HOLD_STATUS,
# MAGIC         h3.DEFAULT_PO_INVENT_LOCATION,
# MAGIC         h3.DEFAULT_PO_INVENT_SITE_ID,
# MAGIC         h3.PAYMENT_DAY_ID,
# MAGIC         h3.PAYMENT_METHOD,
# MAGIC         h3.IS_SMALL_BUSINESS,
# MAGIC         h3.VEND_GROUP_NAME,
# MAGIC         h3.VEND_STATE_NATIONAL,
# MAGIC         h3.VEND_DELETE_STATUS_CHANGE_DT,
# MAGIC         h3.VEND_DISTRIBUTION_METHOD,
# MAGIC         h3.METPAY_FINANCE_TIER,
# MAGIC         h3.COMPLIANCE_PGM,
# MAGIC         h3.PROM_CLAIM_TYPE,
# MAGIC         h3.CREDIT_PAYM_TERM_ID,
# MAGIC         h3.VEND_PRIVATE_LABEL,
# MAGIC         h3.PO_SUB_MODE,
# MAGIC         h3.DEFAULT_BACKORDER_SETTING,
# MAGIC         h3.DEFAULT_ITEM_COVER_LEAD_TIME,
# MAGIC         h3.DEFAULT_ITEM_COVER_WH,
# MAGIC         h3.PO_EMAIL_ADDRESSES,
# MAGIC         h3.DEFAULT_PLANNED_ORDER_TYPE,
# MAGIC         h3.ASN_REJECT_EMAIL,
# MAGIC         h3.ASN_SETTING,
# MAGIC         h3.E_INVOICE_REJECT_EMAIL,
# MAGIC         h3.E_INVOICE_SETTING,
# MAGIC         h3.E_TRADE_SETTING,
# MAGIC         h3.EXPRESS_RECEIPT_SETTING,
# MAGIC         h3.FA_SETTING,
# MAGIC         h3.PO_A_SETTING,
# MAGIC         h3.PO_CHNG_SUB_MODE,
# MAGIC         h3.ASSIGNED_SITE,
# MAGIC         h3.ASSIGNED_WH,
# MAGIC         h3.VEND_PARENT_COMPANY_ID,
# MAGIC         h3.VEND_LEGAL_ENTITY_NAME,
# MAGIC         h3.VEND_LEGAL_ENTITY_ABN,
# MAGIC         h3.VEND_LEGAL_ENTITY_ACN,
# MAGIC         h3.VEND_LEGAL_ENTITY_TYPE,
# MAGIC         h3.VEND_PARENT_COMPANY,
# MAGIC         h3.VEND_LEGAL_ENTITY_ID,
# MAGIC         h3.ORDERER_NAME,
# MAGIC         h3.KPF_NETTING_ACTIVE,
# MAGIC         h3.KNOWN_AS,
# MAGIC         h3.NAME_ALIAS,
# MAGIC         h3.CASE_DEAL_ADMIN_FEE,
# MAGIC         h3.REMIT_TO_COUNTRY,
# MAGIC         h3.REMIT_TO_SUBURB,
# MAGIC         h3.REMIT_TO_STATE,
# MAGIC         h3.REMIT_TO_POSTCODE,
# MAGIC         h3.REMIT_TO_STREET,
# MAGIC         h3.BROKER_FAX,
# MAGIC         h3.BROKER_PHONE,
# MAGIC         h3.REMIT_ADVISE_METHOD,
# MAGIC         h3.WAREHOUSE_EMAIL_ADDRESS,
# MAGIC         h3.EFF_START_DT,
# MAGIC         h3.EFF_END_DT,
# MAGIC         h3.ACTIVE_FLAG,
# MAGIC         h3.CREATED_BATCH_NO,
# MAGIC         h3.UPDATED_BATCH_NO,
# MAGIC         h3.CREATED_DT,
# MAGIC         h3.UPDATED_DT,
# MAGIC         h3.CREATED_BY,
# MAGIC         h3.UPDATED_BY,
# MAGIC         h3.SOURCE_SYSTEM_CD,
# MAGIC         h3.UPSERT_FLAG
# MAGIC     FROM CTE_HANA h3
# MAGIC     LEFT JOIN CTE_D365 d ON h3.SUPPLIER_CD = d.SUPPLIER_CD
# MAGIC         AND h3.PILLAR_STATE_CD = d.PILLAR_STATE_CD
# MAGIC         AND h3.BUS_PILLAR_CD = d.BUS_PILLAR_CD
# MAGIC     WHERE d.SUPPLIER_CD IS NULL
# MAGIC )
# MAGIC SELECT 
# MAGIC     VENDOR_SK AS vendor_sk,
# MAGIC     DATAAREA_ID AS dataarea_id,
# MAGIC     SUPPLIER_CD AS supplier_cd,
# MAGIC     SUPPLIER_NM AS supplier_nm,
# MAGIC     SUPP_STAT_CD AS supp_stat_cd,
# MAGIC     INTERNAL_SUPP_IND AS internal_supp_ind,
# MAGIC     CONTR_WH_SUPP_IND AS contr_wh_supp_ind,
# MAGIC     AAW_SUPP_IND AS aaw_supp_ind,
# MAGIC     MAIN_ADDRESS_LINE_1_TXT AS main_address_line_1_txt,
# MAGIC     MAIN_ADDRESS_SUBURB_TXT AS main_address_suburb_txt,
# MAGIC     MAIN_ADDRESS_POST_CODE_TXT AS main_address_post_code_txt,
# MAGIC     ORD_PHONE_NUM AS ord_phone_num,
# MAGIC     FAX_NUM AS fax_num,
# MAGIC     ALTERNATE_ADDRESS_LINE_1_TXT AS alternate_address_line_1_txt,
# MAGIC     ALTERNATE_ADDRESS_SUBURB_TXT AS alternate_address_suburb_txt,
# MAGIC     ALTERNATE_ADDRESS_POST_CD_TXT AS alternate_address_post_cd_txt,
# MAGIC     PARENT_COMP_NM AS parent_comp_nm,
# MAGIC     WS_IND AS ws_ind,
# MAGIC     RET_IND AS ret_ind,
# MAGIC     SUPP_GRADE_NM AS supp_grade_nm,
# MAGIC     SUPP_TYPE_NM AS supp_type_nm,
# MAGIC     DS_METH_NM AS ds_meth_nm,
# MAGIC     DELETE_DT AS delete_dt,
# MAGIC     SA_CD AS sa_cd,
# MAGIC     SA_NM AS sa_nm,
# MAGIC     SA_MAIN_ADDRESS_LINE_1_TXT AS sa_main_address_line_1_txt,
# MAGIC     SA_MAIN_ADDRESS_SUBURB_TXT AS sa_main_address_suburb_txt,
# MAGIC     SA_MAIN_ADDRESS_POST_CODE_TXT AS sa_main_address_post_code_txt,
# MAGIC     SA_SUPP_STAT_CD AS sa_supp_stat_cd,
# MAGIC     SA_AUTO_MKT_IND AS sa_auto_mkt_ind,
# MAGIC     SA_FAX_NUM AS sa_fax_num,
# MAGIC     SA_ABN_NUM AS sa_abn_num,
# MAGIC     SA_TFR_BRCH_NUM AS sa_tfr_brch_num,
# MAGIC     SA_ACCT_PHONE_NUM AS sa_acct_phone_num,
# MAGIC     SA_CREATE_DT AS sa_create_dt,
# MAGIC     SA_DELETE_DT AS sa_delete_dt,
# MAGIC     MAIN_ADDRESS_LINE_2_TXT AS main_address_line_2_txt,
# MAGIC     MAIN_ADDRESS_STATE_TXT AS main_address_state_txt,
# MAGIC     MAIN_ADDRESS_COUNTRY_TXT AS main_address_country_txt,
# MAGIC     ALTERNATE_ADDRESS_LINE_2_TXT AS alternate_address_line_2_txt,
# MAGIC     ALTERNATE_ADDRESS_COUNTRY_TXT AS alternate_address_country_txt,
# MAGIC     ALTERNATE_ADDRESS_STATE_TXT AS alternate_address_state_txt,
# MAGIC     SA_MAIN_ADDRESS_LINE_2_TXT AS sa_main_address_line_2_txt,
# MAGIC     SA_MAIN_ADDRESS_COUNTRY_TXT AS sa_main_address_country_txt,
# MAGIC     SA_MAIN_ADDRESS_STATE_TXT AS sa_main_address_state_txt,
# MAGIC     SUPPLIER_STATUS_EFFECTIVE_DT AS supplier_status_effective_dt,
# MAGIC     SUPPLIER_CONVERSION_CD AS supplier_conversion_cd,
# MAGIC     MEGA_SUPPLIER_CD AS mega_supplier_cd,
# MAGIC     SUPER_SUPPLIER_CD AS super_supplier_cd,
# MAGIC     DATA_SUPPLIED_COMPETITOR_IND AS data_supplied_competitor_ind,
# MAGIC     DATA_SUPPLIED_OWN_IND AS data_supplied_own_ind,
# MAGIC     SUPER_VENDOR_CD AS super_vendor_cd,
# MAGIC     SUPER_VENDOR_NM AS super_vendor_nm,
# MAGIC     MN_COMP_CD AS mn_comp_cd,
# MAGIC     MN_COMP_NM AS mn_comp_nm,
# MAGIC     COUNTRY_CD AS country_cd,
# MAGIC     COUNTRY_NM AS country_nm,
# MAGIC     COUNTRY_FORMAL_NM AS country_formal_nm,
# MAGIC     COMP_CD AS comp_cd,
# MAGIC     COMP_NM AS comp_nm,
# MAGIC     BUS_PILLAR_CD AS bus_pillar_cd,
# MAGIC     BUS_PILLAR_NM AS bus_pillar_nm,
# MAGIC     PILLAR_STATE_CD AS pillar_state_cd,
# MAGIC     PILLAR_STATE_NM AS pillar_state_nm,
# MAGIC     PILLAR_STATE_NUM AS pillar_state_num,
# MAGIC     EDI_CD AS edi_cd,
# MAGIC     EDI_OPTN_IND AS edi_optn_ind,
# MAGIC     OUTBND_PO_IND AS outbnd_po_ind,
# MAGIC     PO_FUNC_ACK_IND AS po_func_ack_ind,
# MAGIC     INBND_PO_ACK_IND AS inbnd_po_ack_ind,
# MAGIC     ADV_SHP_IND AS adv_shp_ind,
# MAGIC     INBND_INV_IND AS inbnd_inv_ind,
# MAGIC     ETRADE_IND AS etrade_ind,
# MAGIC     EXPR_RCPT_IND AS expr_rcpt_ind,
# MAGIC     ROYAL_SUPP_IND AS royal_supp_ind,
# MAGIC     CDS_SUP_REG_NUM AS cds_sup_reg_num,
# MAGIC     BUYER_NUM AS buyer_num,
# MAGIC     PAYMENT_DAYS AS payment_days,
# MAGIC     VEND_ACCOUNT_GRP_CODE AS vend_account_grp_code,
# MAGIC     PURCH_POOL_ID AS purch_pool_id,
# MAGIC     TAX_GROUP AS tax_group,
# MAGIC     IS_TAX_EXEMPT AS is_tax_exempt,
# MAGIC     CHANGE_REQUEST_ENABLED AS change_request_enabled,
# MAGIC     ABN AS abn,
# MAGIC     CREDIT_MAX AS credit_max,
# MAGIC     CURRENCY AS currency,
# MAGIC     DELIVERY_TERM AS delivery_term,
# MAGIC     HOLD_STATUS AS hold_status,
# MAGIC     DEFAULT_PO_INVENT_LOCATION AS default_po_invent_location,
# MAGIC     DEFAULT_PO_INVENT_SITE_ID AS default_po_invent_site_id,
# MAGIC     PAYMENT_DAY_ID AS payment_day_id,
# MAGIC     PAYMENT_METHOD AS payment_method,
# MAGIC     IS_SMALL_BUSINESS AS is_small_business,
# MAGIC     VEND_GROUP_NAME AS vend_group_name,
# MAGIC     VEND_STATE_NATIONAL AS vend_state_national,
# MAGIC     VEND_DELETE_STATUS_CHANGE_DT AS vend_delete_status_change_dt,
# MAGIC     VEND_DISTRIBUTION_METHOD AS vend_distribution_method,
# MAGIC     METPAY_FINANCE_TIER AS metpay_finance_tier,
# MAGIC     COMPLIANCE_PGM AS compliance_pgm,
# MAGIC     PROM_CLAIM_TYPE AS prom_claim_type,
# MAGIC     CREDIT_PAYM_TERM_ID AS credit_paym_term_id,
# MAGIC     VEND_PRIVATE_LABEL AS vend_private_label,
# MAGIC     PO_SUB_MODE AS po_sub_mode,
# MAGIC     DEFAULT_BACKORDER_SETTING AS default_backorder_setting,
# MAGIC     DEFAULT_ITEM_COVER_LEAD_TIME AS default_item_cover_lead_time,
# MAGIC     DEFAULT_ITEM_COVER_WH AS default_item_cover_wh,
# MAGIC     PO_EMAIL_ADDRESSES AS po_email_addresses,
# MAGIC     DEFAULT_PLANNED_ORDER_TYPE AS default_planned_order_type,
# MAGIC     ASN_REJECT_EMAIL AS asn_reject_email,
# MAGIC     ASN_SETTING AS asn_setting,
# MAGIC     E_INVOICE_REJECT_EMAIL AS e_invoice_reject_email,
# MAGIC     E_INVOICE_SETTING AS e_invoice_setting,
# MAGIC     E_TRADE_SETTING AS e_trade_setting,
# MAGIC     EXPRESS_RECEIPT_SETTING AS express_receipt_setting,
# MAGIC     FA_SETTING AS fa_setting,
# MAGIC     PO_A_SETTING AS po_a_setting,
# MAGIC     PO_CHNG_SUB_MODE AS po_chng_sub_mode,
# MAGIC     ASSIGNED_SITE AS assigned_site,
# MAGIC     ASSIGNED_WH AS assigned_wh,
# MAGIC     VEND_PARENT_COMPANY_ID AS vend_parent_company_id,
# MAGIC     VEND_LEGAL_ENTITY_NAME AS vend_legal_entity_name,
# MAGIC     VEND_LEGAL_ENTITY_ABN AS vend_legal_entity_abn,
# MAGIC     VEND_LEGAL_ENTITY_ACN AS vend_legal_entity_acn,
# MAGIC     VEND_LEGAL_ENTITY_TYPE AS vend_legal_entity_type,
# MAGIC     VEND_PARENT_COMPANY AS vend_parent_company,
# MAGIC     VEND_LEGAL_ENTITY_ID AS vend_legal_entity_id,
# MAGIC     ORDERER_NAME AS orderer_name,
# MAGIC     KPF_NETTING_ACTIVE AS kpf_netting_active,
# MAGIC     KNOWN_AS AS known_as,
# MAGIC     NAME_ALIAS AS name_alias,
# MAGIC     CASE_DEAL_ADMIN_FEE AS case_deal_admin_fee,
# MAGIC     REMIT_TO_COUNTRY AS remit_to_country,
# MAGIC     REMIT_TO_SUBURB AS remit_to_suburb,
# MAGIC     REMIT_TO_STATE AS remit_to_state,
# MAGIC     REMIT_TO_POSTCODE AS remit_to_postcode,
# MAGIC     REMIT_TO_STREET AS remit_to_street,
# MAGIC     BROKER_FAX AS broker_fax,
# MAGIC     BROKER_PHONE AS broker_phone,
# MAGIC     REMIT_ADVISE_METHOD AS remit_advise_method,
# MAGIC     WAREHOUSE_EMAIL_ADDRESS AS warehouse_email_address,
# MAGIC     SHA2( CONCAT_WS('||',
# MAGIC         COALESCE(trim(DATAAREA_ID),'<NULL>'),
# MAGIC         COALESCE(trim(SUPPLIER_NM),'<NULL>'),
# MAGIC         COALESCE(trim(SUPP_STAT_CD),'<NULL>'),
# MAGIC         COALESCE(trim(INTERNAL_SUPP_IND),'<NULL>'),
# MAGIC         COALESCE(trim(CONTR_WH_SUPP_IND),'<NULL>'),
# MAGIC         COALESCE(trim(AAW_SUPP_IND),'<NULL>'),
# MAGIC         COALESCE(trim(MAIN_ADDRESS_LINE_1_TXT),'<NULL>'),
# MAGIC         COALESCE(trim(MAIN_ADDRESS_SUBURB_TXT),'<NULL>'),
# MAGIC         COALESCE(trim(MAIN_ADDRESS_POST_CODE_TXT),'<NULL>'),
# MAGIC         COALESCE(trim(ORD_PHONE_NUM),'<NULL>'),
# MAGIC         COALESCE(trim(FAX_NUM),'<NULL>'),
# MAGIC         COALESCE(trim(ALTERNATE_ADDRESS_LINE_1_TXT),'<NULL>'),
# MAGIC         COALESCE(trim(ALTERNATE_ADDRESS_SUBURB_TXT),'<NULL>'),
# MAGIC         COALESCE(trim(ALTERNATE_ADDRESS_POST_CD_TXT),'<NULL>'),
# MAGIC         COALESCE(trim(PARENT_COMP_NM),'<NULL>'),
# MAGIC         COALESCE(trim(WS_IND),'<NULL>'),
# MAGIC         COALESCE(trim(RET_IND),'<NULL>'),
# MAGIC         COALESCE(trim(SUPP_GRADE_NM),'<NULL>'),
# MAGIC         COALESCE(trim(SUPP_TYPE_NM),'<NULL>'),
# MAGIC         COALESCE(trim(DS_METH_NM),'<NULL>'),
# MAGIC         COALESCE(trim(DELETE_DT),'<NULL>'),
# MAGIC         COALESCE(trim(SA_CD),'<NULL>'),
# MAGIC         COALESCE(trim(SA_NM),'<NULL>'),
# MAGIC         COALESCE(trim(SA_MAIN_ADDRESS_LINE_1_TXT),'<NULL>'),
# MAGIC         COALESCE(trim(SA_MAIN_ADDRESS_SUBURB_TXT),'<NULL>'),
# MAGIC         COALESCE(trim(SA_MAIN_ADDRESS_POST_CODE_TXT),'<NULL>'),
# MAGIC         COALESCE(trim(SA_SUPP_STAT_CD),'<NULL>'),
# MAGIC         COALESCE(trim(SA_AUTO_MKT_IND),'<NULL>'),
# MAGIC         COALESCE(trim(SA_FAX_NUM),'<NULL>'),
# MAGIC         COALESCE(trim(SA_ABN_NUM),'<NULL>'),
# MAGIC         COALESCE(trim(SA_TFR_BRCH_NUM),'<NULL>'),
# MAGIC         COALESCE(trim(SA_ACCT_PHONE_NUM),'<NULL>'),
# MAGIC         COALESCE(trim(SA_CREATE_DT),'<NULL>'),
# MAGIC         COALESCE(trim(SA_DELETE_DT),'<NULL>'),
# MAGIC         COALESCE(trim(MAIN_ADDRESS_LINE_2_TXT),'<NULL>'),
# MAGIC         COALESCE(trim(MAIN_ADDRESS_STATE_TXT),'<NULL>'),
# MAGIC         COALESCE(trim(MAIN_ADDRESS_COUNTRY_TXT),'<NULL>'),
# MAGIC         COALESCE(trim(ALTERNATE_ADDRESS_LINE_2_TXT),'<NULL>'),
# MAGIC         COALESCE(trim(ALTERNATE_ADDRESS_COUNTRY_TXT),'<NULL>'),
# MAGIC         COALESCE(trim(ALTERNATE_ADDRESS_STATE_TXT),'<NULL>'),
# MAGIC         COALESCE(trim(SA_MAIN_ADDRESS_LINE_2_TXT),'<NULL>'),
# MAGIC         COALESCE(trim(SA_MAIN_ADDRESS_COUNTRY_TXT),'<NULL>'),
# MAGIC         COALESCE(trim(SA_MAIN_ADDRESS_STATE_TXT),'<NULL>'),
# MAGIC         COALESCE(trim(SUPPLIER_STATUS_EFFECTIVE_DT),'<NULL>'),
# MAGIC         COALESCE(trim(SUPPLIER_CONVERSION_CD),'<NULL>'),
# MAGIC         COALESCE(trim(MEGA_SUPPLIER_CD),'<NULL>'),
# MAGIC         COALESCE(trim(SUPER_SUPPLIER_CD),'<NULL>'),
# MAGIC         COALESCE(trim(DATA_SUPPLIED_COMPETITOR_IND),'<NULL>'),
# MAGIC         COALESCE(trim(DATA_SUPPLIED_OWN_IND),'<NULL>'),
# MAGIC         COALESCE(trim(SUPER_VENDOR_CD),'<NULL>'),
# MAGIC         COALESCE(trim(SUPER_VENDOR_NM),'<NULL>'),
# MAGIC         COALESCE(trim(MN_COMP_CD),'<NULL>'),
# MAGIC         COALESCE(trim(MN_COMP_NM),'<NULL>'),
# MAGIC         COALESCE(trim(COUNTRY_CD),'<NULL>'),
# MAGIC         COALESCE(trim(COUNTRY_NM),'<NULL>'),
# MAGIC         COALESCE(trim(COUNTRY_FORMAL_NM),'<NULL>'),
# MAGIC         COALESCE(trim(COMP_CD),'<NULL>'),
# MAGIC         COALESCE(trim(COMP_NM),'<NULL>'),
# MAGIC         COALESCE(trim(BUS_PILLAR_CD),'<NULL>'),
# MAGIC         COALESCE(trim(BUS_PILLAR_NM),'<NULL>'),
# MAGIC         COALESCE(trim(PILLAR_STATE_CD),'<NULL>'),
# MAGIC         COALESCE(trim(PILLAR_STATE_NM),'<NULL>'),
# MAGIC         COALESCE(trim(PILLAR_STATE_NUM),'<NULL>'),
# MAGIC         COALESCE(trim(EDI_CD),'<NULL>'),
# MAGIC         COALESCE(trim(EDI_OPTN_IND),'<NULL>'),
# MAGIC         COALESCE(trim(OUTBND_PO_IND),'<NULL>'),
# MAGIC         COALESCE(trim(PO_FUNC_ACK_IND),'<NULL>'),
# MAGIC         COALESCE(trim(INBND_PO_ACK_IND),'<NULL>'),
# MAGIC         COALESCE(trim(ADV_SHP_IND),'<NULL>'),
# MAGIC         COALESCE(trim(INBND_INV_IND),'<NULL>'),
# MAGIC         COALESCE(trim(ETRADE_IND),'<NULL>'),
# MAGIC         COALESCE(trim(EXPR_RCPT_IND),'<NULL>'),
# MAGIC         COALESCE(trim(ROYAL_SUPP_IND),'<NULL>'),
# MAGIC         COALESCE(trim(CDS_SUP_REG_NUM),'<NULL>'),
# MAGIC         COALESCE(trim(BUYER_NUM),'<NULL>'),
# MAGIC         COALESCE(trim(PAYMENT_DAYS),'<NULL>'),
# MAGIC         COALESCE(trim(VEND_ACCOUNT_GRP_CODE),'<NULL>'),
# MAGIC         COALESCE(trim(PURCH_POOL_ID),'<NULL>'),
# MAGIC         COALESCE(trim(TAX_GROUP),'<NULL>'),
# MAGIC         COALESCE(trim(IS_TAX_EXEMPT),'<NULL>'),
# MAGIC         COALESCE(trim(CHANGE_REQUEST_ENABLED),'<NULL>'),
# MAGIC         COALESCE(trim(ABN),'<NULL>'),
# MAGIC         COALESCE(trim(CREDIT_MAX),'<NULL>'),
# MAGIC         COALESCE(trim(CURRENCY),'<NULL>'),
# MAGIC         COALESCE(trim(DELIVERY_TERM),'<NULL>'),
# MAGIC         COALESCE(trim(HOLD_STATUS),'<NULL>'),
# MAGIC         COALESCE(trim(DEFAULT_PO_INVENT_LOCATION),'<NULL>'),
# MAGIC         COALESCE(trim(DEFAULT_PO_INVENT_SITE_ID),'<NULL>'),
# MAGIC         COALESCE(trim(PAYMENT_DAY_ID),'<NULL>'),
# MAGIC         COALESCE(trim(PAYMENT_METHOD),'<NULL>'),
# MAGIC         COALESCE(trim(IS_SMALL_BUSINESS),'<NULL>'),
# MAGIC         COALESCE(trim(VEND_GROUP_NAME),'<NULL>'),
# MAGIC         COALESCE(trim(VEND_STATE_NATIONAL),'<NULL>'),
# MAGIC         COALESCE(trim(VEND_DELETE_STATUS_CHANGE_DT),'<NULL>'),
# MAGIC         COALESCE(trim(VEND_DISTRIBUTION_METHOD),'<NULL>'),
# MAGIC         COALESCE(trim(METPAY_FINANCE_TIER),'<NULL>'),
# MAGIC         COALESCE(trim(COMPLIANCE_PGM),'<NULL>'),
# MAGIC         COALESCE(trim(PROM_CLAIM_TYPE),'<NULL>'),
# MAGIC         COALESCE(trim(CREDIT_PAYM_TERM_ID),'<NULL>'),
# MAGIC         COALESCE(trim(VEND_PRIVATE_LABEL),'<NULL>'),
# MAGIC         COALESCE(trim(PO_SUB_MODE),'<NULL>'),
# MAGIC         COALESCE(trim(DEFAULT_BACKORDER_SETTING),'<NULL>'),
# MAGIC         COALESCE(trim(DEFAULT_ITEM_COVER_LEAD_TIME),'<NULL>'),
# MAGIC         COALESCE(trim(DEFAULT_ITEM_COVER_WH),'<NULL>'),
# MAGIC         COALESCE(trim(PO_EMAIL_ADDRESSES),'<NULL>'),
# MAGIC         COALESCE(trim(DEFAULT_PLANNED_ORDER_TYPE),'<NULL>'),
# MAGIC         COALESCE(trim(ASN_REJECT_EMAIL),'<NULL>'),
# MAGIC         COALESCE(trim(ASN_SETTING),'<NULL>'),
# MAGIC         COALESCE(trim(E_INVOICE_REJECT_EMAIL),'<NULL>'),
# MAGIC         COALESCE(trim(E_INVOICE_SETTING),'<NULL>'),
# MAGIC         COALESCE(trim(E_TRADE_SETTING),'<NULL>'),
# MAGIC         COALESCE(trim(EXPRESS_RECEIPT_SETTING),'<NULL>'),
# MAGIC         COALESCE(trim(FA_SETTING),'<NULL>'),
# MAGIC         COALESCE(trim(PO_A_SETTING),'<NULL>'),
# MAGIC         COALESCE(trim(PO_CHNG_SUB_MODE),'<NULL>'),
# MAGIC         COALESCE(trim(ASSIGNED_SITE),'<NULL>'),
# MAGIC         COALESCE(trim(ASSIGNED_WH),'<NULL>'),
# MAGIC         COALESCE(trim(VEND_PARENT_COMPANY_ID),'<NULL>'),
# MAGIC         COALESCE(trim(VEND_LEGAL_ENTITY_NAME),'<NULL>'),
# MAGIC         COALESCE(trim(VEND_LEGAL_ENTITY_ABN),'<NULL>'),
# MAGIC         COALESCE(trim(VEND_LEGAL_ENTITY_ACN),'<NULL>'),
# MAGIC         COALESCE(trim(VEND_LEGAL_ENTITY_TYPE),'<NULL>'),
# MAGIC         COALESCE(trim(VEND_PARENT_COMPANY),'<NULL>'),
# MAGIC         COALESCE(trim(VEND_LEGAL_ENTITY_ID),'<NULL>'),
# MAGIC         COALESCE(trim(ORDERER_NAME),'<NULL>'),
# MAGIC         COALESCE(trim(KPF_NETTING_ACTIVE),'<NULL>'),
# MAGIC         COALESCE(trim(KNOWN_AS),'<NULL>'),
# MAGIC         COALESCE(trim(NAME_ALIAS),'<NULL>'),
# MAGIC         COALESCE(trim(CASE_DEAL_ADMIN_FEE),'<NULL>'),
# MAGIC         COALESCE(trim(REMIT_TO_COUNTRY),'<NULL>'),
# MAGIC         COALESCE(trim(REMIT_TO_SUBURB),'<NULL>'),
# MAGIC         COALESCE(trim(REMIT_TO_STATE),'<NULL>'),
# MAGIC         COALESCE(trim(REMIT_TO_POSTCODE),'<NULL>'),
# MAGIC         COALESCE(trim(REMIT_TO_STREET),'<NULL>'),
# MAGIC         COALESCE(trim(BROKER_FAX),'<NULL>'),
# MAGIC         COALESCE(trim(BROKER_PHONE),'<NULL>'),
# MAGIC         COALESCE(trim(REMIT_ADVISE_METHOD),'<NULL>'),
# MAGIC         COALESCE(trim(WAREHOUSE_EMAIL_ADDRESS),'<NULL>'),
# MAGIC         COALESCE(trim(SOURCE_SYSTEM_CD),'<NULL>'),
# MAGIC         COALESCE(trim(EFF_START_DT),'<NULL>'),
# MAGIC         COALESCE(trim(EFF_END_DT),'<NULL>')
# MAGIC     ), 256) AS vendor_hash_key,
# MAGIC     EFF_START_DT AS eff_start_dt,
# MAGIC     EFF_END_DT AS eff_end_dt,
# MAGIC     ACTIVE_FLAG AS active_flag,
# MAGIC     CREATED_BATCH_NO AS created_batch_no,
# MAGIC     UPDATED_BATCH_NO AS updated_batch_no,
# MAGIC     CREATED_DT AS created_dt,
# MAGIC     UPDATED_DT AS updated_dt,
# MAGIC     CREATED_BY AS created_by,
# MAGIC     UPDATED_BY AS updated_by,
# MAGIC     SOURCE_SYSTEM_CD AS source_system_cd,
# MAGIC     UPSERT_FLAG AS upsert_flag
# MAGIC FROM CTE_FINAL

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC   merge into lh_cdm_int.dim_vendor_base as DBT_INTERNAL_DEST
# MAGIC       using dim_vendor_base__dbt_tmp as DBT_INTERNAL_SOURCE
# MAGIC       on 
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
