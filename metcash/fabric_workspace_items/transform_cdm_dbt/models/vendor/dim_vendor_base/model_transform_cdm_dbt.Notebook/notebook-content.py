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
        CREATE TABLE IF NOT EXISTS dim_vendor_base (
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
     change_hash_key string,
     rn int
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
    SELECT COALESCE(MAX(VENDOR_SK), 0) AS CurrentMaxId
    FROM lh_cdm_cmn.dim_vendor_base 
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
            FROM lh_sc_d365.dirpartylocationrole dplrii
            INNER JOIN lh_sc_d365.logisticslocationrole llri ON llri.recid = dplrii.locationrole
                AND llri.type = 1
            ) dplri ON dplri.partylocation = invpartyLocation.recid
        WHERE invlogisticsPostalAddress.validfrom <= CURRENT_TIMESTAMP
            AND invlogisticsPostalAddress.validto >= CURRENT_TIMESTAMP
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
            FROM lh_sc_d365.dirpartylocationrole dplrii
            INNER JOIN lh_sc_d365.logisticslocationrole llri ON llri.recid = dplrii.locationrole
                AND llri.type = 2
            ) dplri ON dplri.partylocation = dlvpartyLocation.recid
        WHERE dlvlogisticsPostalAddress.validfrom <= (CURRENT_TIMESTAMP)
            AND dlvlogisticsPostalAddress.validto >= (CURRENT_TIMESTAMP)
            AND llri_type = 2
        ) D
    WHERE rn = 1
    ),
CTE_BUS_PILLAR
AS (
    SELECT DISTINCT il.dataareaid AS DATAAREAID,
        mik.met_businesspillar AS BUS_PILLAR_CD,
        lpa.STATE AS PILLAR_STATE_CD
    FROM lh_sc_d365.inventlocation il
    LEFT JOIN lh_sc_d365.met_industrykeysetup mik ON il.metwhsubentity = mik.met_industrykey
    LEFT JOIN lh_sc_d365.inventlocationlogisticslocation illl ON il.recid = illl.inventlocation
    LEFT JOIN lh_sc_d365.logisticslocation ll ON illl.location = ll.recid
    LEFT JOIN lh_sc_d365.logisticspostaladdress lpa ON ll.recid = lpa.location
    WHERE mik.met_businesspillar IS NOT NULL
    ),
CTE_D365
AS (
    SELECT NULL AS VENDOR_SK,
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
        NULL AS EFF_START_DT,
        NULL AS EFF_END_DT,
        'Y' AS ACTIVE_FLAG,
        NULL AS CREATED_BATCH_NO,
        NULL AS UPDATED_BATCH_NO,
        NULL AS CREATED_DT,
        NULL AS UPDATED_DT,
        NULL AS CREATED_BY,
        NULL AS UPDATED_BY,
        20 AS SOURCE_SYSTEM_CD,
        NULL AS UPSERT_FLAG
    FROM lh_sc_d365.vendtable AS vt -- Main vendor table
        -- Join to get the vendor name; the join condition is corrected in the comment
    LEFT JOIN lh_sc_d365.dirpartytable AS dpt ON vt.party = dpt.recid -- Join on the party ID to get vendor details
        -- Join to get vendor status information
    LEFT JOIN lh_sc_d365.metvendtable AS mvt ON vt.accountnum = mvt.accountnum
        AND mvt.dataareaid = vt.dataareaid -- Ensure data area matches
        -- Join to get legal entity attributes; vendlegalentityid is a key but may not be populated
    LEFT JOIN lh_sc_d365.metvendlegalentity AS mvle ON mvt.vendlegalentityid = mvle.vendlegalentityid
    -- Join to get the vendor's parent company information
    LEFT JOIN lh_sc_d365.metvendparentcompany AS mvpc ON mvle.vendparentcompany = mvpc.recid
    -- Join to get buyer group information; this may increase row count, check join conditions
    LEFT JOIN lh_sc_d365.metvendsitesettingssetup AS mvss ON vt.accountnum = mvss.assignedvendoraccount
        AND vt.dataareaid = mvss.dataareaid
    -- Join to get site and warehouse information to retrieve state and business pillar
    LEFT JOIN lh_sc_d365.inventsite AS isite ON mvss.assignedsite = isite.siteid
    LEFT JOIN lh_sc_d365.inventlocation AS iloc ON mvss.assignedwh = iloc.inventlocationid
        AND iloc.inventlocationtype = '0' -- Ensure the location type is '0'
    LEFT JOIN lh_sc_d365.met_industrykeysetup AS miks ON iloc.metwhsubentity = miks.met_industrykey -- Join to get industry key setup
        -- Join to get the primary warehouse address
    LEFT JOIN lh_sc_d365.inventlocationlogisticslocation AS illl ON iloc.recid = illl.inventlocation
        AND illl.isprimary = '1' -- Ensure it's the primary address
    LEFT JOIN lh_sc_d365.logisticslocation AS ll ON illl.location = ll.recid
        AND ll.ispostaladdress = '1' -- Ensure it's a postal address
    LEFT JOIN lh_sc_d365.logisticspostaladdress AS lpa ON ll.recid = lpa.location -- Join to get the postal address details
        -- Join to get tax registration information
    LEFT JOIN lh_sc_d365.dirpartylocation dpl ON vt.party = dpl.party
       -- AND dpl.isprimary = 1 -- Ensure it's the primary location
    LEFT JOIN lh_sc_d365.taxregistration tr ON dpl.recid = tr.dirpartylocation
    LEFT JOIN lh_sc_d365.taxregistrationtypeapplicabilityrule trta ON tr.taxregistrationtypeapplicabilityrule = trta.recid
    LEFT JOIN lh_sc_d365.taxregistrationtype trt ON trta.taxregistrationtype = trt.recid
        AND trt.taxregstrationtype = 'CDS' -- Filter for CDS registration type
    LEFT JOIN lh_sc_d365.vendgroup AS vgrp ON vt.vendgroup = vgrp.vendgroup
        AND vt.dataareaid = vgrp.dataareaid
    LEFT JOIN lh_sc_d365.metclaimsetup AS mcs ON vt.accountnum = mcs.supplier
    LEFT JOIN lh_sc_d365.dirpartylocationrole dplr ON dpl.recid = dplr.partylocation
    LEFT JOIN (                                             -- Broker Phone
        SELECT locator,
            electronicaddressroles,
            location,
            ROW_NUMBER() OVER (partition by location ORDER BY modifieddatetime desc) as rn
        FROM lh_sc_d365.logisticselectronicaddress
        WHERE type = 1
            AND electronicaddressroles = 'Broker'
        ) broker_phone ON dpl.location = broker_phone.location
        AND broker_phone.rn = 1
    LEFT JOIN (                                            -- Broker Fax        
        SELECT locator,
            electronicaddressroles,
            location,
            ROW_NUMBER() OVER (partition by location ORDER BY modifieddatetime desc) as rn
        FROM lh_sc_d365.logisticselectronicaddress
        WHERE type = 5
            AND electronicaddressroles = 'Broker'
        ) broker_fax ON dpl.location = broker_fax.location
        AND broker_fax.rn = 1
    LEFT JOIN (                                   -- Warehouse Email Address    
        SELECT locator,
            electronicaddressroles,
            location,
            ROW_NUMBER() OVER (partition by location ORDER BY modifieddatetime desc) as rn
        FROM lh_sc_d365.logisticselectronicaddress
        WHERE type = 2
            AND electronicaddressroles = 'Supply Chain'
        ) wh_email ON dpl.location = wh_email.location
        AND wh_email.rn = 1
    LEFT JOIN (                              -- Remit Advise Method
        SELECT type,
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
        AND dpl.ispostaladdress =0
    ),
CTE_HANA
AS (
    SELECT SUPPLIER_SK AS VENDOR_SK,
        NULL AS DATAAREA_ID, -- Placeholder for DataAreaId, not used in HANA
        SUPPLIER_CD,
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
        BUS_PILLAR_CD,
        BUS_PILLAR_NM,
        PILLAR_STATE_CD,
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
        NULL AS ASSIGNED_SITE,
        NULL AS ASSIGNED_WH,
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
        UPSERT_FLAG
    FROM lh_cdm_stg.HANA_DIM_SUPPLIER
    ),
CTE_FINAL
AS (
    -- Get new records from D365
    SELECT ROW_NUMBER() OVER ( ORDER BY (SELECT NULL)) + (SELECT NewMaxId FROM new_max_id) AS VENDOR_SK,
        d.DATAAREA_ID,
        d.SUPPLIER_CD,
        d.SUPPLIER_NM,
        d.SUPP_STAT_CD,
        d.INTERNAL_SUPP_IND,
        d.CONTR_WH_SUPP_IND,
        d.AAW_SUPP_IND,
        d.MAIN_ADDRESS_LINE_1_TXT,
        d.MAIN_ADDRESS_SUBURB_TXT,
        d.MAIN_ADDRESS_POST_CODE_TXT,
        d.ORD_PHONE_NUM,
        d.FAX_NUM,
        d.ALTERNATE_ADDRESS_LINE_1_TXT,
        d.ALTERNATE_ADDRESS_SUBURB_TXT,
        d.ALTERNATE_ADDRESS_POST_CD_TXT,
        d.PARENT_COMP_NM,
        d.WS_IND,
        d.RET_IND,
        d.SUPP_GRADE_NM,
        d.SUPP_TYPE_NM,
        d.DS_METH_NM,
        d.DELETE_DT,
        d.SA_CD,
        d.SA_NM,
        d.SA_MAIN_ADDRESS_LINE_1_TXT,
        d.SA_MAIN_ADDRESS_SUBURB_TXT,
        d.SA_MAIN_ADDRESS_POST_CODE_TXT,
        d.SA_SUPP_STAT_CD,
        d.SA_AUTO_MKT_IND,
        d.SA_FAX_NUM,
        d.SA_ABN_NUM,
        d.SA_TFR_BRCH_NUM,
        d.SA_ACCT_PHONE_NUM,
        d.SA_CREATE_DT,
        d.SA_DELETE_DT,
        d.MAIN_ADDRESS_LINE_2_TXT,
        d.MAIN_ADDRESS_STATE_TXT,
        d.MAIN_ADDRESS_COUNTRY_TXT,
        d.ALTERNATE_ADDRESS_LINE_2_TXT,
        d.ALTERNATE_ADDRESS_COUNTRY_TXT,
        d.ALTERNATE_ADDRESS_STATE_TXT,
        d.SA_MAIN_ADDRESS_LINE_2_TXT,
        d.SA_MAIN_ADDRESS_COUNTRY_TXT,
        d.SA_MAIN_ADDRESS_STATE_TXT,
        d.SUPPLIER_STATUS_EFFECTIVE_DT,
        d.SUPPLIER_CONVERSION_CD,
        d.MEGA_SUPPLIER_CD,
        d.SUPER_SUPPLIER_CD,
        d.DATA_SUPPLIED_COMPETITOR_IND,
        d.DATA_SUPPLIED_OWN_IND,
        d.SUPER_VENDOR_CD,
        d.SUPER_VENDOR_NM,
        d.MN_COMP_CD,
        d.MN_COMP_NM,
        d.COUNTRY_CD,
        d.COUNTRY_NM,
        d.COUNTRY_FORMAL_NM,
        d.COMP_CD,
        d.COMP_NM,
        d.BUS_PILLAR_CD,
        d.BUS_PILLAR_NM,
        d.PILLAR_STATE_CD,
        d.PILLAR_STATE_NM,
        d.PILLAR_STATE_NUM,
        d.EDI_CD,
        d.EDI_OPTN_IND,
        d.OUTBND_PO_IND,
        d.PO_FUNC_ACK_IND,
        d.INBND_PO_ACK_IND,
        d.ADV_SHP_IND,
        d.INBND_INV_IND,
        d.ETRADE_IND,
        d.EXPR_RCPT_IND,
        d.ROYAL_SUPP_IND,
        d.CDS_SUP_REG_NUM,
        d.BUYER_NUM,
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
    WHERE h.SUPPLIER_CD IS NULL
        AND d.BUS_PILLAR_CD IS NOT NULL
    --
    UNION
    -- Get records that exist in both D365 and HANA and enrich with D365 data
    SELECT VENDOR_SK,
        DATAAREA_ID,
        SUPPLIER_CD,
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
        BUS_PILLAR_CD,
        BUS_PILLAR_NM,
        PILLAR_STATE_CD,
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
        PAYMENT_DAYS,
        VEND_ACCOUNT_GRP_CODE,
        PURCH_POOL_ID,
        TAX_GROUP,
        IS_TAX_EXEMPT,
        CHANGE_REQUEST_ENABLED,
        ABN,
        CREDIT_MAX,
        CURRENCY,
        DELIVERY_TERM,
        HOLD_STATUS,
        DEFAULT_PO_INVENT_LOCATION,
        DEFAULT_PO_INVENT_SITE_ID,
        PAYMENT_DAY_ID,
        PAYMENT_METHOD,
        IS_SMALL_BUSINESS,
        VEND_GROUP_NAME,
        VEND_STATE_NATIONAL,
        VEND_DELETE_STATUS_CHANGE_DT,
        VEND_DISTRIBUTION_METHOD,
        METPAY_FINANCE_TIER,
        COMPLIANCE_PGM,
        PROM_CLAIM_TYPE,
        CREDIT_PAYM_TERM_ID,
        VEND_PRIVATE_LABEL,
        PO_SUB_MODE,
        DEFAULT_BACKORDER_SETTING,
        DEFAULT_ITEM_COVER_LEAD_TIME,
        DEFAULT_ITEM_COVER_WH,
        PO_EMAIL_ADDRESSES,
        DEFAULT_PLANNED_ORDER_TYPE,
        ASN_REJECT_EMAIL,
        ASN_SETTING,
        E_INVOICE_REJECT_EMAIL,
        E_INVOICE_SETTING,
        E_TRADE_SETTING,
        EXPRESS_RECEIPT_SETTING,
        FA_SETTING,
        PO_A_SETTING,
        PO_CHNG_SUB_MODE,
        ASSIGNED_SITE,
        ASSIGNED_WH,
        VEND_PARENT_COMPANY_ID,
        VEND_LEGAL_ENTITY_NAME,
        VEND_LEGAL_ENTITY_ABN,
        VEND_LEGAL_ENTITY_ACN,
        VEND_LEGAL_ENTITY_TYPE,
        VEND_PARENT_COMPANY,
        VEND_LEGAL_ENTITY_ID,
        ORDERER_NAME,
        KPF_NETTING_ACTIVE,
        KNOWN_AS,
        NAME_ALIAS,
        CASE_DEAL_ADMIN_FEE,
        REMIT_TO_COUNTRY,
        REMIT_TO_SUBURB,
        REMIT_TO_STATE,
        REMIT_TO_POSTCODE,
        REMIT_TO_STREET,
        BROKER_FAX,
        BROKER_PHONE,
        REMIT_ADVISE_METHOD,
        WAREHOUSE_EMAIL_ADDRESS,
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
        UPSERT_FLAG
    FROM (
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
        COALESCE(d1.EFF_START_DT,h1.EFF_START_DT) AS EFF_START_DT,
        COALESCE(d1.EFF_END_DT, h1.EFF_END_DT) AS EFF_END_DT,
        COALESCE(d1.ACTIVE_FLAG, h1.ACTIVE_FLAG) AS ACTIVE_FLAG,
        COALESCE(d1.CREATED_BATCH_NO, h1.CREATED_BATCH_NO) AS CREATED_BATCH_NO,
        COALESCE(d1.UPDATED_BATCH_NO, h1.UPDATED_BATCH_NO) AS UPDATED_BATCH_NO,
        h1.CREATED_DT AS CREATED_DT,
        CURRENT_TIMESTAMP AS UPDATED_DT,
        h1.CREATED_BY AS CREATED_BY,
        h1.UPDATED_BY AS UPDATED_BY,
        h1.SOURCE_SYSTEM_CD AS SOURCE_SYSTEM_CD,
        h1.UPSERT_FLAG AS UPSERT_FLAG,
        ROW_NUMBER() OVER (
                PARTITION BY d1.SUPPLIER_CD, d1.BUS_PILLAR_CD, d1.PILLAR_STATE_CD ORDER BY d1.ASSIGNED_WH        -- Added to align the granularity of records as the grabularity in D365 is two level below HANA.
                ) AS rn
    FROM CTE_D365 d1
    INNER JOIN (
        SELECT * 
        FROM CTE_HANA
        WHERE ACTIVE_FLAG = 'Y'
        ) h1 ON d1.SUPPLIER_CD = h1.SUPPLIER_CD
        AND d1.BUS_PILLAR_CD = h1.BUS_PILLAR_CD
        AND d1.PILLAR_STATE_CD = h1.PILLAR_STATE_CD
        )
        WHERE rn = 1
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
    FROM CTE_D365 d
    RIGHT JOIN (
        SELECT *
        FROM CTE_HANA
        WHERE ACTIVE_FLAG = 'N'
        ) h2 ON h2.SUPPLIER_CD = d.SUPPLIER_CD
        AND d.PILLAR_STATE_CD = h2.PILLAR_STATE_CD
        AND d.BUS_PILLAR_CD = h2.BUS_PILLAR_CD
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
    UPSERT_FLAG AS upsert_flag,
    SHA2(CONCAT_WS('||',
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
        BUS_PILLAR_CD,
        BUS_PILLAR_NM,
        PILLAR_STATE_CD,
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
        PAYMENT_DAYS,
        VEND_ACCOUNT_GRP_CODE,
        PURCH_POOL_ID,
        TAX_GROUP,
        IS_TAX_EXEMPT,
        CHANGE_REQUEST_ENABLED,
        ABN,
        CREDIT_MAX,
        CURRENCY,
        DELIVERY_TERM,
        HOLD_STATUS,
        DEFAULT_PO_INVENT_LOCATION,
        DEFAULT_PO_INVENT_SITE_ID,
        PAYMENT_DAY_ID,
        PAYMENT_METHOD,
        IS_SMALL_BUSINESS,
        VEND_GROUP_NAME,
        VEND_STATE_NATIONAL,
        VEND_DELETE_STATUS_CHANGE_DT,
        VEND_DISTRIBUTION_METHOD,
        METPAY_FINANCE_TIER,
        COMPLIANCE_PGM,
        PROM_CLAIM_TYPE,
        CREDIT_PAYM_TERM_ID,
        VEND_PRIVATE_LABEL,
        PO_SUB_MODE,
        DEFAULT_BACKORDER_SETTING,
        DEFAULT_ITEM_COVER_LEAD_TIME,
        DEFAULT_ITEM_COVER_WH,
        PO_EMAIL_ADDRESSES,
        DEFAULT_PLANNED_ORDER_TYPE,
        ASN_REJECT_EMAIL,
        ASN_SETTING,
        E_INVOICE_REJECT_EMAIL,
        E_INVOICE_SETTING,
        E_TRADE_SETTING,
        EXPRESS_RECEIPT_SETTING,
        FA_SETTING,
        PO_A_SETTING,
        PO_CHNG_SUB_MODE,
        ASSIGNED_SITE,
        ASSIGNED_WH,
        VEND_PARENT_COMPANY_ID,
        VEND_LEGAL_ENTITY_NAME,
        VEND_LEGAL_ENTITY_ABN,
        VEND_LEGAL_ENTITY_ACN,
        VEND_LEGAL_ENTITY_TYPE,
        VEND_PARENT_COMPANY,
        VEND_LEGAL_ENTITY_ID,
        ORDERER_NAME,
        KPF_NETTING_ACTIVE,
        KNOWN_AS,
        NAME_ALIAS,
        CASE_DEAL_ADMIN_FEE,
        REMIT_TO_COUNTRY,
        REMIT_TO_SUBURB,
        REMIT_TO_STATE,
        REMIT_TO_POSTCODE,
        REMIT_TO_STREET,
        BROKER_FAX,
        BROKER_PHONE,
        REMIT_ADVISE_METHOD,
        WAREHOUSE_EMAIL_ADDRESS
    ), 256) AS vendor_hash_key,
    SHA2(CONCAT_WS('||',
        DATAAREA_ID,
        SOURCE_SYSTEM_CD,
        EFF_START_DT,
        EFF_END_DT
    ), 256) AS change_hash_key,
    ROW_NUMBER() OVER (
            PARTITION BY supplier_cd, pillar_state_cd, bus_pillar_cd, assigned_wh ,dataarea_id, active_flag -- To get latest record for each active_flag
            ORDER BY updated_dt DESC
        ) AS rn 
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
    -- back compat for old kwarg name
  merge into lh_cdm_cmn.dim_vendor_base as DBT_INTERNAL_DEST
      using dim_vendor_base__dbt_tmp as DBT_INTERNAL_SOURCE
      on 
                  DBT_INTERNAL_SOURCE.supplier_cd = DBT_INTERNAL_DEST.supplier_cd
               and 
                  DBT_INTERNAL_SOURCE.bus_pillar_cd = DBT_INTERNAL_DEST.bus_pillar_cd
               and 
                  DBT_INTERNAL_SOURCE.pillar_state_cd = DBT_INTERNAL_DEST.pillar_state_cd
               and 
                  DBT_INTERNAL_SOURCE.vendor_hash_key = DBT_INTERNAL_DEST.vendor_hash_key
               and 
                  DBT_INTERNAL_SOURCE.change_hash_key = DBT_INTERNAL_DEST.change_hash_key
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
# MAGIC         CREATE TABLE IF NOT EXISTS dim_vendor_base (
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
# MAGIC      change_hash_key string,
# MAGIC      rn int
# MAGIC     )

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
# MAGIC     ),
# MAGIC     -- Get the current max ID from the target table
# MAGIC current_max_id
# MAGIC AS (
# MAGIC     SELECT COALESCE(MAX(VENDOR_SK), 0) AS CurrentMaxId
# MAGIC     FROM lh_cdm_cmn.dim_vendor_base 
# MAGIC     ),
# MAGIC new_max_id
# MAGIC AS (
# MAGIC     SELECT CASE 
# MAGIC             WHEN c.CurrentMaxId < f.FABRICSEQSTART
# MAGIC                 THEN f.FABRICSEQSTART
# MAGIC             ELSE c.CurrentMaxId
# MAGIC             END AS NewMaxId
# MAGIC     FROM current_max_id c
# MAGIC     CROSS JOIN fabric_seq_start f
# MAGIC     ),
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
# MAGIC             FROM lh_sc_d365.dirpartylocationrole dplrii
# MAGIC             INNER JOIN lh_sc_d365.logisticslocationrole llri ON llri.recid = dplrii.locationrole
# MAGIC                 AND llri.type = 1
# MAGIC             ) dplri ON dplri.partylocation = invpartyLocation.recid
# MAGIC         WHERE invlogisticsPostalAddress.validfrom <= CURRENT_TIMESTAMP
# MAGIC             AND invlogisticsPostalAddress.validto >= CURRENT_TIMESTAMP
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
# MAGIC             FROM lh_sc_d365.dirpartylocationrole dplrii
# MAGIC             INNER JOIN lh_sc_d365.logisticslocationrole llri ON llri.recid = dplrii.locationrole
# MAGIC                 AND llri.type = 2
# MAGIC             ) dplri ON dplri.partylocation = dlvpartyLocation.recid
# MAGIC         WHERE dlvlogisticsPostalAddress.validfrom <= (CURRENT_TIMESTAMP)
# MAGIC             AND dlvlogisticsPostalAddress.validto >= (CURRENT_TIMESTAMP)
# MAGIC             AND llri_type = 2
# MAGIC         ) D
# MAGIC     WHERE rn = 1
# MAGIC     ),
# MAGIC CTE_BUS_PILLAR
# MAGIC AS (
# MAGIC     SELECT DISTINCT il.dataareaid AS DATAAREAID,
# MAGIC         mik.met_businesspillar AS BUS_PILLAR_CD,
# MAGIC         lpa.STATE AS PILLAR_STATE_CD
# MAGIC     FROM lh_sc_d365.inventlocation il
# MAGIC     LEFT JOIN lh_sc_d365.met_industrykeysetup mik ON il.metwhsubentity = mik.met_industrykey
# MAGIC     LEFT JOIN lh_sc_d365.inventlocationlogisticslocation illl ON il.recid = illl.inventlocation
# MAGIC     LEFT JOIN lh_sc_d365.logisticslocation ll ON illl.location = ll.recid
# MAGIC     LEFT JOIN lh_sc_d365.logisticspostaladdress lpa ON ll.recid = lpa.location
# MAGIC     WHERE mik.met_businesspillar IS NOT NULL
# MAGIC     ),
# MAGIC CTE_D365
# MAGIC AS (
# MAGIC     SELECT NULL AS VENDOR_SK,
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
# MAGIC         NULL AS EFF_START_DT,
# MAGIC         NULL AS EFF_END_DT,
# MAGIC         'Y' AS ACTIVE_FLAG,
# MAGIC         NULL AS CREATED_BATCH_NO,
# MAGIC         NULL AS UPDATED_BATCH_NO,
# MAGIC         NULL AS CREATED_DT,
# MAGIC         NULL AS UPDATED_DT,
# MAGIC         NULL AS CREATED_BY,
# MAGIC         NULL AS UPDATED_BY,
# MAGIC         20 AS SOURCE_SYSTEM_CD,
# MAGIC         NULL AS UPSERT_FLAG
# MAGIC     FROM lh_sc_d365.vendtable AS vt -- Main vendor table
# MAGIC         -- Join to get the vendor name; the join condition is corrected in the comment
# MAGIC     LEFT JOIN lh_sc_d365.dirpartytable AS dpt ON vt.party = dpt.recid -- Join on the party ID to get vendor details
# MAGIC         -- Join to get vendor status information
# MAGIC     LEFT JOIN lh_sc_d365.metvendtable AS mvt ON vt.accountnum = mvt.accountnum
# MAGIC         AND mvt.dataareaid = vt.dataareaid -- Ensure data area matches
# MAGIC         -- Join to get legal entity attributes; vendlegalentityid is a key but may not be populated
# MAGIC     LEFT JOIN lh_sc_d365.metvendlegalentity AS mvle ON mvt.vendlegalentityid = mvle.vendlegalentityid
# MAGIC     -- Join to get the vendor's parent company information
# MAGIC     LEFT JOIN lh_sc_d365.metvendparentcompany AS mvpc ON mvle.vendparentcompany = mvpc.recid
# MAGIC     -- Join to get buyer group information; this may increase row count, check join conditions
# MAGIC     LEFT JOIN lh_sc_d365.metvendsitesettingssetup AS mvss ON vt.accountnum = mvss.assignedvendoraccount
# MAGIC         AND vt.dataareaid = mvss.dataareaid
# MAGIC     -- Join to get site and warehouse information to retrieve state and business pillar
# MAGIC     LEFT JOIN lh_sc_d365.inventsite AS isite ON mvss.assignedsite = isite.siteid
# MAGIC     LEFT JOIN lh_sc_d365.inventlocation AS iloc ON mvss.assignedwh = iloc.inventlocationid
# MAGIC         AND iloc.inventlocationtype = '0' -- Ensure the location type is '0'
# MAGIC     LEFT JOIN lh_sc_d365.met_industrykeysetup AS miks ON iloc.metwhsubentity = miks.met_industrykey -- Join to get industry key setup
# MAGIC         -- Join to get the primary warehouse address
# MAGIC     LEFT JOIN lh_sc_d365.inventlocationlogisticslocation AS illl ON iloc.recid = illl.inventlocation
# MAGIC         AND illl.isprimary = '1' -- Ensure it's the primary address
# MAGIC     LEFT JOIN lh_sc_d365.logisticslocation AS ll ON illl.location = ll.recid
# MAGIC         AND ll.ispostaladdress = '1' -- Ensure it's a postal address
# MAGIC     LEFT JOIN lh_sc_d365.logisticspostaladdress AS lpa ON ll.recid = lpa.location -- Join to get the postal address details
# MAGIC         -- Join to get tax registration information
# MAGIC     LEFT JOIN lh_sc_d365.dirpartylocation dpl ON vt.party = dpl.party
# MAGIC        -- AND dpl.isprimary = 1 -- Ensure it's the primary location
# MAGIC     LEFT JOIN lh_sc_d365.taxregistration tr ON dpl.recid = tr.dirpartylocation
# MAGIC     LEFT JOIN lh_sc_d365.taxregistrationtypeapplicabilityrule trta ON tr.taxregistrationtypeapplicabilityrule = trta.recid
# MAGIC     LEFT JOIN lh_sc_d365.taxregistrationtype trt ON trta.taxregistrationtype = trt.recid
# MAGIC         AND trt.taxregstrationtype = 'CDS' -- Filter for CDS registration type
# MAGIC     LEFT JOIN lh_sc_d365.vendgroup AS vgrp ON vt.vendgroup = vgrp.vendgroup
# MAGIC         AND vt.dataareaid = vgrp.dataareaid
# MAGIC     LEFT JOIN lh_sc_d365.metclaimsetup AS mcs ON vt.accountnum = mcs.supplier
# MAGIC     LEFT JOIN lh_sc_d365.dirpartylocationrole dplr ON dpl.recid = dplr.partylocation
# MAGIC     LEFT JOIN (                                             -- Broker Phone
# MAGIC         SELECT locator,
# MAGIC             electronicaddressroles,
# MAGIC             location,
# MAGIC             ROW_NUMBER() OVER (partition by location ORDER BY modifieddatetime desc) as rn
# MAGIC         FROM lh_sc_d365.logisticselectronicaddress
# MAGIC         WHERE type = 1
# MAGIC             AND electronicaddressroles = 'Broker'
# MAGIC         ) broker_phone ON dpl.location = broker_phone.location
# MAGIC         AND broker_phone.rn = 1
# MAGIC     LEFT JOIN (                                            -- Broker Fax        
# MAGIC         SELECT locator,
# MAGIC             electronicaddressroles,
# MAGIC             location,
# MAGIC             ROW_NUMBER() OVER (partition by location ORDER BY modifieddatetime desc) as rn
# MAGIC         FROM lh_sc_d365.logisticselectronicaddress
# MAGIC         WHERE type = 5
# MAGIC             AND electronicaddressroles = 'Broker'
# MAGIC         ) broker_fax ON dpl.location = broker_fax.location
# MAGIC         AND broker_fax.rn = 1
# MAGIC     LEFT JOIN (                                   -- Warehouse Email Address    
# MAGIC         SELECT locator,
# MAGIC             electronicaddressroles,
# MAGIC             location,
# MAGIC             ROW_NUMBER() OVER (partition by location ORDER BY modifieddatetime desc) as rn
# MAGIC         FROM lh_sc_d365.logisticselectronicaddress
# MAGIC         WHERE type = 2
# MAGIC             AND electronicaddressroles = 'Supply Chain'
# MAGIC         ) wh_email ON dpl.location = wh_email.location
# MAGIC         AND wh_email.rn = 1
# MAGIC     LEFT JOIN (                              -- Remit Advise Method
# MAGIC         SELECT type,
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
# MAGIC         AND dpl.ispostaladdress =0
# MAGIC     ),
# MAGIC CTE_HANA
# MAGIC AS (
# MAGIC     SELECT SUPPLIER_SK AS VENDOR_SK,
# MAGIC         NULL AS DATAAREA_ID, -- Placeholder for DataAreaId, not used in HANA
# MAGIC         SUPPLIER_CD,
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
# MAGIC         BUS_PILLAR_CD,
# MAGIC         BUS_PILLAR_NM,
# MAGIC         PILLAR_STATE_CD,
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
# MAGIC         NULL AS ASSIGNED_SITE,
# MAGIC         NULL AS ASSIGNED_WH,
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
# MAGIC         UPSERT_FLAG
# MAGIC     FROM lh_cdm_stg.HANA_DIM_SUPPLIER
# MAGIC     ),
# MAGIC CTE_FINAL
# MAGIC AS (
# MAGIC     -- Get new records from D365
# MAGIC     SELECT ROW_NUMBER() OVER ( ORDER BY (SELECT NULL)) + (SELECT NewMaxId FROM new_max_id) AS VENDOR_SK,
# MAGIC         d.DATAAREA_ID,
# MAGIC         d.SUPPLIER_CD,
# MAGIC         d.SUPPLIER_NM,
# MAGIC         d.SUPP_STAT_CD,
# MAGIC         d.INTERNAL_SUPP_IND,
# MAGIC         d.CONTR_WH_SUPP_IND,
# MAGIC         d.AAW_SUPP_IND,
# MAGIC         d.MAIN_ADDRESS_LINE_1_TXT,
# MAGIC         d.MAIN_ADDRESS_SUBURB_TXT,
# MAGIC         d.MAIN_ADDRESS_POST_CODE_TXT,
# MAGIC         d.ORD_PHONE_NUM,
# MAGIC         d.FAX_NUM,
# MAGIC         d.ALTERNATE_ADDRESS_LINE_1_TXT,
# MAGIC         d.ALTERNATE_ADDRESS_SUBURB_TXT,
# MAGIC         d.ALTERNATE_ADDRESS_POST_CD_TXT,
# MAGIC         d.PARENT_COMP_NM,
# MAGIC         d.WS_IND,
# MAGIC         d.RET_IND,
# MAGIC         d.SUPP_GRADE_NM,
# MAGIC         d.SUPP_TYPE_NM,
# MAGIC         d.DS_METH_NM,
# MAGIC         d.DELETE_DT,
# MAGIC         d.SA_CD,
# MAGIC         d.SA_NM,
# MAGIC         d.SA_MAIN_ADDRESS_LINE_1_TXT,
# MAGIC         d.SA_MAIN_ADDRESS_SUBURB_TXT,
# MAGIC         d.SA_MAIN_ADDRESS_POST_CODE_TXT,
# MAGIC         d.SA_SUPP_STAT_CD,
# MAGIC         d.SA_AUTO_MKT_IND,
# MAGIC         d.SA_FAX_NUM,
# MAGIC         d.SA_ABN_NUM,
# MAGIC         d.SA_TFR_BRCH_NUM,
# MAGIC         d.SA_ACCT_PHONE_NUM,
# MAGIC         d.SA_CREATE_DT,
# MAGIC         d.SA_DELETE_DT,
# MAGIC         d.MAIN_ADDRESS_LINE_2_TXT,
# MAGIC         d.MAIN_ADDRESS_STATE_TXT,
# MAGIC         d.MAIN_ADDRESS_COUNTRY_TXT,
# MAGIC         d.ALTERNATE_ADDRESS_LINE_2_TXT,
# MAGIC         d.ALTERNATE_ADDRESS_COUNTRY_TXT,
# MAGIC         d.ALTERNATE_ADDRESS_STATE_TXT,
# MAGIC         d.SA_MAIN_ADDRESS_LINE_2_TXT,
# MAGIC         d.SA_MAIN_ADDRESS_COUNTRY_TXT,
# MAGIC         d.SA_MAIN_ADDRESS_STATE_TXT,
# MAGIC         d.SUPPLIER_STATUS_EFFECTIVE_DT,
# MAGIC         d.SUPPLIER_CONVERSION_CD,
# MAGIC         d.MEGA_SUPPLIER_CD,
# MAGIC         d.SUPER_SUPPLIER_CD,
# MAGIC         d.DATA_SUPPLIED_COMPETITOR_IND,
# MAGIC         d.DATA_SUPPLIED_OWN_IND,
# MAGIC         d.SUPER_VENDOR_CD,
# MAGIC         d.SUPER_VENDOR_NM,
# MAGIC         d.MN_COMP_CD,
# MAGIC         d.MN_COMP_NM,
# MAGIC         d.COUNTRY_CD,
# MAGIC         d.COUNTRY_NM,
# MAGIC         d.COUNTRY_FORMAL_NM,
# MAGIC         d.COMP_CD,
# MAGIC         d.COMP_NM,
# MAGIC         d.BUS_PILLAR_CD,
# MAGIC         d.BUS_PILLAR_NM,
# MAGIC         d.PILLAR_STATE_CD,
# MAGIC         d.PILLAR_STATE_NM,
# MAGIC         d.PILLAR_STATE_NUM,
# MAGIC         d.EDI_CD,
# MAGIC         d.EDI_OPTN_IND,
# MAGIC         d.OUTBND_PO_IND,
# MAGIC         d.PO_FUNC_ACK_IND,
# MAGIC         d.INBND_PO_ACK_IND,
# MAGIC         d.ADV_SHP_IND,
# MAGIC         d.INBND_INV_IND,
# MAGIC         d.ETRADE_IND,
# MAGIC         d.EXPR_RCPT_IND,
# MAGIC         d.ROYAL_SUPP_IND,
# MAGIC         d.CDS_SUP_REG_NUM,
# MAGIC         d.BUYER_NUM,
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
# MAGIC     WHERE h.SUPPLIER_CD IS NULL
# MAGIC         AND d.BUS_PILLAR_CD IS NOT NULL
# MAGIC     --
# MAGIC     UNION
# MAGIC     -- Get records that exist in both D365 and HANA and enrich with D365 data
# MAGIC     SELECT VENDOR_SK,
# MAGIC         DATAAREA_ID,
# MAGIC         SUPPLIER_CD,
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
# MAGIC         BUS_PILLAR_CD,
# MAGIC         BUS_PILLAR_NM,
# MAGIC         PILLAR_STATE_CD,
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
# MAGIC         PAYMENT_DAYS,
# MAGIC         VEND_ACCOUNT_GRP_CODE,
# MAGIC         PURCH_POOL_ID,
# MAGIC         TAX_GROUP,
# MAGIC         IS_TAX_EXEMPT,
# MAGIC         CHANGE_REQUEST_ENABLED,
# MAGIC         ABN,
# MAGIC         CREDIT_MAX,
# MAGIC         CURRENCY,
# MAGIC         DELIVERY_TERM,
# MAGIC         HOLD_STATUS,
# MAGIC         DEFAULT_PO_INVENT_LOCATION,
# MAGIC         DEFAULT_PO_INVENT_SITE_ID,
# MAGIC         PAYMENT_DAY_ID,
# MAGIC         PAYMENT_METHOD,
# MAGIC         IS_SMALL_BUSINESS,
# MAGIC         VEND_GROUP_NAME,
# MAGIC         VEND_STATE_NATIONAL,
# MAGIC         VEND_DELETE_STATUS_CHANGE_DT,
# MAGIC         VEND_DISTRIBUTION_METHOD,
# MAGIC         METPAY_FINANCE_TIER,
# MAGIC         COMPLIANCE_PGM,
# MAGIC         PROM_CLAIM_TYPE,
# MAGIC         CREDIT_PAYM_TERM_ID,
# MAGIC         VEND_PRIVATE_LABEL,
# MAGIC         PO_SUB_MODE,
# MAGIC         DEFAULT_BACKORDER_SETTING,
# MAGIC         DEFAULT_ITEM_COVER_LEAD_TIME,
# MAGIC         DEFAULT_ITEM_COVER_WH,
# MAGIC         PO_EMAIL_ADDRESSES,
# MAGIC         DEFAULT_PLANNED_ORDER_TYPE,
# MAGIC         ASN_REJECT_EMAIL,
# MAGIC         ASN_SETTING,
# MAGIC         E_INVOICE_REJECT_EMAIL,
# MAGIC         E_INVOICE_SETTING,
# MAGIC         E_TRADE_SETTING,
# MAGIC         EXPRESS_RECEIPT_SETTING,
# MAGIC         FA_SETTING,
# MAGIC         PO_A_SETTING,
# MAGIC         PO_CHNG_SUB_MODE,
# MAGIC         ASSIGNED_SITE,
# MAGIC         ASSIGNED_WH,
# MAGIC         VEND_PARENT_COMPANY_ID,
# MAGIC         VEND_LEGAL_ENTITY_NAME,
# MAGIC         VEND_LEGAL_ENTITY_ABN,
# MAGIC         VEND_LEGAL_ENTITY_ACN,
# MAGIC         VEND_LEGAL_ENTITY_TYPE,
# MAGIC         VEND_PARENT_COMPANY,
# MAGIC         VEND_LEGAL_ENTITY_ID,
# MAGIC         ORDERER_NAME,
# MAGIC         KPF_NETTING_ACTIVE,
# MAGIC         KNOWN_AS,
# MAGIC         NAME_ALIAS,
# MAGIC         CASE_DEAL_ADMIN_FEE,
# MAGIC         REMIT_TO_COUNTRY,
# MAGIC         REMIT_TO_SUBURB,
# MAGIC         REMIT_TO_STATE,
# MAGIC         REMIT_TO_POSTCODE,
# MAGIC         REMIT_TO_STREET,
# MAGIC         BROKER_FAX,
# MAGIC         BROKER_PHONE,
# MAGIC         REMIT_ADVISE_METHOD,
# MAGIC         WAREHOUSE_EMAIL_ADDRESS,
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
# MAGIC         UPSERT_FLAG
# MAGIC     FROM (
# MAGIC         SELECT h1.VENDOR_SK AS VENDOR_SK,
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
# MAGIC         COALESCE(d1.EFF_START_DT,h1.EFF_START_DT) AS EFF_START_DT,
# MAGIC         COALESCE(d1.EFF_END_DT, h1.EFF_END_DT) AS EFF_END_DT,
# MAGIC         COALESCE(d1.ACTIVE_FLAG, h1.ACTIVE_FLAG) AS ACTIVE_FLAG,
# MAGIC         COALESCE(d1.CREATED_BATCH_NO, h1.CREATED_BATCH_NO) AS CREATED_BATCH_NO,
# MAGIC         COALESCE(d1.UPDATED_BATCH_NO, h1.UPDATED_BATCH_NO) AS UPDATED_BATCH_NO,
# MAGIC         h1.CREATED_DT AS CREATED_DT,
# MAGIC         CURRENT_TIMESTAMP AS UPDATED_DT,
# MAGIC         h1.CREATED_BY AS CREATED_BY,
# MAGIC         h1.UPDATED_BY AS UPDATED_BY,
# MAGIC         h1.SOURCE_SYSTEM_CD AS SOURCE_SYSTEM_CD,
# MAGIC         h1.UPSERT_FLAG AS UPSERT_FLAG,
# MAGIC         ROW_NUMBER() OVER (
# MAGIC                 PARTITION BY d1.SUPPLIER_CD, d1.BUS_PILLAR_CD, d1.PILLAR_STATE_CD ORDER BY d1.ASSIGNED_WH        -- Added to align the granularity of records as the grabularity in D365 is two level below HANA.
# MAGIC                 ) AS rn
# MAGIC     FROM CTE_D365 d1
# MAGIC     INNER JOIN (
# MAGIC         SELECT * 
# MAGIC         FROM CTE_HANA
# MAGIC         WHERE ACTIVE_FLAG = 'Y'
# MAGIC         ) h1 ON d1.SUPPLIER_CD = h1.SUPPLIER_CD
# MAGIC         AND d1.BUS_PILLAR_CD = h1.BUS_PILLAR_CD
# MAGIC         AND d1.PILLAR_STATE_CD = h1.PILLAR_STATE_CD
# MAGIC         )
# MAGIC         WHERE rn = 1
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
# MAGIC     FROM CTE_D365 d
# MAGIC     RIGHT JOIN (
# MAGIC         SELECT *
# MAGIC         FROM CTE_HANA
# MAGIC         WHERE ACTIVE_FLAG = 'N'
# MAGIC         ) h2 ON h2.SUPPLIER_CD = d.SUPPLIER_CD
# MAGIC         AND d.PILLAR_STATE_CD = h2.PILLAR_STATE_CD
# MAGIC         AND d.BUS_PILLAR_CD = h2.BUS_PILLAR_CD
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
# MAGIC     )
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
# MAGIC     UPSERT_FLAG AS upsert_flag,
# MAGIC     SHA2(CONCAT_WS('||',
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
# MAGIC         BUS_PILLAR_CD,
# MAGIC         BUS_PILLAR_NM,
# MAGIC         PILLAR_STATE_CD,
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
# MAGIC         PAYMENT_DAYS,
# MAGIC         VEND_ACCOUNT_GRP_CODE,
# MAGIC         PURCH_POOL_ID,
# MAGIC         TAX_GROUP,
# MAGIC         IS_TAX_EXEMPT,
# MAGIC         CHANGE_REQUEST_ENABLED,
# MAGIC         ABN,
# MAGIC         CREDIT_MAX,
# MAGIC         CURRENCY,
# MAGIC         DELIVERY_TERM,
# MAGIC         HOLD_STATUS,
# MAGIC         DEFAULT_PO_INVENT_LOCATION,
# MAGIC         DEFAULT_PO_INVENT_SITE_ID,
# MAGIC         PAYMENT_DAY_ID,
# MAGIC         PAYMENT_METHOD,
# MAGIC         IS_SMALL_BUSINESS,
# MAGIC         VEND_GROUP_NAME,
# MAGIC         VEND_STATE_NATIONAL,
# MAGIC         VEND_DELETE_STATUS_CHANGE_DT,
# MAGIC         VEND_DISTRIBUTION_METHOD,
# MAGIC         METPAY_FINANCE_TIER,
# MAGIC         COMPLIANCE_PGM,
# MAGIC         PROM_CLAIM_TYPE,
# MAGIC         CREDIT_PAYM_TERM_ID,
# MAGIC         VEND_PRIVATE_LABEL,
# MAGIC         PO_SUB_MODE,
# MAGIC         DEFAULT_BACKORDER_SETTING,
# MAGIC         DEFAULT_ITEM_COVER_LEAD_TIME,
# MAGIC         DEFAULT_ITEM_COVER_WH,
# MAGIC         PO_EMAIL_ADDRESSES,
# MAGIC         DEFAULT_PLANNED_ORDER_TYPE,
# MAGIC         ASN_REJECT_EMAIL,
# MAGIC         ASN_SETTING,
# MAGIC         E_INVOICE_REJECT_EMAIL,
# MAGIC         E_INVOICE_SETTING,
# MAGIC         E_TRADE_SETTING,
# MAGIC         EXPRESS_RECEIPT_SETTING,
# MAGIC         FA_SETTING,
# MAGIC         PO_A_SETTING,
# MAGIC         PO_CHNG_SUB_MODE,
# MAGIC         ASSIGNED_SITE,
# MAGIC         ASSIGNED_WH,
# MAGIC         VEND_PARENT_COMPANY_ID,
# MAGIC         VEND_LEGAL_ENTITY_NAME,
# MAGIC         VEND_LEGAL_ENTITY_ABN,
# MAGIC         VEND_LEGAL_ENTITY_ACN,
# MAGIC         VEND_LEGAL_ENTITY_TYPE,
# MAGIC         VEND_PARENT_COMPANY,
# MAGIC         VEND_LEGAL_ENTITY_ID,
# MAGIC         ORDERER_NAME,
# MAGIC         KPF_NETTING_ACTIVE,
# MAGIC         KNOWN_AS,
# MAGIC         NAME_ALIAS,
# MAGIC         CASE_DEAL_ADMIN_FEE,
# MAGIC         REMIT_TO_COUNTRY,
# MAGIC         REMIT_TO_SUBURB,
# MAGIC         REMIT_TO_STATE,
# MAGIC         REMIT_TO_POSTCODE,
# MAGIC         REMIT_TO_STREET,
# MAGIC         BROKER_FAX,
# MAGIC         BROKER_PHONE,
# MAGIC         REMIT_ADVISE_METHOD,
# MAGIC         WAREHOUSE_EMAIL_ADDRESS
# MAGIC     ), 256) AS vendor_hash_key,
# MAGIC     SHA2(CONCAT_WS('||',
# MAGIC         DATAAREA_ID,
# MAGIC         SOURCE_SYSTEM_CD,
# MAGIC         EFF_START_DT,
# MAGIC         EFF_END_DT
# MAGIC     ), 256) AS change_hash_key,
# MAGIC     ROW_NUMBER() OVER (
# MAGIC             PARTITION BY supplier_cd, pillar_state_cd, bus_pillar_cd, assigned_wh ,dataarea_id, active_flag -- To get latest record for each active_flag
# MAGIC             ORDER BY updated_dt DESC
# MAGIC         ) AS rn 
# MAGIC FROM CTE_FINAL

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC     -- back compat for old kwarg name
# MAGIC   merge into lh_cdm_cmn.dim_vendor_base as DBT_INTERNAL_DEST
# MAGIC       using dim_vendor_base__dbt_tmp as DBT_INTERNAL_SOURCE
# MAGIC       on 
# MAGIC                   DBT_INTERNAL_SOURCE.supplier_cd = DBT_INTERNAL_DEST.supplier_cd
# MAGIC                and 
# MAGIC                   DBT_INTERNAL_SOURCE.bus_pillar_cd = DBT_INTERNAL_DEST.bus_pillar_cd
# MAGIC                and 
# MAGIC                   DBT_INTERNAL_SOURCE.pillar_state_cd = DBT_INTERNAL_DEST.pillar_state_cd
# MAGIC                and 
# MAGIC                   DBT_INTERNAL_SOURCE.vendor_hash_key = DBT_INTERNAL_DEST.vendor_hash_key
# MAGIC                and 
# MAGIC                   DBT_INTERNAL_SOURCE.change_hash_key = DBT_INTERNAL_DEST.change_hash_key
# MAGIC       when matched then update set
# MAGIC          * 
# MAGIC       when not matched then insert *

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }
