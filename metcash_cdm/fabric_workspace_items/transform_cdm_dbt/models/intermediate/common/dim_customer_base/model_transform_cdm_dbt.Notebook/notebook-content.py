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
        SET spark.sql.legacy.parquet.datetimeRebaseModeInWrite = LEGACY'''

for s in sql.split(';\n'):
    spark.sql(s)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


sql = '''
        SET spark.sql.legacy.parquet.datetimeRebaseModeInRead = LEGACY'''

for s in sql.split(';\n'):
    spark.sql(s)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


sql = '''
        create or replace table lh_cdm_int.dim_customer_base
      as
with CTE_DELIVERY AS
(
SELECT 
    party,
    street,
    countryregionid,
    city,
    state,
    zipcode
FROM
        (SELECT ROW_NUMBER() Over(PARTITION BY dlvpartyLocation.party order by dlvpartyLocation.party) as rn,
        dlvpartyLocation.party  as party ,
		dlvlogisticsPostalAddress.street as street,
		dlvlogisticsPostalAddress.countryregionid as countryregionid,
		dlvlogisticsPostalAddress.city as city,
		dlvlogisticsPostalAddress.state as state,
		dlvlogisticsPostalAddress.zipcode as zipcode
FROM lh_sc_d365.logisticspostaladdress as dlvlogisticsPostalAddress 
        LEFT JOIN lh_sc_d365.logisticslocation as dlvlocation 
            ON dlvlocation.recid    = dlvlogisticsPostalAddress.location
        JOIN lh_sc_d365.dirpartylocation as dlvpartyLocation 
            ON  dlvpartyLocation.location  = dlvlocation.recid 
        LEFT JOIN lh_sc_d365.dirpartylocationrole as dlvpartyLocationRole 
            ON   dlvpartyLocationRole.partylocation   = dlvpartyLocation.recid and
                dlvpartyLocationRole.locationrole    = dlvpartyLocation.recid
        LEFT JOIN
        (SELECT dplrd.*,llrd.name as llrd_name,llrd.type as llrd_type from lh_sc_d365.dirpartylocationrole  dplrd
            INNER JOIN lh_sc_d365.logisticslocationrole llrd  
            ON llrd.recid=dplrd.locationrole
            AND llrd.type = 2 ) dplrdi
        ON dplrdi.partylocation=dlvpartyLocation.recid  
WHERE  
    dlvlogisticsPostalAddress.validfrom <= (CURRENT_TIMESTAMP())
    AND dlvlogisticsPostalAddress.validto >= (CURRENT_TIMESTAMP())
    AND llrd_type = 2
    ) D
    WHERE rn=1
),
CTE_INVOICE AS
(
SELECT 
    party,
    street,
    countryregionid,
    city,
    state,
    zipcode
FROM
        (SELECT ROW_NUMBER() Over(PARTITION BY invpartyLocation.party order by invpartyLocation.party) as rn,
        invpartyLocation.party  as party ,
		invlogisticsPostalAddress.street as street,
		invlogisticsPostalAddress.countryregionid as countryregionid,
		invlogisticsPostalAddress.city as city,
		invlogisticsPostalAddress.state as state,
		invlogisticsPostalAddress.zipcode as zipcode
FROM lh_sc_d365.logisticspostaladdress as invlogisticsPostalAddress 
        LEFT JOIN lh_sc_d365.logisticslocation as invlocation 
            ON invlocation.recid    = invlogisticsPostalAddress.location
        JOIN lh_sc_d365.dirpartylocation as invpartyLocation 
            ON  invpartyLocation.location  = invlocation.recid 
        LEFT JOIN lh_sc_d365.dirpartylocationrole as invpartyLocationRole 
            ON   invpartyLocationRole.partylocation   = invpartyLocation.recid and
                invpartyLocationRole.locationrole    = invpartyLocation.recid
        LEFT JOIN
        (SELECT dplrii.*,llri.name as llri_name,llri.type as llri_type from lh_sc_d365.dirpartylocationrole  dplrii
            INNER JOIN lh_sc_d365.logisticslocationrole llri  
            ON llri.recid=dplrii.locationrole
            AND llri.type = 1 ) dplri
        ON dplri.partylocation=invpartyLocation.recid  
WHERE  
    invlogisticsPostalAddress.validfrom <= (CURRENT_TIMESTAMP())
    AND invlogisticsPostalAddress.validto >= (CURRENT_TIMESTAMP())
    AND llri_type =1
    ) D
    WHERE rn=1
),
CTE_BUSINESS AS
(
SELECT 
    party,
    street,
    countryregionid,
    city,
    state,
    zipcode,
    address
FROM
        (SELECT ROW_NUMBER() Over(PARTITION BY buspartyLocation.party order by buspartyLocation.party) as rn,
        buspartyLocation.party  as party ,
		buslogisticsPostalAddress.street as street,
		buslogisticsPostalAddress.countryregionid as countryregionid,
		buslogisticsPostalAddress.city as city,
		buslogisticsPostalAddress.state as state,
		buslogisticsPostalAddress.zipcode as zipcode,
        buslogisticsPostalAddress.address as address
FROM lh_sc_d365.logisticspostaladdress as buslogisticsPostalAddress 
        LEFT JOIN lh_sc_d365.logisticslocation as buslocation 
            ON buslocation.recid    = buslogisticsPostalAddress.location
        JOIN lh_sc_d365.dirpartylocation as buspartyLocation 
            ON  buspartyLocation.location  = buslocation.recid
            AND isprimary=1
        LEFT JOIN lh_sc_d365.dirpartylocationrole as buspartyLocationRole 
            ON   buspartyLocationRole.partylocation   = buspartyLocation.recid and
                buspartyLocationRole.locationrole    = buspartyLocation.recid
        LEFT JOIN
        (SELECT dplrb.*,llrb.name as llrb_name,llrb.type as llrb_type from lh_sc_d365.dirpartylocationrole  dplrb
            INNER JOIN lh_sc_d365.logisticslocationrole llrb 
            ON llrb.recid=dplrb.locationrole
            AND llrb.type = 9 ) dplrbi
        ON dplrbi.partylocation=buspartyLocation.recid  
WHERE  
    buslogisticsPostalAddress.validfrom <= (CURRENT_TIMESTAMP())
    AND buslogisticsPostalAddress.validto >= (CURRENT_TIMESTAMP())
    AND llrb_type =9
    ) D
    WHERE rn=1
),
CTE_D365 AS 
(
SELECT --count(*)
NULL AS CUSTOMER_SK,
NULL AS STORE_SK,
ct.dataareaid AS DATAAREA_ID,
ct.accountnum AS CUSTOMER_CD,
NULL AS MN_COMP_CD,
NULL AS MN_COMP_NM,
cd.countryregionid AS COUNTRY_CD,
NULL AS COUNTRY_NM,
NULL AS MNC_COMP_NM,
NULL AS COMP_CD,
dpt.name AS COMP_NM,
miks.met_businesspillar AS BUS_PILLAR_CD, 
NULL AS BUS_PILLAR_NM,
cd.state AS PILLAR_STATE_CD,
las.metstateprefixstr AS PILLAR_STATE_NUM,
las.name AS PILLAR_STATE_NM,
NULL AS SUPP_DIVISION_CD,
NULL AS SUPP_DIVISION_NM,
dpt.name AS CUSTOMER_NM,
leap.locator AS CUSTOMER_PHONE_NUM,
leaf.locator AS CUSTOMER_FAX_NUM,
NULL AS CUSTOMER_TYP,
NULL AS TRADE_STAT_CD,
CASE ct.blocked WHEN '0' THEN 'N' ELSE 'Y' END AS NO_ORD_IND,
ct.metcustopergroupid AS BAN_GRP_CD,
NULL AS BAN_GRP_ABBR_NM,
mcog.description AS BAN_GRP_NM,
NULL AS BAN_GRP_COVER_NM,
NULL AS BAN_GRP_TYP_NM,
NULL AS OWNER_CD,
NULL AS OWNER_NM,
NULL AS OWNER_STRUC_NM,
NULL AS MANAGER_CD,
NULL AS MANAGER_NM,
NULL AS MGR_STRUC_NM,
NULL AS ALT_BAN_GRP_CD,
NULL AS ALT_BAN_GRP_NM,
NULL AS SUPP_BRCH_NUM,
NULL AS GRO_SUPP_BRCH_NUM,
NULL AS PER_SUPP_BRCH_NUM,
NULL AS GM_SUPP_BRCH_NUM,
mct.salesrepcode AS SALES_REPRESENTATIVE_CD,
mct.salesrepname AS SALES_REPRESENTATIVE_NM,
NULL AS LION_NATH_REP_IND,
NULL AS DEBTOR_CD,
NULL AS WS_PRICE_CD,
NULL AS RET_PRICE_CD,
NULL AS ALT_WS_PRICE_CD,
NULL AS MNM_PRICE_CD,
NULL AS PREV_MNM_PRICE_CD,
NULL AS HOTEL_ASSOC_IND,
mct.bondnumber AS BOND_NUM,
NULL AS TAX_EXEMPT_IND,
NULL AS DIR_ALLOW_IND,
NULL AS BONUS_SCHEME_IND,
NULL AS GST_EXEMPT_IND,
NULL AS SVC_CUSTOMER_IND,
ct.createddatetime AS CREATE_DT,
ct.vatnum AS ABN_NUM,
NULL AS HS_ITEM_TYP,
NULL AS HS_PROMO_GRP_CD,
NULL AS HS_COMMENTS_TEXT,
NULL AS HS_PRICE_FREQ_CD,
NULL AS HS_SUB_GRP_IND,
NULL AS HS_VERSION_IND,
NULL AS HS_INV_IND,
NULL AS HS_ORD_IND,
NULL AS HS_1ST_CONNECT_DT,
NULL AS HS_WS_CD,
NULL AS HS_SW_NM,
COALESCE(mcl_l.licencenumber,NULL) AS LIQ_LIC_NUM,
NULL AS DEBTOR_OWNER_NM,
COALESCE(mcl_l.licencecategory,NULL) AS LIQ_LIC_TYPE_CD,
CASE WHEN mcl_l.licencecategory = 0 THEN 'Blank' 
     WHEN mcl_l.licencecategory = 1 THEN 'Retail' 
     WHEN mcl_l.licencecategory = 2 THEN 'Supplier/Wholesale' 
     WHEN mcl_l.licencecategory = 3 THEN 'Booth/Permit' 
     WHEN mcl_l.licencecategory = 4 THEN 'Exempt' 
     WHEN mcl_l.licencecategory = 5 THEN 'Diplomatic' 
     WHEN mcl_l.licencecategory = 6 THEN 'Government' 
     WHEN mcl_l.licencecategory = 7 THEN 'Export' 
     WHEN mcl_l.licencecategory = 8 THEN 'Internal/Staff' 
     WHEN mcl_l.licencecategory = 9 THEN 'Unlicenced' 
     ELSE NULL END AS LIQ_LIC_TYPE_NM,
NULL AS MEGA_CHANNEL_CD,
NULL AS MEGA_CHANNEL_NM,
mct.retailerchannelid AS CHANNEL_CD,
sbrcg.description AS CHANNEL_NM,
NULL AS SUB_CHANNEL_CD,
NULL AS SUB_CHANNEL_NM,
NULL AS BOTTLESHP_TGT_MKT,
NULL AS RESTR_FOOD_STYLE,
NULL AS RESTR_MKT_SEG_NM,
NULL AS CUSTOMER_OWNER_NM,
NULL AS USER_LOCY_TYP,
cd.street AS MAIN_ADDRESS_LINE_1_TXT,
NULL AS MAIN_ADDRESS_LINE_2_TXT,
cd.city AS MAIN_ADDRESS_SUBURB_TXT,
cd.zipcode AS MAIN_ADDRESS_POST_CODE_TXT,
cd.state AS MAIN_ADDRESS_STATE_TXT,
cd.countryregionid AS MAIN_ADDRESS_COUNTRY_TXT,
NULL AS TRADING_STATUS_EFF_DT,
NULL AS ORIGIN_COUNTRY_CD,
NULL AS ORIGINAL_CUSTOMER_CD,
NULL AS MASTER_CUSTOMER_CD,
NULL AS MEGA_BANNER_GROUP_CD,
NULL AS MEGA_BANNER_GROUP_NM,
CASE WHEN ertv.name = 'Customer Super Group' THEN ertv.textvalue ELSE NULL END AS SUPER_BANNER_GROUP_CD,
CASE WHEN ertv.name = 'Customer Super Group' THEN ertv.textvalue ELSE NULL END AS SUPER_BANNER_GROUP_NM,
NULL AS CURRENT_BANNER_GROUP_CD,
NULL AS CURRENT_BANNER_GROUP_NM,
NULL AS REPRESENTATIVE_STATUS_CD,
NULL AS REPRESENTATIVE_STATUS_EFF_DT,
NULL AS OUTLET_CD,
NULL AS SALES_MANAGER_CD,
NULL AS CUSTOMER_REPRESENTATIVE_CD,
NULL AS BANNER_GROUP_STATUS_CD,
NULL AS BANNER_GROUP_STATUS_EFF_DT,
NULL AS LOCAL_HOST_LOCATION_NM,
NULL AS SALES_REPRESENTATIVE_TYP,
NULL AS SALES_REPRESENTATIVE_LOOKUP_CD,
cin.street AS BILL_TO_ADDRESS_LINE_1_TXT,
NULL AS BILL_TO_ADDRESS_LINE_2_TXT,
cin.city AS BILL_TO_ADDRESS_SUBURB_TXT,
cin.state AS BILL_TO_ADDRESS_STATE_TXT,
cin.zipcode AS BILL_TO_ADDRESS_POST_CODE_TXT,
NULL AS VILLAGE_CD,
NULL AS VILLAGE_DSC,
NULL AS BUSINESS_OWNERSHIP_CD,
NULL AS BUSINESS_OWNERSHIP_DSC,
mct.storeid AS ERP_STORE_NUM,
mst.storename AS ERP_STORE_DSC,
NULL AS STORE_SMTRS,
NULL AS BUSINESS_TYPE_CD,
NULL AS BUSINESS_TYPE_DSC,
NULL AS CUSTOMER_CLASS_CD,
NULL AS CUSTOMER_CLASS_DSC,
NULL AS BARON_CD,
ct.paymtermid AS TERM_CD,
pt.description AS TERM_DESC,
ct.companychainid AS MSO_CD,
sbrcg.description AS MSO_DESC,
mst.custfirstorderdate AS FIRST_ORD_DT,
NULL AS LAST_ORD_DT,
NULL AS TRADE_MODEL_FLAG,
CASE ct.custgroup WHEN 'MT11' THEN 'Y' ELSE 'N' END AS INTERNAL_FLAG,
NULL AS CUSTOMER_INT_BRANCH,
-- Additional D365 fields not in HANA
CASE WHEN mct.allowchargethrough = 0 THEN 'No' Else 'Yes' END AS APPROVED_DIRECT_SHIP,
ct.credmanaccountstatusid AS ACCOUNT_STATUS_ID,
cvei.externalitemid AS ALLOW_ITEM_MAP,
dpt.name AS AR_CONTACT_DETAILS_NAME,
CASE WHEN leae.electronicaddressroles LIKE '%Statement%' THEN leae.locator ELSE NULL END AS AR_CONTACT_DETAILS_EMAIL_ADDRESS,
CASE WHEN leap.electronicaddressroles LIKE '%Bill to%' THEN leap.locator ELSE NULL END AS PHONE,
ct.creditmax AS CREDIT_LIMIT,
mct.customertype AS CUSTOMER_TYPE,
ct.inventsiteid AS LOC,
CASE WHEN leap.electronicaddressroles LIKE '%Statement%' THEN leap.locator ELSE NULL END AS AR_CONTACT_DETAILS_PHONE,
CASE WHEN leap.electronicaddressroles LIKE '%Delivery%' THEN leap.locator ELSE NULL END AS SHIP_TO_DETAILS_PHONE_NUMBER,
CASE WHEN leaf.electronicaddressroles LIKE '%Delivery%' THEN leaf.locator ELSE NULL END AS SHIP_TO_DETAILS_FAX_NUMBER,
CASE WHEN leae.electronicaddressroles LIKE '%Delivery%' THEN leae.locator ELSE NULL END AS CUSTOMER_SERVICE_EMAIL,
mct.salesrepname AS SALES_REP_NAME,
CASE WHEN ertv.name = 'Store number' THEN ertv.textvalue ELSE NULL END AS STORE_NUMBER,
mct.excisenumber AS EXCISE_NUMBER,
tr.registrationnumber AS ACN,
cmcgi.value AS BANK_G_TEE_AMOUNT,
cmcgi.validto AS BANK_G_TEE_END_DATE,
cmcgi.validfrom AS BANK_G_TEE_START_DATE,
COALESCE(mcl_l.licenceexpirydate,NULL) AS LIQUOR_LIC_EXPIRY,
CASE WHEN leap.electronicaddressroles LIKE '%Business%' THEN leap.locator ELSE NULL END AS OWNERS_CONTACT_MOBILE_NUMBER,
CASE WHEN leap.electronicaddressroles LIKE '%Business%' THEN leap.locator ELSE NULL END AS OWNERS_CONTACT_PHONE_NUMBER,
CASE WHEN leae.electronicaddressroles LIKE '%Business%' THEN leae.locator ELSE NULL END AS OWNERS_DETAILS_EMAIL,
tr.registrationnumber AS TRUST_ABN,
COALESCE(mcl_t.licenceexpirydate,NULL) AS TOBACCO_LIC_EXPIRY,
ct.accountstatement AS STATEMENT_ID,
mct.tobaccopaymtermid AS TOBACCO_GRACE_DAYS,
mcl_l.industryidentifier AS LMAA_NUMBER, 
CASE WHEN ertv.name = 'Mail Brochure' THEN ertv.booleanvalue ELSE NULL END AS MAIL_BROCHURE_FLAG,
COALESCE(mcl_t.licencenumber,NULL) AS TOBACCO_LIC_NO,
CASE WHEN ertv.name = 'PSRP Type' THEN ertv.textvalue ELSE NULL END AS PSRP_TYPE,
CASE WHEN ertv.name = 'SRP compliance' THEN ertv.booleanvalue ELSE NULL END AS SRP_COMPLIANCE_STATUS,
ct.accountstatement AS ACCOUNT_STATEMENT,
ct.credmanstatusreasonid AS ACCOUNT_STATUS_REASON,
mct.amexbalance AS AMEX_BALANCE,
mct.amexchargeaccount AS AMEX_CHARGE_ACCOUNT,
cd.zipcode AS CONTACT_POSTCODE,
CASE WHEN ertv.name = 'Control Brands (PRR)' THEN ertv.booleanvalue ELSE NULL END AS CONTROL_BRANDS_PRR,
ct.credmancreditlimitdate AS CREDIT_LIMIT_CHANGE_DATE,
ct.credmangroupid AS CREDIT_MANAGEMENT_GROUP,
mct.csaccountnum AS CS_ACCOUNT_NUM,
ct.currency AS CURRENCY,
cg.custgroup AS CUSTGROUP,
CASE WHEN ertv.name = 'Customer Super Group' THEN ertv.textvalue ELSE NULL END AS CUSTOMER_SUPER_GROUP,
CASE WHEN da.name = 'department' THEN davsi.displayvalue ELSE NULL END AS DEPARTMENT,
CASE WHEN da.name = 'departmentvalue' THEN davsi.displayvalue ELSE NULL END AS DEPARTMENTVALUE,
hcmw.personnelnumber AS EMPLOYEE_RESPONSIBLE,
ct.taxgroup AS GST_GROUP,
mct.industrykey AS INDUSTRY_KEY,
cmcgi.metcashdeprcvdate AS INSURANCE_OR_GUARANTEE_CASH_DEPOSIT_RECEIVED,
cmcgi.metcashdepreldate AS INSURANCE_OR_GUARANTEE_CASH_DEPOSIT_RELEASED,
cmcgi.guaranteenumber AS INSURANCE_OR_GUARANTEE_IDENTIFICATION,
ct.invoiceaccount AS INVOICE_ACCOUNT,
ct.lineofbusinessid AS LINE_OF_BUSINESS,
mct.loanaccount AS LOAN_ACCOUNT,
mct.loanvaluenotdue AS LOAN_VALUE_NOT_DUE,
mct.loanvaluenotduedate AS LOAN_VALUE_NOT_DUE_DATE,
ct.paymmode AS METHOD_OF_PAYMENT,
mct.multipillar AS MULTI_PILLAR,
CASE WHEN da.name = 'pillarvalue' THEN davsi.displayvalue ELSE NULL END AS PILLARVALUE,
trt.taxregstrationtype AS REGISTRATION_TYPE,
ct.vendaccount AS REMITTANCE_VENDOR_ACCOUNT,
ct.segmentid AS SEGMENT,
CASE WHEN da.name = 'statevalue' THEN davsi.displayvalue ELSE NULL END AS STATE_VALUE,
ct.inventlocation AS WAREHOUSE,
ct.modifieddatetime AS MODIFIED_DATE_AND_TIME,
ct.modifiedby AS ERP_MODIFIED_BY,
mct.createdby AS ERP_CREATED_BY,
--CASE WHEN llr.name = 'Business' AND dpl.isprimary = '1' AND lpa.validto > CURRENT_TIMESTAMP() THEN lpa.address ELSE NULL END AS REGISTERED_ADDRESS,
COALESCE(cb.address,NULL) AS REGISTERED_ADDRESS,
mct.retailerchannelid AS RETAILER_CHANNEL_ID,
mrc.description AS RETAILER_CHANNEL_DESCRIPTION,
CASE WHEN ertv.name =  'Duty Free' THEN ertv.booleanvalue END AS DUTY_FREE_CUSTOMER_FLAG,
NULL AS EFF_START_DT,
NULL AS EFF_END_DT,
'Y' AS ACTIVE_FLAG,
NULL AS CREATED_BATCH_NO,
NULL AS UPDATED_BATCH_NO,
CURRENT_TIMESTAMP AS CREATED_DT,
CURRENT_TIMESTAMP AS UPDATED_DT,
'MANUAL' AS CREATED_BY,
'MANUAL' AS UPDATED_BY,
20 AS SOURCE_SYSTEM_CD
--'1' AS IS_CURRENT,
--CAST(ct.IsDelete AS INT) AS IS_DELETED 
FROM  lh_sc_d365.custtable ct--230590
    LEFT JOIN lh_sc_d365.metcusttable mct
        ON ct.accountnum = mct.accountnum
        AND ct.dataareaid = mct.dataareaid 
    LEFT JOIN lh_sc_d365.smmbusrelchaingroup sbrcg
        ON ct.companychainid = sbrcg.chainid
        AND ct.dataareaid = sbrcg.dataareaid
    LEFT JOIN lh_sc_d365.dirpartytable dpt 
        ON ct.party = dpt.recid
    LEFT JOIN  lh_sc_d365.metretailerchannel mrc 
        ON mct.retailerchannelid = mrc.retailerchannelid
        AND mct.dataareaid = mrc.dataareaid
    LEFT JOIN lh_sc_d365.logisticselectronicaddress leap
        ON dpt.primarycontactphone = leap.recid     --type=1
    LEFT JOIN lh_sc_d365.logisticselectronicaddress leaf 
        ON dpt.primarycontactfax = leaf.recid       --type=5
    LEFT JOIN lh_sc_d365.logisticselectronicaddress leae
        ON dpt.primarycontactemail = leae.recid     --type=2
    LEFT JOIN lh_sc_d365.companyinfo ci 
        ON ct.dataareaid = ci.dataareaid
    LEFT JOIN lh_sc_d365.contactperson cp
        ON ct.contactpersonid = cp.contactpersonid
        AND ct.dataareaid =cp.dataareaid
    LEFT JOIN lh_sc_d365.metcustomeroperationsgroup mcog
        ON ct.metcustopergroupid = mcog.customeroperationsgroup
        AND ct.dataareaid = mcog.dataareaid 
    LEFT JOIN CTE_DELIVERY cd
        ON cd.party = dpt.recid
    LEFT JOIN CTE_INVOICE cin
        ON cin.party = dpt.recid
    LEFT JOIN CTE_BUSINESS cb
        ON cb.party = dpt.recid    
    LEFT JOIN lh_sc_d365.logisticsaddressstate las
        ON cd.state = las.stateid 
        AND cd.countryregionid = las.countryregionid 
    LEFT JOIN lh_sc_d365.metstoretable mst
        ON mct.storeid= mst.storeid
        AND mst.dataareaid=mct.dataareaid 
    LEFT JOIN  lh_sc_d365.met_industrykeysetup miks
        ON miks.met_industrykey= mct.industrykey
        AND miks.met_companyname=mct.dataareaid
    LEFT JOIN lh_sc_d365.metcustomerlicence mcl_l
        ON ct.accountnum = mcl_l.custaccount 
        AND ct.dataareaid = mcl_l.dataareaid AND mcl_l.type = '1'
        AND cd.state= mcl_l.stateid 
        and mcl_l.licenceexpirydate > CURRENT_TIMESTAMP() 
        LEFT JOIN lh_sc_d365.metcustomerlicence mcl_t
        ON ct.accountnum = mcl_t.custaccount
        AND ct.dataareaid = mcl_t.dataareaid AND mcl_t.type = '0'
        AND cd.state= mcl_t.stateid 
        and mcl_t.licenceexpirydate > CURRENT_TIMESTAMP() 
    LEFT JOIN lh_sc_d365.paymterm pt
        ON ct.paymtermid=pt.paymtermid
        AND pt.dataareaid =ct.dataareaid 
    LEFT JOIN lh_sc_d365.custgroup cg 
        ON ct.custgroup = cg.custgroup 
        AND ct.dataareaid=cg.dataareaid
    LEFT JOIN lh_sc_d365.credmancustguaranteeinsurance cmcgi 
        ON cmcgi.custaccount = ct.accountnum 
        AND ct.dataareaid = cmcgi.dataareaid 
    LEFT JOIN lh_sc_d365.custvendexternalitem cvei
        ON ct.accountnum = cvei.custvendrelation 
        AND cvei.moduletype = 4  
        AND ct.dataareaid = cvei.dataareaid  
    LEFT JOIN lh_sc_d365.dimensionattributevalueset davs 
        ON davs.recid = ct.defaultdimension
        AND ct.dataareaid = davs.dataareaid 
    LEFT JOIN lh_sc_d365.dimensionattributevaluesetitem davsi 
        ON davsi.dimensionattributevalueset = davs.recid
        AND ct.dataareaid = davsi.dataareaid 
    LEFT JOIN lh_sc_d365.dimensionattributevalue dav 
        ON dav.recid = davsi.dimensionattributevalue
        AND ct.dataareaid = dav.dataareaid 
    LEFT JOIN lh_sc_d365.dimensionattribute da 
        ON da.recid = dav.dimensionattribute
        AND da.name in ('department','departmentvalue','pillarvalue','statevalue')
        AND ct.dataareaid = da.dataareaid  
    LEFT JOIN lh_sc_d365.hcmworker hcmw 
        ON hcmw.recid = ct.maincontactworker
        AND ct.dataareaid = hcmw.dataareaid 
    LEFT JOIN lh_sc_d365.dirpartylocation dpl
        ON ct.party = dpl.party
        AND dpl.isprimary=1
    LEFT JOIN lh_sc_d365.taxregistration tr
        ON dpl.recid = tr.dirpartylocation
        AND ct.dataareaid = tr.dataareaid
    LEFT JOIN lh_sc_d365.taxregistrationtype trt
        ON tr.taxregistrationtypeapplicabilityrule = trt.recid
        AND ct.dataareaid = trt.dataareaid
    LEFT JOIN (SELECT DISTINCT civ.accountnum, era.name, ertv.textvalue, erbv.booleanvalue
               FROM lh_sc_d365.customerinstancevalue civ
               INNER JOIN lh_sc_d365.ecoresattributevalue erav   
                    ON erav.instancevalue = civ.recid 
               INNER JOIN lh_sc_d365.ecorestextvalue ertv
                    ON erav.value = ertv.recid 
               INNER JOIN lh_sc_d365.ecoresbooleanvalue erbv
                    ON erav.value = erbv.recid   
               INNER JOIN lh_sc_d365.ecoresattribute era   
                    ON era.recid = erav.attribute   
               WHERE era.name in ('Duty Free','Customer Super Group','Store Number','Mail Brochure','PSRP Type','SRP compliance','Control Brands (PRR)')
             ) ertv ON ct.accountnum = ertv.accountnum 
    WHERE ct.dataareaid in ('1000','2000')  --and ct.accountnum='73344022' and ct.dataareaid='2000'
        and ct.accountnum not like '99%'  --internal branch transfer customer from hana has 2 records with different pillar.And 2 records in D365 with 1000 and 2000 causing cartesian join
 ) , --230,575
CTE_HANA AS
(
    SELECT
        CUSTOMER_SK,
        STORE_SK,
        NULL AS DATAAREA_ID,
        CUSTOMER_CD,
        MN_COMP_CD,
        MN_COMP_NM,
        COUNTRY_CD,
        COUNTRY_NM,
        MNC_COMP_NM,
        COMP_CD,
        COMP_NM,
        BUS_PILLAR_CD,
        BUS_PILLAR_NM,
        PILLAR_STATE_CD,
        PILLAR_STATE_NUM,
        PILLAR_STATE_NM,
        SUPP_DIVISION_CD,
        SUPP_DIVISION_NM,
        CUSTOMER_NM,
        CUSTOMER_PHONE_NUM,
        CUSTOMER_FAX_NUM,
        CUSTOMER_TYP,
        TRADE_STAT_CD,
        NO_ORD_IND,
        BAN_GRP_CD,
        BAN_GRP_ABBR_NM,
        BAN_GRP_NM,
        BAN_GRP_COVER_NM,
        BAN_GRP_TYP_NM,
        OWNER_CD,
        OWNER_NM,
        OWNER_STRUC_NM,
        MANAGER_CD,
        MANAGER_NM,
        MGR_STRUC_NM,
        ALT_BAN_GRP_CD,
        ALT_BAN_GRP_NM,
        SUPP_BRCH_NUM,
        GRO_SUPP_BRCH_NUM,
        PER_SUPP_BRCH_NUM,
        GM_SUPP_BRCH_NUM,
        SALES_REPRESENTATIVE_CD,
        SALES_REPRESENTATIVE_NM,
        LION_NATH_REP_IND,
        DEBTOR_CD,
        WS_PRICE_CD,
        RET_PRICE_CD,
        ALT_WS_PRICE_CD,
        MNM_PRICE_CD,
        PREV_MNM_PRICE_CD,
        HOTEL_ASSOC_IND,
        BOND_NUM,
        TAX_EXEMPT_IND,
        DIR_ALLOW_IND,
        BONUS_SCHEME_IND,
        GST_EXEMPT_IND,
        SVC_CUSTOMER_IND,
        CREATE_DT,
        ABN_NUM,
        HS_ITEM_TYP,
        HS_PROMO_GRP_CD,
        HS_COMMENTS_TEXT,
        HS_PRICE_FREQ_CD,
        HS_SUB_GRP_IND,
        HS_VERSION_IND,
        HS_INV_IND,
        HS_ORD_IND,
        HS_1ST_CONNECT_DT,
        HS_WS_CD,
        HS_SW_NM,
        LIQ_LIC_NUM,
        DEBTOR_OWNER_NM,
        LIQ_LIC_TYPE_CD,
        LIQ_LIC_TYPE_NM,
        MEGA_CHANNEL_CD,
        MEGA_CHANNEL_NM,
        CHANNEL_CD,
        CHANNEL_NM,
        SUB_CHANNEL_CD,
        SUB_CHANNEL_NM,
        BOTTLESHP_TGT_MKT,
        RESTR_FOOD_STYLE,
        RESTR_MKT_SEG_NM,
        CUSTOMER_OWNER_NM,
        USER_LOCY_TYP,
        MAIN_ADDRESS_LINE_1_TXT,
        MAIN_ADDRESS_LINE_2_TXT,
        MAIN_ADDRESS_SUBURB_TXT,
        MAIN_ADDRESS_POST_CODE_TXT,
        MAIN_ADDRESS_STATE_TXT,
        MAIN_ADDRESS_COUNTRY_TXT,
        TRADING_STATUS_EFF_DT,
        ORIGIN_COUNTRY_CD,
        ORIGINAL_CUSTOMER_CD,
        MASTER_CUSTOMER_CD,
        MEGA_BANNER_GROUP_CD,
        MEGA_BANNER_GROUP_NM,
        SUPER_BANNER_GROUP_CD,
        SUPER_BANNER_GROUP_NM,
        CURRENT_BANNER_GROUP_CD,
        CURRENT_BANNER_GROUP_NM,
        REPRESENTATIVE_STATUS_CD,
        REPRESENTATIVE_STATUS_EFF_DT,
        OUTLET_CD,
        SALES_MANAGER_CD,
        CUSTOMER_REPRESENTATIVE_CD,
        BANNER_GROUP_STATUS_CD,
        BANNER_GROUP_STATUS_EFF_DT,
        LOCAL_HOST_LOCATION_NM,
        SALES_REPRESENTATIVE_TYP,
        SALES_REPRESENTATIVE_LOOKUP_CD,
        BILL_TO_ADDRESS_LINE_1_TXT,
        BILL_TO_ADDRESS_LINE_2_TXT,
        BILL_TO_ADDRESS_SUBURB_TXT,
        BILL_TO_ADDRESS_STATE_TXT,
        BILL_TO_ADDRESS_POST_CODE_TXT,
        VILLAGE_CD,
        VILLAGE_DSC,
        BUSINESS_OWNERSHIP_CD,
        BUSINESS_OWNERSHIP_DSC,
        ERP_STORE_NUM,
        ERP_STORE_DSC,
        STORE_SMTRS,
        BUSINESS_TYPE_CD,
        BUSINESS_TYPE_DSC,
        CUSTOMER_CLASS_CD,
        CUSTOMER_CLASS_DSC,
        BARON_CD,
        TERM_CD,
        TERM_DESC,
        MSO_CD,
        MSO_DESC,
        FIRST_ORD_DT,
        LAST_ORD_DT,
        TRADE_MODEL_FLAG,
        INTERNAL_FLAG,
        CUSTOMER_INT_BRANCH,
        EFF_START_DT,  -- Effective start date
        EFF_END_DT,  -- Effective end date
        ACTIVE_FLAG,  -- Current status based on active flag
        CREATED_BATCH_NO,
        UPDATED_BATCH_NO,
        CREATED_DT AS CREATED_DT,  -- Creation date
        UPDATED_DT AS UPDATED_DT,  -- Last modified date
        CREATED_BY AS CREATED_BY,  -- User who created the record
        UPDATED_BY AS UPDATED_BY,  -- User who last modified the record
        SOURCE_SYSTEM_CD
FROM lh_cdm_stg.HANA_DIM_CUSTOMER
) , --1,198,425
CTE_D365_ONLY AS
(
-- Return Customers that is coming only from D365
SELECT
    -1 AS CUSTOMER_SK,
    d.STORE_SK,
    d.DATAAREA_ID,
    d.CUSTOMER_CD,
    d.MN_COMP_CD,
    d.MN_COMP_NM,
    d.COUNTRY_CD,
    d.COUNTRY_NM,
    d.MNC_COMP_NM,
    d.COMP_CD,
    d.COMP_NM,
    d.BUS_PILLAR_CD,
    d.BUS_PILLAR_NM,
    d.PILLAR_STATE_CD,
    d.PILLAR_STATE_NUM,
    d.PILLAR_STATE_NM,
    d.SUPP_DIVISION_CD,
    d.SUPP_DIVISION_NM,
    d.CUSTOMER_NM,
    d.CUSTOMER_PHONE_NUM,
    d.CUSTOMER_FAX_NUM,
    d.CUSTOMER_TYP,
    d.TRADE_STAT_CD,
    d.NO_ORD_IND,
    d.BAN_GRP_CD,
    d.BAN_GRP_ABBR_NM,
    d.BAN_GRP_NM,
    d.BAN_GRP_COVER_NM,
    d.BAN_GRP_TYP_NM,
    d.OWNER_CD,
    d.OWNER_NM,
    d.OWNER_STRUC_NM,
    d.MANAGER_CD,
    d.MANAGER_NM,
    d.MGR_STRUC_NM,
    d.ALT_BAN_GRP_CD,
    d.ALT_BAN_GRP_NM,
    d.SUPP_BRCH_NUM,
    d.GRO_SUPP_BRCH_NUM,
    d.PER_SUPP_BRCH_NUM,
    d.GM_SUPP_BRCH_NUM,
    d.SALES_REPRESENTATIVE_CD,
    d.SALES_REPRESENTATIVE_NM,
    d.LION_NATH_REP_IND,
    d.DEBTOR_CD,
    d.WS_PRICE_CD,
    d.RET_PRICE_CD,
    d.ALT_WS_PRICE_CD,
    d.MNM_PRICE_CD,
    d.PREV_MNM_PRICE_CD,
    d.HOTEL_ASSOC_IND,
    d.BOND_NUM,
    d.TAX_EXEMPT_IND,
    d.DIR_ALLOW_IND,
    d.BONUS_SCHEME_IND,
    d.GST_EXEMPT_IND,
    d.SVC_CUSTOMER_IND,
    d.CREATE_DT,
    d.ABN_NUM,
    d.HS_ITEM_TYP,
    d.HS_PROMO_GRP_CD,
    d.HS_COMMENTS_TEXT,
    d.HS_PRICE_FREQ_CD,
    d.HS_SUB_GRP_IND,
    d.HS_VERSION_IND,
    d.HS_INV_IND,
    d.HS_ORD_IND,
    d.HS_1ST_CONNECT_DT,
    d.HS_WS_CD,
    d.HS_SW_NM,
    d.LIQ_LIC_NUM,
    d.DEBTOR_OWNER_NM,
    d.LIQ_LIC_TYPE_CD,
    d.LIQ_LIC_TYPE_NM,
    d.MEGA_CHANNEL_CD,
    d.MEGA_CHANNEL_NM,
    d.CHANNEL_CD,
    d.CHANNEL_NM,
    d.SUB_CHANNEL_CD,
    d.SUB_CHANNEL_NM,
    d.BOTTLESHP_TGT_MKT,
    d.RESTR_FOOD_STYLE,
    d.RESTR_MKT_SEG_NM,
    d.CUSTOMER_OWNER_NM,
    d.USER_LOCY_TYP,
    d.MAIN_ADDRESS_LINE_1_TXT,
    d.MAIN_ADDRESS_LINE_2_TXT,
    d.MAIN_ADDRESS_SUBURB_TXT,
    d.MAIN_ADDRESS_POST_CODE_TXT,
    d.MAIN_ADDRESS_STATE_TXT,
    d.MAIN_ADDRESS_COUNTRY_TXT,
    d.TRADING_STATUS_EFF_DT,
    d.ORIGIN_COUNTRY_CD,
    d.ORIGINAL_CUSTOMER_CD,
    d.MASTER_CUSTOMER_CD,
    d.MEGA_BANNER_GROUP_CD,
    d.MEGA_BANNER_GROUP_NM,
    d.SUPER_BANNER_GROUP_CD,
    d.SUPER_BANNER_GROUP_NM,
    d.CURRENT_BANNER_GROUP_CD,
    d.CURRENT_BANNER_GROUP_NM,
    d.REPRESENTATIVE_STATUS_CD,
    d.REPRESENTATIVE_STATUS_EFF_DT,
    d.OUTLET_CD,
    d.SALES_MANAGER_CD,
    d.CUSTOMER_REPRESENTATIVE_CD,
    d.BANNER_GROUP_STATUS_CD,
    d.BANNER_GROUP_STATUS_EFF_DT,
    d.LOCAL_HOST_LOCATION_NM,
    d.SALES_REPRESENTATIVE_TYP,
    d.SALES_REPRESENTATIVE_LOOKUP_CD,
    d.BILL_TO_ADDRESS_LINE_1_TXT,
    d.BILL_TO_ADDRESS_LINE_2_TXT,
    d.BILL_TO_ADDRESS_SUBURB_TXT,
    d.BILL_TO_ADDRESS_STATE_TXT,
    d.BILL_TO_ADDRESS_POST_CODE_TXT,
    d.VILLAGE_CD,
    d.VILLAGE_DSC,
    d.BUSINESS_OWNERSHIP_CD,
    d.BUSINESS_OWNERSHIP_DSC,
    d.ERP_STORE_NUM,
    d.ERP_STORE_DSC,
    d.STORE_SMTRS,
    d.BUSINESS_TYPE_CD,
    d.BUSINESS_TYPE_DSC,
    d.CUSTOMER_CLASS_CD,
    d.CUSTOMER_CLASS_DSC,
    d.BARON_CD,
    d.TERM_CD,
    d.TERM_DESC,
    d.MSO_CD,
    d.MSO_DESC,
    d.FIRST_ORD_DT,
    d.LAST_ORD_DT,
    d.TRADE_MODEL_FLAG,
    d.INTERNAL_FLAG,
    d.CUSTOMER_INT_BRANCH,
    d.APPROVED_DIRECT_SHIP,
    d.ACCOUNT_STATUS_ID,
    d.ALLOW_ITEM_MAP,
    d.AR_CONTACT_DETAILS_NAME,
    d.AR_CONTACT_DETAILS_EMAIL_ADDRESS,
    d.PHONE,
    d.CREDIT_LIMIT,
    d.CUSTOMER_TYPE,
    d.LOC,
    d.AR_CONTACT_DETAILS_PHONE,
    d.SHIP_TO_DETAILS_PHONE_NUMBER,
    d.SHIP_TO_DETAILS_FAX_NUMBER,
    d.CUSTOMER_SERVICE_EMAIL,
    d.SALES_REP_NAME,
    d.STORE_NUMBER,
    d.EXCISE_NUMBER,
    d.ACN,
    d.BANK_G_TEE_AMOUNT,
    d.BANK_G_TEE_END_DATE,
    d.BANK_G_TEE_START_DATE,
    d.LIQUOR_LIC_EXPIRY,
    d.OWNERS_CONTACT_MOBILE_NUMBER,
    d.OWNERS_CONTACT_PHONE_NUMBER,
    d.OWNERS_DETAILS_EMAIL,
    d.TRUST_ABN,
    d.TOBACCO_LIC_EXPIRY,
    d.STATEMENT_ID,
    d.TOBACCO_GRACE_DAYS,
    d.LMAA_NUMBER,
    d.MAIL_BROCHURE_FLAG,
    d.TOBACCO_LIC_NO,
    d.PSRP_TYPE,
    d.SRP_COMPLIANCE_STATUS,
    d.ACCOUNT_STATEMENT,
    d.ACCOUNT_STATUS_REASON,
    d.AMEX_BALANCE,
    d.AMEX_CHARGE_ACCOUNT,
    d.CONTACT_POSTCODE,
    d.CONTROL_BRANDS_PRR,
    d.CREDIT_LIMIT_CHANGE_DATE,
    d.CREDIT_MANAGEMENT_GROUP,
    d.CS_ACCOUNT_NUM,
    d.CURRENCY,
    d.CUSTGROUP,
    d.CUSTOMER_SUPER_GROUP,
    d.DEPARTMENT,
    d.DEPARTMENTVALUE,
    d.EMPLOYEE_RESPONSIBLE,
    d.GST_GROUP,
    d.INDUSTRY_KEY,
    d.INSURANCE_OR_GUARANTEE_CASH_DEPOSIT_RECEIVED,
    d.INSURANCE_OR_GUARANTEE_CASH_DEPOSIT_RELEASED,
    d.INSURANCE_OR_GUARANTEE_IDENTIFICATION,
    d.INVOICE_ACCOUNT,
    d.LINE_OF_BUSINESS,
    d.LOAN_ACCOUNT,
    d.LOAN_VALUE_NOT_DUE,
    d.LOAN_VALUE_NOT_DUE_DATE,
    d.METHOD_OF_PAYMENT,
    d.MULTI_PILLAR,
    d.PILLARVALUE,
    d.REGISTRATION_TYPE,
    d.REMITTANCE_VENDOR_ACCOUNT,
    d.SEGMENT,
    d.STATE_VALUE,
    d.WAREHOUSE,
    d.MODIFIED_DATE_AND_TIME,
    d.ERP_MODIFIED_BY,
    d.ERP_CREATED_BY,
    d.REGISTERED_ADDRESS,
    d.RETAILER_CHANNEL_ID,
    d.RETAILER_CHANNEL_DESCRIPTION,
    d.DUTY_FREE_CUSTOMER_FLAG,
    --CURRENT_TIMESTAMP() 
    CURRENT_TIMESTAMP() AS EFF_START_DT,
    '9999-12-31' AS EFF_END_DT,
    d.ACTIVE_FLAG,
    d.CREATED_BATCH_NO,
    d.UPDATED_BATCH_NO,
    d.CREATED_DT,
    d.UPDATED_DT,
    d.CREATED_BY,
    d.UPDATED_BY,
    d.SOURCE_SYSTEM_CD,
    'D365_ONLY' AS record_type
    FROM CTE_D365 d
    LEFT JOIN CTE_HANA h
        ON IFNULL(d.CUSTOMER_CD,'') = IFNULL(h.CUSTOMER_CD, '')
    WHERE h.CUSTOMER_CD IS NULL --1298
), CTE_ACTIVE_HANA_ENRICHED
as
(
-- Get all active customers that exists in hana and d365
    SELECT
        COALESCE(d.CUSTOMER_SK,h.CUSTOMER_SK) AS CUSTOMER_SK,
        COALESCE(d.STORE_SK,h.STORE_SK) AS STORE_SK,
        d.DATAAREA_ID AS DATAAREA_ID,
        d.CUSTOMER_CD AS CUSTOMER_CD,
        COALESCE(d.MN_COMP_CD,h.MN_COMP_CD) AS MN_COMP_CD,
        COALESCE(d.MN_COMP_NM,h.MN_COMP_NM) AS MN_COMP_NM,
        COALESCE(d.COUNTRY_CD,h.COUNTRY_CD) AS COUNTRY_CD,
        COALESCE(d.COUNTRY_NM,h.COUNTRY_NM) AS COUNTRY_NM,
        COALESCE(d.MNC_COMP_NM,h.MNC_COMP_NM) AS MNC_COMP_NM,
        COALESCE(d.COMP_CD,h.COMP_CD) AS COMP_CD,
        COALESCE(d.COMP_NM,h.COMP_NM) AS COMP_NM,
        COALESCE(d.BUS_PILLAR_CD,h.BUS_PILLAR_CD) AS BUS_PILLAR_CD,
        COALESCE(d.BUS_PILLAR_NM,h.BUS_PILLAR_NM) AS BUS_PILLAR_NM,
        COALESCE(d.PILLAR_STATE_CD,h.PILLAR_STATE_CD) AS PILLAR_STATE_CD,
        COALESCE(d.PILLAR_STATE_NUM,h.PILLAR_STATE_NUM) AS PILLAR_STATE_NUM,
        COALESCE(d.PILLAR_STATE_NM,h.PILLAR_STATE_NM) AS PILLAR_STATE_NM,
        COALESCE(d.SUPP_DIVISION_CD,h.SUPP_DIVISION_CD) AS SUPP_DIVISION_CD,
        COALESCE(d.SUPP_DIVISION_NM,h.SUPP_DIVISION_NM) AS SUPP_DIVISION_NM,
        COALESCE(d.CUSTOMER_NM,h.CUSTOMER_NM) AS CUSTOMER_NM,
        COALESCE(d.CUSTOMER_PHONE_NUM,h.CUSTOMER_PHONE_NUM) AS CUSTOMER_PHONE_NUM,
        COALESCE(d.CUSTOMER_FAX_NUM,h.CUSTOMER_FAX_NUM) AS CUSTOMER_FAX_NUM,
        COALESCE(d.CUSTOMER_TYP,h.CUSTOMER_TYP) AS CUSTOMER_TYP,
        COALESCE(d.TRADE_STAT_CD,h.TRADE_STAT_CD) AS TRADE_STAT_CD,
        COALESCE(d.NO_ORD_IND,h.NO_ORD_IND) AS NO_ORD_IND,
        COALESCE(d.BAN_GRP_CD,h.BAN_GRP_CD) AS BAN_GRP_CD,
        COALESCE(d.BAN_GRP_ABBR_NM,h.BAN_GRP_ABBR_NM) AS BAN_GRP_ABBR_NM,
        COALESCE(d.BAN_GRP_NM,h.BAN_GRP_NM) AS BAN_GRP_NM,
        COALESCE(d.BAN_GRP_COVER_NM,h.BAN_GRP_COVER_NM) AS BAN_GRP_COVER_NM,
        COALESCE(d.BAN_GRP_TYP_NM,h.BAN_GRP_TYP_NM) AS BAN_GRP_TYP_NM,
        COALESCE(d.OWNER_CD,h.OWNER_CD) AS OWNER_CD,
        COALESCE(d.OWNER_NM,h.OWNER_NM) AS OWNER_NM,
        COALESCE(d.OWNER_STRUC_NM,h.OWNER_STRUC_NM) AS OWNER_STRUC_NM,
        COALESCE(d.MANAGER_CD,h.MANAGER_CD) AS MANAGER_CD,
        COALESCE(d.MANAGER_NM,h.MANAGER_NM) AS MANAGER_NM,
        COALESCE(d.MGR_STRUC_NM,h.MGR_STRUC_NM) AS MGR_STRUC_NM,
        COALESCE(d.ALT_BAN_GRP_CD,h.ALT_BAN_GRP_CD) AS ALT_BAN_GRP_CD,
        COALESCE(d.ALT_BAN_GRP_NM,h.ALT_BAN_GRP_NM) AS ALT_BAN_GRP_NM,
        COALESCE(d.SUPP_BRCH_NUM,h.SUPP_BRCH_NUM) AS SUPP_BRCH_NUM,
        COALESCE(d.GRO_SUPP_BRCH_NUM,h.GRO_SUPP_BRCH_NUM) AS GRO_SUPP_BRCH_NUM,
        COALESCE(d.PER_SUPP_BRCH_NUM,h.PER_SUPP_BRCH_NUM) AS PER_SUPP_BRCH_NUM,
        COALESCE(d.GM_SUPP_BRCH_NUM,h.GM_SUPP_BRCH_NUM) AS GM_SUPP_BRCH_NUM,
        COALESCE(d.SALES_REPRESENTATIVE_CD,h.SALES_REPRESENTATIVE_CD) AS SALES_REPRESENTATIVE_CD,
        COALESCE(d.SALES_REPRESENTATIVE_NM,h.SALES_REPRESENTATIVE_NM) AS SALES_REPRESENTATIVE_NM,
        COALESCE(d.LION_NATH_REP_IND,h.LION_NATH_REP_IND) AS LION_NATH_REP_IND,
        COALESCE(d.DEBTOR_CD,h.DEBTOR_CD) AS DEBTOR_CD,
        COALESCE(d.WS_PRICE_CD,h.WS_PRICE_CD) AS WS_PRICE_CD,
        COALESCE(d.RET_PRICE_CD,h.RET_PRICE_CD) AS RET_PRICE_CD,
        COALESCE(d.ALT_WS_PRICE_CD,h.ALT_WS_PRICE_CD) AS ALT_WS_PRICE_CD,
        COALESCE(d.MNM_PRICE_CD,h.MNM_PRICE_CD) AS MNM_PRICE_CD,
        COALESCE(d.PREV_MNM_PRICE_CD,h.PREV_MNM_PRICE_CD) AS PREV_MNM_PRICE_CD,
        COALESCE(d.HOTEL_ASSOC_IND,h.HOTEL_ASSOC_IND) AS HOTEL_ASSOC_IND,
        COALESCE(d.BOND_NUM,h.BOND_NUM) AS BOND_NUM,
        COALESCE(d.TAX_EXEMPT_IND,h.TAX_EXEMPT_IND) AS TAX_EXEMPT_IND,
        COALESCE(d.DIR_ALLOW_IND,h.DIR_ALLOW_IND) AS DIR_ALLOW_IND,
        COALESCE(d.BONUS_SCHEME_IND,h.BONUS_SCHEME_IND) AS BONUS_SCHEME_IND,
        COALESCE(d.GST_EXEMPT_IND,h.GST_EXEMPT_IND) AS GST_EXEMPT_IND,
        COALESCE(d.SVC_CUSTOMER_IND,h.SVC_CUSTOMER_IND) AS SVC_CUSTOMER_IND,
        COALESCE(d.CREATE_DT,h.CREATE_DT) AS CREATE_DT,
        COALESCE(d.ABN_NUM,h.ABN_NUM) AS ABN_NUM,
        COALESCE(d.HS_ITEM_TYP,h.HS_ITEM_TYP) AS HS_ITEM_TYP,
        COALESCE(d.HS_PROMO_GRP_CD,h.HS_PROMO_GRP_CD) AS HS_PROMO_GRP_CD,
        COALESCE(d.HS_COMMENTS_TEXT,h.HS_COMMENTS_TEXT) AS HS_COMMENTS_TEXT,
        COALESCE(d.HS_PRICE_FREQ_CD,h.HS_PRICE_FREQ_CD) AS HS_PRICE_FREQ_CD,
        COALESCE(d.HS_SUB_GRP_IND,h.HS_SUB_GRP_IND) AS HS_SUB_GRP_IND,
        COALESCE(d.HS_VERSION_IND,h.HS_VERSION_IND) AS HS_VERSION_IND,
        COALESCE(d.HS_INV_IND,h.HS_INV_IND) AS HS_INV_IND,
        COALESCE(d.HS_ORD_IND,h.HS_ORD_IND) AS HS_ORD_IND,
        COALESCE(d.HS_1ST_CONNECT_DT,h.HS_1ST_CONNECT_DT) AS HS_1ST_CONNECT_DT,
        COALESCE(d.HS_WS_CD,h.HS_WS_CD) AS HS_WS_CD,
        COALESCE(d.HS_SW_NM,h.HS_SW_NM) AS HS_SW_NM,
        COALESCE(d.LIQ_LIC_NUM,h.LIQ_LIC_NUM) AS LIQ_LIC_NUM,
        COALESCE(d.DEBTOR_OWNER_NM,h.DEBTOR_OWNER_NM) AS DEBTOR_OWNER_NM,
        COALESCE(d.LIQ_LIC_TYPE_CD,h.LIQ_LIC_TYPE_CD) AS LIQ_LIC_TYPE_CD,
        COALESCE(d.LIQ_LIC_TYPE_NM,h.LIQ_LIC_TYPE_NM) AS LIQ_LIC_TYPE_NM,
        COALESCE(d.MEGA_CHANNEL_CD,h.MEGA_CHANNEL_CD) AS MEGA_CHANNEL_CD,
        COALESCE(d.MEGA_CHANNEL_NM,h.MEGA_CHANNEL_NM) AS MEGA_CHANNEL_NM,
        COALESCE(d.CHANNEL_CD,h.CHANNEL_CD) AS CHANNEL_CD,
        COALESCE(d.CHANNEL_NM,h.CHANNEL_NM) AS CHANNEL_NM,
        COALESCE(d.SUB_CHANNEL_CD,h.SUB_CHANNEL_CD) AS SUB_CHANNEL_CD,
        COALESCE(d.SUB_CHANNEL_NM,h.SUB_CHANNEL_NM) AS SUB_CHANNEL_NM,
        COALESCE(d.BOTTLESHP_TGT_MKT,h.BOTTLESHP_TGT_MKT) AS BOTTLESHP_TGT_MKT,
        COALESCE(d.RESTR_FOOD_STYLE,h.RESTR_FOOD_STYLE) AS RESTR_FOOD_STYLE,
        COALESCE(d.RESTR_MKT_SEG_NM,h.RESTR_MKT_SEG_NM) AS RESTR_MKT_SEG_NM,
        COALESCE(d.CUSTOMER_OWNER_NM,h.CUSTOMER_OWNER_NM) AS CUSTOMER_OWNER_NM,
        COALESCE(d.USER_LOCY_TYP,h.USER_LOCY_TYP) AS USER_LOCY_TYP,
        COALESCE(d.MAIN_ADDRESS_LINE_1_TXT,h.MAIN_ADDRESS_LINE_1_TXT) AS MAIN_ADDRESS_LINE_1_TXT,
        COALESCE(d.MAIN_ADDRESS_LINE_2_TXT,h.MAIN_ADDRESS_LINE_2_TXT) AS MAIN_ADDRESS_LINE_2_TXT,
        COALESCE(d.MAIN_ADDRESS_SUBURB_TXT,h.MAIN_ADDRESS_SUBURB_TXT) AS MAIN_ADDRESS_SUBURB_TXT,
        COALESCE(d.MAIN_ADDRESS_POST_CODE_TXT,h.MAIN_ADDRESS_POST_CODE_TXT) AS MAIN_ADDRESS_POST_CODE_TXT,
        COALESCE(d.MAIN_ADDRESS_STATE_TXT,h.MAIN_ADDRESS_STATE_TXT) AS MAIN_ADDRESS_STATE_TXT,
        COALESCE(d.MAIN_ADDRESS_COUNTRY_TXT,h.MAIN_ADDRESS_COUNTRY_TXT) AS MAIN_ADDRESS_COUNTRY_TXT,
        COALESCE(d.TRADING_STATUS_EFF_DT,h.TRADING_STATUS_EFF_DT) AS TRADING_STATUS_EFF_DT,
        COALESCE(d.ORIGIN_COUNTRY_CD,h.ORIGIN_COUNTRY_CD) AS ORIGIN_COUNTRY_CD,
        COALESCE(d.ORIGINAL_CUSTOMER_CD,h.ORIGINAL_CUSTOMER_CD) AS ORIGINAL_CUSTOMER_CD,
        COALESCE(d.MASTER_CUSTOMER_CD,h.MASTER_CUSTOMER_CD) AS MASTER_CUSTOMER_CD,
        COALESCE(d.MEGA_BANNER_GROUP_CD,h.MEGA_BANNER_GROUP_CD) AS MEGA_BANNER_GROUP_CD,
        COALESCE(d.MEGA_BANNER_GROUP_NM,h.MEGA_BANNER_GROUP_NM) AS MEGA_BANNER_GROUP_NM,
        COALESCE(d.SUPER_BANNER_GROUP_CD,h.SUPER_BANNER_GROUP_CD) AS SUPER_BANNER_GROUP_CD,
        COALESCE(d.SUPER_BANNER_GROUP_NM,h.SUPER_BANNER_GROUP_NM) AS SUPER_BANNER_GROUP_NM,
        COALESCE(d.CURRENT_BANNER_GROUP_CD,h.CURRENT_BANNER_GROUP_CD) AS CURRENT_BANNER_GROUP_CD,
        COALESCE(d.CURRENT_BANNER_GROUP_NM,h.CURRENT_BANNER_GROUP_NM) AS CURRENT_BANNER_GROUP_NM,
        COALESCE(d.REPRESENTATIVE_STATUS_CD,h.REPRESENTATIVE_STATUS_CD) AS REPRESENTATIVE_STATUS_CD,
        COALESCE(d.REPRESENTATIVE_STATUS_EFF_DT,h.REPRESENTATIVE_STATUS_EFF_DT) AS REPRESENTATIVE_STATUS_EFF_DT,
        COALESCE(d.OUTLET_CD,h.OUTLET_CD) AS OUTLET_CD,
        COALESCE(d.SALES_MANAGER_CD,h.SALES_MANAGER_CD) AS SALES_MANAGER_CD,
        COALESCE(d.CUSTOMER_REPRESENTATIVE_CD,h.CUSTOMER_REPRESENTATIVE_CD) AS CUSTOMER_REPRESENTATIVE_CD,
        COALESCE(d.BANNER_GROUP_STATUS_CD,h.BANNER_GROUP_STATUS_CD) AS BANNER_GROUP_STATUS_CD,
        COALESCE(d.BANNER_GROUP_STATUS_EFF_DT,h.BANNER_GROUP_STATUS_EFF_DT) AS BANNER_GROUP_STATUS_EFF_DT,
        COALESCE(d.LOCAL_HOST_LOCATION_NM,h.LOCAL_HOST_LOCATION_NM) AS LOCAL_HOST_LOCATION_NM,
        COALESCE(d.SALES_REPRESENTATIVE_TYP,h.SALES_REPRESENTATIVE_TYP) AS SALES_REPRESENTATIVE_TYP,
        COALESCE(d.SALES_REPRESENTATIVE_LOOKUP_CD,h.SALES_REPRESENTATIVE_LOOKUP_CD) AS SALES_REPRESENTATIVE_LOOKUP_CD,
        COALESCE(d.BILL_TO_ADDRESS_LINE_1_TXT,h.BILL_TO_ADDRESS_LINE_1_TXT) AS BILL_TO_ADDRESS_LINE_1_TXT,
        COALESCE(d.BILL_TO_ADDRESS_LINE_2_TXT,h.BILL_TO_ADDRESS_LINE_2_TXT) AS BILL_TO_ADDRESS_LINE_2_TXT,
        COALESCE(d.BILL_TO_ADDRESS_SUBURB_TXT,h.BILL_TO_ADDRESS_SUBURB_TXT) AS BILL_TO_ADDRESS_SUBURB_TXT,
        COALESCE(d.BILL_TO_ADDRESS_STATE_TXT,h.BILL_TO_ADDRESS_STATE_TXT) AS BILL_TO_ADDRESS_STATE_TXT,
        COALESCE(d.BILL_TO_ADDRESS_POST_CODE_TXT,h.BILL_TO_ADDRESS_POST_CODE_TXT) AS BILL_TO_ADDRESS_POST_CODE_TXT,
        COALESCE(d.VILLAGE_CD,h.VILLAGE_CD) AS VILLAGE_CD,
        COALESCE(d.VILLAGE_DSC,h.VILLAGE_DSC) AS VILLAGE_DSC,
        COALESCE(d.BUSINESS_OWNERSHIP_CD,h.BUSINESS_OWNERSHIP_CD) AS BUSINESS_OWNERSHIP_CD,
        COALESCE(d.BUSINESS_OWNERSHIP_DSC,h.BUSINESS_OWNERSHIP_DSC) AS BUSINESS_OWNERSHIP_DSC,
        COALESCE(d.ERP_STORE_NUM,h.ERP_STORE_NUM) AS ERP_STORE_NUM,
        COALESCE(d.ERP_STORE_DSC,h.ERP_STORE_DSC) AS ERP_STORE_DSC,
        COALESCE(d.STORE_SMTRS,h.STORE_SMTRS) AS STORE_SMTRS,
        COALESCE(d.BUSINESS_TYPE_CD,h.BUSINESS_TYPE_CD) AS BUSINESS_TYPE_CD,
        COALESCE(d.BUSINESS_TYPE_DSC,h.BUSINESS_TYPE_DSC) AS BUSINESS_TYPE_DSC,
        COALESCE(d.CUSTOMER_CLASS_CD,h.CUSTOMER_CLASS_CD) AS CUSTOMER_CLASS_CD,
        COALESCE(d.CUSTOMER_CLASS_DSC,h.CUSTOMER_CLASS_DSC) AS CUSTOMER_CLASS_DSC,
        COALESCE(d.BARON_CD,h.BARON_CD) AS BARON_CD,
        COALESCE(d.TERM_CD,h.TERM_CD) AS TERM_CD,
        COALESCE(d.TERM_DESC,h.TERM_DESC) AS TERM_DESC,
        COALESCE(d.MSO_CD,h.MSO_CD) AS MSO_CD,
        COALESCE(d.MSO_DESC,h.MSO_DESC) AS MSO_DESC,
        COALESCE(d.FIRST_ORD_DT,h.FIRST_ORD_DT) AS FIRST_ORD_DT,
        COALESCE(d.LAST_ORD_DT,h.LAST_ORD_DT) AS LAST_ORD_DT,
        COALESCE(d.TRADE_MODEL_FLAG,h.TRADE_MODEL_FLAG) AS TRADE_MODEL_FLAG,
        COALESCE(d.INTERNAL_FLAG,h.INTERNAL_FLAG) AS INTERNAL_FLAG,
        COALESCE(d.CUSTOMER_INT_BRANCH,h.CUSTOMER_INT_BRANCH) AS CUSTOMER_INT_BRANCH,
        d.APPROVED_DIRECT_SHIP AS APPROVED_DIRECT_SHIP,
        d.ACCOUNT_STATUS_ID AS ACCOUNT_STATUS_ID,
        d.ALLOW_ITEM_MAP AS ALLOW_ITEM_MAP,
        d.AR_CONTACT_DETAILS_NAME AS AR_CONTACT_DETAILS_NAME,
        d.AR_CONTACT_DETAILS_EMAIL_ADDRESS AS AR_CONTACT_DETAILS_EMAIL_ADDRESS,
        d.PHONE AS PHONE,
        d.CREDIT_LIMIT AS CREDIT_LIMIT,
        d.CUSTOMER_TYPE AS CUSTOMER_TYPE,
        d.LOC AS LOC,
        d.AR_CONTACT_DETAILS_PHONE AS AR_CONTACT_DETAILS_PHONE,
        d.SHIP_TO_DETAILS_PHONE_NUMBER AS SHIP_TO_DETAILS_PHONE_NUMBER,
        d.SHIP_TO_DETAILS_FAX_NUMBER AS SHIP_TO_DETAILS_FAX_NUMBER,
        d.CUSTOMER_SERVICE_EMAIL AS CUSTOMER_SERVICE_EMAIL,
        d.SALES_REP_NAME AS SALES_REP_NAME,
        d.STORE_NUMBER AS STORE_NUMBER,
        d.EXCISE_NUMBER AS EXCISE_NUMBER,
        d.ACN AS ACN,
        d.BANK_G_TEE_AMOUNT AS BANK_G_TEE_AMOUNT,
        d.BANK_G_TEE_END_DATE AS BANK_G_TEE_END_DATE,
        d.BANK_G_TEE_START_DATE AS BANK_G_TEE_START_DATE,
        d.LIQUOR_LIC_EXPIRY AS LIQUOR_LIC_EXPIRY,
        d.OWNERS_CONTACT_MOBILE_NUMBER AS OWNERS_CONTACT_MOBILE_NUMBER,
        d.OWNERS_CONTACT_PHONE_NUMBER AS OWNERS_CONTACT_PHONE_NUMBER,
        d.OWNERS_DETAILS_EMAIL AS OWNERS_DETAILS_EMAIL,
        d.TRUST_ABN AS TRUST_ABN,
        d.TOBACCO_LIC_EXPIRY AS TOBACCO_LIC_EXPIRY,
        d.STATEMENT_ID AS STATEMENT_ID,
        d.TOBACCO_GRACE_DAYS AS TOBACCO_GRACE_DAYS,
        d.LMAA_NUMBER AS LMAA_NUMBER,
        d.MAIL_BROCHURE_FLAG AS MAIL_BROCHURE_FLAG,
        d.TOBACCO_LIC_NO AS TOBACCO_LIC_NO,
        d.PSRP_TYPE AS PSRP_TYPE,
        d.SRP_COMPLIANCE_STATUS AS SRP_COMPLIANCE_STATUS,
        d.ACCOUNT_STATEMENT AS ACCOUNT_STATEMENT,
        d.ACCOUNT_STATUS_REASON AS ACCOUNT_STATUS_REASON,
        d.AMEX_BALANCE AS AMEX_BALANCE,
        d.AMEX_CHARGE_ACCOUNT AS AMEX_CHARGE_ACCOUNT,
        d.CONTACT_POSTCODE AS CONTACT_POSTCODE,
        d.CONTROL_BRANDS_PRR AS CONTROL_BRANDS_PRR,
        d.CREDIT_LIMIT_CHANGE_DATE AS CREDIT_LIMIT_CHANGE_DATE,
        d.CREDIT_MANAGEMENT_GROUP AS CREDIT_MANAGEMENT_GROUP,
        d.CS_ACCOUNT_NUM AS CS_ACCOUNT_NUM,
        d.CURRENCY AS CURRENCY,
        d.CUSTGROUP AS CUSTGROUP,
        d.CUSTOMER_SUPER_GROUP AS CUSTOMER_SUPER_GROUP,
        d.DEPARTMENT AS DEPARTMENT,
        d.DEPARTMENTVALUE AS DEPARTMENTVALUE,
        d.EMPLOYEE_RESPONSIBLE AS EMPLOYEE_RESPONSIBLE,
        d.GST_GROUP AS GST_GROUP,
        d.INDUSTRY_KEY AS INDUSTRY_KEY,
        d.INSURANCE_OR_GUARANTEE_CASH_DEPOSIT_RECEIVED AS INSURANCE_OR_GUARANTEE_CASH_DEPOSIT_RECEIVED,
        d.INSURANCE_OR_GUARANTEE_CASH_DEPOSIT_RELEASED AS INSURANCE_OR_GUARANTEE_CASH_DEPOSIT_RELEASED,
        d.INSURANCE_OR_GUARANTEE_IDENTIFICATION AS INSURANCE_OR_GUARANTEE_IDENTIFICATION,
        d.INVOICE_ACCOUNT AS INVOICE_ACCOUNT,
        d.LINE_OF_BUSINESS AS LINE_OF_BUSINESS,
        d.LOAN_ACCOUNT AS LOAN_ACCOUNT,
        d.LOAN_VALUE_NOT_DUE AS LOAN_VALUE_NOT_DUE,
        d.LOAN_VALUE_NOT_DUE_DATE AS LOAN_VALUE_NOT_DUE_DATE,
        d.METHOD_OF_PAYMENT AS METHOD_OF_PAYMENT,
        d.MULTI_PILLAR AS MULTI_PILLAR,
        d.PILLARVALUE AS PILLARVALUE,
        d.REGISTRATION_TYPE AS REGISTRATION_TYPE,
        d.REMITTANCE_VENDOR_ACCOUNT AS REMITTANCE_VENDOR_ACCOUNT,
        d.SEGMENT AS SEGMENT,
        d.STATE_VALUE AS STATE_VALUE,
        d.WAREHOUSE AS WAREHOUSE,
        d.MODIFIED_DATE_AND_TIME AS MODIFIED_DATE_AND_TIME,
        d.ERP_MODIFIED_BY AS ERP_MODIFIED_BY,
        d.ERP_CREATED_BY AS ERP_CREATED_BY,
        d.REGISTERED_ADDRESS AS REGISTERED_ADDRESS,
        d.RETAILER_CHANNEL_ID AS RETAILER_CHANNEL_ID,
        d.RETAILER_CHANNEL_DESCRIPTION AS RETAILER_CHANNEL_DESCRIPTION,
        d.DUTY_FREE_CUSTOMER_FLAG AS DUTY_FREE_CUSTOMER_FLAG,
        h.EFF_START_DT AS EFF_START_DT,
        h.EFF_END_DT AS EFF_END_DT,
        --COALESCE(d.ACTIVE_FLAG, h.ACTIVE_FLAG) AS ACTIVE_FLAG,
        --COALESCE(d.CREATED_BATCH_NO, h.CREATED_BATCH_NO) AS CREATED_BATCH_NO,
        --COALESCE(d.UPDATED_BATCH_NO, h.UPDATED_BATCH_NO) AS UPDATED_BATCH_NO,
        h.ACTIVE_FLAG AS ACTIVE_FLAG,
        h.CREATED_BATCH_NO AS CREATED_BATCH_NO,
        h.UPDATED_BATCH_NO AS UPDATED_BATCH_NO,  
        h.CREATED_DT AS CREATED_DT,  -- Creation date
        h.UPDATED_DT AS UPDATED_DT,  -- Last modified date
        h.CREATED_BY AS CREATED_BY,  -- User who created the record
        h.UPDATED_BY AS UPDATED_BY,  -- User who last modified the record
        --COALESCE(d.SOURCE_SYSTEM_CD, h.SOURCE_SYSTEM_CD) AS SOURCE_SYSTEM_CD
        h.SOURCE_SYSTEM_CD AS SOURCE_SYSTEM_CD,
        'HANA_ACTIVE' AS record_type        
    FROM CTE_D365 d 
    INNER JOIN (SELECT * FROM CTE_HANA WHERE ACTIVE_FLAG = 'Y' and SOURCE_SYSTEM_CD=1) h
        ON IFNULL(d.CUSTOMER_CD,'') = IFNULL(h.CUSTOMER_CD, '') --229,180
), CTE_HANA_HISTORICAL
as
(
-- Get all inactive customers that exists in hana and d365
SELECT
        h.CUSTOMER_SK,
        h.STORE_SK,
        h.DATAAREA_ID,
        h.CUSTOMER_CD,
        h.MN_COMP_CD,
        h.MN_COMP_NM,
        h.COUNTRY_CD,
        h.COUNTRY_NM,
        h.MNC_COMP_NM,
        h.COMP_CD,
        h.COMP_NM,
        h.BUS_PILLAR_CD,
        h.BUS_PILLAR_NM,
        h.PILLAR_STATE_CD,
        h.PILLAR_STATE_NUM,
        h.PILLAR_STATE_NM,
        h.SUPP_DIVISION_CD,
        h.SUPP_DIVISION_NM,
        h.CUSTOMER_NM,
        h.CUSTOMER_PHONE_NUM,
        h.CUSTOMER_FAX_NUM,
        h.CUSTOMER_TYP,
        h.TRADE_STAT_CD,
        h.NO_ORD_IND,
        h.BAN_GRP_CD,
        h.BAN_GRP_ABBR_NM,
        h.BAN_GRP_NM,
        h.BAN_GRP_COVER_NM,
        h.BAN_GRP_TYP_NM,
        h.OWNER_CD,
        h.OWNER_NM,
        h.OWNER_STRUC_NM,
        h.MANAGER_CD,
        h.MANAGER_NM,
        h.MGR_STRUC_NM,
        h.ALT_BAN_GRP_CD,
        h.ALT_BAN_GRP_NM,
        h.SUPP_BRCH_NUM,
        h.GRO_SUPP_BRCH_NUM,
        h.PER_SUPP_BRCH_NUM,
        h.GM_SUPP_BRCH_NUM,
        h.SALES_REPRESENTATIVE_CD,
        h.SALES_REPRESENTATIVE_NM,
        h.LION_NATH_REP_IND,
        h.DEBTOR_CD,
        h.WS_PRICE_CD,
        h.RET_PRICE_CD,
        h.ALT_WS_PRICE_CD,
        h.MNM_PRICE_CD,
        h.PREV_MNM_PRICE_CD,
        h.HOTEL_ASSOC_IND,
        h.BOND_NUM,
        h.TAX_EXEMPT_IND,
        h.DIR_ALLOW_IND,
        h.BONUS_SCHEME_IND,
        h.GST_EXEMPT_IND,
        h.SVC_CUSTOMER_IND,
        h.CREATE_DT,
        h.ABN_NUM,
        h.HS_ITEM_TYP,
        h.HS_PROMO_GRP_CD,
        h.HS_COMMENTS_TEXT,
        h.HS_PRICE_FREQ_CD,
        h.HS_SUB_GRP_IND,
        h.HS_VERSION_IND,
        h.HS_INV_IND,
        h.HS_ORD_IND,
        h.HS_1ST_CONNECT_DT,
        h.HS_WS_CD,
        h.HS_SW_NM,
        h.LIQ_LIC_NUM,
        h.DEBTOR_OWNER_NM,
        h.LIQ_LIC_TYPE_CD,
        h.LIQ_LIC_TYPE_NM,
        h.MEGA_CHANNEL_CD,
        h.MEGA_CHANNEL_NM,
        h.CHANNEL_CD,
        h.CHANNEL_NM,
        h.SUB_CHANNEL_CD,
        h.SUB_CHANNEL_NM,
        h.BOTTLESHP_TGT_MKT,
        h.RESTR_FOOD_STYLE,
        h.RESTR_MKT_SEG_NM,
        h.CUSTOMER_OWNER_NM,
        h.USER_LOCY_TYP,
        h.MAIN_ADDRESS_LINE_1_TXT,
        h.MAIN_ADDRESS_LINE_2_TXT,
        h.MAIN_ADDRESS_SUBURB_TXT,
        h.MAIN_ADDRESS_POST_CODE_TXT,
        h.MAIN_ADDRESS_STATE_TXT,
        h.MAIN_ADDRESS_COUNTRY_TXT,
        h.TRADING_STATUS_EFF_DT,
        h.ORIGIN_COUNTRY_CD,
        h.ORIGINAL_CUSTOMER_CD,
        h.MASTER_CUSTOMER_CD,
        h.MEGA_BANNER_GROUP_CD,
        h.MEGA_BANNER_GROUP_NM,
        h.SUPER_BANNER_GROUP_CD,
        h.SUPER_BANNER_GROUP_NM,
        h.CURRENT_BANNER_GROUP_CD,
        h.CURRENT_BANNER_GROUP_NM,
        h.REPRESENTATIVE_STATUS_CD,
        h.REPRESENTATIVE_STATUS_EFF_DT,
        h.OUTLET_CD,
        h.SALES_MANAGER_CD,
        h.CUSTOMER_REPRESENTATIVE_CD,
        h.BANNER_GROUP_STATUS_CD,
        h.BANNER_GROUP_STATUS_EFF_DT,
        h.LOCAL_HOST_LOCATION_NM,
        h.SALES_REPRESENTATIVE_TYP,
        h.SALES_REPRESENTATIVE_LOOKUP_CD,
        h.BILL_TO_ADDRESS_LINE_1_TXT,
        h.BILL_TO_ADDRESS_LINE_2_TXT,
        h.BILL_TO_ADDRESS_SUBURB_TXT,
        h.BILL_TO_ADDRESS_STATE_TXT,
        h.BILL_TO_ADDRESS_POST_CODE_TXT,
        h.VILLAGE_CD,
        h.VILLAGE_DSC,
        h.BUSINESS_OWNERSHIP_CD,
        h.BUSINESS_OWNERSHIP_DSC,
        h.ERP_STORE_NUM,
        h.ERP_STORE_DSC,
        h.STORE_SMTRS,
        h.BUSINESS_TYPE_CD,
        h.BUSINESS_TYPE_DSC,
        h.CUSTOMER_CLASS_CD,
        h.CUSTOMER_CLASS_DSC,
        h.BARON_CD,
        h.TERM_CD,
        h.TERM_DESC,
        h.MSO_CD,
        h.MSO_DESC,
        h.FIRST_ORD_DT,
        h.LAST_ORD_DT,
        h.TRADE_MODEL_FLAG,
        h.INTERNAL_FLAG,
        h.CUSTOMER_INT_BRANCH,
        NULL AS APPROVED_DIRECT_SHIP,
        NULL AS ACCOUNT_STATUS_ID,
        NULL AS ALLOW_ITEM_MAP,
        NULL AS AR_CONTACT_DETAILS_NAME,
        NULL AS AR_CONTACT_DETAILS_EMAIL_ADDRESS,
        NULL AS PHONE,
        NULL AS CREDIT_LIMIT,
        NULL AS CUSTOMER_TYPE,
        NULL AS LOC,
        NULL AS AR_CONTACT_DETAILS_PHONE,
        NULL AS SHIP_TO_DETAILS_PHONE_NUMBER,
        NULL AS SHIP_TO_DETAILS_FAX_NUMBER,
        NULL AS CUSTOMER_SERVICE_EMAIL,
        NULL AS SALES_REP_NAME,
        NULL AS STORE_NUMBER,
        NULL AS EXCISE_NUMBER,
        NULL AS ACN,
        NULL AS BANK_G_TEE_AMOUNT,
        NULL AS BANK_G_TEE_END_DATE,
        NULL AS BANK_G_TEE_START_DATE,
        NULL AS LIQUOR_LIC_EXPIRY,
        NULL AS OWNERS_CONTACT_MOBILE_NUMBER,
        NULL AS OWNERS_CONTACT_PHONE_NUMBER,
        NULL AS OWNERS_DETAILS_EMAIL,
        NULL AS TRUST_ABN,
        NULL AS TOBACCO_LIC_EXPIRY,
        NULL AS STATEMENT_ID,
        NULL AS TOBACCO_GRACE_DAYS,
        NULL AS LMAA_NUMBER,
        NULL AS MAIL_BROCHURE_FLAG,
        NULL AS TOBACCO_LIC_NO,
        NULL AS PSRP_TYPE,
        NULL AS SRP_COMPLIANCE_STATUS,
        NULL AS ACCOUNT_STATEMENT,
        NULL AS ACCOUNT_STATUS_REASON,
        NULL AS AMEX_BALANCE,
        NULL AS AMEX_CHARGE_ACCOUNT,
        NULL AS CONTACT_POSTCODE,
        NULL AS CONTROL_BRANDS_PRR,
        NULL AS CREDIT_LIMIT_CHANGE_DATE,
        NULL AS CREDIT_MANAGEMENT_GROUP,
        NULL AS CS_ACCOUNT_NUM,
        NULL AS CURRENCY,
        NULL AS CUSTGROUP,
        NULL AS CUSTOMER_SUPER_GROUP,
        NULL AS DEPARTMENT,
        NULL AS DEPARTMENTVALUE,
        NULL AS EMPLOYEE_RESPONSIBLE,
        NULL AS GST_GROUP,
        NULL AS INDUSTRY_KEY,
        NULL AS INSURANCE_OR_GUARANTEE_CASH_DEPOSIT_RECEIVED,
        NULL AS INSURANCE_OR_GUARANTEE_CASH_DEPOSIT_RELEASED,
        NULL AS INSURANCE_OR_GUARANTEE_IDENTIFICATION,
        NULL AS INVOICE_ACCOUNT,
        NULL AS LINE_OF_BUSINESS,
        NULL AS LOAN_ACCOUNT,
        NULL AS LOAN_VALUE_NOT_DUE,
        NULL AS LOAN_VALUE_NOT_DUE_DATE,
        NULL AS METHOD_OF_PAYMENT,
        NULL AS MULTI_PILLAR,
        NULL AS PILLARVALUE,
        NULL AS REGISTRATION_TYPE,
        NULL AS REMITTANCE_VENDOR_ACCOUNT,
        NULL AS SEGMENT,
        NULL AS STATE_VALUE,
        NULL AS WAREHOUSE,
        NULL AS MODIFIED_DATE_AND_TIME,
        NULL AS ERP_MODIFIED_BY,
        NULL AS ERP_CREATED_BY,
        NULL AS REGISTERED_ADDRESS,
        NULL AS RETAILER_CHANNEL_ID,
        NULL AS RETAILER_CHANNEL_DESCRIPTION,
        NULL AS DUTY_FREE_CUSTOMER_FLAG,
        h.EFF_START_DT,
        h.EFF_END_DT,
        h.ACTIVE_FLAG,
        h.CREATED_BATCH_NO,
        h.UPDATED_BATCH_NO,
        h.CREATED_DT,
        h.UPDATED_DT,
        h.CREATED_BY,
        h.UPDATED_BY,
        h.SOURCE_SYSTEM_CD,
        'HANA_HISTORICAL' AS record_type
    FROM CTE_HANA h 
    WHERE h.ACTIVE_FLAG = 'N'
), CTE_HANA_ACTIVE_ONLY
as
(
-- Get all inactive customers that exists in hana and d365
SELECT
        h.CUSTOMER_SK,
        h.STORE_SK,
        h.DATAAREA_ID,
        h.CUSTOMER_CD,
        h.MN_COMP_CD,
        h.MN_COMP_NM,
        h.COUNTRY_CD,
        h.COUNTRY_NM,
        h.MNC_COMP_NM,
        h.COMP_CD,
        h.COMP_NM,
        h.BUS_PILLAR_CD,
        h.BUS_PILLAR_NM,
        h.PILLAR_STATE_CD,
        h.PILLAR_STATE_NUM,
        h.PILLAR_STATE_NM,
        h.SUPP_DIVISION_CD,
        h.SUPP_DIVISION_NM,
        h.CUSTOMER_NM,
        h.CUSTOMER_PHONE_NUM,
        h.CUSTOMER_FAX_NUM,
        h.CUSTOMER_TYP,
        h.TRADE_STAT_CD,
        h.NO_ORD_IND,
        h.BAN_GRP_CD,
        h.BAN_GRP_ABBR_NM,
        h.BAN_GRP_NM,
        h.BAN_GRP_COVER_NM,
        h.BAN_GRP_TYP_NM,
        h.OWNER_CD,
        h.OWNER_NM,
        h.OWNER_STRUC_NM,
        h.MANAGER_CD,
        h.MANAGER_NM,
        h.MGR_STRUC_NM,
        h.ALT_BAN_GRP_CD,
        h.ALT_BAN_GRP_NM,
        h.SUPP_BRCH_NUM,
        h.GRO_SUPP_BRCH_NUM,
        h.PER_SUPP_BRCH_NUM,
        h.GM_SUPP_BRCH_NUM,
        h.SALES_REPRESENTATIVE_CD,
        h.SALES_REPRESENTATIVE_NM,
        h.LION_NATH_REP_IND,
        h.DEBTOR_CD,
        h.WS_PRICE_CD,
        h.RET_PRICE_CD,
        h.ALT_WS_PRICE_CD,
        h.MNM_PRICE_CD,
        h.PREV_MNM_PRICE_CD,
        h.HOTEL_ASSOC_IND,
        h.BOND_NUM,
        h.TAX_EXEMPT_IND,
        h.DIR_ALLOW_IND,
        h.BONUS_SCHEME_IND,
        h.GST_EXEMPT_IND,
        h.SVC_CUSTOMER_IND,
        h.CREATE_DT,
        h.ABN_NUM,
        h.HS_ITEM_TYP,
        h.HS_PROMO_GRP_CD,
        h.HS_COMMENTS_TEXT,
        h.HS_PRICE_FREQ_CD,
        h.HS_SUB_GRP_IND,
        h.HS_VERSION_IND,
        h.HS_INV_IND,
        h.HS_ORD_IND,
        h.HS_1ST_CONNECT_DT,
        h.HS_WS_CD,
        h.HS_SW_NM,
        h.LIQ_LIC_NUM,
        h.DEBTOR_OWNER_NM,
        h.LIQ_LIC_TYPE_CD,
        h.LIQ_LIC_TYPE_NM,
        h.MEGA_CHANNEL_CD,
        h.MEGA_CHANNEL_NM,
        h.CHANNEL_CD,
        h.CHANNEL_NM,
        h.SUB_CHANNEL_CD,
        h.SUB_CHANNEL_NM,
        h.BOTTLESHP_TGT_MKT,
        h.RESTR_FOOD_STYLE,
        h.RESTR_MKT_SEG_NM,
        h.CUSTOMER_OWNER_NM,
        h.USER_LOCY_TYP,
        h.MAIN_ADDRESS_LINE_1_TXT,
        h.MAIN_ADDRESS_LINE_2_TXT,
        h.MAIN_ADDRESS_SUBURB_TXT,
        h.MAIN_ADDRESS_POST_CODE_TXT,
        h.MAIN_ADDRESS_STATE_TXT,
        h.MAIN_ADDRESS_COUNTRY_TXT,
        h.TRADING_STATUS_EFF_DT,
        h.ORIGIN_COUNTRY_CD,
        h.ORIGINAL_CUSTOMER_CD,
        h.MASTER_CUSTOMER_CD,
        h.MEGA_BANNER_GROUP_CD,
        h.MEGA_BANNER_GROUP_NM,
        h.SUPER_BANNER_GROUP_CD,
        h.SUPER_BANNER_GROUP_NM,
        h.CURRENT_BANNER_GROUP_CD,
        h.CURRENT_BANNER_GROUP_NM,
        h.REPRESENTATIVE_STATUS_CD,
        h.REPRESENTATIVE_STATUS_EFF_DT,
        h.OUTLET_CD,
        h.SALES_MANAGER_CD,
        h.CUSTOMER_REPRESENTATIVE_CD,
        h.BANNER_GROUP_STATUS_CD,
        h.BANNER_GROUP_STATUS_EFF_DT,
        h.LOCAL_HOST_LOCATION_NM,
        h.SALES_REPRESENTATIVE_TYP,
        h.SALES_REPRESENTATIVE_LOOKUP_CD,
        h.BILL_TO_ADDRESS_LINE_1_TXT,
        h.BILL_TO_ADDRESS_LINE_2_TXT,
        h.BILL_TO_ADDRESS_SUBURB_TXT,
        h.BILL_TO_ADDRESS_STATE_TXT,
        h.BILL_TO_ADDRESS_POST_CODE_TXT,
        h.VILLAGE_CD,
        h.VILLAGE_DSC,
        h.BUSINESS_OWNERSHIP_CD,
        h.BUSINESS_OWNERSHIP_DSC,
        h.ERP_STORE_NUM,
        h.ERP_STORE_DSC,
        h.STORE_SMTRS,
        h.BUSINESS_TYPE_CD,
        h.BUSINESS_TYPE_DSC,
        h.CUSTOMER_CLASS_CD,
        h.CUSTOMER_CLASS_DSC,
        h.BARON_CD,
        h.TERM_CD,
        h.TERM_DESC,
        h.MSO_CD,
        h.MSO_DESC,
        h.FIRST_ORD_DT,
        h.LAST_ORD_DT,
        h.TRADE_MODEL_FLAG,
        h.INTERNAL_FLAG,
        h.CUSTOMER_INT_BRANCH,
        NULL AS APPROVED_DIRECT_SHIP,
        NULL AS ACCOUNT_STATUS_ID,
        NULL AS ALLOW_ITEM_MAP,
        NULL AS AR_CONTACT_DETAILS_NAME,
        NULL AS AR_CONTACT_DETAILS_EMAIL_ADDRESS,
        NULL AS PHONE,
        NULL AS CREDIT_LIMIT,
        NULL AS CUSTOMER_TYPE,
        NULL AS LOC,
        NULL AS AR_CONTACT_DETAILS_PHONE,
        NULL AS SHIP_TO_DETAILS_PHONE_NUMBER,
        NULL AS SHIP_TO_DETAILS_FAX_NUMBER,
        NULL AS CUSTOMER_SERVICE_EMAIL,
        NULL AS SALES_REP_NAME,
        NULL AS STORE_NUMBER,
        NULL AS EXCISE_NUMBER,
        NULL AS ACN,
        NULL AS BANK_G_TEE_AMOUNT,
        NULL AS BANK_G_TEE_END_DATE,
        NULL AS BANK_G_TEE_START_DATE,
        NULL AS LIQUOR_LIC_EXPIRY,
        NULL AS OWNERS_CONTACT_MOBILE_NUMBER,
        NULL AS OWNERS_CONTACT_PHONE_NUMBER,
        NULL AS OWNERS_DETAILS_EMAIL,
        NULL AS TRUST_ABN,
        NULL AS TOBACCO_LIC_EXPIRY,
        NULL AS STATEMENT_ID,
        NULL AS TOBACCO_GRACE_DAYS,
        NULL AS LMAA_NUMBER,
        NULL AS MAIL_BROCHURE_FLAG,
        NULL AS TOBACCO_LIC_NO,
        NULL AS PSRP_TYPE,
        NULL AS SRP_COMPLIANCE_STATUS,
        NULL AS ACCOUNT_STATEMENT,
        NULL AS ACCOUNT_STATUS_REASON,
        NULL AS AMEX_BALANCE,
        NULL AS AMEX_CHARGE_ACCOUNT,
        NULL AS CONTACT_POSTCODE,
        NULL AS CONTROL_BRANDS_PRR,
        NULL AS CREDIT_LIMIT_CHANGE_DATE,
        NULL AS CREDIT_MANAGEMENT_GROUP,
        NULL AS CS_ACCOUNT_NUM,
        NULL AS CURRENCY,
        NULL AS CUSTGROUP,
        NULL AS CUSTOMER_SUPER_GROUP,
        NULL AS DEPARTMENT,
        NULL AS DEPARTMENTVALUE,
        NULL AS EMPLOYEE_RESPONSIBLE,
        NULL AS GST_GROUP,
        NULL AS INDUSTRY_KEY,
        NULL AS INSURANCE_OR_GUARANTEE_CASH_DEPOSIT_RECEIVED,
        NULL AS INSURANCE_OR_GUARANTEE_CASH_DEPOSIT_RELEASED,
        NULL AS INSURANCE_OR_GUARANTEE_IDENTIFICATION,
        NULL AS INVOICE_ACCOUNT,
        NULL AS LINE_OF_BUSINESS,
        NULL AS LOAN_ACCOUNT,
        NULL AS LOAN_VALUE_NOT_DUE,
        NULL AS LOAN_VALUE_NOT_DUE_DATE,
        NULL AS METHOD_OF_PAYMENT,
        NULL AS MULTI_PILLAR,
        NULL AS PILLARVALUE,
        NULL AS REGISTRATION_TYPE,
        NULL AS REMITTANCE_VENDOR_ACCOUNT,
        NULL AS SEGMENT,
        NULL AS STATE_VALUE,
        NULL AS WAREHOUSE,
        NULL AS MODIFIED_DATE_AND_TIME,
        NULL AS ERP_MODIFIED_BY,
        NULL AS ERP_CREATED_BY,
        NULL AS REGISTERED_ADDRESS,
        NULL AS RETAILER_CHANNEL_ID,
        NULL AS RETAILER_CHANNEL_DESCRIPTION,
        NULL AS DUTY_FREE_CUSTOMER_FLAG,
        h.EFF_START_DT,
        h.EFF_END_DT,
        h.ACTIVE_FLAG,
        h.CREATED_BATCH_NO,
        h.UPDATED_BATCH_NO,
        h.CREATED_DT,
        h.UPDATED_DT,
        h.CREATED_BY,
        h.UPDATED_BY,
        h.SOURCE_SYSTEM_CD,
        'HANA_ACTIVE' AS record_type
    FROM CTE_HANA h 
    LEFT JOIN CTE_ACTIVE_HANA_ENRICHED he on he.customer_sk = h.customer_sk
    WHERE h.ACTIVE_FLAG = 'Y'
    AND he.customer_sk IS NULL
),
CTE_COMBINED AS (
    SELECT * FROM CTE_HANA_ACTIVE_ONLY
    UNION ALL
    SELECT * FROM CTE_ACTIVE_HANA_ENRICHED
    UNION ALL
    SELECT * FROM CTE_HANA_HISTORICAL
    UNION ALL
    SELECT * FROM CTE_D365_ONLY
)
select --top 10 * --count(*)
CUSTOMER_SK AS customer_sk,
STORE_SK AS store_sk,
DATAAREA_ID AS dataarea_id,
CUSTOMER_CD AS customer_cd,
MN_COMP_CD AS mn_comp_cd,
MN_COMP_NM AS mn_comp_nm,
COUNTRY_CD AS country_cd,
COUNTRY_NM AS country_nm,
MNC_COMP_NM AS mnc_comp_nm,
COMP_CD AS comp_cd,
COMP_NM AS comp_nm,
BUS_PILLAR_CD AS bus_pillar_cd,
BUS_PILLAR_NM AS bus_pillar_nm,
PILLAR_STATE_CD AS pillar_state_cd,
PILLAR_STATE_NUM AS pillar_state_num,
PILLAR_STATE_NM AS pillar_state_nm,
SUPP_DIVISION_CD AS supp_division_cd,
SUPP_DIVISION_NM AS supp_division_nm,
CUSTOMER_NM AS customer_nm,
CUSTOMER_PHONE_NUM AS customer_phone_num,
CUSTOMER_FAX_NUM AS customer_fax_num,
CUSTOMER_TYP AS customer_typ,
TRADE_STAT_CD AS trade_stat_cd,
NO_ORD_IND AS no_ord_ind,
BAN_GRP_CD AS ban_grp_cd,
BAN_GRP_ABBR_NM AS ban_grp_abbr_nm,
BAN_GRP_NM AS ban_grp_nm,
BAN_GRP_COVER_NM AS ban_grp_cover_nm,
BAN_GRP_TYP_NM AS ban_grp_typ_nm,
OWNER_CD AS owner_cd,
OWNER_NM AS owner_nm,
OWNER_STRUC_NM AS owner_struc_nm,
MANAGER_CD AS manager_cd,
MANAGER_NM AS manager_nm,
MGR_STRUC_NM AS mgr_struc_nm,
ALT_BAN_GRP_CD AS alt_ban_grp_cd,
ALT_BAN_GRP_NM AS alt_ban_grp_nm,
SUPP_BRCH_NUM AS supp_brch_num,
GRO_SUPP_BRCH_NUM AS gro_supp_brch_num,
PER_SUPP_BRCH_NUM AS per_supp_brch_num,
GM_SUPP_BRCH_NUM AS gm_supp_brch_num,
SALES_REPRESENTATIVE_CD AS sales_representative_cd,
SALES_REPRESENTATIVE_NM AS sales_representative_nm,
LION_NATH_REP_IND AS lion_nath_rep_ind,
DEBTOR_CD AS debtor_cd,
WS_PRICE_CD AS ws_price_cd,
RET_PRICE_CD AS ret_price_cd,
ALT_WS_PRICE_CD AS alt_ws_price_cd,
MNM_PRICE_CD AS mnm_price_cd,
PREV_MNM_PRICE_CD AS prev_mnm_price_cd,
HOTEL_ASSOC_IND AS hotel_assoc_ind,
BOND_NUM AS bond_num,
TAX_EXEMPT_IND AS tax_exempt_ind,
DIR_ALLOW_IND AS dir_allow_ind,
BONUS_SCHEME_IND AS bonus_scheme_ind,
GST_EXEMPT_IND AS gst_exempt_ind,
SVC_CUSTOMER_IND AS svc_customer_ind,
CREATE_DT AS create_dt,
ABN_NUM AS abn_num,
HS_ITEM_TYP AS hs_item_typ,
HS_PROMO_GRP_CD AS hs_promo_grp_cd,
HS_COMMENTS_TEXT AS hs_comments_text,
HS_PRICE_FREQ_CD AS hs_price_freq_cd,
HS_SUB_GRP_IND AS hs_sub_grp_ind,
HS_VERSION_IND AS hs_version_ind,
HS_INV_IND AS hs_inv_ind,
HS_ORD_IND AS hs_ord_ind,
HS_1ST_CONNECT_DT AS hs_1st_connect_dt,
HS_WS_CD AS hs_ws_cd,
HS_SW_NM AS hs_sw_nm,
LIQ_LIC_NUM AS liq_lic_num,
DEBTOR_OWNER_NM AS debtor_owner_nm,
LIQ_LIC_TYPE_CD AS liq_lic_type_cd,
LIQ_LIC_TYPE_NM AS liq_lic_type_nm,
MEGA_CHANNEL_CD AS mega_channel_cd,
MEGA_CHANNEL_NM AS mega_channel_nm,
CHANNEL_CD AS channel_cd,
CHANNEL_NM AS channel_nm,
SUB_CHANNEL_CD AS sub_channel_cd,
SUB_CHANNEL_NM AS sub_channel_nm,
BOTTLESHP_TGT_MKT AS bottleshp_tgt_mkt,
RESTR_FOOD_STYLE AS restr_food_style,
RESTR_MKT_SEG_NM AS restr_mkt_seg_nm,
CUSTOMER_OWNER_NM AS customer_owner_nm,
USER_LOCY_TYP AS user_locy_typ,
MAIN_ADDRESS_LINE_1_TXT AS main_address_line_1_txt,
MAIN_ADDRESS_LINE_2_TXT AS main_address_line_2_txt,
MAIN_ADDRESS_SUBURB_TXT AS main_address_suburb_txt,
MAIN_ADDRESS_POST_CODE_TXT AS main_address_post_code_txt,
MAIN_ADDRESS_STATE_TXT AS main_address_state_txt,
MAIN_ADDRESS_COUNTRY_TXT AS main_address_country_txt,
TRADING_STATUS_EFF_DT AS trading_status_eff_dt,
ORIGIN_COUNTRY_CD AS origin_country_cd,
ORIGINAL_CUSTOMER_CD AS original_customer_cd,
MASTER_CUSTOMER_CD AS master_customer_cd,
MEGA_BANNER_GROUP_CD AS mega_banner_group_cd,
MEGA_BANNER_GROUP_NM AS mega_banner_group_nm,
SUPER_BANNER_GROUP_CD AS super_banner_group_cd,
SUPER_BANNER_GROUP_NM AS super_banner_group_nm,
CURRENT_BANNER_GROUP_CD AS current_banner_group_cd,
CURRENT_BANNER_GROUP_NM AS current_banner_group_nm,
REPRESENTATIVE_STATUS_CD AS representative_status_cd,
REPRESENTATIVE_STATUS_EFF_DT AS representative_status_eff_dt,
OUTLET_CD AS outlet_cd,
SALES_MANAGER_CD AS sales_manager_cd,
CUSTOMER_REPRESENTATIVE_CD AS customer_representative_cd,
BANNER_GROUP_STATUS_CD AS banner_group_status_cd,
BANNER_GROUP_STATUS_EFF_DT AS banner_group_status_eff_dt,
LOCAL_HOST_LOCATION_NM AS local_host_location_nm,
SALES_REPRESENTATIVE_TYP AS sales_representative_typ,
SALES_REPRESENTATIVE_LOOKUP_CD AS sales_representative_lookup_cd,
BILL_TO_ADDRESS_LINE_1_TXT AS bill_to_address_line_1_txt,
BILL_TO_ADDRESS_LINE_2_TXT AS bill_to_address_line_2_txt,
BILL_TO_ADDRESS_SUBURB_TXT AS bill_to_address_suburb_txt,
BILL_TO_ADDRESS_STATE_TXT AS bill_to_address_state_txt,
BILL_TO_ADDRESS_POST_CODE_TXT AS bill_to_address_post_code_txt,
VILLAGE_CD AS village_cd,
VILLAGE_DSC AS village_dsc,
BUSINESS_OWNERSHIP_CD AS business_ownership_cd,
BUSINESS_OWNERSHIP_DSC AS business_ownership_dsc,
ERP_STORE_NUM AS erp_store_num,
ERP_STORE_DSC AS erp_store_dsc,
STORE_SMTRS AS store_smtrs,
BUSINESS_TYPE_CD AS business_type_cd,
BUSINESS_TYPE_DSC AS business_type_dsc,
CUSTOMER_CLASS_CD AS customer_class_cd,
CUSTOMER_CLASS_DSC AS customer_class_dsc,
BARON_CD AS baron_cd,
TERM_CD AS term_cd,
TERM_DESC AS term_desc,
MSO_CD AS mso_cd,
MSO_DESC AS mso_desc,
FIRST_ORD_DT AS first_ord_dt,
LAST_ORD_DT AS last_ord_dt,
TRADE_MODEL_FLAG AS trade_model_flag,
INTERNAL_FLAG AS internal_flag,
CUSTOMER_INT_BRANCH AS customer_int_branch,
APPROVED_DIRECT_SHIP AS approved_direct_ship,
ACCOUNT_STATUS_ID AS account_status_id,
ALLOW_ITEM_MAP AS allow_item_map,
AR_CONTACT_DETAILS_NAME AS ar_contact_details_name,
AR_CONTACT_DETAILS_EMAIL_ADDRESS AS ar_contact_details_email_address,
PHONE AS phone,
CREDIT_LIMIT AS credit_limit,
CUSTOMER_TYPE AS customer_type,
LOC AS loc,
AR_CONTACT_DETAILS_PHONE AS ar_contact_details_phone,
SHIP_TO_DETAILS_PHONE_NUMBER AS ship_to_details_phone_number,
SHIP_TO_DETAILS_FAX_NUMBER AS ship_to_details_fax_number,
CUSTOMER_SERVICE_EMAIL AS customer_service_email,
SALES_REP_NAME AS sales_rep_name,
STORE_NUMBER AS store_number,
EXCISE_NUMBER AS excise_number,
ACN AS acn,
BANK_G_TEE_AMOUNT AS bank_g_tee_amount,
BANK_G_TEE_END_DATE AS bank_g_tee_end_date,
BANK_G_TEE_START_DATE AS bank_g_tee_start_date,
LIQUOR_LIC_EXPIRY AS liquor_lic_expiry,
OWNERS_CONTACT_MOBILE_NUMBER AS owners_contact_mobile_number,
OWNERS_CONTACT_PHONE_NUMBER AS owners_contact_phone_number,
OWNERS_DETAILS_EMAIL AS owners_details_email,
TRUST_ABN AS trust_abn,
TOBACCO_LIC_EXPIRY AS tobacco_lic_expiry,
STATEMENT_ID AS statement_id,
TOBACCO_GRACE_DAYS AS tobacco_grace_days,
LMAA_NUMBER AS lmaa_number,
MAIL_BROCHURE_FLAG AS mail_brochure_flag,
TOBACCO_LIC_NO AS tobacco_lic_no,
PSRP_TYPE AS psrp_type,
SRP_COMPLIANCE_STATUS AS srp_compliance_status,
ACCOUNT_STATEMENT AS account_statement,
ACCOUNT_STATUS_REASON AS account_status_reason,
AMEX_BALANCE AS amex_balance,
AMEX_CHARGE_ACCOUNT AS amex_charge_account,
CONTACT_POSTCODE AS contact_postcode,
CONTROL_BRANDS_PRR AS control_brands_prr,
CREDIT_LIMIT_CHANGE_DATE AS credit_limit_change_date,
CREDIT_MANAGEMENT_GROUP AS credit_management_group,
CS_ACCOUNT_NUM AS cs_account_num,
CURRENCY AS currency,
CUSTGROUP AS custgroup,
CUSTOMER_SUPER_GROUP AS customer_super_group,
DEPARTMENT AS department,
DEPARTMENTVALUE AS departmentvalue,
EMPLOYEE_RESPONSIBLE AS employee_responsible,
GST_GROUP AS gst_group,
INDUSTRY_KEY AS industry_key,
INSURANCE_OR_GUARANTEE_CASH_DEPOSIT_RECEIVED AS insurance_or_guarantee_cash_deposit_received,
INSURANCE_OR_GUARANTEE_CASH_DEPOSIT_RELEASED AS insurance_or_guarantee_cash_deposit_released,
INSURANCE_OR_GUARANTEE_IDENTIFICATION AS insurance_or_guarantee_identification,
INVOICE_ACCOUNT AS invoice_account,
LINE_OF_BUSINESS AS line_of_business,
LOAN_ACCOUNT AS loan_account,
LOAN_VALUE_NOT_DUE AS loan_value_not_due,
LOAN_VALUE_NOT_DUE_DATE AS loan_value_not_due_date,
METHOD_OF_PAYMENT AS method_of_payment,
MULTI_PILLAR AS multi_pillar,
PILLARVALUE AS pillarvalue,
REGISTRATION_TYPE AS registration_type,
REMITTANCE_VENDOR_ACCOUNT AS remittance_vendor_account,
SEGMENT AS segment,
STATE_VALUE AS state_value,
WAREHOUSE AS warehouse,
MODIFIED_DATE_AND_TIME AS modified_date_and_time,
ERP_MODIFIED_BY AS erp_modified_by,
ERP_CREATED_BY AS erp_created_by,
REGISTERED_ADDRESS AS registered_address,
RETAILER_CHANNEL_ID AS retailer_channel_id,
RETAILER_CHANNEL_DESCRIPTION AS retailer_channel_description,
DUTY_FREE_CUSTOMER_FLAG AS duty_free_customer_flag,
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
record_type
from CTE_COMBINED'''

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
# MAGIC         SET spark.sql.legacy.parquet.datetimeRebaseModeInWrite = LEGACY

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC         SET spark.sql.legacy.parquet.datetimeRebaseModeInRead = LEGACY

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC         create or replace table lh_cdm_int.dim_customer_base
# MAGIC       as
# MAGIC with CTE_DELIVERY AS
# MAGIC (
# MAGIC SELECT 
# MAGIC     party,
# MAGIC     street,
# MAGIC     countryregionid,
# MAGIC     city,
# MAGIC     state,
# MAGIC     zipcode
# MAGIC FROM
# MAGIC         (SELECT ROW_NUMBER() Over(PARTITION BY dlvpartyLocation.party order by dlvpartyLocation.party) as rn,
# MAGIC         dlvpartyLocation.party  as party ,
# MAGIC 		dlvlogisticsPostalAddress.street as street,
# MAGIC 		dlvlogisticsPostalAddress.countryregionid as countryregionid,
# MAGIC 		dlvlogisticsPostalAddress.city as city,
# MAGIC 		dlvlogisticsPostalAddress.state as state,
# MAGIC 		dlvlogisticsPostalAddress.zipcode as zipcode
# MAGIC FROM lh_sc_d365.logisticspostaladdress as dlvlogisticsPostalAddress 
# MAGIC         LEFT JOIN lh_sc_d365.logisticslocation as dlvlocation 
# MAGIC             ON dlvlocation.recid    = dlvlogisticsPostalAddress.location
# MAGIC         JOIN lh_sc_d365.dirpartylocation as dlvpartyLocation 
# MAGIC             ON  dlvpartyLocation.location  = dlvlocation.recid 
# MAGIC         LEFT JOIN lh_sc_d365.dirpartylocationrole as dlvpartyLocationRole 
# MAGIC             ON   dlvpartyLocationRole.partylocation   = dlvpartyLocation.recid and
# MAGIC                 dlvpartyLocationRole.locationrole    = dlvpartyLocation.recid
# MAGIC         LEFT JOIN
# MAGIC         (SELECT dplrd.*,llrd.name as llrd_name,llrd.type as llrd_type from lh_sc_d365.dirpartylocationrole  dplrd
# MAGIC             INNER JOIN lh_sc_d365.logisticslocationrole llrd  
# MAGIC             ON llrd.recid=dplrd.locationrole
# MAGIC             AND llrd.type = 2 ) dplrdi
# MAGIC         ON dplrdi.partylocation=dlvpartyLocation.recid  
# MAGIC WHERE  
# MAGIC     dlvlogisticsPostalAddress.validfrom <= (CURRENT_TIMESTAMP())
# MAGIC     AND dlvlogisticsPostalAddress.validto >= (CURRENT_TIMESTAMP())
# MAGIC     AND llrd_type = 2
# MAGIC     ) D
# MAGIC     WHERE rn=1
# MAGIC ),
# MAGIC CTE_INVOICE AS
# MAGIC (
# MAGIC SELECT 
# MAGIC     party,
# MAGIC     street,
# MAGIC     countryregionid,
# MAGIC     city,
# MAGIC     state,
# MAGIC     zipcode
# MAGIC FROM
# MAGIC         (SELECT ROW_NUMBER() Over(PARTITION BY invpartyLocation.party order by invpartyLocation.party) as rn,
# MAGIC         invpartyLocation.party  as party ,
# MAGIC 		invlogisticsPostalAddress.street as street,
# MAGIC 		invlogisticsPostalAddress.countryregionid as countryregionid,
# MAGIC 		invlogisticsPostalAddress.city as city,
# MAGIC 		invlogisticsPostalAddress.state as state,
# MAGIC 		invlogisticsPostalAddress.zipcode as zipcode
# MAGIC FROM lh_sc_d365.logisticspostaladdress as invlogisticsPostalAddress 
# MAGIC         LEFT JOIN lh_sc_d365.logisticslocation as invlocation 
# MAGIC             ON invlocation.recid    = invlogisticsPostalAddress.location
# MAGIC         JOIN lh_sc_d365.dirpartylocation as invpartyLocation 
# MAGIC             ON  invpartyLocation.location  = invlocation.recid 
# MAGIC         LEFT JOIN lh_sc_d365.dirpartylocationrole as invpartyLocationRole 
# MAGIC             ON   invpartyLocationRole.partylocation   = invpartyLocation.recid and
# MAGIC                 invpartyLocationRole.locationrole    = invpartyLocation.recid
# MAGIC         LEFT JOIN
# MAGIC         (SELECT dplrii.*,llri.name as llri_name,llri.type as llri_type from lh_sc_d365.dirpartylocationrole  dplrii
# MAGIC             INNER JOIN lh_sc_d365.logisticslocationrole llri  
# MAGIC             ON llri.recid=dplrii.locationrole
# MAGIC             AND llri.type = 1 ) dplri
# MAGIC         ON dplri.partylocation=invpartyLocation.recid  
# MAGIC WHERE  
# MAGIC     invlogisticsPostalAddress.validfrom <= (CURRENT_TIMESTAMP())
# MAGIC     AND invlogisticsPostalAddress.validto >= (CURRENT_TIMESTAMP())
# MAGIC     AND llri_type =1
# MAGIC     ) D
# MAGIC     WHERE rn=1
# MAGIC ),
# MAGIC CTE_BUSINESS AS
# MAGIC (
# MAGIC SELECT 
# MAGIC     party,
# MAGIC     street,
# MAGIC     countryregionid,
# MAGIC     city,
# MAGIC     state,
# MAGIC     zipcode,
# MAGIC     address
# MAGIC FROM
# MAGIC         (SELECT ROW_NUMBER() Over(PARTITION BY buspartyLocation.party order by buspartyLocation.party) as rn,
# MAGIC         buspartyLocation.party  as party ,
# MAGIC 		buslogisticsPostalAddress.street as street,
# MAGIC 		buslogisticsPostalAddress.countryregionid as countryregionid,
# MAGIC 		buslogisticsPostalAddress.city as city,
# MAGIC 		buslogisticsPostalAddress.state as state,
# MAGIC 		buslogisticsPostalAddress.zipcode as zipcode,
# MAGIC         buslogisticsPostalAddress.address as address
# MAGIC FROM lh_sc_d365.logisticspostaladdress as buslogisticsPostalAddress 
# MAGIC         LEFT JOIN lh_sc_d365.logisticslocation as buslocation 
# MAGIC             ON buslocation.recid    = buslogisticsPostalAddress.location
# MAGIC         JOIN lh_sc_d365.dirpartylocation as buspartyLocation 
# MAGIC             ON  buspartyLocation.location  = buslocation.recid
# MAGIC             AND isprimary=1
# MAGIC         LEFT JOIN lh_sc_d365.dirpartylocationrole as buspartyLocationRole 
# MAGIC             ON   buspartyLocationRole.partylocation   = buspartyLocation.recid and
# MAGIC                 buspartyLocationRole.locationrole    = buspartyLocation.recid
# MAGIC         LEFT JOIN
# MAGIC         (SELECT dplrb.*,llrb.name as llrb_name,llrb.type as llrb_type from lh_sc_d365.dirpartylocationrole  dplrb
# MAGIC             INNER JOIN lh_sc_d365.logisticslocationrole llrb 
# MAGIC             ON llrb.recid=dplrb.locationrole
# MAGIC             AND llrb.type = 9 ) dplrbi
# MAGIC         ON dplrbi.partylocation=buspartyLocation.recid  
# MAGIC WHERE  
# MAGIC     buslogisticsPostalAddress.validfrom <= (CURRENT_TIMESTAMP())
# MAGIC     AND buslogisticsPostalAddress.validto >= (CURRENT_TIMESTAMP())
# MAGIC     AND llrb_type =9
# MAGIC     ) D
# MAGIC     WHERE rn=1
# MAGIC ),
# MAGIC CTE_D365 AS 
# MAGIC (
# MAGIC SELECT --count(*)
# MAGIC NULL AS CUSTOMER_SK,
# MAGIC NULL AS STORE_SK,
# MAGIC ct.dataareaid AS DATAAREA_ID,
# MAGIC ct.accountnum AS CUSTOMER_CD,
# MAGIC NULL AS MN_COMP_CD,
# MAGIC NULL AS MN_COMP_NM,
# MAGIC cd.countryregionid AS COUNTRY_CD,
# MAGIC NULL AS COUNTRY_NM,
# MAGIC NULL AS MNC_COMP_NM,
# MAGIC NULL AS COMP_CD,
# MAGIC dpt.name AS COMP_NM,
# MAGIC miks.met_businesspillar AS BUS_PILLAR_CD, 
# MAGIC NULL AS BUS_PILLAR_NM,
# MAGIC cd.state AS PILLAR_STATE_CD,
# MAGIC las.metstateprefixstr AS PILLAR_STATE_NUM,
# MAGIC las.name AS PILLAR_STATE_NM,
# MAGIC NULL AS SUPP_DIVISION_CD,
# MAGIC NULL AS SUPP_DIVISION_NM,
# MAGIC dpt.name AS CUSTOMER_NM,
# MAGIC leap.locator AS CUSTOMER_PHONE_NUM,
# MAGIC leaf.locator AS CUSTOMER_FAX_NUM,
# MAGIC NULL AS CUSTOMER_TYP,
# MAGIC NULL AS TRADE_STAT_CD,
# MAGIC CASE ct.blocked WHEN '0' THEN 'N' ELSE 'Y' END AS NO_ORD_IND,
# MAGIC ct.metcustopergroupid AS BAN_GRP_CD,
# MAGIC NULL AS BAN_GRP_ABBR_NM,
# MAGIC mcog.description AS BAN_GRP_NM,
# MAGIC NULL AS BAN_GRP_COVER_NM,
# MAGIC NULL AS BAN_GRP_TYP_NM,
# MAGIC NULL AS OWNER_CD,
# MAGIC NULL AS OWNER_NM,
# MAGIC NULL AS OWNER_STRUC_NM,
# MAGIC NULL AS MANAGER_CD,
# MAGIC NULL AS MANAGER_NM,
# MAGIC NULL AS MGR_STRUC_NM,
# MAGIC NULL AS ALT_BAN_GRP_CD,
# MAGIC NULL AS ALT_BAN_GRP_NM,
# MAGIC NULL AS SUPP_BRCH_NUM,
# MAGIC NULL AS GRO_SUPP_BRCH_NUM,
# MAGIC NULL AS PER_SUPP_BRCH_NUM,
# MAGIC NULL AS GM_SUPP_BRCH_NUM,
# MAGIC mct.salesrepcode AS SALES_REPRESENTATIVE_CD,
# MAGIC mct.salesrepname AS SALES_REPRESENTATIVE_NM,
# MAGIC NULL AS LION_NATH_REP_IND,
# MAGIC NULL AS DEBTOR_CD,
# MAGIC NULL AS WS_PRICE_CD,
# MAGIC NULL AS RET_PRICE_CD,
# MAGIC NULL AS ALT_WS_PRICE_CD,
# MAGIC NULL AS MNM_PRICE_CD,
# MAGIC NULL AS PREV_MNM_PRICE_CD,
# MAGIC NULL AS HOTEL_ASSOC_IND,
# MAGIC mct.bondnumber AS BOND_NUM,
# MAGIC NULL AS TAX_EXEMPT_IND,
# MAGIC NULL AS DIR_ALLOW_IND,
# MAGIC NULL AS BONUS_SCHEME_IND,
# MAGIC NULL AS GST_EXEMPT_IND,
# MAGIC NULL AS SVC_CUSTOMER_IND,
# MAGIC ct.createddatetime AS CREATE_DT,
# MAGIC ct.vatnum AS ABN_NUM,
# MAGIC NULL AS HS_ITEM_TYP,
# MAGIC NULL AS HS_PROMO_GRP_CD,
# MAGIC NULL AS HS_COMMENTS_TEXT,
# MAGIC NULL AS HS_PRICE_FREQ_CD,
# MAGIC NULL AS HS_SUB_GRP_IND,
# MAGIC NULL AS HS_VERSION_IND,
# MAGIC NULL AS HS_INV_IND,
# MAGIC NULL AS HS_ORD_IND,
# MAGIC NULL AS HS_1ST_CONNECT_DT,
# MAGIC NULL AS HS_WS_CD,
# MAGIC NULL AS HS_SW_NM,
# MAGIC COALESCE(mcl_l.licencenumber,NULL) AS LIQ_LIC_NUM,
# MAGIC NULL AS DEBTOR_OWNER_NM,
# MAGIC COALESCE(mcl_l.licencecategory,NULL) AS LIQ_LIC_TYPE_CD,
# MAGIC CASE WHEN mcl_l.licencecategory = 0 THEN 'Blank' 
# MAGIC      WHEN mcl_l.licencecategory = 1 THEN 'Retail' 
# MAGIC      WHEN mcl_l.licencecategory = 2 THEN 'Supplier/Wholesale' 
# MAGIC      WHEN mcl_l.licencecategory = 3 THEN 'Booth/Permit' 
# MAGIC      WHEN mcl_l.licencecategory = 4 THEN 'Exempt' 
# MAGIC      WHEN mcl_l.licencecategory = 5 THEN 'Diplomatic' 
# MAGIC      WHEN mcl_l.licencecategory = 6 THEN 'Government' 
# MAGIC      WHEN mcl_l.licencecategory = 7 THEN 'Export' 
# MAGIC      WHEN mcl_l.licencecategory = 8 THEN 'Internal/Staff' 
# MAGIC      WHEN mcl_l.licencecategory = 9 THEN 'Unlicenced' 
# MAGIC      ELSE NULL END AS LIQ_LIC_TYPE_NM,
# MAGIC NULL AS MEGA_CHANNEL_CD,
# MAGIC NULL AS MEGA_CHANNEL_NM,
# MAGIC mct.retailerchannelid AS CHANNEL_CD,
# MAGIC sbrcg.description AS CHANNEL_NM,
# MAGIC NULL AS SUB_CHANNEL_CD,
# MAGIC NULL AS SUB_CHANNEL_NM,
# MAGIC NULL AS BOTTLESHP_TGT_MKT,
# MAGIC NULL AS RESTR_FOOD_STYLE,
# MAGIC NULL AS RESTR_MKT_SEG_NM,
# MAGIC NULL AS CUSTOMER_OWNER_NM,
# MAGIC NULL AS USER_LOCY_TYP,
# MAGIC cd.street AS MAIN_ADDRESS_LINE_1_TXT,
# MAGIC NULL AS MAIN_ADDRESS_LINE_2_TXT,
# MAGIC cd.city AS MAIN_ADDRESS_SUBURB_TXT,
# MAGIC cd.zipcode AS MAIN_ADDRESS_POST_CODE_TXT,
# MAGIC cd.state AS MAIN_ADDRESS_STATE_TXT,
# MAGIC cd.countryregionid AS MAIN_ADDRESS_COUNTRY_TXT,
# MAGIC NULL AS TRADING_STATUS_EFF_DT,
# MAGIC NULL AS ORIGIN_COUNTRY_CD,
# MAGIC NULL AS ORIGINAL_CUSTOMER_CD,
# MAGIC NULL AS MASTER_CUSTOMER_CD,
# MAGIC NULL AS MEGA_BANNER_GROUP_CD,
# MAGIC NULL AS MEGA_BANNER_GROUP_NM,
# MAGIC CASE WHEN ertv.name = 'Customer Super Group' THEN ertv.textvalue ELSE NULL END AS SUPER_BANNER_GROUP_CD,
# MAGIC CASE WHEN ertv.name = 'Customer Super Group' THEN ertv.textvalue ELSE NULL END AS SUPER_BANNER_GROUP_NM,
# MAGIC NULL AS CURRENT_BANNER_GROUP_CD,
# MAGIC NULL AS CURRENT_BANNER_GROUP_NM,
# MAGIC NULL AS REPRESENTATIVE_STATUS_CD,
# MAGIC NULL AS REPRESENTATIVE_STATUS_EFF_DT,
# MAGIC NULL AS OUTLET_CD,
# MAGIC NULL AS SALES_MANAGER_CD,
# MAGIC NULL AS CUSTOMER_REPRESENTATIVE_CD,
# MAGIC NULL AS BANNER_GROUP_STATUS_CD,
# MAGIC NULL AS BANNER_GROUP_STATUS_EFF_DT,
# MAGIC NULL AS LOCAL_HOST_LOCATION_NM,
# MAGIC NULL AS SALES_REPRESENTATIVE_TYP,
# MAGIC NULL AS SALES_REPRESENTATIVE_LOOKUP_CD,
# MAGIC cin.street AS BILL_TO_ADDRESS_LINE_1_TXT,
# MAGIC NULL AS BILL_TO_ADDRESS_LINE_2_TXT,
# MAGIC cin.city AS BILL_TO_ADDRESS_SUBURB_TXT,
# MAGIC cin.state AS BILL_TO_ADDRESS_STATE_TXT,
# MAGIC cin.zipcode AS BILL_TO_ADDRESS_POST_CODE_TXT,
# MAGIC NULL AS VILLAGE_CD,
# MAGIC NULL AS VILLAGE_DSC,
# MAGIC NULL AS BUSINESS_OWNERSHIP_CD,
# MAGIC NULL AS BUSINESS_OWNERSHIP_DSC,
# MAGIC mct.storeid AS ERP_STORE_NUM,
# MAGIC mst.storename AS ERP_STORE_DSC,
# MAGIC NULL AS STORE_SMTRS,
# MAGIC NULL AS BUSINESS_TYPE_CD,
# MAGIC NULL AS BUSINESS_TYPE_DSC,
# MAGIC NULL AS CUSTOMER_CLASS_CD,
# MAGIC NULL AS CUSTOMER_CLASS_DSC,
# MAGIC NULL AS BARON_CD,
# MAGIC ct.paymtermid AS TERM_CD,
# MAGIC pt.description AS TERM_DESC,
# MAGIC ct.companychainid AS MSO_CD,
# MAGIC sbrcg.description AS MSO_DESC,
# MAGIC mst.custfirstorderdate AS FIRST_ORD_DT,
# MAGIC NULL AS LAST_ORD_DT,
# MAGIC NULL AS TRADE_MODEL_FLAG,
# MAGIC CASE ct.custgroup WHEN 'MT11' THEN 'Y' ELSE 'N' END AS INTERNAL_FLAG,
# MAGIC NULL AS CUSTOMER_INT_BRANCH,
# MAGIC -- Additional D365 fields not in HANA
# MAGIC CASE WHEN mct.allowchargethrough = 0 THEN 'No' Else 'Yes' END AS APPROVED_DIRECT_SHIP,
# MAGIC ct.credmanaccountstatusid AS ACCOUNT_STATUS_ID,
# MAGIC cvei.externalitemid AS ALLOW_ITEM_MAP,
# MAGIC dpt.name AS AR_CONTACT_DETAILS_NAME,
# MAGIC CASE WHEN leae.electronicaddressroles LIKE '%Statement%' THEN leae.locator ELSE NULL END AS AR_CONTACT_DETAILS_EMAIL_ADDRESS,
# MAGIC CASE WHEN leap.electronicaddressroles LIKE '%Bill to%' THEN leap.locator ELSE NULL END AS PHONE,
# MAGIC ct.creditmax AS CREDIT_LIMIT,
# MAGIC mct.customertype AS CUSTOMER_TYPE,
# MAGIC ct.inventsiteid AS LOC,
# MAGIC CASE WHEN leap.electronicaddressroles LIKE '%Statement%' THEN leap.locator ELSE NULL END AS AR_CONTACT_DETAILS_PHONE,
# MAGIC CASE WHEN leap.electronicaddressroles LIKE '%Delivery%' THEN leap.locator ELSE NULL END AS SHIP_TO_DETAILS_PHONE_NUMBER,
# MAGIC CASE WHEN leaf.electronicaddressroles LIKE '%Delivery%' THEN leaf.locator ELSE NULL END AS SHIP_TO_DETAILS_FAX_NUMBER,
# MAGIC CASE WHEN leae.electronicaddressroles LIKE '%Delivery%' THEN leae.locator ELSE NULL END AS CUSTOMER_SERVICE_EMAIL,
# MAGIC mct.salesrepname AS SALES_REP_NAME,
# MAGIC CASE WHEN ertv.name = 'Store number' THEN ertv.textvalue ELSE NULL END AS STORE_NUMBER,
# MAGIC mct.excisenumber AS EXCISE_NUMBER,
# MAGIC tr.registrationnumber AS ACN,
# MAGIC cmcgi.value AS BANK_G_TEE_AMOUNT,
# MAGIC cmcgi.validto AS BANK_G_TEE_END_DATE,
# MAGIC cmcgi.validfrom AS BANK_G_TEE_START_DATE,
# MAGIC COALESCE(mcl_l.licenceexpirydate,NULL) AS LIQUOR_LIC_EXPIRY,
# MAGIC CASE WHEN leap.electronicaddressroles LIKE '%Business%' THEN leap.locator ELSE NULL END AS OWNERS_CONTACT_MOBILE_NUMBER,
# MAGIC CASE WHEN leap.electronicaddressroles LIKE '%Business%' THEN leap.locator ELSE NULL END AS OWNERS_CONTACT_PHONE_NUMBER,
# MAGIC CASE WHEN leae.electronicaddressroles LIKE '%Business%' THEN leae.locator ELSE NULL END AS OWNERS_DETAILS_EMAIL,
# MAGIC tr.registrationnumber AS TRUST_ABN,
# MAGIC COALESCE(mcl_t.licenceexpirydate,NULL) AS TOBACCO_LIC_EXPIRY,
# MAGIC ct.accountstatement AS STATEMENT_ID,
# MAGIC mct.tobaccopaymtermid AS TOBACCO_GRACE_DAYS,
# MAGIC mcl_l.industryidentifier AS LMAA_NUMBER, 
# MAGIC CASE WHEN ertv.name = 'Mail Brochure' THEN ertv.booleanvalue ELSE NULL END AS MAIL_BROCHURE_FLAG,
# MAGIC COALESCE(mcl_t.licencenumber,NULL) AS TOBACCO_LIC_NO,
# MAGIC CASE WHEN ertv.name = 'PSRP Type' THEN ertv.textvalue ELSE NULL END AS PSRP_TYPE,
# MAGIC CASE WHEN ertv.name = 'SRP compliance' THEN ertv.booleanvalue ELSE NULL END AS SRP_COMPLIANCE_STATUS,
# MAGIC ct.accountstatement AS ACCOUNT_STATEMENT,
# MAGIC ct.credmanstatusreasonid AS ACCOUNT_STATUS_REASON,
# MAGIC mct.amexbalance AS AMEX_BALANCE,
# MAGIC mct.amexchargeaccount AS AMEX_CHARGE_ACCOUNT,
# MAGIC cd.zipcode AS CONTACT_POSTCODE,
# MAGIC CASE WHEN ertv.name = 'Control Brands (PRR)' THEN ertv.booleanvalue ELSE NULL END AS CONTROL_BRANDS_PRR,
# MAGIC ct.credmancreditlimitdate AS CREDIT_LIMIT_CHANGE_DATE,
# MAGIC ct.credmangroupid AS CREDIT_MANAGEMENT_GROUP,
# MAGIC mct.csaccountnum AS CS_ACCOUNT_NUM,
# MAGIC ct.currency AS CURRENCY,
# MAGIC cg.custgroup AS CUSTGROUP,
# MAGIC CASE WHEN ertv.name = 'Customer Super Group' THEN ertv.textvalue ELSE NULL END AS CUSTOMER_SUPER_GROUP,
# MAGIC CASE WHEN da.name = 'department' THEN davsi.displayvalue ELSE NULL END AS DEPARTMENT,
# MAGIC CASE WHEN da.name = 'departmentvalue' THEN davsi.displayvalue ELSE NULL END AS DEPARTMENTVALUE,
# MAGIC hcmw.personnelnumber AS EMPLOYEE_RESPONSIBLE,
# MAGIC ct.taxgroup AS GST_GROUP,
# MAGIC mct.industrykey AS INDUSTRY_KEY,
# MAGIC cmcgi.metcashdeprcvdate AS INSURANCE_OR_GUARANTEE_CASH_DEPOSIT_RECEIVED,
# MAGIC cmcgi.metcashdepreldate AS INSURANCE_OR_GUARANTEE_CASH_DEPOSIT_RELEASED,
# MAGIC cmcgi.guaranteenumber AS INSURANCE_OR_GUARANTEE_IDENTIFICATION,
# MAGIC ct.invoiceaccount AS INVOICE_ACCOUNT,
# MAGIC ct.lineofbusinessid AS LINE_OF_BUSINESS,
# MAGIC mct.loanaccount AS LOAN_ACCOUNT,
# MAGIC mct.loanvaluenotdue AS LOAN_VALUE_NOT_DUE,
# MAGIC mct.loanvaluenotduedate AS LOAN_VALUE_NOT_DUE_DATE,
# MAGIC ct.paymmode AS METHOD_OF_PAYMENT,
# MAGIC mct.multipillar AS MULTI_PILLAR,
# MAGIC CASE WHEN da.name = 'pillarvalue' THEN davsi.displayvalue ELSE NULL END AS PILLARVALUE,
# MAGIC trt.taxregstrationtype AS REGISTRATION_TYPE,
# MAGIC ct.vendaccount AS REMITTANCE_VENDOR_ACCOUNT,
# MAGIC ct.segmentid AS SEGMENT,
# MAGIC CASE WHEN da.name = 'statevalue' THEN davsi.displayvalue ELSE NULL END AS STATE_VALUE,
# MAGIC ct.inventlocation AS WAREHOUSE,
# MAGIC ct.modifieddatetime AS MODIFIED_DATE_AND_TIME,
# MAGIC ct.modifiedby AS ERP_MODIFIED_BY,
# MAGIC mct.createdby AS ERP_CREATED_BY,
# MAGIC --CASE WHEN llr.name = 'Business' AND dpl.isprimary = '1' AND lpa.validto > CURRENT_TIMESTAMP() THEN lpa.address ELSE NULL END AS REGISTERED_ADDRESS,
# MAGIC COALESCE(cb.address,NULL) AS REGISTERED_ADDRESS,
# MAGIC mct.retailerchannelid AS RETAILER_CHANNEL_ID,
# MAGIC mrc.description AS RETAILER_CHANNEL_DESCRIPTION,
# MAGIC CASE WHEN ertv.name =  'Duty Free' THEN ertv.booleanvalue END AS DUTY_FREE_CUSTOMER_FLAG,
# MAGIC NULL AS EFF_START_DT,
# MAGIC NULL AS EFF_END_DT,
# MAGIC 'Y' AS ACTIVE_FLAG,
# MAGIC NULL AS CREATED_BATCH_NO,
# MAGIC NULL AS UPDATED_BATCH_NO,
# MAGIC CURRENT_TIMESTAMP AS CREATED_DT,
# MAGIC CURRENT_TIMESTAMP AS UPDATED_DT,
# MAGIC 'MANUAL' AS CREATED_BY,
# MAGIC 'MANUAL' AS UPDATED_BY,
# MAGIC 20 AS SOURCE_SYSTEM_CD
# MAGIC --'1' AS IS_CURRENT,
# MAGIC --CAST(ct.IsDelete AS INT) AS IS_DELETED 
# MAGIC FROM  lh_sc_d365.custtable ct--230590
# MAGIC     LEFT JOIN lh_sc_d365.metcusttable mct
# MAGIC         ON ct.accountnum = mct.accountnum
# MAGIC         AND ct.dataareaid = mct.dataareaid 
# MAGIC     LEFT JOIN lh_sc_d365.smmbusrelchaingroup sbrcg
# MAGIC         ON ct.companychainid = sbrcg.chainid
# MAGIC         AND ct.dataareaid = sbrcg.dataareaid
# MAGIC     LEFT JOIN lh_sc_d365.dirpartytable dpt 
# MAGIC         ON ct.party = dpt.recid
# MAGIC     LEFT JOIN  lh_sc_d365.metretailerchannel mrc 
# MAGIC         ON mct.retailerchannelid = mrc.retailerchannelid
# MAGIC         AND mct.dataareaid = mrc.dataareaid
# MAGIC     LEFT JOIN lh_sc_d365.logisticselectronicaddress leap
# MAGIC         ON dpt.primarycontactphone = leap.recid     --type=1
# MAGIC     LEFT JOIN lh_sc_d365.logisticselectronicaddress leaf 
# MAGIC         ON dpt.primarycontactfax = leaf.recid       --type=5
# MAGIC     LEFT JOIN lh_sc_d365.logisticselectronicaddress leae
# MAGIC         ON dpt.primarycontactemail = leae.recid     --type=2
# MAGIC     LEFT JOIN lh_sc_d365.companyinfo ci 
# MAGIC         ON ct.dataareaid = ci.dataareaid
# MAGIC     LEFT JOIN lh_sc_d365.contactperson cp
# MAGIC         ON ct.contactpersonid = cp.contactpersonid
# MAGIC         AND ct.dataareaid =cp.dataareaid
# MAGIC     LEFT JOIN lh_sc_d365.metcustomeroperationsgroup mcog
# MAGIC         ON ct.metcustopergroupid = mcog.customeroperationsgroup
# MAGIC         AND ct.dataareaid = mcog.dataareaid 
# MAGIC     LEFT JOIN CTE_DELIVERY cd
# MAGIC         ON cd.party = dpt.recid
# MAGIC     LEFT JOIN CTE_INVOICE cin
# MAGIC         ON cin.party = dpt.recid
# MAGIC     LEFT JOIN CTE_BUSINESS cb
# MAGIC         ON cb.party = dpt.recid    
# MAGIC     LEFT JOIN lh_sc_d365.logisticsaddressstate las
# MAGIC         ON cd.state = las.stateid 
# MAGIC         AND cd.countryregionid = las.countryregionid 
# MAGIC     LEFT JOIN lh_sc_d365.metstoretable mst
# MAGIC         ON mct.storeid= mst.storeid
# MAGIC         AND mst.dataareaid=mct.dataareaid 
# MAGIC     LEFT JOIN  lh_sc_d365.met_industrykeysetup miks
# MAGIC         ON miks.met_industrykey= mct.industrykey
# MAGIC         AND miks.met_companyname=mct.dataareaid
# MAGIC     LEFT JOIN lh_sc_d365.metcustomerlicence mcl_l
# MAGIC         ON ct.accountnum = mcl_l.custaccount 
# MAGIC         AND ct.dataareaid = mcl_l.dataareaid AND mcl_l.type = '1'
# MAGIC         AND cd.state= mcl_l.stateid 
# MAGIC         and mcl_l.licenceexpirydate > CURRENT_TIMESTAMP() 
# MAGIC         LEFT JOIN lh_sc_d365.metcustomerlicence mcl_t
# MAGIC         ON ct.accountnum = mcl_t.custaccount
# MAGIC         AND ct.dataareaid = mcl_t.dataareaid AND mcl_t.type = '0'
# MAGIC         AND cd.state= mcl_t.stateid 
# MAGIC         and mcl_t.licenceexpirydate > CURRENT_TIMESTAMP() 
# MAGIC     LEFT JOIN lh_sc_d365.paymterm pt
# MAGIC         ON ct.paymtermid=pt.paymtermid
# MAGIC         AND pt.dataareaid =ct.dataareaid 
# MAGIC     LEFT JOIN lh_sc_d365.custgroup cg 
# MAGIC         ON ct.custgroup = cg.custgroup 
# MAGIC         AND ct.dataareaid=cg.dataareaid
# MAGIC     LEFT JOIN lh_sc_d365.credmancustguaranteeinsurance cmcgi 
# MAGIC         ON cmcgi.custaccount = ct.accountnum 
# MAGIC         AND ct.dataareaid = cmcgi.dataareaid 
# MAGIC     LEFT JOIN lh_sc_d365.custvendexternalitem cvei
# MAGIC         ON ct.accountnum = cvei.custvendrelation 
# MAGIC         AND cvei.moduletype = 4  
# MAGIC         AND ct.dataareaid = cvei.dataareaid  
# MAGIC     LEFT JOIN lh_sc_d365.dimensionattributevalueset davs 
# MAGIC         ON davs.recid = ct.defaultdimension
# MAGIC         AND ct.dataareaid = davs.dataareaid 
# MAGIC     LEFT JOIN lh_sc_d365.dimensionattributevaluesetitem davsi 
# MAGIC         ON davsi.dimensionattributevalueset = davs.recid
# MAGIC         AND ct.dataareaid = davsi.dataareaid 
# MAGIC     LEFT JOIN lh_sc_d365.dimensionattributevalue dav 
# MAGIC         ON dav.recid = davsi.dimensionattributevalue
# MAGIC         AND ct.dataareaid = dav.dataareaid 
# MAGIC     LEFT JOIN lh_sc_d365.dimensionattribute da 
# MAGIC         ON da.recid = dav.dimensionattribute
# MAGIC         AND da.name in ('department','departmentvalue','pillarvalue','statevalue')
# MAGIC         AND ct.dataareaid = da.dataareaid  
# MAGIC     LEFT JOIN lh_sc_d365.hcmworker hcmw 
# MAGIC         ON hcmw.recid = ct.maincontactworker
# MAGIC         AND ct.dataareaid = hcmw.dataareaid 
# MAGIC     LEFT JOIN lh_sc_d365.dirpartylocation dpl
# MAGIC         ON ct.party = dpl.party
# MAGIC         AND dpl.isprimary=1
# MAGIC     LEFT JOIN lh_sc_d365.taxregistration tr
# MAGIC         ON dpl.recid = tr.dirpartylocation
# MAGIC         AND ct.dataareaid = tr.dataareaid
# MAGIC     LEFT JOIN lh_sc_d365.taxregistrationtype trt
# MAGIC         ON tr.taxregistrationtypeapplicabilityrule = trt.recid
# MAGIC         AND ct.dataareaid = trt.dataareaid
# MAGIC     LEFT JOIN (SELECT DISTINCT civ.accountnum, era.name, ertv.textvalue, erbv.booleanvalue
# MAGIC                FROM lh_sc_d365.customerinstancevalue civ
# MAGIC                INNER JOIN lh_sc_d365.ecoresattributevalue erav   
# MAGIC                     ON erav.instancevalue = civ.recid 
# MAGIC                INNER JOIN lh_sc_d365.ecorestextvalue ertv
# MAGIC                     ON erav.value = ertv.recid 
# MAGIC                INNER JOIN lh_sc_d365.ecoresbooleanvalue erbv
# MAGIC                     ON erav.value = erbv.recid   
# MAGIC                INNER JOIN lh_sc_d365.ecoresattribute era   
# MAGIC                     ON era.recid = erav.attribute   
# MAGIC                WHERE era.name in ('Duty Free','Customer Super Group','Store Number','Mail Brochure','PSRP Type','SRP compliance','Control Brands (PRR)')
# MAGIC              ) ertv ON ct.accountnum = ertv.accountnum 
# MAGIC     WHERE ct.dataareaid in ('1000','2000')  --and ct.accountnum='73344022' and ct.dataareaid='2000'
# MAGIC         and ct.accountnum not like '99%'  --internal branch transfer customer from hana has 2 records with different pillar.And 2 records in D365 with 1000 and 2000 causing cartesian join
# MAGIC  ) , --230,575
# MAGIC CTE_HANA AS
# MAGIC (
# MAGIC     SELECT
# MAGIC         CUSTOMER_SK,
# MAGIC         STORE_SK,
# MAGIC         NULL AS DATAAREA_ID,
# MAGIC         CUSTOMER_CD,
# MAGIC         MN_COMP_CD,
# MAGIC         MN_COMP_NM,
# MAGIC         COUNTRY_CD,
# MAGIC         COUNTRY_NM,
# MAGIC         MNC_COMP_NM,
# MAGIC         COMP_CD,
# MAGIC         COMP_NM,
# MAGIC         BUS_PILLAR_CD,
# MAGIC         BUS_PILLAR_NM,
# MAGIC         PILLAR_STATE_CD,
# MAGIC         PILLAR_STATE_NUM,
# MAGIC         PILLAR_STATE_NM,
# MAGIC         SUPP_DIVISION_CD,
# MAGIC         SUPP_DIVISION_NM,
# MAGIC         CUSTOMER_NM,
# MAGIC         CUSTOMER_PHONE_NUM,
# MAGIC         CUSTOMER_FAX_NUM,
# MAGIC         CUSTOMER_TYP,
# MAGIC         TRADE_STAT_CD,
# MAGIC         NO_ORD_IND,
# MAGIC         BAN_GRP_CD,
# MAGIC         BAN_GRP_ABBR_NM,
# MAGIC         BAN_GRP_NM,
# MAGIC         BAN_GRP_COVER_NM,
# MAGIC         BAN_GRP_TYP_NM,
# MAGIC         OWNER_CD,
# MAGIC         OWNER_NM,
# MAGIC         OWNER_STRUC_NM,
# MAGIC         MANAGER_CD,
# MAGIC         MANAGER_NM,
# MAGIC         MGR_STRUC_NM,
# MAGIC         ALT_BAN_GRP_CD,
# MAGIC         ALT_BAN_GRP_NM,
# MAGIC         SUPP_BRCH_NUM,
# MAGIC         GRO_SUPP_BRCH_NUM,
# MAGIC         PER_SUPP_BRCH_NUM,
# MAGIC         GM_SUPP_BRCH_NUM,
# MAGIC         SALES_REPRESENTATIVE_CD,
# MAGIC         SALES_REPRESENTATIVE_NM,
# MAGIC         LION_NATH_REP_IND,
# MAGIC         DEBTOR_CD,
# MAGIC         WS_PRICE_CD,
# MAGIC         RET_PRICE_CD,
# MAGIC         ALT_WS_PRICE_CD,
# MAGIC         MNM_PRICE_CD,
# MAGIC         PREV_MNM_PRICE_CD,
# MAGIC         HOTEL_ASSOC_IND,
# MAGIC         BOND_NUM,
# MAGIC         TAX_EXEMPT_IND,
# MAGIC         DIR_ALLOW_IND,
# MAGIC         BONUS_SCHEME_IND,
# MAGIC         GST_EXEMPT_IND,
# MAGIC         SVC_CUSTOMER_IND,
# MAGIC         CREATE_DT,
# MAGIC         ABN_NUM,
# MAGIC         HS_ITEM_TYP,
# MAGIC         HS_PROMO_GRP_CD,
# MAGIC         HS_COMMENTS_TEXT,
# MAGIC         HS_PRICE_FREQ_CD,
# MAGIC         HS_SUB_GRP_IND,
# MAGIC         HS_VERSION_IND,
# MAGIC         HS_INV_IND,
# MAGIC         HS_ORD_IND,
# MAGIC         HS_1ST_CONNECT_DT,
# MAGIC         HS_WS_CD,
# MAGIC         HS_SW_NM,
# MAGIC         LIQ_LIC_NUM,
# MAGIC         DEBTOR_OWNER_NM,
# MAGIC         LIQ_LIC_TYPE_CD,
# MAGIC         LIQ_LIC_TYPE_NM,
# MAGIC         MEGA_CHANNEL_CD,
# MAGIC         MEGA_CHANNEL_NM,
# MAGIC         CHANNEL_CD,
# MAGIC         CHANNEL_NM,
# MAGIC         SUB_CHANNEL_CD,
# MAGIC         SUB_CHANNEL_NM,
# MAGIC         BOTTLESHP_TGT_MKT,
# MAGIC         RESTR_FOOD_STYLE,
# MAGIC         RESTR_MKT_SEG_NM,
# MAGIC         CUSTOMER_OWNER_NM,
# MAGIC         USER_LOCY_TYP,
# MAGIC         MAIN_ADDRESS_LINE_1_TXT,
# MAGIC         MAIN_ADDRESS_LINE_2_TXT,
# MAGIC         MAIN_ADDRESS_SUBURB_TXT,
# MAGIC         MAIN_ADDRESS_POST_CODE_TXT,
# MAGIC         MAIN_ADDRESS_STATE_TXT,
# MAGIC         MAIN_ADDRESS_COUNTRY_TXT,
# MAGIC         TRADING_STATUS_EFF_DT,
# MAGIC         ORIGIN_COUNTRY_CD,
# MAGIC         ORIGINAL_CUSTOMER_CD,
# MAGIC         MASTER_CUSTOMER_CD,
# MAGIC         MEGA_BANNER_GROUP_CD,
# MAGIC         MEGA_BANNER_GROUP_NM,
# MAGIC         SUPER_BANNER_GROUP_CD,
# MAGIC         SUPER_BANNER_GROUP_NM,
# MAGIC         CURRENT_BANNER_GROUP_CD,
# MAGIC         CURRENT_BANNER_GROUP_NM,
# MAGIC         REPRESENTATIVE_STATUS_CD,
# MAGIC         REPRESENTATIVE_STATUS_EFF_DT,
# MAGIC         OUTLET_CD,
# MAGIC         SALES_MANAGER_CD,
# MAGIC         CUSTOMER_REPRESENTATIVE_CD,
# MAGIC         BANNER_GROUP_STATUS_CD,
# MAGIC         BANNER_GROUP_STATUS_EFF_DT,
# MAGIC         LOCAL_HOST_LOCATION_NM,
# MAGIC         SALES_REPRESENTATIVE_TYP,
# MAGIC         SALES_REPRESENTATIVE_LOOKUP_CD,
# MAGIC         BILL_TO_ADDRESS_LINE_1_TXT,
# MAGIC         BILL_TO_ADDRESS_LINE_2_TXT,
# MAGIC         BILL_TO_ADDRESS_SUBURB_TXT,
# MAGIC         BILL_TO_ADDRESS_STATE_TXT,
# MAGIC         BILL_TO_ADDRESS_POST_CODE_TXT,
# MAGIC         VILLAGE_CD,
# MAGIC         VILLAGE_DSC,
# MAGIC         BUSINESS_OWNERSHIP_CD,
# MAGIC         BUSINESS_OWNERSHIP_DSC,
# MAGIC         ERP_STORE_NUM,
# MAGIC         ERP_STORE_DSC,
# MAGIC         STORE_SMTRS,
# MAGIC         BUSINESS_TYPE_CD,
# MAGIC         BUSINESS_TYPE_DSC,
# MAGIC         CUSTOMER_CLASS_CD,
# MAGIC         CUSTOMER_CLASS_DSC,
# MAGIC         BARON_CD,
# MAGIC         TERM_CD,
# MAGIC         TERM_DESC,
# MAGIC         MSO_CD,
# MAGIC         MSO_DESC,
# MAGIC         FIRST_ORD_DT,
# MAGIC         LAST_ORD_DT,
# MAGIC         TRADE_MODEL_FLAG,
# MAGIC         INTERNAL_FLAG,
# MAGIC         CUSTOMER_INT_BRANCH,
# MAGIC         EFF_START_DT,  -- Effective start date
# MAGIC         EFF_END_DT,  -- Effective end date
# MAGIC         ACTIVE_FLAG,  -- Current status based on active flag
# MAGIC         CREATED_BATCH_NO,
# MAGIC         UPDATED_BATCH_NO,
# MAGIC         CREATED_DT AS CREATED_DT,  -- Creation date
# MAGIC         UPDATED_DT AS UPDATED_DT,  -- Last modified date
# MAGIC         CREATED_BY AS CREATED_BY,  -- User who created the record
# MAGIC         UPDATED_BY AS UPDATED_BY,  -- User who last modified the record
# MAGIC         SOURCE_SYSTEM_CD
# MAGIC FROM lh_cdm_stg.HANA_DIM_CUSTOMER
# MAGIC ) , --1,198,425
# MAGIC CTE_D365_ONLY AS
# MAGIC (
# MAGIC -- Return Customers that is coming only from D365
# MAGIC SELECT
# MAGIC     -1 AS CUSTOMER_SK,
# MAGIC     d.STORE_SK,
# MAGIC     d.DATAAREA_ID,
# MAGIC     d.CUSTOMER_CD,
# MAGIC     d.MN_COMP_CD,
# MAGIC     d.MN_COMP_NM,
# MAGIC     d.COUNTRY_CD,
# MAGIC     d.COUNTRY_NM,
# MAGIC     d.MNC_COMP_NM,
# MAGIC     d.COMP_CD,
# MAGIC     d.COMP_NM,
# MAGIC     d.BUS_PILLAR_CD,
# MAGIC     d.BUS_PILLAR_NM,
# MAGIC     d.PILLAR_STATE_CD,
# MAGIC     d.PILLAR_STATE_NUM,
# MAGIC     d.PILLAR_STATE_NM,
# MAGIC     d.SUPP_DIVISION_CD,
# MAGIC     d.SUPP_DIVISION_NM,
# MAGIC     d.CUSTOMER_NM,
# MAGIC     d.CUSTOMER_PHONE_NUM,
# MAGIC     d.CUSTOMER_FAX_NUM,
# MAGIC     d.CUSTOMER_TYP,
# MAGIC     d.TRADE_STAT_CD,
# MAGIC     d.NO_ORD_IND,
# MAGIC     d.BAN_GRP_CD,
# MAGIC     d.BAN_GRP_ABBR_NM,
# MAGIC     d.BAN_GRP_NM,
# MAGIC     d.BAN_GRP_COVER_NM,
# MAGIC     d.BAN_GRP_TYP_NM,
# MAGIC     d.OWNER_CD,
# MAGIC     d.OWNER_NM,
# MAGIC     d.OWNER_STRUC_NM,
# MAGIC     d.MANAGER_CD,
# MAGIC     d.MANAGER_NM,
# MAGIC     d.MGR_STRUC_NM,
# MAGIC     d.ALT_BAN_GRP_CD,
# MAGIC     d.ALT_BAN_GRP_NM,
# MAGIC     d.SUPP_BRCH_NUM,
# MAGIC     d.GRO_SUPP_BRCH_NUM,
# MAGIC     d.PER_SUPP_BRCH_NUM,
# MAGIC     d.GM_SUPP_BRCH_NUM,
# MAGIC     d.SALES_REPRESENTATIVE_CD,
# MAGIC     d.SALES_REPRESENTATIVE_NM,
# MAGIC     d.LION_NATH_REP_IND,
# MAGIC     d.DEBTOR_CD,
# MAGIC     d.WS_PRICE_CD,
# MAGIC     d.RET_PRICE_CD,
# MAGIC     d.ALT_WS_PRICE_CD,
# MAGIC     d.MNM_PRICE_CD,
# MAGIC     d.PREV_MNM_PRICE_CD,
# MAGIC     d.HOTEL_ASSOC_IND,
# MAGIC     d.BOND_NUM,
# MAGIC     d.TAX_EXEMPT_IND,
# MAGIC     d.DIR_ALLOW_IND,
# MAGIC     d.BONUS_SCHEME_IND,
# MAGIC     d.GST_EXEMPT_IND,
# MAGIC     d.SVC_CUSTOMER_IND,
# MAGIC     d.CREATE_DT,
# MAGIC     d.ABN_NUM,
# MAGIC     d.HS_ITEM_TYP,
# MAGIC     d.HS_PROMO_GRP_CD,
# MAGIC     d.HS_COMMENTS_TEXT,
# MAGIC     d.HS_PRICE_FREQ_CD,
# MAGIC     d.HS_SUB_GRP_IND,
# MAGIC     d.HS_VERSION_IND,
# MAGIC     d.HS_INV_IND,
# MAGIC     d.HS_ORD_IND,
# MAGIC     d.HS_1ST_CONNECT_DT,
# MAGIC     d.HS_WS_CD,
# MAGIC     d.HS_SW_NM,
# MAGIC     d.LIQ_LIC_NUM,
# MAGIC     d.DEBTOR_OWNER_NM,
# MAGIC     d.LIQ_LIC_TYPE_CD,
# MAGIC     d.LIQ_LIC_TYPE_NM,
# MAGIC     d.MEGA_CHANNEL_CD,
# MAGIC     d.MEGA_CHANNEL_NM,
# MAGIC     d.CHANNEL_CD,
# MAGIC     d.CHANNEL_NM,
# MAGIC     d.SUB_CHANNEL_CD,
# MAGIC     d.SUB_CHANNEL_NM,
# MAGIC     d.BOTTLESHP_TGT_MKT,
# MAGIC     d.RESTR_FOOD_STYLE,
# MAGIC     d.RESTR_MKT_SEG_NM,
# MAGIC     d.CUSTOMER_OWNER_NM,
# MAGIC     d.USER_LOCY_TYP,
# MAGIC     d.MAIN_ADDRESS_LINE_1_TXT,
# MAGIC     d.MAIN_ADDRESS_LINE_2_TXT,
# MAGIC     d.MAIN_ADDRESS_SUBURB_TXT,
# MAGIC     d.MAIN_ADDRESS_POST_CODE_TXT,
# MAGIC     d.MAIN_ADDRESS_STATE_TXT,
# MAGIC     d.MAIN_ADDRESS_COUNTRY_TXT,
# MAGIC     d.TRADING_STATUS_EFF_DT,
# MAGIC     d.ORIGIN_COUNTRY_CD,
# MAGIC     d.ORIGINAL_CUSTOMER_CD,
# MAGIC     d.MASTER_CUSTOMER_CD,
# MAGIC     d.MEGA_BANNER_GROUP_CD,
# MAGIC     d.MEGA_BANNER_GROUP_NM,
# MAGIC     d.SUPER_BANNER_GROUP_CD,
# MAGIC     d.SUPER_BANNER_GROUP_NM,
# MAGIC     d.CURRENT_BANNER_GROUP_CD,
# MAGIC     d.CURRENT_BANNER_GROUP_NM,
# MAGIC     d.REPRESENTATIVE_STATUS_CD,
# MAGIC     d.REPRESENTATIVE_STATUS_EFF_DT,
# MAGIC     d.OUTLET_CD,
# MAGIC     d.SALES_MANAGER_CD,
# MAGIC     d.CUSTOMER_REPRESENTATIVE_CD,
# MAGIC     d.BANNER_GROUP_STATUS_CD,
# MAGIC     d.BANNER_GROUP_STATUS_EFF_DT,
# MAGIC     d.LOCAL_HOST_LOCATION_NM,
# MAGIC     d.SALES_REPRESENTATIVE_TYP,
# MAGIC     d.SALES_REPRESENTATIVE_LOOKUP_CD,
# MAGIC     d.BILL_TO_ADDRESS_LINE_1_TXT,
# MAGIC     d.BILL_TO_ADDRESS_LINE_2_TXT,
# MAGIC     d.BILL_TO_ADDRESS_SUBURB_TXT,
# MAGIC     d.BILL_TO_ADDRESS_STATE_TXT,
# MAGIC     d.BILL_TO_ADDRESS_POST_CODE_TXT,
# MAGIC     d.VILLAGE_CD,
# MAGIC     d.VILLAGE_DSC,
# MAGIC     d.BUSINESS_OWNERSHIP_CD,
# MAGIC     d.BUSINESS_OWNERSHIP_DSC,
# MAGIC     d.ERP_STORE_NUM,
# MAGIC     d.ERP_STORE_DSC,
# MAGIC     d.STORE_SMTRS,
# MAGIC     d.BUSINESS_TYPE_CD,
# MAGIC     d.BUSINESS_TYPE_DSC,
# MAGIC     d.CUSTOMER_CLASS_CD,
# MAGIC     d.CUSTOMER_CLASS_DSC,
# MAGIC     d.BARON_CD,
# MAGIC     d.TERM_CD,
# MAGIC     d.TERM_DESC,
# MAGIC     d.MSO_CD,
# MAGIC     d.MSO_DESC,
# MAGIC     d.FIRST_ORD_DT,
# MAGIC     d.LAST_ORD_DT,
# MAGIC     d.TRADE_MODEL_FLAG,
# MAGIC     d.INTERNAL_FLAG,
# MAGIC     d.CUSTOMER_INT_BRANCH,
# MAGIC     d.APPROVED_DIRECT_SHIP,
# MAGIC     d.ACCOUNT_STATUS_ID,
# MAGIC     d.ALLOW_ITEM_MAP,
# MAGIC     d.AR_CONTACT_DETAILS_NAME,
# MAGIC     d.AR_CONTACT_DETAILS_EMAIL_ADDRESS,
# MAGIC     d.PHONE,
# MAGIC     d.CREDIT_LIMIT,
# MAGIC     d.CUSTOMER_TYPE,
# MAGIC     d.LOC,
# MAGIC     d.AR_CONTACT_DETAILS_PHONE,
# MAGIC     d.SHIP_TO_DETAILS_PHONE_NUMBER,
# MAGIC     d.SHIP_TO_DETAILS_FAX_NUMBER,
# MAGIC     d.CUSTOMER_SERVICE_EMAIL,
# MAGIC     d.SALES_REP_NAME,
# MAGIC     d.STORE_NUMBER,
# MAGIC     d.EXCISE_NUMBER,
# MAGIC     d.ACN,
# MAGIC     d.BANK_G_TEE_AMOUNT,
# MAGIC     d.BANK_G_TEE_END_DATE,
# MAGIC     d.BANK_G_TEE_START_DATE,
# MAGIC     d.LIQUOR_LIC_EXPIRY,
# MAGIC     d.OWNERS_CONTACT_MOBILE_NUMBER,
# MAGIC     d.OWNERS_CONTACT_PHONE_NUMBER,
# MAGIC     d.OWNERS_DETAILS_EMAIL,
# MAGIC     d.TRUST_ABN,
# MAGIC     d.TOBACCO_LIC_EXPIRY,
# MAGIC     d.STATEMENT_ID,
# MAGIC     d.TOBACCO_GRACE_DAYS,
# MAGIC     d.LMAA_NUMBER,
# MAGIC     d.MAIL_BROCHURE_FLAG,
# MAGIC     d.TOBACCO_LIC_NO,
# MAGIC     d.PSRP_TYPE,
# MAGIC     d.SRP_COMPLIANCE_STATUS,
# MAGIC     d.ACCOUNT_STATEMENT,
# MAGIC     d.ACCOUNT_STATUS_REASON,
# MAGIC     d.AMEX_BALANCE,
# MAGIC     d.AMEX_CHARGE_ACCOUNT,
# MAGIC     d.CONTACT_POSTCODE,
# MAGIC     d.CONTROL_BRANDS_PRR,
# MAGIC     d.CREDIT_LIMIT_CHANGE_DATE,
# MAGIC     d.CREDIT_MANAGEMENT_GROUP,
# MAGIC     d.CS_ACCOUNT_NUM,
# MAGIC     d.CURRENCY,
# MAGIC     d.CUSTGROUP,
# MAGIC     d.CUSTOMER_SUPER_GROUP,
# MAGIC     d.DEPARTMENT,
# MAGIC     d.DEPARTMENTVALUE,
# MAGIC     d.EMPLOYEE_RESPONSIBLE,
# MAGIC     d.GST_GROUP,
# MAGIC     d.INDUSTRY_KEY,
# MAGIC     d.INSURANCE_OR_GUARANTEE_CASH_DEPOSIT_RECEIVED,
# MAGIC     d.INSURANCE_OR_GUARANTEE_CASH_DEPOSIT_RELEASED,
# MAGIC     d.INSURANCE_OR_GUARANTEE_IDENTIFICATION,
# MAGIC     d.INVOICE_ACCOUNT,
# MAGIC     d.LINE_OF_BUSINESS,
# MAGIC     d.LOAN_ACCOUNT,
# MAGIC     d.LOAN_VALUE_NOT_DUE,
# MAGIC     d.LOAN_VALUE_NOT_DUE_DATE,
# MAGIC     d.METHOD_OF_PAYMENT,
# MAGIC     d.MULTI_PILLAR,
# MAGIC     d.PILLARVALUE,
# MAGIC     d.REGISTRATION_TYPE,
# MAGIC     d.REMITTANCE_VENDOR_ACCOUNT,
# MAGIC     d.SEGMENT,
# MAGIC     d.STATE_VALUE,
# MAGIC     d.WAREHOUSE,
# MAGIC     d.MODIFIED_DATE_AND_TIME,
# MAGIC     d.ERP_MODIFIED_BY,
# MAGIC     d.ERP_CREATED_BY,
# MAGIC     d.REGISTERED_ADDRESS,
# MAGIC     d.RETAILER_CHANNEL_ID,
# MAGIC     d.RETAILER_CHANNEL_DESCRIPTION,
# MAGIC     d.DUTY_FREE_CUSTOMER_FLAG,
# MAGIC     --CURRENT_TIMESTAMP() 
# MAGIC     CURRENT_TIMESTAMP() AS EFF_START_DT,
# MAGIC     '9999-12-31' AS EFF_END_DT,
# MAGIC     d.ACTIVE_FLAG,
# MAGIC     d.CREATED_BATCH_NO,
# MAGIC     d.UPDATED_BATCH_NO,
# MAGIC     d.CREATED_DT,
# MAGIC     d.UPDATED_DT,
# MAGIC     d.CREATED_BY,
# MAGIC     d.UPDATED_BY,
# MAGIC     d.SOURCE_SYSTEM_CD,
# MAGIC     'D365_ONLY' AS record_type
# MAGIC     FROM CTE_D365 d
# MAGIC     LEFT JOIN CTE_HANA h
# MAGIC         ON IFNULL(d.CUSTOMER_CD,'') = IFNULL(h.CUSTOMER_CD, '')
# MAGIC     WHERE h.CUSTOMER_CD IS NULL --1298
# MAGIC ), CTE_ACTIVE_HANA_ENRICHED
# MAGIC as
# MAGIC (
# MAGIC -- Get all active customers that exists in hana and d365
# MAGIC     SELECT
# MAGIC         COALESCE(d.CUSTOMER_SK,h.CUSTOMER_SK) AS CUSTOMER_SK,
# MAGIC         COALESCE(d.STORE_SK,h.STORE_SK) AS STORE_SK,
# MAGIC         d.DATAAREA_ID AS DATAAREA_ID,
# MAGIC         d.CUSTOMER_CD AS CUSTOMER_CD,
# MAGIC         COALESCE(d.MN_COMP_CD,h.MN_COMP_CD) AS MN_COMP_CD,
# MAGIC         COALESCE(d.MN_COMP_NM,h.MN_COMP_NM) AS MN_COMP_NM,
# MAGIC         COALESCE(d.COUNTRY_CD,h.COUNTRY_CD) AS COUNTRY_CD,
# MAGIC         COALESCE(d.COUNTRY_NM,h.COUNTRY_NM) AS COUNTRY_NM,
# MAGIC         COALESCE(d.MNC_COMP_NM,h.MNC_COMP_NM) AS MNC_COMP_NM,
# MAGIC         COALESCE(d.COMP_CD,h.COMP_CD) AS COMP_CD,
# MAGIC         COALESCE(d.COMP_NM,h.COMP_NM) AS COMP_NM,
# MAGIC         COALESCE(d.BUS_PILLAR_CD,h.BUS_PILLAR_CD) AS BUS_PILLAR_CD,
# MAGIC         COALESCE(d.BUS_PILLAR_NM,h.BUS_PILLAR_NM) AS BUS_PILLAR_NM,
# MAGIC         COALESCE(d.PILLAR_STATE_CD,h.PILLAR_STATE_CD) AS PILLAR_STATE_CD,
# MAGIC         COALESCE(d.PILLAR_STATE_NUM,h.PILLAR_STATE_NUM) AS PILLAR_STATE_NUM,
# MAGIC         COALESCE(d.PILLAR_STATE_NM,h.PILLAR_STATE_NM) AS PILLAR_STATE_NM,
# MAGIC         COALESCE(d.SUPP_DIVISION_CD,h.SUPP_DIVISION_CD) AS SUPP_DIVISION_CD,
# MAGIC         COALESCE(d.SUPP_DIVISION_NM,h.SUPP_DIVISION_NM) AS SUPP_DIVISION_NM,
# MAGIC         COALESCE(d.CUSTOMER_NM,h.CUSTOMER_NM) AS CUSTOMER_NM,
# MAGIC         COALESCE(d.CUSTOMER_PHONE_NUM,h.CUSTOMER_PHONE_NUM) AS CUSTOMER_PHONE_NUM,
# MAGIC         COALESCE(d.CUSTOMER_FAX_NUM,h.CUSTOMER_FAX_NUM) AS CUSTOMER_FAX_NUM,
# MAGIC         COALESCE(d.CUSTOMER_TYP,h.CUSTOMER_TYP) AS CUSTOMER_TYP,
# MAGIC         COALESCE(d.TRADE_STAT_CD,h.TRADE_STAT_CD) AS TRADE_STAT_CD,
# MAGIC         COALESCE(d.NO_ORD_IND,h.NO_ORD_IND) AS NO_ORD_IND,
# MAGIC         COALESCE(d.BAN_GRP_CD,h.BAN_GRP_CD) AS BAN_GRP_CD,
# MAGIC         COALESCE(d.BAN_GRP_ABBR_NM,h.BAN_GRP_ABBR_NM) AS BAN_GRP_ABBR_NM,
# MAGIC         COALESCE(d.BAN_GRP_NM,h.BAN_GRP_NM) AS BAN_GRP_NM,
# MAGIC         COALESCE(d.BAN_GRP_COVER_NM,h.BAN_GRP_COVER_NM) AS BAN_GRP_COVER_NM,
# MAGIC         COALESCE(d.BAN_GRP_TYP_NM,h.BAN_GRP_TYP_NM) AS BAN_GRP_TYP_NM,
# MAGIC         COALESCE(d.OWNER_CD,h.OWNER_CD) AS OWNER_CD,
# MAGIC         COALESCE(d.OWNER_NM,h.OWNER_NM) AS OWNER_NM,
# MAGIC         COALESCE(d.OWNER_STRUC_NM,h.OWNER_STRUC_NM) AS OWNER_STRUC_NM,
# MAGIC         COALESCE(d.MANAGER_CD,h.MANAGER_CD) AS MANAGER_CD,
# MAGIC         COALESCE(d.MANAGER_NM,h.MANAGER_NM) AS MANAGER_NM,
# MAGIC         COALESCE(d.MGR_STRUC_NM,h.MGR_STRUC_NM) AS MGR_STRUC_NM,
# MAGIC         COALESCE(d.ALT_BAN_GRP_CD,h.ALT_BAN_GRP_CD) AS ALT_BAN_GRP_CD,
# MAGIC         COALESCE(d.ALT_BAN_GRP_NM,h.ALT_BAN_GRP_NM) AS ALT_BAN_GRP_NM,
# MAGIC         COALESCE(d.SUPP_BRCH_NUM,h.SUPP_BRCH_NUM) AS SUPP_BRCH_NUM,
# MAGIC         COALESCE(d.GRO_SUPP_BRCH_NUM,h.GRO_SUPP_BRCH_NUM) AS GRO_SUPP_BRCH_NUM,
# MAGIC         COALESCE(d.PER_SUPP_BRCH_NUM,h.PER_SUPP_BRCH_NUM) AS PER_SUPP_BRCH_NUM,
# MAGIC         COALESCE(d.GM_SUPP_BRCH_NUM,h.GM_SUPP_BRCH_NUM) AS GM_SUPP_BRCH_NUM,
# MAGIC         COALESCE(d.SALES_REPRESENTATIVE_CD,h.SALES_REPRESENTATIVE_CD) AS SALES_REPRESENTATIVE_CD,
# MAGIC         COALESCE(d.SALES_REPRESENTATIVE_NM,h.SALES_REPRESENTATIVE_NM) AS SALES_REPRESENTATIVE_NM,
# MAGIC         COALESCE(d.LION_NATH_REP_IND,h.LION_NATH_REP_IND) AS LION_NATH_REP_IND,
# MAGIC         COALESCE(d.DEBTOR_CD,h.DEBTOR_CD) AS DEBTOR_CD,
# MAGIC         COALESCE(d.WS_PRICE_CD,h.WS_PRICE_CD) AS WS_PRICE_CD,
# MAGIC         COALESCE(d.RET_PRICE_CD,h.RET_PRICE_CD) AS RET_PRICE_CD,
# MAGIC         COALESCE(d.ALT_WS_PRICE_CD,h.ALT_WS_PRICE_CD) AS ALT_WS_PRICE_CD,
# MAGIC         COALESCE(d.MNM_PRICE_CD,h.MNM_PRICE_CD) AS MNM_PRICE_CD,
# MAGIC         COALESCE(d.PREV_MNM_PRICE_CD,h.PREV_MNM_PRICE_CD) AS PREV_MNM_PRICE_CD,
# MAGIC         COALESCE(d.HOTEL_ASSOC_IND,h.HOTEL_ASSOC_IND) AS HOTEL_ASSOC_IND,
# MAGIC         COALESCE(d.BOND_NUM,h.BOND_NUM) AS BOND_NUM,
# MAGIC         COALESCE(d.TAX_EXEMPT_IND,h.TAX_EXEMPT_IND) AS TAX_EXEMPT_IND,
# MAGIC         COALESCE(d.DIR_ALLOW_IND,h.DIR_ALLOW_IND) AS DIR_ALLOW_IND,
# MAGIC         COALESCE(d.BONUS_SCHEME_IND,h.BONUS_SCHEME_IND) AS BONUS_SCHEME_IND,
# MAGIC         COALESCE(d.GST_EXEMPT_IND,h.GST_EXEMPT_IND) AS GST_EXEMPT_IND,
# MAGIC         COALESCE(d.SVC_CUSTOMER_IND,h.SVC_CUSTOMER_IND) AS SVC_CUSTOMER_IND,
# MAGIC         COALESCE(d.CREATE_DT,h.CREATE_DT) AS CREATE_DT,
# MAGIC         COALESCE(d.ABN_NUM,h.ABN_NUM) AS ABN_NUM,
# MAGIC         COALESCE(d.HS_ITEM_TYP,h.HS_ITEM_TYP) AS HS_ITEM_TYP,
# MAGIC         COALESCE(d.HS_PROMO_GRP_CD,h.HS_PROMO_GRP_CD) AS HS_PROMO_GRP_CD,
# MAGIC         COALESCE(d.HS_COMMENTS_TEXT,h.HS_COMMENTS_TEXT) AS HS_COMMENTS_TEXT,
# MAGIC         COALESCE(d.HS_PRICE_FREQ_CD,h.HS_PRICE_FREQ_CD) AS HS_PRICE_FREQ_CD,
# MAGIC         COALESCE(d.HS_SUB_GRP_IND,h.HS_SUB_GRP_IND) AS HS_SUB_GRP_IND,
# MAGIC         COALESCE(d.HS_VERSION_IND,h.HS_VERSION_IND) AS HS_VERSION_IND,
# MAGIC         COALESCE(d.HS_INV_IND,h.HS_INV_IND) AS HS_INV_IND,
# MAGIC         COALESCE(d.HS_ORD_IND,h.HS_ORD_IND) AS HS_ORD_IND,
# MAGIC         COALESCE(d.HS_1ST_CONNECT_DT,h.HS_1ST_CONNECT_DT) AS HS_1ST_CONNECT_DT,
# MAGIC         COALESCE(d.HS_WS_CD,h.HS_WS_CD) AS HS_WS_CD,
# MAGIC         COALESCE(d.HS_SW_NM,h.HS_SW_NM) AS HS_SW_NM,
# MAGIC         COALESCE(d.LIQ_LIC_NUM,h.LIQ_LIC_NUM) AS LIQ_LIC_NUM,
# MAGIC         COALESCE(d.DEBTOR_OWNER_NM,h.DEBTOR_OWNER_NM) AS DEBTOR_OWNER_NM,
# MAGIC         COALESCE(d.LIQ_LIC_TYPE_CD,h.LIQ_LIC_TYPE_CD) AS LIQ_LIC_TYPE_CD,
# MAGIC         COALESCE(d.LIQ_LIC_TYPE_NM,h.LIQ_LIC_TYPE_NM) AS LIQ_LIC_TYPE_NM,
# MAGIC         COALESCE(d.MEGA_CHANNEL_CD,h.MEGA_CHANNEL_CD) AS MEGA_CHANNEL_CD,
# MAGIC         COALESCE(d.MEGA_CHANNEL_NM,h.MEGA_CHANNEL_NM) AS MEGA_CHANNEL_NM,
# MAGIC         COALESCE(d.CHANNEL_CD,h.CHANNEL_CD) AS CHANNEL_CD,
# MAGIC         COALESCE(d.CHANNEL_NM,h.CHANNEL_NM) AS CHANNEL_NM,
# MAGIC         COALESCE(d.SUB_CHANNEL_CD,h.SUB_CHANNEL_CD) AS SUB_CHANNEL_CD,
# MAGIC         COALESCE(d.SUB_CHANNEL_NM,h.SUB_CHANNEL_NM) AS SUB_CHANNEL_NM,
# MAGIC         COALESCE(d.BOTTLESHP_TGT_MKT,h.BOTTLESHP_TGT_MKT) AS BOTTLESHP_TGT_MKT,
# MAGIC         COALESCE(d.RESTR_FOOD_STYLE,h.RESTR_FOOD_STYLE) AS RESTR_FOOD_STYLE,
# MAGIC         COALESCE(d.RESTR_MKT_SEG_NM,h.RESTR_MKT_SEG_NM) AS RESTR_MKT_SEG_NM,
# MAGIC         COALESCE(d.CUSTOMER_OWNER_NM,h.CUSTOMER_OWNER_NM) AS CUSTOMER_OWNER_NM,
# MAGIC         COALESCE(d.USER_LOCY_TYP,h.USER_LOCY_TYP) AS USER_LOCY_TYP,
# MAGIC         COALESCE(d.MAIN_ADDRESS_LINE_1_TXT,h.MAIN_ADDRESS_LINE_1_TXT) AS MAIN_ADDRESS_LINE_1_TXT,
# MAGIC         COALESCE(d.MAIN_ADDRESS_LINE_2_TXT,h.MAIN_ADDRESS_LINE_2_TXT) AS MAIN_ADDRESS_LINE_2_TXT,
# MAGIC         COALESCE(d.MAIN_ADDRESS_SUBURB_TXT,h.MAIN_ADDRESS_SUBURB_TXT) AS MAIN_ADDRESS_SUBURB_TXT,
# MAGIC         COALESCE(d.MAIN_ADDRESS_POST_CODE_TXT,h.MAIN_ADDRESS_POST_CODE_TXT) AS MAIN_ADDRESS_POST_CODE_TXT,
# MAGIC         COALESCE(d.MAIN_ADDRESS_STATE_TXT,h.MAIN_ADDRESS_STATE_TXT) AS MAIN_ADDRESS_STATE_TXT,
# MAGIC         COALESCE(d.MAIN_ADDRESS_COUNTRY_TXT,h.MAIN_ADDRESS_COUNTRY_TXT) AS MAIN_ADDRESS_COUNTRY_TXT,
# MAGIC         COALESCE(d.TRADING_STATUS_EFF_DT,h.TRADING_STATUS_EFF_DT) AS TRADING_STATUS_EFF_DT,
# MAGIC         COALESCE(d.ORIGIN_COUNTRY_CD,h.ORIGIN_COUNTRY_CD) AS ORIGIN_COUNTRY_CD,
# MAGIC         COALESCE(d.ORIGINAL_CUSTOMER_CD,h.ORIGINAL_CUSTOMER_CD) AS ORIGINAL_CUSTOMER_CD,
# MAGIC         COALESCE(d.MASTER_CUSTOMER_CD,h.MASTER_CUSTOMER_CD) AS MASTER_CUSTOMER_CD,
# MAGIC         COALESCE(d.MEGA_BANNER_GROUP_CD,h.MEGA_BANNER_GROUP_CD) AS MEGA_BANNER_GROUP_CD,
# MAGIC         COALESCE(d.MEGA_BANNER_GROUP_NM,h.MEGA_BANNER_GROUP_NM) AS MEGA_BANNER_GROUP_NM,
# MAGIC         COALESCE(d.SUPER_BANNER_GROUP_CD,h.SUPER_BANNER_GROUP_CD) AS SUPER_BANNER_GROUP_CD,
# MAGIC         COALESCE(d.SUPER_BANNER_GROUP_NM,h.SUPER_BANNER_GROUP_NM) AS SUPER_BANNER_GROUP_NM,
# MAGIC         COALESCE(d.CURRENT_BANNER_GROUP_CD,h.CURRENT_BANNER_GROUP_CD) AS CURRENT_BANNER_GROUP_CD,
# MAGIC         COALESCE(d.CURRENT_BANNER_GROUP_NM,h.CURRENT_BANNER_GROUP_NM) AS CURRENT_BANNER_GROUP_NM,
# MAGIC         COALESCE(d.REPRESENTATIVE_STATUS_CD,h.REPRESENTATIVE_STATUS_CD) AS REPRESENTATIVE_STATUS_CD,
# MAGIC         COALESCE(d.REPRESENTATIVE_STATUS_EFF_DT,h.REPRESENTATIVE_STATUS_EFF_DT) AS REPRESENTATIVE_STATUS_EFF_DT,
# MAGIC         COALESCE(d.OUTLET_CD,h.OUTLET_CD) AS OUTLET_CD,
# MAGIC         COALESCE(d.SALES_MANAGER_CD,h.SALES_MANAGER_CD) AS SALES_MANAGER_CD,
# MAGIC         COALESCE(d.CUSTOMER_REPRESENTATIVE_CD,h.CUSTOMER_REPRESENTATIVE_CD) AS CUSTOMER_REPRESENTATIVE_CD,
# MAGIC         COALESCE(d.BANNER_GROUP_STATUS_CD,h.BANNER_GROUP_STATUS_CD) AS BANNER_GROUP_STATUS_CD,
# MAGIC         COALESCE(d.BANNER_GROUP_STATUS_EFF_DT,h.BANNER_GROUP_STATUS_EFF_DT) AS BANNER_GROUP_STATUS_EFF_DT,
# MAGIC         COALESCE(d.LOCAL_HOST_LOCATION_NM,h.LOCAL_HOST_LOCATION_NM) AS LOCAL_HOST_LOCATION_NM,
# MAGIC         COALESCE(d.SALES_REPRESENTATIVE_TYP,h.SALES_REPRESENTATIVE_TYP) AS SALES_REPRESENTATIVE_TYP,
# MAGIC         COALESCE(d.SALES_REPRESENTATIVE_LOOKUP_CD,h.SALES_REPRESENTATIVE_LOOKUP_CD) AS SALES_REPRESENTATIVE_LOOKUP_CD,
# MAGIC         COALESCE(d.BILL_TO_ADDRESS_LINE_1_TXT,h.BILL_TO_ADDRESS_LINE_1_TXT) AS BILL_TO_ADDRESS_LINE_1_TXT,
# MAGIC         COALESCE(d.BILL_TO_ADDRESS_LINE_2_TXT,h.BILL_TO_ADDRESS_LINE_2_TXT) AS BILL_TO_ADDRESS_LINE_2_TXT,
# MAGIC         COALESCE(d.BILL_TO_ADDRESS_SUBURB_TXT,h.BILL_TO_ADDRESS_SUBURB_TXT) AS BILL_TO_ADDRESS_SUBURB_TXT,
# MAGIC         COALESCE(d.BILL_TO_ADDRESS_STATE_TXT,h.BILL_TO_ADDRESS_STATE_TXT) AS BILL_TO_ADDRESS_STATE_TXT,
# MAGIC         COALESCE(d.BILL_TO_ADDRESS_POST_CODE_TXT,h.BILL_TO_ADDRESS_POST_CODE_TXT) AS BILL_TO_ADDRESS_POST_CODE_TXT,
# MAGIC         COALESCE(d.VILLAGE_CD,h.VILLAGE_CD) AS VILLAGE_CD,
# MAGIC         COALESCE(d.VILLAGE_DSC,h.VILLAGE_DSC) AS VILLAGE_DSC,
# MAGIC         COALESCE(d.BUSINESS_OWNERSHIP_CD,h.BUSINESS_OWNERSHIP_CD) AS BUSINESS_OWNERSHIP_CD,
# MAGIC         COALESCE(d.BUSINESS_OWNERSHIP_DSC,h.BUSINESS_OWNERSHIP_DSC) AS BUSINESS_OWNERSHIP_DSC,
# MAGIC         COALESCE(d.ERP_STORE_NUM,h.ERP_STORE_NUM) AS ERP_STORE_NUM,
# MAGIC         COALESCE(d.ERP_STORE_DSC,h.ERP_STORE_DSC) AS ERP_STORE_DSC,
# MAGIC         COALESCE(d.STORE_SMTRS,h.STORE_SMTRS) AS STORE_SMTRS,
# MAGIC         COALESCE(d.BUSINESS_TYPE_CD,h.BUSINESS_TYPE_CD) AS BUSINESS_TYPE_CD,
# MAGIC         COALESCE(d.BUSINESS_TYPE_DSC,h.BUSINESS_TYPE_DSC) AS BUSINESS_TYPE_DSC,
# MAGIC         COALESCE(d.CUSTOMER_CLASS_CD,h.CUSTOMER_CLASS_CD) AS CUSTOMER_CLASS_CD,
# MAGIC         COALESCE(d.CUSTOMER_CLASS_DSC,h.CUSTOMER_CLASS_DSC) AS CUSTOMER_CLASS_DSC,
# MAGIC         COALESCE(d.BARON_CD,h.BARON_CD) AS BARON_CD,
# MAGIC         COALESCE(d.TERM_CD,h.TERM_CD) AS TERM_CD,
# MAGIC         COALESCE(d.TERM_DESC,h.TERM_DESC) AS TERM_DESC,
# MAGIC         COALESCE(d.MSO_CD,h.MSO_CD) AS MSO_CD,
# MAGIC         COALESCE(d.MSO_DESC,h.MSO_DESC) AS MSO_DESC,
# MAGIC         COALESCE(d.FIRST_ORD_DT,h.FIRST_ORD_DT) AS FIRST_ORD_DT,
# MAGIC         COALESCE(d.LAST_ORD_DT,h.LAST_ORD_DT) AS LAST_ORD_DT,
# MAGIC         COALESCE(d.TRADE_MODEL_FLAG,h.TRADE_MODEL_FLAG) AS TRADE_MODEL_FLAG,
# MAGIC         COALESCE(d.INTERNAL_FLAG,h.INTERNAL_FLAG) AS INTERNAL_FLAG,
# MAGIC         COALESCE(d.CUSTOMER_INT_BRANCH,h.CUSTOMER_INT_BRANCH) AS CUSTOMER_INT_BRANCH,
# MAGIC         d.APPROVED_DIRECT_SHIP AS APPROVED_DIRECT_SHIP,
# MAGIC         d.ACCOUNT_STATUS_ID AS ACCOUNT_STATUS_ID,
# MAGIC         d.ALLOW_ITEM_MAP AS ALLOW_ITEM_MAP,
# MAGIC         d.AR_CONTACT_DETAILS_NAME AS AR_CONTACT_DETAILS_NAME,
# MAGIC         d.AR_CONTACT_DETAILS_EMAIL_ADDRESS AS AR_CONTACT_DETAILS_EMAIL_ADDRESS,
# MAGIC         d.PHONE AS PHONE,
# MAGIC         d.CREDIT_LIMIT AS CREDIT_LIMIT,
# MAGIC         d.CUSTOMER_TYPE AS CUSTOMER_TYPE,
# MAGIC         d.LOC AS LOC,
# MAGIC         d.AR_CONTACT_DETAILS_PHONE AS AR_CONTACT_DETAILS_PHONE,
# MAGIC         d.SHIP_TO_DETAILS_PHONE_NUMBER AS SHIP_TO_DETAILS_PHONE_NUMBER,
# MAGIC         d.SHIP_TO_DETAILS_FAX_NUMBER AS SHIP_TO_DETAILS_FAX_NUMBER,
# MAGIC         d.CUSTOMER_SERVICE_EMAIL AS CUSTOMER_SERVICE_EMAIL,
# MAGIC         d.SALES_REP_NAME AS SALES_REP_NAME,
# MAGIC         d.STORE_NUMBER AS STORE_NUMBER,
# MAGIC         d.EXCISE_NUMBER AS EXCISE_NUMBER,
# MAGIC         d.ACN AS ACN,
# MAGIC         d.BANK_G_TEE_AMOUNT AS BANK_G_TEE_AMOUNT,
# MAGIC         d.BANK_G_TEE_END_DATE AS BANK_G_TEE_END_DATE,
# MAGIC         d.BANK_G_TEE_START_DATE AS BANK_G_TEE_START_DATE,
# MAGIC         d.LIQUOR_LIC_EXPIRY AS LIQUOR_LIC_EXPIRY,
# MAGIC         d.OWNERS_CONTACT_MOBILE_NUMBER AS OWNERS_CONTACT_MOBILE_NUMBER,
# MAGIC         d.OWNERS_CONTACT_PHONE_NUMBER AS OWNERS_CONTACT_PHONE_NUMBER,
# MAGIC         d.OWNERS_DETAILS_EMAIL AS OWNERS_DETAILS_EMAIL,
# MAGIC         d.TRUST_ABN AS TRUST_ABN,
# MAGIC         d.TOBACCO_LIC_EXPIRY AS TOBACCO_LIC_EXPIRY,
# MAGIC         d.STATEMENT_ID AS STATEMENT_ID,
# MAGIC         d.TOBACCO_GRACE_DAYS AS TOBACCO_GRACE_DAYS,
# MAGIC         d.LMAA_NUMBER AS LMAA_NUMBER,
# MAGIC         d.MAIL_BROCHURE_FLAG AS MAIL_BROCHURE_FLAG,
# MAGIC         d.TOBACCO_LIC_NO AS TOBACCO_LIC_NO,
# MAGIC         d.PSRP_TYPE AS PSRP_TYPE,
# MAGIC         d.SRP_COMPLIANCE_STATUS AS SRP_COMPLIANCE_STATUS,
# MAGIC         d.ACCOUNT_STATEMENT AS ACCOUNT_STATEMENT,
# MAGIC         d.ACCOUNT_STATUS_REASON AS ACCOUNT_STATUS_REASON,
# MAGIC         d.AMEX_BALANCE AS AMEX_BALANCE,
# MAGIC         d.AMEX_CHARGE_ACCOUNT AS AMEX_CHARGE_ACCOUNT,
# MAGIC         d.CONTACT_POSTCODE AS CONTACT_POSTCODE,
# MAGIC         d.CONTROL_BRANDS_PRR AS CONTROL_BRANDS_PRR,
# MAGIC         d.CREDIT_LIMIT_CHANGE_DATE AS CREDIT_LIMIT_CHANGE_DATE,
# MAGIC         d.CREDIT_MANAGEMENT_GROUP AS CREDIT_MANAGEMENT_GROUP,
# MAGIC         d.CS_ACCOUNT_NUM AS CS_ACCOUNT_NUM,
# MAGIC         d.CURRENCY AS CURRENCY,
# MAGIC         d.CUSTGROUP AS CUSTGROUP,
# MAGIC         d.CUSTOMER_SUPER_GROUP AS CUSTOMER_SUPER_GROUP,
# MAGIC         d.DEPARTMENT AS DEPARTMENT,
# MAGIC         d.DEPARTMENTVALUE AS DEPARTMENTVALUE,
# MAGIC         d.EMPLOYEE_RESPONSIBLE AS EMPLOYEE_RESPONSIBLE,
# MAGIC         d.GST_GROUP AS GST_GROUP,
# MAGIC         d.INDUSTRY_KEY AS INDUSTRY_KEY,
# MAGIC         d.INSURANCE_OR_GUARANTEE_CASH_DEPOSIT_RECEIVED AS INSURANCE_OR_GUARANTEE_CASH_DEPOSIT_RECEIVED,
# MAGIC         d.INSURANCE_OR_GUARANTEE_CASH_DEPOSIT_RELEASED AS INSURANCE_OR_GUARANTEE_CASH_DEPOSIT_RELEASED,
# MAGIC         d.INSURANCE_OR_GUARANTEE_IDENTIFICATION AS INSURANCE_OR_GUARANTEE_IDENTIFICATION,
# MAGIC         d.INVOICE_ACCOUNT AS INVOICE_ACCOUNT,
# MAGIC         d.LINE_OF_BUSINESS AS LINE_OF_BUSINESS,
# MAGIC         d.LOAN_ACCOUNT AS LOAN_ACCOUNT,
# MAGIC         d.LOAN_VALUE_NOT_DUE AS LOAN_VALUE_NOT_DUE,
# MAGIC         d.LOAN_VALUE_NOT_DUE_DATE AS LOAN_VALUE_NOT_DUE_DATE,
# MAGIC         d.METHOD_OF_PAYMENT AS METHOD_OF_PAYMENT,
# MAGIC         d.MULTI_PILLAR AS MULTI_PILLAR,
# MAGIC         d.PILLARVALUE AS PILLARVALUE,
# MAGIC         d.REGISTRATION_TYPE AS REGISTRATION_TYPE,
# MAGIC         d.REMITTANCE_VENDOR_ACCOUNT AS REMITTANCE_VENDOR_ACCOUNT,
# MAGIC         d.SEGMENT AS SEGMENT,
# MAGIC         d.STATE_VALUE AS STATE_VALUE,
# MAGIC         d.WAREHOUSE AS WAREHOUSE,
# MAGIC         d.MODIFIED_DATE_AND_TIME AS MODIFIED_DATE_AND_TIME,
# MAGIC         d.ERP_MODIFIED_BY AS ERP_MODIFIED_BY,
# MAGIC         d.ERP_CREATED_BY AS ERP_CREATED_BY,
# MAGIC         d.REGISTERED_ADDRESS AS REGISTERED_ADDRESS,
# MAGIC         d.RETAILER_CHANNEL_ID AS RETAILER_CHANNEL_ID,
# MAGIC         d.RETAILER_CHANNEL_DESCRIPTION AS RETAILER_CHANNEL_DESCRIPTION,
# MAGIC         d.DUTY_FREE_CUSTOMER_FLAG AS DUTY_FREE_CUSTOMER_FLAG,
# MAGIC         h.EFF_START_DT AS EFF_START_DT,
# MAGIC         h.EFF_END_DT AS EFF_END_DT,
# MAGIC         --COALESCE(d.ACTIVE_FLAG, h.ACTIVE_FLAG) AS ACTIVE_FLAG,
# MAGIC         --COALESCE(d.CREATED_BATCH_NO, h.CREATED_BATCH_NO) AS CREATED_BATCH_NO,
# MAGIC         --COALESCE(d.UPDATED_BATCH_NO, h.UPDATED_BATCH_NO) AS UPDATED_BATCH_NO,
# MAGIC         h.ACTIVE_FLAG AS ACTIVE_FLAG,
# MAGIC         h.CREATED_BATCH_NO AS CREATED_BATCH_NO,
# MAGIC         h.UPDATED_BATCH_NO AS UPDATED_BATCH_NO,  
# MAGIC         h.CREATED_DT AS CREATED_DT,  -- Creation date
# MAGIC         h.UPDATED_DT AS UPDATED_DT,  -- Last modified date
# MAGIC         h.CREATED_BY AS CREATED_BY,  -- User who created the record
# MAGIC         h.UPDATED_BY AS UPDATED_BY,  -- User who last modified the record
# MAGIC         --COALESCE(d.SOURCE_SYSTEM_CD, h.SOURCE_SYSTEM_CD) AS SOURCE_SYSTEM_CD
# MAGIC         h.SOURCE_SYSTEM_CD AS SOURCE_SYSTEM_CD,
# MAGIC         'HANA_ACTIVE' AS record_type        
# MAGIC     FROM CTE_D365 d 
# MAGIC     INNER JOIN (SELECT * FROM CTE_HANA WHERE ACTIVE_FLAG = 'Y' and SOURCE_SYSTEM_CD=1) h
# MAGIC         ON IFNULL(d.CUSTOMER_CD,'') = IFNULL(h.CUSTOMER_CD, '') --229,180
# MAGIC ), CTE_HANA_HISTORICAL
# MAGIC as
# MAGIC (
# MAGIC -- Get all inactive customers that exists in hana and d365
# MAGIC SELECT
# MAGIC         h.CUSTOMER_SK,
# MAGIC         h.STORE_SK,
# MAGIC         h.DATAAREA_ID,
# MAGIC         h.CUSTOMER_CD,
# MAGIC         h.MN_COMP_CD,
# MAGIC         h.MN_COMP_NM,
# MAGIC         h.COUNTRY_CD,
# MAGIC         h.COUNTRY_NM,
# MAGIC         h.MNC_COMP_NM,
# MAGIC         h.COMP_CD,
# MAGIC         h.COMP_NM,
# MAGIC         h.BUS_PILLAR_CD,
# MAGIC         h.BUS_PILLAR_NM,
# MAGIC         h.PILLAR_STATE_CD,
# MAGIC         h.PILLAR_STATE_NUM,
# MAGIC         h.PILLAR_STATE_NM,
# MAGIC         h.SUPP_DIVISION_CD,
# MAGIC         h.SUPP_DIVISION_NM,
# MAGIC         h.CUSTOMER_NM,
# MAGIC         h.CUSTOMER_PHONE_NUM,
# MAGIC         h.CUSTOMER_FAX_NUM,
# MAGIC         h.CUSTOMER_TYP,
# MAGIC         h.TRADE_STAT_CD,
# MAGIC         h.NO_ORD_IND,
# MAGIC         h.BAN_GRP_CD,
# MAGIC         h.BAN_GRP_ABBR_NM,
# MAGIC         h.BAN_GRP_NM,
# MAGIC         h.BAN_GRP_COVER_NM,
# MAGIC         h.BAN_GRP_TYP_NM,
# MAGIC         h.OWNER_CD,
# MAGIC         h.OWNER_NM,
# MAGIC         h.OWNER_STRUC_NM,
# MAGIC         h.MANAGER_CD,
# MAGIC         h.MANAGER_NM,
# MAGIC         h.MGR_STRUC_NM,
# MAGIC         h.ALT_BAN_GRP_CD,
# MAGIC         h.ALT_BAN_GRP_NM,
# MAGIC         h.SUPP_BRCH_NUM,
# MAGIC         h.GRO_SUPP_BRCH_NUM,
# MAGIC         h.PER_SUPP_BRCH_NUM,
# MAGIC         h.GM_SUPP_BRCH_NUM,
# MAGIC         h.SALES_REPRESENTATIVE_CD,
# MAGIC         h.SALES_REPRESENTATIVE_NM,
# MAGIC         h.LION_NATH_REP_IND,
# MAGIC         h.DEBTOR_CD,
# MAGIC         h.WS_PRICE_CD,
# MAGIC         h.RET_PRICE_CD,
# MAGIC         h.ALT_WS_PRICE_CD,
# MAGIC         h.MNM_PRICE_CD,
# MAGIC         h.PREV_MNM_PRICE_CD,
# MAGIC         h.HOTEL_ASSOC_IND,
# MAGIC         h.BOND_NUM,
# MAGIC         h.TAX_EXEMPT_IND,
# MAGIC         h.DIR_ALLOW_IND,
# MAGIC         h.BONUS_SCHEME_IND,
# MAGIC         h.GST_EXEMPT_IND,
# MAGIC         h.SVC_CUSTOMER_IND,
# MAGIC         h.CREATE_DT,
# MAGIC         h.ABN_NUM,
# MAGIC         h.HS_ITEM_TYP,
# MAGIC         h.HS_PROMO_GRP_CD,
# MAGIC         h.HS_COMMENTS_TEXT,
# MAGIC         h.HS_PRICE_FREQ_CD,
# MAGIC         h.HS_SUB_GRP_IND,
# MAGIC         h.HS_VERSION_IND,
# MAGIC         h.HS_INV_IND,
# MAGIC         h.HS_ORD_IND,
# MAGIC         h.HS_1ST_CONNECT_DT,
# MAGIC         h.HS_WS_CD,
# MAGIC         h.HS_SW_NM,
# MAGIC         h.LIQ_LIC_NUM,
# MAGIC         h.DEBTOR_OWNER_NM,
# MAGIC         h.LIQ_LIC_TYPE_CD,
# MAGIC         h.LIQ_LIC_TYPE_NM,
# MAGIC         h.MEGA_CHANNEL_CD,
# MAGIC         h.MEGA_CHANNEL_NM,
# MAGIC         h.CHANNEL_CD,
# MAGIC         h.CHANNEL_NM,
# MAGIC         h.SUB_CHANNEL_CD,
# MAGIC         h.SUB_CHANNEL_NM,
# MAGIC         h.BOTTLESHP_TGT_MKT,
# MAGIC         h.RESTR_FOOD_STYLE,
# MAGIC         h.RESTR_MKT_SEG_NM,
# MAGIC         h.CUSTOMER_OWNER_NM,
# MAGIC         h.USER_LOCY_TYP,
# MAGIC         h.MAIN_ADDRESS_LINE_1_TXT,
# MAGIC         h.MAIN_ADDRESS_LINE_2_TXT,
# MAGIC         h.MAIN_ADDRESS_SUBURB_TXT,
# MAGIC         h.MAIN_ADDRESS_POST_CODE_TXT,
# MAGIC         h.MAIN_ADDRESS_STATE_TXT,
# MAGIC         h.MAIN_ADDRESS_COUNTRY_TXT,
# MAGIC         h.TRADING_STATUS_EFF_DT,
# MAGIC         h.ORIGIN_COUNTRY_CD,
# MAGIC         h.ORIGINAL_CUSTOMER_CD,
# MAGIC         h.MASTER_CUSTOMER_CD,
# MAGIC         h.MEGA_BANNER_GROUP_CD,
# MAGIC         h.MEGA_BANNER_GROUP_NM,
# MAGIC         h.SUPER_BANNER_GROUP_CD,
# MAGIC         h.SUPER_BANNER_GROUP_NM,
# MAGIC         h.CURRENT_BANNER_GROUP_CD,
# MAGIC         h.CURRENT_BANNER_GROUP_NM,
# MAGIC         h.REPRESENTATIVE_STATUS_CD,
# MAGIC         h.REPRESENTATIVE_STATUS_EFF_DT,
# MAGIC         h.OUTLET_CD,
# MAGIC         h.SALES_MANAGER_CD,
# MAGIC         h.CUSTOMER_REPRESENTATIVE_CD,
# MAGIC         h.BANNER_GROUP_STATUS_CD,
# MAGIC         h.BANNER_GROUP_STATUS_EFF_DT,
# MAGIC         h.LOCAL_HOST_LOCATION_NM,
# MAGIC         h.SALES_REPRESENTATIVE_TYP,
# MAGIC         h.SALES_REPRESENTATIVE_LOOKUP_CD,
# MAGIC         h.BILL_TO_ADDRESS_LINE_1_TXT,
# MAGIC         h.BILL_TO_ADDRESS_LINE_2_TXT,
# MAGIC         h.BILL_TO_ADDRESS_SUBURB_TXT,
# MAGIC         h.BILL_TO_ADDRESS_STATE_TXT,
# MAGIC         h.BILL_TO_ADDRESS_POST_CODE_TXT,
# MAGIC         h.VILLAGE_CD,
# MAGIC         h.VILLAGE_DSC,
# MAGIC         h.BUSINESS_OWNERSHIP_CD,
# MAGIC         h.BUSINESS_OWNERSHIP_DSC,
# MAGIC         h.ERP_STORE_NUM,
# MAGIC         h.ERP_STORE_DSC,
# MAGIC         h.STORE_SMTRS,
# MAGIC         h.BUSINESS_TYPE_CD,
# MAGIC         h.BUSINESS_TYPE_DSC,
# MAGIC         h.CUSTOMER_CLASS_CD,
# MAGIC         h.CUSTOMER_CLASS_DSC,
# MAGIC         h.BARON_CD,
# MAGIC         h.TERM_CD,
# MAGIC         h.TERM_DESC,
# MAGIC         h.MSO_CD,
# MAGIC         h.MSO_DESC,
# MAGIC         h.FIRST_ORD_DT,
# MAGIC         h.LAST_ORD_DT,
# MAGIC         h.TRADE_MODEL_FLAG,
# MAGIC         h.INTERNAL_FLAG,
# MAGIC         h.CUSTOMER_INT_BRANCH,
# MAGIC         NULL AS APPROVED_DIRECT_SHIP,
# MAGIC         NULL AS ACCOUNT_STATUS_ID,
# MAGIC         NULL AS ALLOW_ITEM_MAP,
# MAGIC         NULL AS AR_CONTACT_DETAILS_NAME,
# MAGIC         NULL AS AR_CONTACT_DETAILS_EMAIL_ADDRESS,
# MAGIC         NULL AS PHONE,
# MAGIC         NULL AS CREDIT_LIMIT,
# MAGIC         NULL AS CUSTOMER_TYPE,
# MAGIC         NULL AS LOC,
# MAGIC         NULL AS AR_CONTACT_DETAILS_PHONE,
# MAGIC         NULL AS SHIP_TO_DETAILS_PHONE_NUMBER,
# MAGIC         NULL AS SHIP_TO_DETAILS_FAX_NUMBER,
# MAGIC         NULL AS CUSTOMER_SERVICE_EMAIL,
# MAGIC         NULL AS SALES_REP_NAME,
# MAGIC         NULL AS STORE_NUMBER,
# MAGIC         NULL AS EXCISE_NUMBER,
# MAGIC         NULL AS ACN,
# MAGIC         NULL AS BANK_G_TEE_AMOUNT,
# MAGIC         NULL AS BANK_G_TEE_END_DATE,
# MAGIC         NULL AS BANK_G_TEE_START_DATE,
# MAGIC         NULL AS LIQUOR_LIC_EXPIRY,
# MAGIC         NULL AS OWNERS_CONTACT_MOBILE_NUMBER,
# MAGIC         NULL AS OWNERS_CONTACT_PHONE_NUMBER,
# MAGIC         NULL AS OWNERS_DETAILS_EMAIL,
# MAGIC         NULL AS TRUST_ABN,
# MAGIC         NULL AS TOBACCO_LIC_EXPIRY,
# MAGIC         NULL AS STATEMENT_ID,
# MAGIC         NULL AS TOBACCO_GRACE_DAYS,
# MAGIC         NULL AS LMAA_NUMBER,
# MAGIC         NULL AS MAIL_BROCHURE_FLAG,
# MAGIC         NULL AS TOBACCO_LIC_NO,
# MAGIC         NULL AS PSRP_TYPE,
# MAGIC         NULL AS SRP_COMPLIANCE_STATUS,
# MAGIC         NULL AS ACCOUNT_STATEMENT,
# MAGIC         NULL AS ACCOUNT_STATUS_REASON,
# MAGIC         NULL AS AMEX_BALANCE,
# MAGIC         NULL AS AMEX_CHARGE_ACCOUNT,
# MAGIC         NULL AS CONTACT_POSTCODE,
# MAGIC         NULL AS CONTROL_BRANDS_PRR,
# MAGIC         NULL AS CREDIT_LIMIT_CHANGE_DATE,
# MAGIC         NULL AS CREDIT_MANAGEMENT_GROUP,
# MAGIC         NULL AS CS_ACCOUNT_NUM,
# MAGIC         NULL AS CURRENCY,
# MAGIC         NULL AS CUSTGROUP,
# MAGIC         NULL AS CUSTOMER_SUPER_GROUP,
# MAGIC         NULL AS DEPARTMENT,
# MAGIC         NULL AS DEPARTMENTVALUE,
# MAGIC         NULL AS EMPLOYEE_RESPONSIBLE,
# MAGIC         NULL AS GST_GROUP,
# MAGIC         NULL AS INDUSTRY_KEY,
# MAGIC         NULL AS INSURANCE_OR_GUARANTEE_CASH_DEPOSIT_RECEIVED,
# MAGIC         NULL AS INSURANCE_OR_GUARANTEE_CASH_DEPOSIT_RELEASED,
# MAGIC         NULL AS INSURANCE_OR_GUARANTEE_IDENTIFICATION,
# MAGIC         NULL AS INVOICE_ACCOUNT,
# MAGIC         NULL AS LINE_OF_BUSINESS,
# MAGIC         NULL AS LOAN_ACCOUNT,
# MAGIC         NULL AS LOAN_VALUE_NOT_DUE,
# MAGIC         NULL AS LOAN_VALUE_NOT_DUE_DATE,
# MAGIC         NULL AS METHOD_OF_PAYMENT,
# MAGIC         NULL AS MULTI_PILLAR,
# MAGIC         NULL AS PILLARVALUE,
# MAGIC         NULL AS REGISTRATION_TYPE,
# MAGIC         NULL AS REMITTANCE_VENDOR_ACCOUNT,
# MAGIC         NULL AS SEGMENT,
# MAGIC         NULL AS STATE_VALUE,
# MAGIC         NULL AS WAREHOUSE,
# MAGIC         NULL AS MODIFIED_DATE_AND_TIME,
# MAGIC         NULL AS ERP_MODIFIED_BY,
# MAGIC         NULL AS ERP_CREATED_BY,
# MAGIC         NULL AS REGISTERED_ADDRESS,
# MAGIC         NULL AS RETAILER_CHANNEL_ID,
# MAGIC         NULL AS RETAILER_CHANNEL_DESCRIPTION,
# MAGIC         NULL AS DUTY_FREE_CUSTOMER_FLAG,
# MAGIC         h.EFF_START_DT,
# MAGIC         h.EFF_END_DT,
# MAGIC         h.ACTIVE_FLAG,
# MAGIC         h.CREATED_BATCH_NO,
# MAGIC         h.UPDATED_BATCH_NO,
# MAGIC         h.CREATED_DT,
# MAGIC         h.UPDATED_DT,
# MAGIC         h.CREATED_BY,
# MAGIC         h.UPDATED_BY,
# MAGIC         h.SOURCE_SYSTEM_CD,
# MAGIC         'HANA_HISTORICAL' AS record_type
# MAGIC     FROM CTE_HANA h 
# MAGIC     WHERE h.ACTIVE_FLAG = 'N'
# MAGIC ), CTE_HANA_ACTIVE_ONLY
# MAGIC as
# MAGIC (
# MAGIC -- Get all inactive customers that exists in hana and d365
# MAGIC SELECT
# MAGIC         h.CUSTOMER_SK,
# MAGIC         h.STORE_SK,
# MAGIC         h.DATAAREA_ID,
# MAGIC         h.CUSTOMER_CD,
# MAGIC         h.MN_COMP_CD,
# MAGIC         h.MN_COMP_NM,
# MAGIC         h.COUNTRY_CD,
# MAGIC         h.COUNTRY_NM,
# MAGIC         h.MNC_COMP_NM,
# MAGIC         h.COMP_CD,
# MAGIC         h.COMP_NM,
# MAGIC         h.BUS_PILLAR_CD,
# MAGIC         h.BUS_PILLAR_NM,
# MAGIC         h.PILLAR_STATE_CD,
# MAGIC         h.PILLAR_STATE_NUM,
# MAGIC         h.PILLAR_STATE_NM,
# MAGIC         h.SUPP_DIVISION_CD,
# MAGIC         h.SUPP_DIVISION_NM,
# MAGIC         h.CUSTOMER_NM,
# MAGIC         h.CUSTOMER_PHONE_NUM,
# MAGIC         h.CUSTOMER_FAX_NUM,
# MAGIC         h.CUSTOMER_TYP,
# MAGIC         h.TRADE_STAT_CD,
# MAGIC         h.NO_ORD_IND,
# MAGIC         h.BAN_GRP_CD,
# MAGIC         h.BAN_GRP_ABBR_NM,
# MAGIC         h.BAN_GRP_NM,
# MAGIC         h.BAN_GRP_COVER_NM,
# MAGIC         h.BAN_GRP_TYP_NM,
# MAGIC         h.OWNER_CD,
# MAGIC         h.OWNER_NM,
# MAGIC         h.OWNER_STRUC_NM,
# MAGIC         h.MANAGER_CD,
# MAGIC         h.MANAGER_NM,
# MAGIC         h.MGR_STRUC_NM,
# MAGIC         h.ALT_BAN_GRP_CD,
# MAGIC         h.ALT_BAN_GRP_NM,
# MAGIC         h.SUPP_BRCH_NUM,
# MAGIC         h.GRO_SUPP_BRCH_NUM,
# MAGIC         h.PER_SUPP_BRCH_NUM,
# MAGIC         h.GM_SUPP_BRCH_NUM,
# MAGIC         h.SALES_REPRESENTATIVE_CD,
# MAGIC         h.SALES_REPRESENTATIVE_NM,
# MAGIC         h.LION_NATH_REP_IND,
# MAGIC         h.DEBTOR_CD,
# MAGIC         h.WS_PRICE_CD,
# MAGIC         h.RET_PRICE_CD,
# MAGIC         h.ALT_WS_PRICE_CD,
# MAGIC         h.MNM_PRICE_CD,
# MAGIC         h.PREV_MNM_PRICE_CD,
# MAGIC         h.HOTEL_ASSOC_IND,
# MAGIC         h.BOND_NUM,
# MAGIC         h.TAX_EXEMPT_IND,
# MAGIC         h.DIR_ALLOW_IND,
# MAGIC         h.BONUS_SCHEME_IND,
# MAGIC         h.GST_EXEMPT_IND,
# MAGIC         h.SVC_CUSTOMER_IND,
# MAGIC         h.CREATE_DT,
# MAGIC         h.ABN_NUM,
# MAGIC         h.HS_ITEM_TYP,
# MAGIC         h.HS_PROMO_GRP_CD,
# MAGIC         h.HS_COMMENTS_TEXT,
# MAGIC         h.HS_PRICE_FREQ_CD,
# MAGIC         h.HS_SUB_GRP_IND,
# MAGIC         h.HS_VERSION_IND,
# MAGIC         h.HS_INV_IND,
# MAGIC         h.HS_ORD_IND,
# MAGIC         h.HS_1ST_CONNECT_DT,
# MAGIC         h.HS_WS_CD,
# MAGIC         h.HS_SW_NM,
# MAGIC         h.LIQ_LIC_NUM,
# MAGIC         h.DEBTOR_OWNER_NM,
# MAGIC         h.LIQ_LIC_TYPE_CD,
# MAGIC         h.LIQ_LIC_TYPE_NM,
# MAGIC         h.MEGA_CHANNEL_CD,
# MAGIC         h.MEGA_CHANNEL_NM,
# MAGIC         h.CHANNEL_CD,
# MAGIC         h.CHANNEL_NM,
# MAGIC         h.SUB_CHANNEL_CD,
# MAGIC         h.SUB_CHANNEL_NM,
# MAGIC         h.BOTTLESHP_TGT_MKT,
# MAGIC         h.RESTR_FOOD_STYLE,
# MAGIC         h.RESTR_MKT_SEG_NM,
# MAGIC         h.CUSTOMER_OWNER_NM,
# MAGIC         h.USER_LOCY_TYP,
# MAGIC         h.MAIN_ADDRESS_LINE_1_TXT,
# MAGIC         h.MAIN_ADDRESS_LINE_2_TXT,
# MAGIC         h.MAIN_ADDRESS_SUBURB_TXT,
# MAGIC         h.MAIN_ADDRESS_POST_CODE_TXT,
# MAGIC         h.MAIN_ADDRESS_STATE_TXT,
# MAGIC         h.MAIN_ADDRESS_COUNTRY_TXT,
# MAGIC         h.TRADING_STATUS_EFF_DT,
# MAGIC         h.ORIGIN_COUNTRY_CD,
# MAGIC         h.ORIGINAL_CUSTOMER_CD,
# MAGIC         h.MASTER_CUSTOMER_CD,
# MAGIC         h.MEGA_BANNER_GROUP_CD,
# MAGIC         h.MEGA_BANNER_GROUP_NM,
# MAGIC         h.SUPER_BANNER_GROUP_CD,
# MAGIC         h.SUPER_BANNER_GROUP_NM,
# MAGIC         h.CURRENT_BANNER_GROUP_CD,
# MAGIC         h.CURRENT_BANNER_GROUP_NM,
# MAGIC         h.REPRESENTATIVE_STATUS_CD,
# MAGIC         h.REPRESENTATIVE_STATUS_EFF_DT,
# MAGIC         h.OUTLET_CD,
# MAGIC         h.SALES_MANAGER_CD,
# MAGIC         h.CUSTOMER_REPRESENTATIVE_CD,
# MAGIC         h.BANNER_GROUP_STATUS_CD,
# MAGIC         h.BANNER_GROUP_STATUS_EFF_DT,
# MAGIC         h.LOCAL_HOST_LOCATION_NM,
# MAGIC         h.SALES_REPRESENTATIVE_TYP,
# MAGIC         h.SALES_REPRESENTATIVE_LOOKUP_CD,
# MAGIC         h.BILL_TO_ADDRESS_LINE_1_TXT,
# MAGIC         h.BILL_TO_ADDRESS_LINE_2_TXT,
# MAGIC         h.BILL_TO_ADDRESS_SUBURB_TXT,
# MAGIC         h.BILL_TO_ADDRESS_STATE_TXT,
# MAGIC         h.BILL_TO_ADDRESS_POST_CODE_TXT,
# MAGIC         h.VILLAGE_CD,
# MAGIC         h.VILLAGE_DSC,
# MAGIC         h.BUSINESS_OWNERSHIP_CD,
# MAGIC         h.BUSINESS_OWNERSHIP_DSC,
# MAGIC         h.ERP_STORE_NUM,
# MAGIC         h.ERP_STORE_DSC,
# MAGIC         h.STORE_SMTRS,
# MAGIC         h.BUSINESS_TYPE_CD,
# MAGIC         h.BUSINESS_TYPE_DSC,
# MAGIC         h.CUSTOMER_CLASS_CD,
# MAGIC         h.CUSTOMER_CLASS_DSC,
# MAGIC         h.BARON_CD,
# MAGIC         h.TERM_CD,
# MAGIC         h.TERM_DESC,
# MAGIC         h.MSO_CD,
# MAGIC         h.MSO_DESC,
# MAGIC         h.FIRST_ORD_DT,
# MAGIC         h.LAST_ORD_DT,
# MAGIC         h.TRADE_MODEL_FLAG,
# MAGIC         h.INTERNAL_FLAG,
# MAGIC         h.CUSTOMER_INT_BRANCH,
# MAGIC         NULL AS APPROVED_DIRECT_SHIP,
# MAGIC         NULL AS ACCOUNT_STATUS_ID,
# MAGIC         NULL AS ALLOW_ITEM_MAP,
# MAGIC         NULL AS AR_CONTACT_DETAILS_NAME,
# MAGIC         NULL AS AR_CONTACT_DETAILS_EMAIL_ADDRESS,
# MAGIC         NULL AS PHONE,
# MAGIC         NULL AS CREDIT_LIMIT,
# MAGIC         NULL AS CUSTOMER_TYPE,
# MAGIC         NULL AS LOC,
# MAGIC         NULL AS AR_CONTACT_DETAILS_PHONE,
# MAGIC         NULL AS SHIP_TO_DETAILS_PHONE_NUMBER,
# MAGIC         NULL AS SHIP_TO_DETAILS_FAX_NUMBER,
# MAGIC         NULL AS CUSTOMER_SERVICE_EMAIL,
# MAGIC         NULL AS SALES_REP_NAME,
# MAGIC         NULL AS STORE_NUMBER,
# MAGIC         NULL AS EXCISE_NUMBER,
# MAGIC         NULL AS ACN,
# MAGIC         NULL AS BANK_G_TEE_AMOUNT,
# MAGIC         NULL AS BANK_G_TEE_END_DATE,
# MAGIC         NULL AS BANK_G_TEE_START_DATE,
# MAGIC         NULL AS LIQUOR_LIC_EXPIRY,
# MAGIC         NULL AS OWNERS_CONTACT_MOBILE_NUMBER,
# MAGIC         NULL AS OWNERS_CONTACT_PHONE_NUMBER,
# MAGIC         NULL AS OWNERS_DETAILS_EMAIL,
# MAGIC         NULL AS TRUST_ABN,
# MAGIC         NULL AS TOBACCO_LIC_EXPIRY,
# MAGIC         NULL AS STATEMENT_ID,
# MAGIC         NULL AS TOBACCO_GRACE_DAYS,
# MAGIC         NULL AS LMAA_NUMBER,
# MAGIC         NULL AS MAIL_BROCHURE_FLAG,
# MAGIC         NULL AS TOBACCO_LIC_NO,
# MAGIC         NULL AS PSRP_TYPE,
# MAGIC         NULL AS SRP_COMPLIANCE_STATUS,
# MAGIC         NULL AS ACCOUNT_STATEMENT,
# MAGIC         NULL AS ACCOUNT_STATUS_REASON,
# MAGIC         NULL AS AMEX_BALANCE,
# MAGIC         NULL AS AMEX_CHARGE_ACCOUNT,
# MAGIC         NULL AS CONTACT_POSTCODE,
# MAGIC         NULL AS CONTROL_BRANDS_PRR,
# MAGIC         NULL AS CREDIT_LIMIT_CHANGE_DATE,
# MAGIC         NULL AS CREDIT_MANAGEMENT_GROUP,
# MAGIC         NULL AS CS_ACCOUNT_NUM,
# MAGIC         NULL AS CURRENCY,
# MAGIC         NULL AS CUSTGROUP,
# MAGIC         NULL AS CUSTOMER_SUPER_GROUP,
# MAGIC         NULL AS DEPARTMENT,
# MAGIC         NULL AS DEPARTMENTVALUE,
# MAGIC         NULL AS EMPLOYEE_RESPONSIBLE,
# MAGIC         NULL AS GST_GROUP,
# MAGIC         NULL AS INDUSTRY_KEY,
# MAGIC         NULL AS INSURANCE_OR_GUARANTEE_CASH_DEPOSIT_RECEIVED,
# MAGIC         NULL AS INSURANCE_OR_GUARANTEE_CASH_DEPOSIT_RELEASED,
# MAGIC         NULL AS INSURANCE_OR_GUARANTEE_IDENTIFICATION,
# MAGIC         NULL AS INVOICE_ACCOUNT,
# MAGIC         NULL AS LINE_OF_BUSINESS,
# MAGIC         NULL AS LOAN_ACCOUNT,
# MAGIC         NULL AS LOAN_VALUE_NOT_DUE,
# MAGIC         NULL AS LOAN_VALUE_NOT_DUE_DATE,
# MAGIC         NULL AS METHOD_OF_PAYMENT,
# MAGIC         NULL AS MULTI_PILLAR,
# MAGIC         NULL AS PILLARVALUE,
# MAGIC         NULL AS REGISTRATION_TYPE,
# MAGIC         NULL AS REMITTANCE_VENDOR_ACCOUNT,
# MAGIC         NULL AS SEGMENT,
# MAGIC         NULL AS STATE_VALUE,
# MAGIC         NULL AS WAREHOUSE,
# MAGIC         NULL AS MODIFIED_DATE_AND_TIME,
# MAGIC         NULL AS ERP_MODIFIED_BY,
# MAGIC         NULL AS ERP_CREATED_BY,
# MAGIC         NULL AS REGISTERED_ADDRESS,
# MAGIC         NULL AS RETAILER_CHANNEL_ID,
# MAGIC         NULL AS RETAILER_CHANNEL_DESCRIPTION,
# MAGIC         NULL AS DUTY_FREE_CUSTOMER_FLAG,
# MAGIC         h.EFF_START_DT,
# MAGIC         h.EFF_END_DT,
# MAGIC         h.ACTIVE_FLAG,
# MAGIC         h.CREATED_BATCH_NO,
# MAGIC         h.UPDATED_BATCH_NO,
# MAGIC         h.CREATED_DT,
# MAGIC         h.UPDATED_DT,
# MAGIC         h.CREATED_BY,
# MAGIC         h.UPDATED_BY,
# MAGIC         h.SOURCE_SYSTEM_CD,
# MAGIC         'HANA_ACTIVE' AS record_type
# MAGIC     FROM CTE_HANA h 
# MAGIC     LEFT JOIN CTE_ACTIVE_HANA_ENRICHED he on he.customer_sk = h.customer_sk
# MAGIC     WHERE h.ACTIVE_FLAG = 'Y'
# MAGIC     AND he.customer_sk IS NULL
# MAGIC ),
# MAGIC CTE_COMBINED AS (
# MAGIC     SELECT * FROM CTE_HANA_ACTIVE_ONLY
# MAGIC     UNION ALL
# MAGIC     SELECT * FROM CTE_ACTIVE_HANA_ENRICHED
# MAGIC     UNION ALL
# MAGIC     SELECT * FROM CTE_HANA_HISTORICAL
# MAGIC     UNION ALL
# MAGIC     SELECT * FROM CTE_D365_ONLY
# MAGIC )
# MAGIC select --top 10 * --count(*)
# MAGIC CUSTOMER_SK AS customer_sk,
# MAGIC STORE_SK AS store_sk,
# MAGIC DATAAREA_ID AS dataarea_id,
# MAGIC CUSTOMER_CD AS customer_cd,
# MAGIC MN_COMP_CD AS mn_comp_cd,
# MAGIC MN_COMP_NM AS mn_comp_nm,
# MAGIC COUNTRY_CD AS country_cd,
# MAGIC COUNTRY_NM AS country_nm,
# MAGIC MNC_COMP_NM AS mnc_comp_nm,
# MAGIC COMP_CD AS comp_cd,
# MAGIC COMP_NM AS comp_nm,
# MAGIC BUS_PILLAR_CD AS bus_pillar_cd,
# MAGIC BUS_PILLAR_NM AS bus_pillar_nm,
# MAGIC PILLAR_STATE_CD AS pillar_state_cd,
# MAGIC PILLAR_STATE_NUM AS pillar_state_num,
# MAGIC PILLAR_STATE_NM AS pillar_state_nm,
# MAGIC SUPP_DIVISION_CD AS supp_division_cd,
# MAGIC SUPP_DIVISION_NM AS supp_division_nm,
# MAGIC CUSTOMER_NM AS customer_nm,
# MAGIC CUSTOMER_PHONE_NUM AS customer_phone_num,
# MAGIC CUSTOMER_FAX_NUM AS customer_fax_num,
# MAGIC CUSTOMER_TYP AS customer_typ,
# MAGIC TRADE_STAT_CD AS trade_stat_cd,
# MAGIC NO_ORD_IND AS no_ord_ind,
# MAGIC BAN_GRP_CD AS ban_grp_cd,
# MAGIC BAN_GRP_ABBR_NM AS ban_grp_abbr_nm,
# MAGIC BAN_GRP_NM AS ban_grp_nm,
# MAGIC BAN_GRP_COVER_NM AS ban_grp_cover_nm,
# MAGIC BAN_GRP_TYP_NM AS ban_grp_typ_nm,
# MAGIC OWNER_CD AS owner_cd,
# MAGIC OWNER_NM AS owner_nm,
# MAGIC OWNER_STRUC_NM AS owner_struc_nm,
# MAGIC MANAGER_CD AS manager_cd,
# MAGIC MANAGER_NM AS manager_nm,
# MAGIC MGR_STRUC_NM AS mgr_struc_nm,
# MAGIC ALT_BAN_GRP_CD AS alt_ban_grp_cd,
# MAGIC ALT_BAN_GRP_NM AS alt_ban_grp_nm,
# MAGIC SUPP_BRCH_NUM AS supp_brch_num,
# MAGIC GRO_SUPP_BRCH_NUM AS gro_supp_brch_num,
# MAGIC PER_SUPP_BRCH_NUM AS per_supp_brch_num,
# MAGIC GM_SUPP_BRCH_NUM AS gm_supp_brch_num,
# MAGIC SALES_REPRESENTATIVE_CD AS sales_representative_cd,
# MAGIC SALES_REPRESENTATIVE_NM AS sales_representative_nm,
# MAGIC LION_NATH_REP_IND AS lion_nath_rep_ind,
# MAGIC DEBTOR_CD AS debtor_cd,
# MAGIC WS_PRICE_CD AS ws_price_cd,
# MAGIC RET_PRICE_CD AS ret_price_cd,
# MAGIC ALT_WS_PRICE_CD AS alt_ws_price_cd,
# MAGIC MNM_PRICE_CD AS mnm_price_cd,
# MAGIC PREV_MNM_PRICE_CD AS prev_mnm_price_cd,
# MAGIC HOTEL_ASSOC_IND AS hotel_assoc_ind,
# MAGIC BOND_NUM AS bond_num,
# MAGIC TAX_EXEMPT_IND AS tax_exempt_ind,
# MAGIC DIR_ALLOW_IND AS dir_allow_ind,
# MAGIC BONUS_SCHEME_IND AS bonus_scheme_ind,
# MAGIC GST_EXEMPT_IND AS gst_exempt_ind,
# MAGIC SVC_CUSTOMER_IND AS svc_customer_ind,
# MAGIC CREATE_DT AS create_dt,
# MAGIC ABN_NUM AS abn_num,
# MAGIC HS_ITEM_TYP AS hs_item_typ,
# MAGIC HS_PROMO_GRP_CD AS hs_promo_grp_cd,
# MAGIC HS_COMMENTS_TEXT AS hs_comments_text,
# MAGIC HS_PRICE_FREQ_CD AS hs_price_freq_cd,
# MAGIC HS_SUB_GRP_IND AS hs_sub_grp_ind,
# MAGIC HS_VERSION_IND AS hs_version_ind,
# MAGIC HS_INV_IND AS hs_inv_ind,
# MAGIC HS_ORD_IND AS hs_ord_ind,
# MAGIC HS_1ST_CONNECT_DT AS hs_1st_connect_dt,
# MAGIC HS_WS_CD AS hs_ws_cd,
# MAGIC HS_SW_NM AS hs_sw_nm,
# MAGIC LIQ_LIC_NUM AS liq_lic_num,
# MAGIC DEBTOR_OWNER_NM AS debtor_owner_nm,
# MAGIC LIQ_LIC_TYPE_CD AS liq_lic_type_cd,
# MAGIC LIQ_LIC_TYPE_NM AS liq_lic_type_nm,
# MAGIC MEGA_CHANNEL_CD AS mega_channel_cd,
# MAGIC MEGA_CHANNEL_NM AS mega_channel_nm,
# MAGIC CHANNEL_CD AS channel_cd,
# MAGIC CHANNEL_NM AS channel_nm,
# MAGIC SUB_CHANNEL_CD AS sub_channel_cd,
# MAGIC SUB_CHANNEL_NM AS sub_channel_nm,
# MAGIC BOTTLESHP_TGT_MKT AS bottleshp_tgt_mkt,
# MAGIC RESTR_FOOD_STYLE AS restr_food_style,
# MAGIC RESTR_MKT_SEG_NM AS restr_mkt_seg_nm,
# MAGIC CUSTOMER_OWNER_NM AS customer_owner_nm,
# MAGIC USER_LOCY_TYP AS user_locy_typ,
# MAGIC MAIN_ADDRESS_LINE_1_TXT AS main_address_line_1_txt,
# MAGIC MAIN_ADDRESS_LINE_2_TXT AS main_address_line_2_txt,
# MAGIC MAIN_ADDRESS_SUBURB_TXT AS main_address_suburb_txt,
# MAGIC MAIN_ADDRESS_POST_CODE_TXT AS main_address_post_code_txt,
# MAGIC MAIN_ADDRESS_STATE_TXT AS main_address_state_txt,
# MAGIC MAIN_ADDRESS_COUNTRY_TXT AS main_address_country_txt,
# MAGIC TRADING_STATUS_EFF_DT AS trading_status_eff_dt,
# MAGIC ORIGIN_COUNTRY_CD AS origin_country_cd,
# MAGIC ORIGINAL_CUSTOMER_CD AS original_customer_cd,
# MAGIC MASTER_CUSTOMER_CD AS master_customer_cd,
# MAGIC MEGA_BANNER_GROUP_CD AS mega_banner_group_cd,
# MAGIC MEGA_BANNER_GROUP_NM AS mega_banner_group_nm,
# MAGIC SUPER_BANNER_GROUP_CD AS super_banner_group_cd,
# MAGIC SUPER_BANNER_GROUP_NM AS super_banner_group_nm,
# MAGIC CURRENT_BANNER_GROUP_CD AS current_banner_group_cd,
# MAGIC CURRENT_BANNER_GROUP_NM AS current_banner_group_nm,
# MAGIC REPRESENTATIVE_STATUS_CD AS representative_status_cd,
# MAGIC REPRESENTATIVE_STATUS_EFF_DT AS representative_status_eff_dt,
# MAGIC OUTLET_CD AS outlet_cd,
# MAGIC SALES_MANAGER_CD AS sales_manager_cd,
# MAGIC CUSTOMER_REPRESENTATIVE_CD AS customer_representative_cd,
# MAGIC BANNER_GROUP_STATUS_CD AS banner_group_status_cd,
# MAGIC BANNER_GROUP_STATUS_EFF_DT AS banner_group_status_eff_dt,
# MAGIC LOCAL_HOST_LOCATION_NM AS local_host_location_nm,
# MAGIC SALES_REPRESENTATIVE_TYP AS sales_representative_typ,
# MAGIC SALES_REPRESENTATIVE_LOOKUP_CD AS sales_representative_lookup_cd,
# MAGIC BILL_TO_ADDRESS_LINE_1_TXT AS bill_to_address_line_1_txt,
# MAGIC BILL_TO_ADDRESS_LINE_2_TXT AS bill_to_address_line_2_txt,
# MAGIC BILL_TO_ADDRESS_SUBURB_TXT AS bill_to_address_suburb_txt,
# MAGIC BILL_TO_ADDRESS_STATE_TXT AS bill_to_address_state_txt,
# MAGIC BILL_TO_ADDRESS_POST_CODE_TXT AS bill_to_address_post_code_txt,
# MAGIC VILLAGE_CD AS village_cd,
# MAGIC VILLAGE_DSC AS village_dsc,
# MAGIC BUSINESS_OWNERSHIP_CD AS business_ownership_cd,
# MAGIC BUSINESS_OWNERSHIP_DSC AS business_ownership_dsc,
# MAGIC ERP_STORE_NUM AS erp_store_num,
# MAGIC ERP_STORE_DSC AS erp_store_dsc,
# MAGIC STORE_SMTRS AS store_smtrs,
# MAGIC BUSINESS_TYPE_CD AS business_type_cd,
# MAGIC BUSINESS_TYPE_DSC AS business_type_dsc,
# MAGIC CUSTOMER_CLASS_CD AS customer_class_cd,
# MAGIC CUSTOMER_CLASS_DSC AS customer_class_dsc,
# MAGIC BARON_CD AS baron_cd,
# MAGIC TERM_CD AS term_cd,
# MAGIC TERM_DESC AS term_desc,
# MAGIC MSO_CD AS mso_cd,
# MAGIC MSO_DESC AS mso_desc,
# MAGIC FIRST_ORD_DT AS first_ord_dt,
# MAGIC LAST_ORD_DT AS last_ord_dt,
# MAGIC TRADE_MODEL_FLAG AS trade_model_flag,
# MAGIC INTERNAL_FLAG AS internal_flag,
# MAGIC CUSTOMER_INT_BRANCH AS customer_int_branch,
# MAGIC APPROVED_DIRECT_SHIP AS approved_direct_ship,
# MAGIC ACCOUNT_STATUS_ID AS account_status_id,
# MAGIC ALLOW_ITEM_MAP AS allow_item_map,
# MAGIC AR_CONTACT_DETAILS_NAME AS ar_contact_details_name,
# MAGIC AR_CONTACT_DETAILS_EMAIL_ADDRESS AS ar_contact_details_email_address,
# MAGIC PHONE AS phone,
# MAGIC CREDIT_LIMIT AS credit_limit,
# MAGIC CUSTOMER_TYPE AS customer_type,
# MAGIC LOC AS loc,
# MAGIC AR_CONTACT_DETAILS_PHONE AS ar_contact_details_phone,
# MAGIC SHIP_TO_DETAILS_PHONE_NUMBER AS ship_to_details_phone_number,
# MAGIC SHIP_TO_DETAILS_FAX_NUMBER AS ship_to_details_fax_number,
# MAGIC CUSTOMER_SERVICE_EMAIL AS customer_service_email,
# MAGIC SALES_REP_NAME AS sales_rep_name,
# MAGIC STORE_NUMBER AS store_number,
# MAGIC EXCISE_NUMBER AS excise_number,
# MAGIC ACN AS acn,
# MAGIC BANK_G_TEE_AMOUNT AS bank_g_tee_amount,
# MAGIC BANK_G_TEE_END_DATE AS bank_g_tee_end_date,
# MAGIC BANK_G_TEE_START_DATE AS bank_g_tee_start_date,
# MAGIC LIQUOR_LIC_EXPIRY AS liquor_lic_expiry,
# MAGIC OWNERS_CONTACT_MOBILE_NUMBER AS owners_contact_mobile_number,
# MAGIC OWNERS_CONTACT_PHONE_NUMBER AS owners_contact_phone_number,
# MAGIC OWNERS_DETAILS_EMAIL AS owners_details_email,
# MAGIC TRUST_ABN AS trust_abn,
# MAGIC TOBACCO_LIC_EXPIRY AS tobacco_lic_expiry,
# MAGIC STATEMENT_ID AS statement_id,
# MAGIC TOBACCO_GRACE_DAYS AS tobacco_grace_days,
# MAGIC LMAA_NUMBER AS lmaa_number,
# MAGIC MAIL_BROCHURE_FLAG AS mail_brochure_flag,
# MAGIC TOBACCO_LIC_NO AS tobacco_lic_no,
# MAGIC PSRP_TYPE AS psrp_type,
# MAGIC SRP_COMPLIANCE_STATUS AS srp_compliance_status,
# MAGIC ACCOUNT_STATEMENT AS account_statement,
# MAGIC ACCOUNT_STATUS_REASON AS account_status_reason,
# MAGIC AMEX_BALANCE AS amex_balance,
# MAGIC AMEX_CHARGE_ACCOUNT AS amex_charge_account,
# MAGIC CONTACT_POSTCODE AS contact_postcode,
# MAGIC CONTROL_BRANDS_PRR AS control_brands_prr,
# MAGIC CREDIT_LIMIT_CHANGE_DATE AS credit_limit_change_date,
# MAGIC CREDIT_MANAGEMENT_GROUP AS credit_management_group,
# MAGIC CS_ACCOUNT_NUM AS cs_account_num,
# MAGIC CURRENCY AS currency,
# MAGIC CUSTGROUP AS custgroup,
# MAGIC CUSTOMER_SUPER_GROUP AS customer_super_group,
# MAGIC DEPARTMENT AS department,
# MAGIC DEPARTMENTVALUE AS departmentvalue,
# MAGIC EMPLOYEE_RESPONSIBLE AS employee_responsible,
# MAGIC GST_GROUP AS gst_group,
# MAGIC INDUSTRY_KEY AS industry_key,
# MAGIC INSURANCE_OR_GUARANTEE_CASH_DEPOSIT_RECEIVED AS insurance_or_guarantee_cash_deposit_received,
# MAGIC INSURANCE_OR_GUARANTEE_CASH_DEPOSIT_RELEASED AS insurance_or_guarantee_cash_deposit_released,
# MAGIC INSURANCE_OR_GUARANTEE_IDENTIFICATION AS insurance_or_guarantee_identification,
# MAGIC INVOICE_ACCOUNT AS invoice_account,
# MAGIC LINE_OF_BUSINESS AS line_of_business,
# MAGIC LOAN_ACCOUNT AS loan_account,
# MAGIC LOAN_VALUE_NOT_DUE AS loan_value_not_due,
# MAGIC LOAN_VALUE_NOT_DUE_DATE AS loan_value_not_due_date,
# MAGIC METHOD_OF_PAYMENT AS method_of_payment,
# MAGIC MULTI_PILLAR AS multi_pillar,
# MAGIC PILLARVALUE AS pillarvalue,
# MAGIC REGISTRATION_TYPE AS registration_type,
# MAGIC REMITTANCE_VENDOR_ACCOUNT AS remittance_vendor_account,
# MAGIC SEGMENT AS segment,
# MAGIC STATE_VALUE AS state_value,
# MAGIC WAREHOUSE AS warehouse,
# MAGIC MODIFIED_DATE_AND_TIME AS modified_date_and_time,
# MAGIC ERP_MODIFIED_BY AS erp_modified_by,
# MAGIC ERP_CREATED_BY AS erp_created_by,
# MAGIC REGISTERED_ADDRESS AS registered_address,
# MAGIC RETAILER_CHANNEL_ID AS retailer_channel_id,
# MAGIC RETAILER_CHANNEL_DESCRIPTION AS retailer_channel_description,
# MAGIC DUTY_FREE_CUSTOMER_FLAG AS duty_free_customer_flag,
# MAGIC EFF_START_DT AS eff_start_dt,
# MAGIC EFF_END_DT AS eff_end_dt,
# MAGIC ACTIVE_FLAG AS active_flag,
# MAGIC CREATED_BATCH_NO AS created_batch_no,
# MAGIC UPDATED_BATCH_NO AS updated_batch_no,
# MAGIC CREATED_DT AS created_dt,
# MAGIC UPDATED_DT AS updated_dt,
# MAGIC CREATED_BY AS created_by,
# MAGIC UPDATED_BY AS updated_by,
# MAGIC SOURCE_SYSTEM_CD AS source_system_cd,
# MAGIC record_type
# MAGIC from CTE_COMBINED

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }
