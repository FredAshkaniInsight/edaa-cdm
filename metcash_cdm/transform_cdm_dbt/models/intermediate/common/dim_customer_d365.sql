{{
    config(
        materialized = 'table'
    )
}}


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
FROM {{ source('lh_sc_d365', 'logisticspostaladdress') }} as dlvlogisticsPostalAddress 

        LEFT JOIN {{ source('lh_sc_d365', 'logisticslocation') }} as dlvlocation 
            ON dlvlocation.recid    = dlvlogisticsPostalAddress.location

        JOIN {{ source('lh_sc_d365', 'dirpartylocation') }} as dlvpartyLocation 
            ON  dlvpartyLocation.location  = dlvlocation.recid 

        LEFT JOIN {{ source('lh_sc_d365', 'dirpartylocationrole') }} as dlvpartyLocationRole 
            ON   dlvpartyLocationRole.partylocation   = dlvpartyLocation.recid and
                dlvpartyLocationRole.locationrole    = dlvpartyLocation.recid
          
        LEFT JOIN
        (SELECT dplrd.*,llrd.name as llrd_name,llrd.type as llrd_type from {{ source('lh_sc_d365', 'dirpartylocationrole') }}  dplrd
            INNER JOIN {{ source('lh_sc_d365', 'logisticslocationrole') }} llrd  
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
FROM {{ source('lh_sc_d365', 'logisticspostaladdress') }} as invlogisticsPostalAddress 

        LEFT JOIN {{ source('lh_sc_d365', 'logisticslocation') }} as invlocation 
            ON invlocation.recid    = invlogisticsPostalAddress.location

        JOIN {{ source('lh_sc_d365', 'dirpartylocation') }} as invpartyLocation 
            ON  invpartyLocation.location  = invlocation.recid 

        LEFT JOIN {{ source('lh_sc_d365', 'dirpartylocationrole') }} as invpartyLocationRole 
            ON   invpartyLocationRole.partylocation   = invpartyLocation.recid and
                invpartyLocationRole.locationrole    = invpartyLocation.recid
          
        LEFT JOIN
        (SELECT dplrii.*,llri.name as llri_name,llri.type as llri_type from {{ source('lh_sc_d365', 'dirpartylocationrole') }}  dplrii
            INNER JOIN {{ source('lh_sc_d365', 'logisticslocationrole') }} llri  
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
FROM {{ source('lh_sc_d365', 'logisticspostaladdress') }} as buslogisticsPostalAddress 

        LEFT JOIN {{ source('lh_sc_d365', 'logisticslocation') }} as buslocation 
            ON buslocation.recid    = buslogisticsPostalAddress.location

        JOIN {{ source('lh_sc_d365', 'dirpartylocation') }} as buspartyLocation 
            ON  buspartyLocation.location  = buslocation.recid
            AND isprimary=1

        LEFT JOIN {{ source('lh_sc_d365', 'dirpartylocationrole') }} as buspartyLocationRole 
            ON   buspartyLocationRole.partylocation   = buspartyLocation.recid and
                buspartyLocationRole.locationrole    = buspartyLocation.recid
          
        LEFT JOIN
        (SELECT dplrb.*,llrb.name as llrb_name,llrb.type as llrb_type from {{ source('lh_sc_d365', 'dirpartylocationrole') }}  dplrb
            INNER JOIN {{ source('lh_sc_d365', 'logisticslocationrole') }} llrb 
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
 pe_cust_detail AS (    
    SELECT
    ROW_NUMBER () OVER (PARTITION BY CUSTNO , INVENTSITE ORDER BY ORDGUIDE DESC) as rownum , *
    FROM {{ source('lh_sc_d365', 'PE_CUST_DETAIL') }}
),
 pe_cust_ref_group AS (    
    SELECT
    ROW_NUMBER () OVER (PARTITION BY ATTCODE ORDER BY Record_Start_Date DESC) as rownum , *
    FROM {{ source('lh_sc_d365', 'PE_CUST_REF_GROUP') }}
),
cte_invoice_email AS
(
SELECT 
    *
FROM
        (SELECT ROW_NUMBER() Over(PARTITION BY dlvpartyLocation.party order by dlvpartyLocation.party) as rn,
        dlvpartyLocation.party  as party ,
        dlvpartyLocation.recid as dpl_recid,
		dplrdi.*
FROM {{ source('lh_sc_d365', 'dirpartylocation') }}  as dlvpartyLocation 
    LEFT JOIN
        (SELECT dplrd.*,llrd.name as llrd_name,llrd.type as llrd_type 
           FROM {{ source('lh_sc_d365', 'dirpartylocationrole') }}  dplrd
           JOIN {{ source('lh_sc_d365', 'logisticslocationrole') }} llrd  
             ON llrd.recid=dplrd.locationrole
            AND llrd.type = 2 ) dplrdi
        ON dplrdi.partylocation=dlvpartyLocation.recid  
WHERE  llrd_type = 2
    ) D
    WHERE rn=1
),
final AS 
(
SELECT --count(*)
CAST(NULL AS BIGINT) CUSTOMER_SK,
CAST(NULL AS STRING) STORE_SK,
ct.dataareaid AS DATAAREA_ID,
ct.accountnum AS CUSTOMER_CD,
CAST(NULL AS STRING) MN_COMP_CD,
CAST(NULL AS STRING) MN_COMP_NM,
cd.countryregionid AS COUNTRY_CD,
CAST(NULL AS STRING) COUNTRY_NM,
CAST(NULL AS STRING) MNC_COMP_NM,
CAST(NULL AS STRING) COMP_CD,
dpt.name AS COMP_NM,
miks.met_businesspillar AS BUS_PILLAR_CD, 
CAST(NULL AS STRING) BUS_PILLAR_NM,
cd.state AS PILLAR_STATE_CD,
las.metstateprefixstr AS PILLAR_STATE_NUM,
las.name AS PILLAR_STATE_NM,
mik.industrykey AS SUPP_DIVISION_CD, --it2
CAST(NULL AS STRING) SUPP_DIVISION_NM,
dpt.name AS CUSTOMER_NM,
leap.locator AS CUSTOMER_PHONE_NUM,
leaf.locator AS CUSTOMER_FAX_NUM,
CAST(NULL AS STRING) CUSTOMER_TYP,
CAST(NULL AS STRING) TRADE_STAT_CD,
CASE ct.blocked WHEN '0' THEN 'N' ELSE 'Y' END AS NO_ORD_IND,
ct.metcustopergroupid AS BAN_GRP_CD,
CAST(NULL AS STRING) BAN_GRP_ABBR_NM,
mcog.description AS BAN_GRP_NM,
CAST(NULL AS STRING) BAN_GRP_COVER_NM,
CAST(NULL AS STRING) BAN_GRP_TYP_NM,
CAST(NULL AS STRING) OWNER_CD,
CAST(NULL AS STRING) OWNER_NM,
CAST(NULL AS STRING) OWNER_STRUC_NM,
CAST(NULL AS STRING) MANAGER_CD,
CAST(NULL AS STRING) MANAGER_NM,
CAST(NULL AS STRING) MGR_STRUC_NM,
CAST(NULL AS STRING) ALT_BAN_GRP_CD,
CAST(NULL AS STRING) ALT_BAN_GRP_NM,
CAST(NULL AS STRING) SUPP_BRCH_NUM,
CAST(NULL AS STRING) GRO_SUPP_BRCH_NUM,
CAST(NULL AS STRING) PER_SUPP_BRCH_NUM,
CAST(NULL AS STRING) GM_SUPP_BRCH_NUM,
mct.salesrepcode AS SALES_REPRESENTATIVE_CD,
mct.salesrepname AS SALES_REPRESENTATIVE_NM,
CAST(NULL AS STRING) LION_NATH_REP_IND,
CAST(NULL AS STRING) DEBTOR_CD,
CAST(NULL AS STRING) WS_PRICE_CD,
CAST(NULL AS STRING) RET_PRICE_CD,
CAST(NULL AS STRING) ALT_WS_PRICE_CD,
CAST(NULL AS STRING) MNM_PRICE_CD,
CAST(NULL AS STRING) PREV_MNM_PRICE_CD,
CAST(NULL AS STRING) HOTEL_ASSOC_IND,
mct.bondnumber AS BOND_NUM,
CAST(NULL AS STRING) TAX_EXEMPT_IND,
CAST(NULL AS STRING) DIR_ALLOW_IND,
CAST(NULL AS STRING) BONUS_SCHEME_IND,
CAST(NULL AS STRING) GST_EXEMPT_IND,
CAST(NULL AS STRING) SVC_CUSTOMER_IND,
ct.createddatetime AS CREATE_DT,
ct.vatnum AS ABN_NUM,
CAST(NULL AS STRING) HS_ITEM_TYP,
CAST(NULL AS STRING) HS_PROMO_GRP_CD,
CAST(NULL AS STRING) HS_COMMENTS_TEXT,
CAST(NULL AS STRING) HS_PRICE_FREQ_CD,
CAST(NULL AS STRING) HS_SUB_GRP_IND,
CAST(NULL AS STRING) HS_VERSION_IND,
CAST(NULL AS STRING) HS_INV_IND,
CAST(NULL AS STRING) HS_ORD_IND,
CAST(NULL AS TIMESTAMP) HS_1ST_CONNECT_DT,
CAST(NULL AS STRING) HS_WS_CD,
CAST(NULL AS STRING) HS_SW_NM,
COALESCE(mcl_l.licencenumber,NULL) AS LIQ_LIC_NUM,
CAST(NULL AS STRING) DEBTOR_OWNER_NM,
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
CAST(NULL AS STRING) MEGA_CHANNEL_CD,
CAST(NULL AS STRING) MEGA_CHANNEL_NM,
mct.retailerchannelid AS CHANNEL_CD,
sbrcg.description AS CHANNEL_NM,
CAST(NULL AS STRING) SUB_CHANNEL_CD,
CAST(NULL AS STRING) SUB_CHANNEL_NM,
CAST(NULL AS STRING) BOTTLESHP_TGT_MKT,
CAST(NULL AS STRING) RESTR_FOOD_STYLE,
CAST(NULL AS STRING) RESTR_MKT_SEG_NM,
CAST(NULL AS STRING) CUSTOMER_OWNER_NM,
CAST(NULL AS STRING) USER_LOCY_TYP,
cd.street AS MAIN_ADDRESS_LINE_1_TXT,
CAST(NULL AS STRING) MAIN_ADDRESS_LINE_2_TXT,
cd.city AS MAIN_ADDRESS_SUBURB_TXT,
cd.zipcode AS MAIN_ADDRESS_POST_CODE_TXT,
cd.state AS MAIN_ADDRESS_STATE_TXT,
cd.countryregionid AS MAIN_ADDRESS_COUNTRY_TXT,
CAST(NULL AS TIMESTAMP) TRADING_STATUS_EFF_DT,
CAST(NULL AS STRING) ORIGIN_COUNTRY_CD,
CAST(NULL AS STRING) ORIGINAL_CUSTOMER_CD,
CAST(NULL AS STRING) MASTER_CUSTOMER_CD,
CAST(NULL AS STRING) MEGA_BANNER_GROUP_CD,
CAST(NULL AS STRING) MEGA_BANNER_GROUP_NM,
CASE WHEN ertv.name = 'Customer Super Group' THEN ertv.textvalue ELSE NULL END AS SUPER_BANNER_GROUP_CD,
CASE WHEN ertv.name = 'Customer Super Group' THEN ertv.textvalue ELSE NULL END AS SUPER_BANNER_GROUP_NM,
CAST(NULL AS STRING) CURRENT_BANNER_GROUP_CD,
CAST(NULL AS STRING) CURRENT_BANNER_GROUP_NM,
CAST(NULL AS STRING) REPRESENTATIVE_STATUS_CD,
CAST(NULL AS TIMESTAMP) REPRESENTATIVE_STATUS_EFF_DT,
CAST(NULL AS STRING) OUTLET_CD,
CAST(NULL AS STRING) SALES_MANAGER_CD,
CAST(NULL AS STRING) CUSTOMER_REPRESENTATIVE_CD,
CAST(NULL AS STRING) BANNER_GROUP_STATUS_CD,
CAST(NULL AS TIMESTAMP) BANNER_GROUP_STATUS_EFF_DT,
CAST(NULL AS STRING) LOCAL_HOST_LOCATION_NM,
CAST(NULL AS STRING) SALES_REPRESENTATIVE_TYP,
CAST(NULL AS STRING) SALES_REPRESENTATIVE_LOOKUP_CD,
cin.street AS BILL_TO_ADDRESS_LINE_1_TXT,
CAST(NULL AS STRING) BILL_TO_ADDRESS_LINE_2_TXT,
cin.city AS BILL_TO_ADDRESS_SUBURB_TXT,
cin.state AS BILL_TO_ADDRESS_STATE_TXT,
cin.zipcode AS BILL_TO_ADDRESS_POST_CODE_TXT,
CAST(NULL AS STRING) VILLAGE_CD,
CAST(NULL AS STRING) VILLAGE_DSC,
CAST(NULL AS STRING) BUSINESS_OWNERSHIP_CD,
CAST(NULL AS STRING) BUSINESS_OWNERSHIP_DSC,
mct.storeid AS ERP_STORE_NUM,
mst.storename AS ERP_STORE_DSC,
CAST(NULL AS STRING) STORE_SMTRS,
CAST(NULL AS STRING) BUSINESS_TYPE_CD,
CAST(NULL AS STRING) BUSINESS_TYPE_DSC,
CAST(NULL AS STRING) CUSTOMER_CLASS_CD,
mct.wholesalecustomerclassification AS CUSTOMER_CLASS_DSC, --it2
CAST(NULL AS STRING) BARON_CD,
ct.paymtermid AS TERM_CD,
pt.description AS TERM_DESC,
ct.companychainid AS MSO_CD,
sbrcg.description AS MSO_DESC,
mst.custfirstorderdate AS FIRST_ORD_DT,
CAST(NULL AS TIMESTAMP) LAST_ORD_DT,
CASE ct.custgroup WHEN 'MT01' THEN 'Y' ELSE 'N' END AS TRADE_MODEL_FLAG, --it2
CASE ct.custgroup WHEN 'MT11' THEN 'Y' ELSE 'N' END AS INTERNAL_FLAG,
CAST(NULL AS STRING) CUSTOMER_INT_BRANCH,
-- Additional D365 fields not in HANA
CASE WHEN mct.allowchargethrough = 0 THEN 'No' Else 'Yes' END AS APPROVED_DIRECT_SHIP,
ct.credmanaccountstatusid AS ACCOUNT_STATUS_ID,
CASE WHEN cvei.externalitemid IS NOT NULL THEN 'Y' ELSE 'N' END AS ALLOW_ITEM_MAP, --it2
dpt.name AS AR_CONTACT_DETAILS_NAME,
CASE WHEN leae.electronicaddressroles LIKE '%%Statement%%' THEN leae.locator ELSE NULL END AS AR_CONTACT_DETAILS_EMAIL_ADDRESS,
CASE WHEN leap.electronicaddressroles LIKE '%%Bill to%%' THEN leap.locator ELSE NULL END AS PHONE,
ct.creditmax AS CREDIT_LIMIT,
mct.customertype AS CUSTOMER_TYPE,
ct.inventsiteid AS LOC,
CASE WHEN leap.electronicaddressroles LIKE '%%Statement%%' THEN leap.locator ELSE NULL END AS AR_CONTACT_DETAILS_PHONE,
CASE WHEN leap.electronicaddressroles LIKE '%%Delivery%%' THEN leap.locator ELSE NULL END AS SHIP_TO_DETAILS_PHONE_NUMBER,
CASE WHEN leaf.electronicaddressroles LIKE '%%Delivery%%' THEN leaf.locator ELSE NULL END AS SHIP_TO_DETAILS_FAX_NUMBER,
CASE WHEN leae.electronicaddressroles LIKE '%%Delivery%%' THEN leae.locator ELSE NULL END AS CUSTOMER_SERVICE_EMAIL,
mct.salesrepname AS SALES_REP_NAME,
CASE WHEN ertv.name = 'Store number' THEN ertv.textvalue ELSE NULL END AS STORE_NUMBER,
mct.excisenumber AS EXCISE_NUMBER,
cmcgi.value AS BANK_G_TEE_AMOUNT,
cmcgi.validto AS BANK_G_TEE_END_DATE,
cmcgi.validfrom AS BANK_G_TEE_START_DATE,
COALESCE(mcl_l.licenceexpirydate,NULL) AS LIQUOR_LIC_EXPIRY,
CASE WHEN leap.electronicaddressroles LIKE '%%Business%%' THEN leap.locator ELSE NULL END AS OWNERS_CONTACT_MOBILE_NUMBER,
CASE WHEN leap.electronicaddressroles LIKE '%%Business%%' THEN leap.locator ELSE NULL END AS OWNERS_CONTACT_PHONE_NUMBER,
CASE WHEN leae.electronicaddressroles LIKE '%%Business%%' THEN leae.locator ELSE NULL END AS OWNERS_DETAILS_EMAIL,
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
CASE WHEN da.name = 'Department' THEN davsi.displayvalue ELSE NULL END AS DEPARTMENT, --it2
CASE WHEN da.name = 'DepartmentValue' THEN davsi.displayvalue ELSE NULL END AS DEPARTMENT_VALUE, --it2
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
ct.vendaccount AS REMITTANCE_VENDOR_ACCOUNT,
ct.segmentid AS SEGMENT,
CASE WHEN da.name = 'State' THEN davsi.displayvalue ELSE NULL END AS STATE_VALUE, --it2
ct.inventlocation AS WAREHOUSE,
ct.modifieddatetime AS MODIFIED_DATE_AND_TIME,
ct.modifiedby AS ERP_MODIFIED_BY,
mct.createdby AS ERP_CREATED_BY,
--CASE WHEN llr.name = 'Business' AND dpl.isprimary = '1' AND lpa.validto > CURRENT_TIMESTAMP() THEN lpa.address ELSE NULL END AS REGISTERED_ADDRESS,
COALESCE(cb.address,NULL) AS REGISTERED_ADDRESS,
mct.retailerchannelid AS RETAILER_CHANNEL_ID,
mrc.description AS RETAILER_CHANNEL_DESCRIPTION,
CASE WHEN ertv.name =  'Duty Free' THEN ertv.booleanvalue END AS DUTY_FREE_CUSTOMER_FLAG,
---- Iteration-2
CASE ct.metcustopergroupid WHEN 'I2031' THEN 'Y' ELSE 'N' END AS CDS_INCLUDE_FLG,  --(PDM - CDS Include Flag)
ct.einvoice AS E_Invoice, --(PDM - Einvoice Flag)
CASE WHEN da.name = 'Pillar' THEN davsi.displayvalue ELSE NULL END AS PILLAR_VALUE, -- (PDM - Pillar Value)
CASE WHEN cp.title = 'Store Owner' AND cp.inactive = 0 THEN dpt.name END AS Account_Owner_Name,  --(PDM - Account Owner Name)
mcl_l.stateid AS Liquor_Licence_State, -- (PDM - Customer Liquor Licence State)
--mict.accounttype AS Account_Type, -- (PDM - Account Type)        -- not required confirmed my modeller
CASE WHEN pe_crg.GRPCODE LIKE 'FIN%%' THEN pe_crg.GRPCODE ELSE NULL END AS CUSTOMER_CHANNEL_CD, -- (PDM - ALM Customer Channel Code)
CASE WHEN pe_crg.GRPCODE LIKE 'FIN%%' THEN pe_crg.GRPDESC ELSE NULL END AS CUSTOMER_CHANNEL_NM, -- (PDM - ALM Customer Channel Desc)
pe_crc.SUPCHNCODE AS SUPER_CHANNEL_CD, -- (PDM - Super Channel ID)
pe_crc.SUPCHNDESC AS SUPER_CHANNEL_NM, -- (PDM - Super Channel Desc)
pe_cd.ORDGUIDE AS Order_Guide, -- (PDM - Order Guide Id)
pe_cd.TRANSBRNCH AS Transfer_Branch, -- (PDM - Transfer Branch)
pe_cr.host_flag AS Host_Cust_Flag, -- (PDM - Host Customer Indicator)
CASE WHEN lea.type = 6 AND lea.electronicaddressroles = 'Bill to' THEN lea.locator END AS BILL_TO_FAX_NUM, -- (PDM - Bill To Fax)
CASE WHEN llrd_name = 'Invoice' THEN lea.locator END AS INVOICE_EMAIL, -- (PDM - Invoice Email)
ctrans.transdate AS Last_Order_Date, -- (PDM - Date of last order)
CASE WHEN ct.metcustopergroupid IN('I2032') THEN 'Y' ELSE CASE WHEN ct.accountnum IS NULL THEN 'N' ELSE 'Y' END END AS QLD_CDS_INCLUDE_FLG, -- (PDM - Qld CDS Include Indicator)
-- Platform Fileds
CAST(NULL AS TIMESTAMP) EFF_START_DT,
CAST(NULL AS TIMESTAMP) EFF_END_DT,
'Y' AS ACTIVE_FLAG,
CAST(NULL AS DECIMAL(10,0)) CREATED_BATCH_NO,
CAST(NULL AS DECIMAL(10,0)) UPDATED_BATCH_NO,
CURRENT_TIMESTAMP AS CREATED_DT,
CURRENT_TIMESTAMP AS UPDATED_DT,
'MANUAL' AS CREATED_BY,
'MANUAL' AS UPDATED_BY,
20 AS SOURCE_SYSTEM_CD
--'1' AS IS_CURRENT,
--CAST(ct.IsDelete AS INT) AS IS_DELETED 
FROM  {{ source('lh_sc_d365', 'custtable') }} ct--230590
    LEFT JOIN {{ source('lh_sc_d365', 'metcusttable') }} mct
        ON ct.accountnum = mct.accountnum
        AND ct.dataareaid = mct.dataareaid 
    LEFT JOIN {{ source('lh_sc_d365', 'smmbusrelchaingroup') }} sbrcg
        ON ct.companychainid = sbrcg.chainid
        AND ct.dataareaid = sbrcg.dataareaid
    LEFT JOIN {{ source('lh_sc_d365', 'dirpartytable') }} dpt 
        ON ct.party = dpt.recid
    LEFT JOIN  {{ source('lh_sc_d365', 'metretailerchannel') }} mrc 
        ON mct.retailerchannelid = mrc.retailerchannelid
        AND mct.dataareaid = mrc.dataareaid
    LEFT JOIN {{ source('lh_sc_d365', 'logisticselectronicaddress') }} leap
        ON dpt.primarycontactphone = leap.recid     --type=1
    LEFT JOIN {{ source('lh_sc_d365', 'logisticselectronicaddress') }} leaf 
        ON dpt.primarycontactfax = leaf.recid       --type=5
    LEFT JOIN {{ source('lh_sc_d365', 'logisticselectronicaddress') }} leae
        ON dpt.primarycontactemail = leae.recid     --type=2
    LEFT JOIN {{ source('lh_sc_d365', 'companyinfo') }} ci 
        ON ct.dataareaid = ci.dataareaid
    LEFT JOIN {{ source('lh_sc_d365', 'contactperson') }} cp
        ON ct.contactpersonid = cp.contactpersonid
        AND ct.dataareaid =cp.dataareaid
    LEFT JOIN {{ source('lh_sc_d365', 'metcustomeroperationsgroup') }} mcog
        ON ct.metcustopergroupid = mcog.customeroperationsgroup
        AND ct.dataareaid = mcog.dataareaid 
    LEFT JOIN CTE_DELIVERY cd
        ON cd.party = dpt.recid
    LEFT JOIN CTE_INVOICE cin
        ON cin.party = dpt.recid
    LEFT JOIN CTE_BUSINESS cb
        ON cb.party = dpt.recid    
    LEFT JOIN {{ source('lh_sc_d365', 'logisticsaddressstate') }} las
        ON cd.state = las.stateid 
        AND cd.countryregionid = las.countryregionid 
    LEFT JOIN {{ source('lh_sc_d365', 'metstoretable') }} mst
        ON mct.storeid= mst.storeid
        AND mst.dataareaid=mct.dataareaid 
    LEFT JOIN  {{ source('lh_sc_d365', 'met_industrykeysetup') }} miks
        ON miks.met_industrykey= mct.industrykey
        AND miks.met_companyname=mct.dataareaid
    LEFT JOIN {{ source('lh_sc_d365', 'metcustomerlicence') }} mcl_l
        ON ct.accountnum = mcl_l.custaccount 
        AND ct.dataareaid = mcl_l.dataareaid AND mcl_l.type = '1'
        AND cd.state= mcl_l.stateid 
        and mcl_l.licenceexpirydate > CURRENT_TIMESTAMP() 
        LEFT JOIN {{ source('lh_sc_d365', 'metcustomerlicence') }} mcl_t
        ON ct.accountnum = mcl_t.custaccount
        AND ct.dataareaid = mcl_t.dataareaid AND mcl_t.type = '0'
        AND cd.state= mcl_t.stateid 
        and mcl_t.licenceexpirydate > CURRENT_TIMESTAMP() 
    LEFT JOIN {{ source('lh_sc_d365', 'paymterm') }} pt
        ON ct.paymtermid=pt.paymtermid
        AND pt.dataareaid =ct.dataareaid 
    LEFT JOIN {{ source('lh_sc_d365', 'custgroup') }} cg 
        ON ct.custgroup = cg.custgroup 
        AND ct.dataareaid=cg.dataareaid
    LEFT JOIN {{ source('lh_sc_d365', 'credmancustguaranteeinsurance') }} cmcgi 
        ON cmcgi.custaccount = ct.accountnum 
        AND ct.dataareaid = cmcgi.dataareaid 
    LEFT JOIN {{ source('lh_sc_d365', 'custvendexternalitem') }} cvei
        ON ct.accountnum = cvei.custvendrelation 
        AND cvei.moduletype = 4  
        AND ct.dataareaid = cvei.dataareaid  
    LEFT JOIN {{ source('lh_sc_d365', 'dimensionattributevalueset') }} davs 
        ON davs.recid = ct.defaultdimension
        AND ct.dataareaid = davs.dataareaid 
    LEFT JOIN {{ source('lh_sc_d365', 'dimensionattributevaluesetitem') }} davsi 
        ON davsi.dimensionattributevalueset = davs.recid
        AND ct.dataareaid = davsi.dataareaid 
    LEFT JOIN {{ source('lh_sc_d365', 'dimensionattributevalue') }} dav 
        ON dav.recid = davsi.dimensionattributevalue
        AND ct.dataareaid = dav.dataareaid 
    LEFT JOIN {{ source('lh_sc_d365', 'dimensionattribute') }} da 
        ON da.recid = dav.dimensionattribute
        AND da.name in ('department','departmentvalue','pillarvalue','statevalue')
        AND ct.dataareaid = da.dataareaid  
    LEFT JOIN {{ source('lh_sc_d365', 'hcmworker') }} hcmw 
        ON hcmw.recid = ct.maincontactworker
        AND ct.dataareaid = hcmw.dataareaid 
    LEFT JOIN {{ source('lh_sc_d365', 'dirpartylocation') }} dpl
        ON ct.party = dpl.party
        AND dpl.isprimary=1
    LEFT JOIN (SELECT DISTINCT civ.accountnum, era.name, ertv.textvalue, erbv.booleanvalue
               FROM {{ source('lh_sc_d365', 'customerinstancevalue') }} civ
               INNER JOIN {{ source('lh_sc_d365', 'ecoresattributevalue') }} erav   
                    ON erav.instancevalue = civ.recid 
               INNER JOIN {{ source('lh_sc_d365', 'ecorestextvalue') }} ertv
                    ON erav.value = ertv.recid 
               INNER JOIN {{ source('lh_sc_d365', 'ecoresbooleanvalue') }} erbv
                    ON erav.value = erbv.recid   
               INNER JOIN {{ source('lh_sc_d365', 'ecoresattribute') }} era   
                    ON era.recid = erav.attribute   
               WHERE era.name in ('Duty Free','Customer Super Group','Store Number','Mail Brochure','PSRP Type','SRP compliance','Control Brands (PRR)')
             ) ertv ON ct.accountnum = ertv.accountnum 
    ----------Iteration 2-----------
    LEFT JOIN {{ ref('src_d365_metindustrykeytable') }} AS mik
        ON mik.industrykey = mct.industrykey
        AND mik.dataareaid = mct.dataareaid
   /* LEFT JOIN {{ source('lh_sc_d365', 'metinternalcusttable') }} AS mict    -- not required confirmed by modeller
        ON ct.accountnum = mict.accountnum             
        AND mik.dataareaid = mict.dataareaid */
    LEFT JOIN pe_cust_ref_group AS pe_crg
        ON ct.metcustopergroupid = pe_crg.ATTCODE
        AND pe_crg.ATTTYPE = 'G'
        AND pe_crg.rownum =1    -- deduplicating as multiple records exist for same ATTCODE and Record_Start_Date . Picking a random record
    LEFT JOIN {{ source('lh_sc_d365', 'PE_CUST_REF_CHANNEL') }} AS pe_crc
        ON mct.retailerchannelid = pe_crc.CHNCODE
    LEFT JOIN pe_cust_detail AS pe_cd
        ON ct.accountnum = pe_cd.CUSTNO 
        AND ct.inventsiteid = pe_cd.INVENTSITE
        AND pe_cd.rownum =1                      -- deduplicating as multiple records exist for same cust+site with different order guide 
    LEFT JOIN {{ ref('src_pe_cust_ref') }} AS pe_cr
        ON pe_cr.customer_id = ct.accountnum
       AND pe_cr.location_id = ct.InventLocation
    LEFT JOIN {{ source('lh_sc_d365', 'logisticselectronicaddress') }} AS lea 
        ON dpt.primarycontactemail = lea.recid     --type=2
    LEFT JOIN cte_invoice_email as inv_e
        on inv_e.dpl_recid = dpl.recid
    LEFT JOIN (
            SELECT accountnum, MAX(transdate) AS transdate, dataareaid
            FROM {{ source('lh_sc_d365', 'custtrans') }}
            GROUP BY accountnum, dataareaid 
        ) AS ctrans
        ON ctrans.accountnum = ct.accountnum
        AND ctrans.dataareaid = ct.dataareaid
    ---------------------------------------------
    WHERE ct.dataareaid in ('1000','2000')  --and ct.accountnum='73344022' and ct.dataareaid='2000'
       -- and ct.accountnum not like '99%%' --internal branch transfer customer from hana has 2 records with different pillar.And 2 records in D365 with 1000 and 2000 causing cartesian join
 ) 
 SELECT  *
 FROM final