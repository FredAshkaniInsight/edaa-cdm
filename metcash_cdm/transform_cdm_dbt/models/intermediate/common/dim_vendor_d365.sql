{{
    config(
        materialized = 'table'
    )
}}

WITH CTE_INVOICE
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
        FROM {{ source('lh_sc_d365', 'logisticspostaladdress') }} AS invlogisticsPostalAddress
        LEFT JOIN {{ source('lh_sc_d365', 'logisticslocation') }} AS invlocation ON invlocation.recid = invlogisticsPostalAddress.location
        JOIN {{ source('lh_sc_d365', 'dirpartylocation') }} AS invpartyLocation ON invpartyLocation.location = invlocation.recid
        LEFT JOIN {{ source('lh_sc_d365', 'dirpartylocationrole') }} AS invpartyLocationRole ON invpartyLocationRole.partylocation = invpartyLocation.recid
            AND invpartyLocationRole.locationrole = invpartyLocation.recid
        LEFT JOIN (
            SELECT dplrii.*,
                llri.name AS llri_name,
                llri.type AS llri_type
            FROM {{ source('lh_sc_d365', 'dirpartylocationrole') }} AS dplrii
            INNER JOIN {{ source('lh_sc_d365', 'logisticslocationrole') }} AS llri ON llri.recid = dplrii.locationrole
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
        FROM {{ source('lh_sc_d365', 'logisticspostaladdress') }} AS dlvlogisticsPostalAddress
        LEFT JOIN {{ source('lh_sc_d365', 'logisticslocation') }} AS dlvlocation ON dlvlocation.recid = dlvlogisticsPostalAddress.location
        JOIN {{ source('lh_sc_d365', 'dirpartylocation') }} AS dlvpartyLocation ON dlvpartyLocation.location = dlvlocation.recid
        LEFT JOIN {{ source('lh_sc_d365', 'dirpartylocationrole') }} AS dlvpartyLocationRole ON dlvpartyLocationRole.partylocation = dlvpartyLocation.recid
            AND dlvpartyLocationRole.locationrole = dlvpartyLocation.recid
        LEFT JOIN (
            SELECT dplrii.*,
                llri.name AS llri_name,
                llri.type AS llri_type
            FROM {{ source('lh_sc_d365', 'dirpartylocationrole') }} AS dplrii
            INNER JOIN {{ source('lh_sc_d365', 'logisticslocationrole') }} AS llri ON llri.recid = dplrii.locationrole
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
    FROM {{ source('lh_sc_d365', 'inventlocation') }} AS il
    LEFT JOIN {{ source('lh_sc_d365', 'met_industrykeysetup') }} AS mik ON il.metwhsubentity = mik.met_industrykey
    LEFT JOIN {{ source('lh_sc_d365', 'inventlocationlogisticslocation') }} AS illl ON il.recid = illl.inventlocation
    LEFT JOIN {{ source('lh_sc_d365', 'logisticslocation') }} AS ll ON illl.location = ll.recid
    LEFT JOIN {{ source('lh_sc_d365', 'logisticspostaladdress') }} AS lpa ON ll.recid = lpa.location
        AND lpa.validfrom <= CURRENT_TIMESTAMP()
        AND lpa.validto   >= CURRENT_TIMESTAMP()
    WHERE mik.met_businesspillar IS NOT NULL
    ),
vendor_d365 AS (
    SELECT 
        ---1 AS VENDOR_SK,        -- Removing VENDOR_SK for surrogate key. SK will be generated in DIM_Vendor Master 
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
        CAST(NULL AS STRING) AS INTERNAL_SUPP_IND,
        CAST(NULL AS STRING) AS CONTR_WH_SUPP_IND,
        CAST(NULL AS STRING) AS AAW_SUPP_IND,
        CAST(NULL AS STRING) AS MAIN_ADDRESS_LINE_1_TXT,
        CAST(NULL AS STRING) AS MAIN_ADDRESS_SUBURB_TXT,
        CAST(NULL AS STRING) AS MAIN_ADDRESS_POST_CODE_TXT,
        CAST(NULL AS STRING) AS ORD_PHONE_NUM,
        CAST(NULL AS STRING) AS FAX_NUM,
        CAST(NULL AS STRING) AS ALTERNATE_ADDRESS_LINE_1_TXT,
        CAST(NULL AS STRING) AS ALTERNATE_ADDRESS_SUBURB_TXT,
        CAST(NULL AS STRING) AS ALTERNATE_ADDRESS_POST_CD_TXT,
        mvpc.vendparentcompanyname AS PARENT_COMP_NM,
        CAST(NULL AS STRING) AS WS_IND,
        CAST(NULL AS STRING) AS RET_IND,
        CAST(NULL AS STRING) AS SUPP_GRADE_NM,
        CAST(NULL AS STRING) AS SUPP_TYPE_NM,
        CAST(NULL AS STRING) AS DS_METH_NM,
        CAST(NULL AS STRING) AS DELETE_DT,
        CASE 
            WHEN vt.vendgroup = 'ZTV1'
                THEN vt.accountnum
            ELSE invoiceaccount
            END AS SA_CD,
        dpt.name AS SA_NM,
        CAST(NULL AS STRING) AS SA_MAIN_ADDRESS_LINE_1_TXT,
        CAST(NULL AS STRING) AS SA_MAIN_ADDRESS_SUBURB_TXT,
        CAST(NULL AS STRING) AS SA_MAIN_ADDRESS_POST_CODE_TXT,
        CAST(NULL AS STRING) AS SA_SUPP_STAT_CD,
        CAST(NULL AS STRING) AS SA_AUTO_MKT_IND,
        CAST(NULL AS STRING) AS SA_FAX_NUM,
        CAST(NULL AS STRING) AS SA_ABN_NUM,
        CAST(NULL AS STRING) AS SA_TFR_BRCH_NUM,
        CAST(NULL AS STRING) AS SA_ACCT_PHONE_NUM,
        CAST(NULL AS STRING) AS SA_CREATE_DT,
        CAST(NULL AS STRING) AS SA_DELETE_DT,
        CAST(NULL AS STRING) AS MAIN_ADDRESS_LINE_2_TXT,
        CAST(NULL AS STRING) AS MAIN_ADDRESS_STATE_TXT,
        CAST(NULL AS STRING) AS MAIN_ADDRESS_COUNTRY_TXT,
        CAST(NULL AS STRING) AS ALTERNATE_ADDRESS_LINE_2_TXT,
        CAST(NULL AS STRING) AS ALTERNATE_ADDRESS_COUNTRY_TXT,
        CAST(NULL AS STRING) AS ALTERNATE_ADDRESS_STATE_TXT,
        CAST(NULL AS STRING) AS SA_MAIN_ADDRESS_LINE_2_TXT,
        CAST(NULL AS STRING) AS SA_MAIN_ADDRESS_COUNTRY_TXT,
        CAST(NULL AS STRING) AS SA_MAIN_ADDRESS_STATE_TXT,
        CAST(NULL AS STRING) AS SUPPLIER_STATUS_EFFECTIVE_DT,
        CAST(NULL AS STRING) AS SUPPLIER_CONVERSION_CD,
        CAST(NULL AS STRING) AS MEGA_SUPPLIER_CD,
        CAST(NULL AS STRING) AS SUPER_SUPPLIER_CD,
        CAST(NULL AS STRING) AS DATA_SUPPLIED_COMPETITOR_IND,
        CAST(NULL AS STRING) AS DATA_SUPPLIED_OWN_IND,
        CAST(NULL AS STRING) AS SUPER_VENDOR_CD,
        CAST(NULL AS STRING) AS SUPER_VENDOR_NM,
        CAST(NULL AS STRING) AS MN_COMP_CD,
        CAST(NULL AS STRING) AS MN_COMP_NM,
        CAST(NULL AS STRING) AS COUNTRY_CD,
        CAST(NULL AS STRING) AS COUNTRY_NM,
        CAST(NULL AS STRING) AS COUNTRY_FORMAL_NM,
        CAST(NULL AS STRING) AS COMP_CD,
        CAST(NULL AS STRING) AS COMP_NM,
        CASE 
            WHEN vt.vendgroup = 'ZTV1'
                THEN cbp.BUS_PILLAR_CD
            ELSE miks.met_businesspillar
            END AS BUS_PILLAR_CD,
        -- miks.met_businesspillar AS BUS_PILLAR_CD,
        CAST(NULL AS STRING) AS BUS_PILLAR_NM,
        CASE 
            WHEN vt.accountnum LIKE '11%%'
                THEN 'NSW'
            WHEN vt.accountnum LIKE '12%%'
                THEN 'VIC'
            WHEN vt.accountnum LIKE '13%%'
                THEN 'QLD'
            WHEN vt.accountnum LIKE '14%%'
                THEN 'WA'
            WHEN vt.accountnum LIKE '15%%'
                THEN 'SA'
            WHEN vt.accountnum LIKE '16%%'
                THEN 'NT'
            WHEN vt.accountnum LIKE '17%%'
                THEN 'TAS'
            WHEN vt.accountnum LIKE '18%%'
                THEN 'ACT'
            WHEN vt.vendgroup = 'ZTV1'
                THEN cbp.PILLAR_STATE_CD
            ELSE cin.STATE
            END AS PILLAR_STATE_CD,
        CAST(NULL AS STRING) AS PILLAR_STATE_NM,
        CAST(NULL AS STRING) AS PILLAR_STATE_NUM,
        CAST(NULL AS STRING) AS EDI_CD,
        CAST(NULL AS STRING) AS EDI_OPTN_IND,
        CAST(NULL AS STRING) AS OUTBND_PO_IND,
        CAST(NULL AS STRING) AS PO_FUNC_ACK_IND,
        CAST(NULL AS STRING) AS INBND_PO_ACK_IND,
        CAST(NULL AS STRING) AS ADV_SHP_IND,
        CAST(NULL AS STRING) AS INBND_INV_IND,
        CAST(NULL AS STRING) AS ETRADE_IND,
        CAST(NULL AS STRING) AS EXPR_RCPT_IND,
        CAST(NULL AS STRING) AS ROYAL_SUPP_IND,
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
        {{ var('effective_end_date_default') }} AS EFF_END_DT,
        'Y' AS ACTIVE_FLAG,
        CAST(NULL AS DECIMAL(10,0)) AS CREATED_BATCH_NO,
        CAST(NULL AS DECIMAL(10,0)) AS UPDATED_BATCH_NO,
        CURRENT_TIMESTAMP() AS CREATED_DT,
        CURRENT_TIMESTAMP() AS UPDATED_DT,
        {{ var('pipeline_name') }} AS CREATED_BY,
        {{ var('pipeline_name') }} AS UPDATED_BY,
        {{ var('source_system_cd_d365') }} AS SOURCE_SYSTEM_CD,
        CAST(NULL AS STRING) AS UPSERT_FLAG,
        ROW_NUMBER() OVER (
            PARTITION BY vt.dataareaid,
            vt.accountnum,
            miks.met_businesspillar,
            mvss.assignedsite ORDER BY mvss.assignedwh 
            ) AS rn
    FROM {{ source('lh_sc_d365', 'vendtable') }} AS vt -- Main vendor table
        -- Join to get the vendor name; the join condition is corrected in the comment
    LEFT JOIN {{ source('lh_sc_d365', 'dirpartytable') }} AS dpt 
        ON vt.party = dpt.recid -- Join on the party ID to get vendor details
        -- Join to get vendor status information
    LEFT JOIN {{ source('lh_sc_d365', 'metvendtable') }} AS mvt 
        ON vt.accountnum = mvt.accountnum
        AND mvt.dataareaid = vt.dataareaid -- Ensure data area matches
        -- Join to get legal entity attributes; vendlegalentityid is a key but may not be populated
    LEFT JOIN {{ source('lh_sc_d365', 'metvendlegalentity') }} AS mvle 
        ON mvt.vendlegalentityid = mvle.vendlegalentityid
    -- Join to get the vendor's parent company information
    LEFT JOIN {{ source('lh_sc_d365', 'metvendparentcompany') }} AS mvpc 
        ON mvle.vendparentcompany = mvpc.recid
    -- Join to get buyer group information; this may increase row count, check join conditions
    LEFT JOIN {{ source('lh_sc_d365', 'metvendsitesettingssetup') }} AS mvss 
        ON vt.accountnum = mvss.assignedvendoraccount
        AND vt.dataareaid = mvss.dataareaid
    -- Join to get site and warehouse information to retrieve state and business pillar
    LEFT JOIN {{ source('lh_sc_d365', 'inventsite') }} AS isite 
        ON mvss.assignedsite = isite.siteid
        AND isite.dataareaid = vt.dataareaid
    LEFT JOIN {{ source('lh_sc_d365', 'inventlocation') }} AS iloc 
        ON mvss.assignedwh = iloc.inventlocationid
        AND iloc.dataareaid = vt.dataareaid
        AND iloc.inventlocationtype = '0' -- Ensure the location type is '0'
    LEFT JOIN {{ source('lh_sc_d365', 'met_industrykeysetup') }} AS miks 
        ON iloc.metwhsubentity = miks.met_industrykey -- Join to get industry key setup
    -- Join to get the primary warehouse address
    LEFT JOIN {{ source('lh_sc_d365', 'inventlocationlogisticslocation') }} AS illl 
        ON iloc.recid = illl.inventlocation
        AND illl.isprimary = '1' -- Ensure it's the primary address
    LEFT JOIN {{ source('lh_sc_d365', 'logisticslocation') }} AS ll 
        ON illl.location = ll.recid
        AND ll.ispostaladdress = '1' -- Ensure it's a postal address
    --LEFT JOIN {{ source('lh_sc_d365', 'logisticspostaladdress') }} AS lpa 
    --     ON ll.recid = lpa.location   -- Join to get the postal address details
    --     AND lpa.validfrom <= CURRENT_TIMESTAMP()
    --     AND lpa.validto   >= CURRENT_TIMESTAMP()
    LEFT JOIN {{ source('lh_sc_d365', 'dirpartylocation') }} AS dpl 
        ON dpl.location = ll.recid -- Updated the join condition 08/09/2025
    -- Join to get tax registration information
    LEFT JOIN {{ source('lh_sc_d365', 'taxregistration') }} AS tr 
        ON dpl.recid = tr.dirpartylocation
    LEFT JOIN {{ source('lh_sc_d365', 'taxregistrationtypeapplicabilityrule') }} AS trta 
        ON tr.taxregistrationtypeapplicabilityrule = trta.recid
    LEFT JOIN {{ source('lh_sc_d365', 'taxregistrationtype') }} AS trt 
        ON trta.taxregistrationtype = trt.recid
        AND trt.taxregstrationtype = 'CDS' -- Filter for CDS registration type
    LEFT JOIN {{ source('lh_sc_d365', 'vendgroup') }} AS vgrp 
        ON vt.vendgroup = vgrp.vendgroup
        AND vt.dataareaid = vgrp.dataareaid
    --LEFT JOIN {{ source('lh_sc_d365', 'metclaimsetup') }} AS mcs 
    --    ON vt.accountnum = mcs.supplier
    --    AND mcs.dataareaid = vt.dataareaid
    LEFT JOIN (
        SELECT 
            SUM(adminfee) AS adminfee,            -- Updated the join condition 08/09/2025
            supplier,
            dataareaid,
            siteid
        FROM {{ source('lh_sc_d365', 'metclaimsetup') }}
        WHERE IFNULL(siteid,'') <> '' 
        GROUP BY 
            supplier,
            dataareaid,
            siteid
        ) AS mcs 
        ON vt.accountnum = mcs.supplier
        AND mcs.dataareaid = vt.dataareaid
        AND isite.siteid = mcs.siteid
    LEFT JOIN {{ source('lh_sc_d365', 'dirpartylocationrole') }} AS dplr 
        ON dpl.recid = dplr.partylocation
    LEFT JOIN ( -- Broker Phone
        SELECT 
            locator,
            electronicaddressroles,
            location,
            ROW_NUMBER() OVER ( partition by location ORDER BY modifieddatetime desc ) as rn
        FROM {{ source('lh_sc_d365', 'logisticselectronicaddress') }}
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
        FROM {{ source('lh_sc_d365', 'logisticselectronicaddress') }}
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
        FROM {{ source('lh_sc_d365', 'logisticselectronicaddress') }}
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
        FROM {{ source('lh_sc_d365', 'logisticselectronicaddress') }}
        WHERE electronicaddressroles = 'Remit to'
        ) remit_method ON dpl.location = remit_method.location
        AND remit_method.rn = 1
    -- LEFT JOIN logisticslocationrole AS llr ON llr.recid = dplr.locationrole
    LEFT JOIN CTE_DELIVERY cd ON cd.party = dpt.recid
    LEFT JOIN CTE_INVOICE cin ON cin.party = dpt.recid
    LEFT JOIN CTE_BUS_PILLAR cbp ON cbp.DATAAREAID = vt.dataareaid
        AND vt.accountnum LIKE '10%%'
    WHERE vt.dataareaid IN (1000, 2000)
        AND vt.vendgroup IN ('ZNIC', 'ZTV1', 'TVBF')
        AND vt.IsDelete IS NULL
        --AND dpl.ispostaladdress = 0
)

Select * from vendor_d365
    WHERE COALESCE(BUS_PILLAR_CD, '') <> '' -- exclude records with null/empty BUS_PILLAR_CD
    AND COALESCE(PILLAR_STATE_CD, '') <> '' -- exclude records with null/empty PILLAR_STATE_CD
    AND COALESCE(ASSIGNED_SITE, '') <> '' -- exclude records with null/empty ASSIGNED_SITE
    AND COALESCE(ASSIGNED_WH, '') <> '' -- exclude records with null/empty ASSIGNED_WH
    AND rn = 1 