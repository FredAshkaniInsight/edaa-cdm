{{
    config(
        materialized = 'incremental',
        incremental_strategy = 'merge',
        unique_key = ['supplier_cd', 
                        'dataaread_id', 
                        'pillar_state_cd', 
                        'bus_pillar_cd', 
                        'assigned_site', 
                        'assigned_wh',
                        'vendor_hash_key'],
    )
}}

WITH fabric_seq_start
AS (
    SELECT 2000000000 AS FABRICSEQSTART
    ),
    -- Get the current max ID from the target table
current_max_id
AS (
    SELECT COALESCE(MAX(VENDOR_SK), 0) AS CurrentMaxId
    FROM {{ this }} 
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
        FROM {{ source('lh_sc_d365','logisticspostaladdress')}} AS invlogisticsPostalAddress
        LEFT JOIN {{ source('lh_sc_d365','logisticslocation')}} AS invlocation ON invlocation.recid = invlogisticsPostalAddress.location
        JOIN {{ source('lh_sc_d365','dirpartylocation')}} AS invpartyLocation ON invpartyLocation.location = invlocation.recid
        LEFT JOIN {{ source('lh_sc_d365','dirpartylocationrole')}} AS invpartyLocationRole ON invpartyLocationRole.partylocation = invpartyLocation.recid
            AND invpartyLocationRole.locationrole = invpartyLocation.recid
        LEFT JOIN (
            SELECT dplrii.*,
                llri.name AS llri_name,
                llri.type AS llri_type
            FROM {{ source('lh_sc_d365','dirpartylocationrole')}} dplrii
            INNER JOIN {{ source('lh_sc_d365','logisticslocationrole')}} llri ON llri.recid = dplrii.locationrole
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
        FROM {{ source('lh_sc_d365','logisticspostaladdress')}} AS dlvlogisticsPostalAddress
        LEFT JOIN {{ source('lh_sc_d365','logisticslocation')}} AS dlvlocation ON dlvlocation.recid = dlvlogisticsPostalAddress.location
        JOIN {{ source('lh_sc_d365','dirpartylocation')}} AS dlvpartyLocation ON dlvpartyLocation.location = dlvlocation.recid
        LEFT JOIN {{ source('lh_sc_d365','dirpartylocationrole')}} AS dlvpartyLocationRole ON dlvpartyLocationRole.partylocation = dlvpartyLocation.recid
            AND dlvpartyLocationRole.locationrole = dlvpartyLocation.recid
        LEFT JOIN (
            SELECT dplrii.*,
                llri.name AS llri_name,
                llri.type AS llri_type
            FROM {{ source('lh_sc_d365','dirpartylocationrole')}} dplrii
            INNER JOIN {{ source('lh_sc_d365','logisticslocationrole')}} llri ON llri.recid = dplrii.locationrole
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
    FROM {{ source('lh_sc_d365','inventlocation') }} il
    LEFT JOIN {{ source('lh_sc_d365','met_industrykeysetup') }} mik ON il.metwhsubentity = mik.met_industrykey
    LEFT JOIN {{ source('lh_sc_d365','inventlocationlogisticslocation') }} illl ON il.recid = illl.inventlocation
    LEFT JOIN {{ source('lh_sc_d365','logisticslocation') }} ll ON illl.location = ll.recid
    LEFT JOIN {{ source('lh_sc_d365','logisticspostaladdress') }} lpa ON ll.recid = lpa.location
        AND lpa.validfrom <= CURRENT_TIMESTAMP
        AND lpa.validto   >= CURRENT_TIMESTAMP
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
    FROM {{ source('lh_sc_d365','vendtable') }} AS vt
    LEFT JOIN {{ source('lh_sc_d365','metvendsitesettingssetup') }} AS mvss ON vt.accountnum = mvss.assignedvendoraccount
        AND vt.dataareaid = mvss.dataareaid
    LEFT JOIN {{ source('lh_sc_d365','inventsite') }} AS isite ON mvss.assignedsite = isite.siteid
        AND isite.dataareaid = vt.dataareaid
    LEFT JOIN {{ source('lh_sc_d365','inventlocation') }} AS iloc ON mvss.assignedwh = iloc.inventlocationid
        AND iloc.dataareaid = vt.dataareaid
        AND iloc.inventlocationtype = '0' -- Ensure the location type is '0'
    LEFT JOIN {{ source('lh_sc_d365','met_industrykeysetup') }} AS miks ON iloc.metwhsubentity = miks.met_industrykey
    WHERE vt.vendgroup = 'TVBF'
        AND vt.dataareaid IN (1000, 2000)
    ),
CTE_D365
AS (
    SELECT 
        ROW_NUMBER() OVER ( ORDER BY (SELECT NULL)) + (SELECT NewMaxId FROM new_max_id) AS VENDOR_SK AS VENDOR_SK,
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
        /* New fields from D365 */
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
        NULL AS CREATED_BATCH_NO,
        NULL AS UPDATED_BATCH_NO,
        CURRENT_TIMESTAMP() AS CREATED_DT,
        CURRENT_TIMESTAMP() AS UPDATED_DT,
        {{ var('pipeline_name') }} AS CREATED_BY,
        {{ var('pipeline_name') }} AS UPDATED_BY,
        {{ var('source_system_cd_d365') }} AS SOURCE_SYSTEM_CD,
        NULL AS UPSERT_FLAG
        ROW_NUMBER() OVER (
            PARTITION BY vt.dataareaid,
            vt.accountnum,
            miks.met_businesspillar,
            mvss.assignedsite ORDER BY mvss.assignedwh 
            ) AS rn
    FROM {{ source('lh_sc_d365','vendtable')}} AS vt -- Main vendor table
        -- Join to get the vendor name; the join condition is corrected in the comment
    LEFT JOIN {{ source('lh_sc_d365','dirpartytable')}} AS dpt 
        ON vt.party = dpt.recid -- Join on the party ID to get vendor details
        -- Join to get vendor status information
    LEFT JOIN {{ source('lh_sc_d365','metvendtable')}} AS mvt 
        ON vt.accountnum = mvt.accountnum
        AND mvt.dataareaid = vt.dataareaid -- Ensure data area matches
        -- Join to get legal entity attributes; vendlegalentityid is a key but may not be populated
    LEFT JOIN {{ source('lh_sc_d365','metvendlegalentity')}} AS mvle 
        ON mvt.vendlegalentityid = mvle.vendlegalentityid
    -- Join to get the vendor's parent company information
    LEFT JOIN {{ source('lh_sc_d365','metvendparentcompany')}} AS mvpc 
        ON mvle.vendparentcompany = mvpc.recid
    -- Join to get buyer group information; this may increase row count, check join conditions
    LEFT JOIN {{ source('lh_sc_d365','metvendsitesettingssetup')}} AS mvss 
        ON vt.accountnum = mvss.assignedvendoraccount
        AND vt.dataareaid = mvss.dataareaid
    -- Join to get site and warehouse information to retrieve state and business pillar
    LEFT JOIN {{ source('lh_sc_d365','inventsite')}} AS isite 
        ON mvss.assignedsite = isite.siteid
        AND isite.dataareaid = vt.dataareaid
    LEFT JOIN {{ source('lh_sc_d365','inventlocation')}} AS iloc 
        ON mvss.assignedwh = iloc.inventlocationid
        AND iloc.dataareaid = vt.dataareaid
        AND iloc.inventlocationtype = '0' -- Ensure the location type is '0'
    LEFT JOIN {{ source('lh_sc_d365','met_industrykeysetup')}} AS miks 
        ON iloc.metwhsubentity = miks.met_industrykey -- Join to get industry key setup
    -- Join to get the primary warehouse address
    LEFT JOIN {{ source('lh_sc_d365','inventlocationlogisticslocation')}} AS illl 
        ON iloc.recid = illl.inventlocation
        AND illl.isprimary = '1' -- Ensure it's the primary address
    LEFT JOIN {{ source('lh_sc_d365','logisticslocation')}} AS ll 
        ON illl.location = ll.recid
        AND ll.ispostaladdress = '1' -- Ensure it's a postal address
    --LEFT JOIN {{ source('lh_sc_d365','logisticspostaladdress')}} AS lpa 
    --     ON ll.recid = lpa.location   -- Join to get the postal address details
    --     AND lpa.validfrom <= CURRENT_TIMESTAMP()
    --     AND lpa.validto   >= CURRENT_TIMESTAMP()
    LEFT JOIN {{ source('lh_sc_d365','dirpartylocation')}} dpl 
        ON dpl.location = ll.recid -- Updated the join condition 08/09/2025
    -- Join to get tax registration information
    LEFT JOIN {{ source('lh_sc_d365','taxregistration')}} tr 
        ON dpl.recid = tr.dirpartylocation
    LEFT JOIN {{ source('lh_sc_d365','taxregistrationtypeapplicabilityrule')}} trta 
        ON tr.taxregistrationtypeapplicabilityrule = trta.recid
    LEFT JOIN {{ source('lh_sc_d365','taxregistrationtype')}} trt 
        ON trta.taxregistrationtype = trt.recid
        AND trt.taxregstrationtype = 'CDS' -- Filter for CDS registration type
    LEFT JOIN {{ source('lh_sc_d365','vendgroup')}} AS vgrp 
        ON vt.vendgroup = vgrp.vendgroup
        AND vt.dataareaid = vgrp.dataareaid
    --LEFT JOIN {{ source('lh_sc_d365','metclaimsetup')}} AS mcs 
    --    ON vt.accountnum = mcs.supplier
    --    AND mcs.dataareaid = vt.dataareaid
    LEFT JOIN (
        SELECT 
            sum(adminfee) AS adminfee,            -- Updated the join condition 08/09/2025
            supplier,
            dataareaid,
            siteid
        FROM {{ source('lh_sc_d365','metclaimsetup') }}
        WHERE IFNULL(siteid,'') <> '' 
        GROUP BY 
            supplier,
            dataareaid,
            siteid
        ) AS mcs 
        ON vt.accountnum = mcs.supplier
        AND mcs.dataareaid = vt.dataareaid
        AND isite.siteid = mcs.siteid
    LEFT JOIN {{ source('lh_sc_d365','dirpartylocationrole')}} dplr 
        ON dpl.recid = dplr.partylocation
    LEFT JOIN ( -- Broker Phone
        SELECT 
            locator,
            electronicaddressroles,
            location,
            ROW_NUMBER() OVER (partition by location ORDER BY modifieddatetime desc) as rn
        FROM {{ source('lh_sc_d365','logisticselectronicaddress')}}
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
        FROM {{ source('lh_sc_d365','logisticselectronicaddress')}}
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
        FROM {{ source('lh_sc_d365','logisticselectronicaddress')}}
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
        FROM {{ source('lh_sc_d365','logisticselectronicaddress')}}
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
    FROM {{source('lh_cdm_stg', 'HANA_DIM_SUPPLIER')}} AS hds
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
    -- SELECT ROW_NUMBER() OVER ( ORDER BY (SELECT NULL)) + (SELECT NewMaxId FROM new_max_id) AS VENDOR_SK,
    SELECT d.VENDOR_SK,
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
    WHERE (h.SUPPLIER_CD IS NULL
        AND d.BUS_PILLAR_CD IS NOT NULL)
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
    SHA2(CONCAT_WS('||',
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
FROM CTE_FINAL
