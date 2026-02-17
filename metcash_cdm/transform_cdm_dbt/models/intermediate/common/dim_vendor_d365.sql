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
        vt.dataareaid AS dataarea_id,
        vt.accountnum AS supplier_cd,
        dpt.name AS supplier_nm,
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
            END AS supp_stat_cd,
        CAST(NULL AS STRING) AS internal_supp_ind,
        CAST(NULL AS STRING) AS contr_wh_supp_ind,
        CAST(NULL AS STRING) AS aaw_supp_ind,
        CAST(NULL AS STRING) AS main_address_line_1_txt,
        CAST(NULL AS STRING) AS main_address_suburb_txt,
        CAST(NULL AS STRING) AS main_address_post_code_txt,
        CAST(NULL AS STRING) AS ord_phone_num,
        CAST(NULL AS STRING) AS fax_num,
        CAST(NULL AS STRING) AS alternate_address_line_1_txt,
        CAST(NULL AS STRING) AS alternate_address_suburb_txt,
        CAST(NULL AS STRING) AS alternate_address_post_cd_txt,
        mvpc.vendparentcompanyname AS parent_comp_nm,
        CAST(NULL AS STRING) AS ws_ind,
        CAST(NULL AS STRING) AS ret_ind,
        CAST(NULL AS STRING) AS supp_grade_nm,
        CAST(NULL AS STRING) AS supp_type_nm,
        CAST(NULL AS STRING) AS ds_meth_nm,
        CAST(NULL AS STRING) AS delete_dt,
        CASE 
            WHEN vt.vendgroup = 'ZTV1'
                THEN vt.accountnum
            ELSE invoiceaccount
            END AS sa_cd,
        dpt.name AS sa_nm,
        CAST(NULL AS STRING) AS sa_main_address_line_1_txt,
        CAST(NULL AS STRING) AS sa_main_address_suburb_txt,
        CAST(NULL AS STRING) AS sa_main_address_post_code_txt,
        CAST(NULL AS STRING) AS sa_supp_stat_cd,
        CAST(NULL AS STRING) AS sa_auto_mkt_ind,
        CAST(NULL AS STRING) AS sa_fax_num,
        CAST(NULL AS STRING) AS sa_abn_num,
        CAST(NULL AS STRING) AS sa_tfr_brch_num,
        CAST(NULL AS STRING) AS sa_acct_phone_num,
        CAST(NULL AS STRING) AS sa_create_dt,
        CAST(NULL AS STRING) AS sa_delete_dt,
        CAST(NULL AS STRING) AS main_address_line_2_txt,
        CAST(NULL AS STRING) AS main_address_state_txt,
        CAST(NULL AS STRING) AS main_address_country_txt,
        CAST(NULL AS STRING) AS alternate_address_line_2_txt,
        CAST(NULL AS STRING) AS alternate_address_country_txt,
        CAST(NULL AS STRING) AS alternate_address_state_txt,
        CAST(NULL AS STRING) AS sa_main_address_line_2_txt,
        CAST(NULL AS STRING) AS sa_main_address_country_txt,
        CAST(NULL AS STRING) AS sa_main_address_state_txt,
        CAST(NULL AS STRING) AS supplier_status_effective_dt,
        CAST(NULL AS STRING) AS supplier_conversion_cd,
        CAST(NULL AS STRING) AS mega_supplier_cd,
        CAST(NULL AS STRING) AS super_supplier_cd,
        CAST(NULL AS STRING) AS data_supplied_competitor_ind,
        CAST(NULL AS STRING) AS data_supplied_own_ind,
        CAST(NULL AS STRING) AS super_vendor_cd,
        CAST(NULL AS STRING) AS super_vendor_nm,
        CAST(NULL AS STRING) AS mn_comp_cd,
        CAST(NULL AS STRING) AS mn_comp_nm,
        CAST(NULL AS STRING) AS country_cd,
        CAST(NULL AS STRING) AS country_nm,
        CAST(NULL AS STRING) AS country_formal_nm,
        CAST(NULL AS STRING) AS comp_cd,
        CAST(NULL AS STRING) AS comp_nm,
        CASE 
            WHEN vt.vendgroup = 'ZTV1'
                THEN cbp.BUS_PILLAR_CD
            ELSE miks.met_businesspillar
            END AS bus_pillar_cd,
        -- miks.met_businesspillar AS BUS_PILLAR_CD,
        CAST(NULL AS STRING) AS bus_pillar_nm,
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
                THEN cbp.pillar_state_cd
            ELSE cin.STATE
            END AS pillar_state_cd,
        CAST(NULL AS STRING) AS pillar_state_nm,
        CAST(NULL AS STRING) AS pillar_state_num,
        CAST(NULL AS STRING) AS edi_cd,
        CAST(NULL AS STRING) AS edi_optn_ind,
        CAST(NULL AS STRING) AS outbnd_po_ind,
        CAST(NULL AS STRING) AS po_func_ack_ind,
        CAST(NULL AS STRING) AS inbnd_po_ack_ind,
        CAST(NULL AS STRING) AS adv_shp_ind,
        CAST(NULL AS STRING) AS inbnd_inv_ind,
        CAST(NULL AS STRING) AS etrade_ind,
        CAST(NULL AS STRING) AS expr_rcpt_ind,
        CAST(NULL AS STRING) AS royal_supp_ind,
        tr.registrationnumber AS cds_sup_reg_num,
        mvss.itembuyergroupid AS buyer_num,
        -- New fields from D365
        --vendtable
        vt.paymtermid AS payment_days,
        vt.vendgroup AS vend_account_grp_code,
        vt.purchpoolid AS purch_pool_id,
        vt.taxgroup AS tax_group,
        CASE 
            WHEN vt.taxgroup = 'EXEMPT'
                THEN 'Y'
            ELSE 'N'
            END AS is_tax_exempt,
        vt.changerequestenabled AS change_request_enabled,
        vt.vatnum AS abn,
        vt.creditmax AS credit_max,
        vt.currency AS currency,
        vt.dlvterm AS delivery_term,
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
            END AS hold_status,
        vt.inventlocation AS default_po_invent_location,
        vt.inventsiteid AS default_po_invent_site_id,
        vt.paymdayid AS payment_day_id,
        vt.paymmode AS payment_method,
        vt.smallbusiness AS is_small_business,
        --vendgroup
        vgrp.name AS vend_group_name,
        --metvend
        mvt.vendstatuschangedate AS vend_delete_status_change_dt,
        mvt.venddistributionmethod AS vend_distribution_method,
        --mvt.metpayfinancetier AS metpay_finance_tier,
        gom.LocalizedLabel AS metpay_finance_tier,
        mvt.compliancepgm AS compliance_pgm,
        mvt.creditpaymtermid AS credit_paym_term_id,
        mvt.vendprivatelabel AS vend_private_label,
        mvt.vendorgln AS vendor_gln,  --Iteration 2
        --metvendsitesettingsetup
        mvss.posubmode AS po_sub_mode,
        mvss.defaultbackordersetting AS default_backorder_setting,
        mvss.defaultitemcovleadtime AS default_item_cover_lead_time,
        mvss.defaultitemcoverwh AS default_item_cover_wh,
        mvss.poemailaddresses AS po_email_addresses,
        CASE 
            WHEN mvss.defaultplannedordertype = 0
                THEN NULL
            WHEN mvss.defaultplannedordertype = 1
                THEN 'Transfer'
            WHEN mvss.defaultplannedordertype = 2
                THEN 'Purchase order'
            ELSE 'Unknown'
            END AS default_planned_order_type,
        mvss.asnrejectemail AS asn_reject_email,
        mvss.asnsetting AS asn_setting,
        mvss.einvoicerejectemail AS e_invoice_reject_email,
        mvss.einvoicesetting AS e_invoice_setting,
        mvss.etradesetting AS e_trade_setting,
        mvss.expressreceiptsetting AS express_receipt_setting,
        mvss.fasetting AS fa_setting,
        mvss.poasetting AS po_a_setting,
        mvss.pochngsubmode AS po_chng_sub_mode,
        CASE 
            WHEN vt.vendgroup = 'ZNIC'
                THEN vt.inventsiteid
            WHEN vt.vendgroup = 'TVBF'
                THEN mvss.assignedsite
            ELSE NULL
            END AS assigned_site,
        CASE 
            WHEN vt.vendgroup = 'ZNIC'
                THEN vt.inventlocation
            WHEN vt.vendgroup = 'TVBF'
                THEN mvss.assignedwh
            ELSE NULL
            END AS assigned_wh,
        --metvendorparentcompany
        mvpc.vendparentcompanyid AS vend_parent_company_id,
        --metvendlegalentity
        mvle.vendlegalentityname AS vend_legal_entity_name,
        mvle.vendlegalentityabn AS vend_legal_entity_abn,
        mvle.vendlegalentityacn AS vend_legal_entity_acn,
        mvle.vendlegalentitytype AS vend_legal_entity_type,
        mvle.vendparentcompany AS vend_parent_company,
        mvle.vendlegalentityid AS vend_legal_entity_id,
        --dirpartytable
        dpt.name AS orderer_name,
        dpt.kpfnettingactive AS kpf_netting_active,
        dpt.knownas AS known_as,
        dpt.namealias AS name_alias,
        -- metclaimsetup
        mcs.adminfee AS case_deal_admin_fee,
        -- logisticspostaladdress
        cd.countryregionid AS remit_to_country,
        cd.city AS remit_to_suburb,
        cd.state AS remit_to_state,
        cd.zipcode AS remit_to_postcode,
        cd.street AS remit_to_street,
        -- logisticselectronicaddress
        broker_fax.locator AS broker_fax,
        broker_phone.locator AS broker_phone,
        remit_method.type AS remit_advise_method,
        wh_email.locator AS warehouse_email_address,
        mat.description AS off_remittance,  --Iteration 2

        gom_vsn.LocalizedLabel AS vend_state_national,
        gom_pct.LocalizedLabel AS prom_claim_type,

        --330470 bugfix missing field
        vt.createddatetime AS vendor_created_datetime,

        --PLATFORM FIELDS
        CURRENT_TIMESTAMP() AS eff_start_dt,
        {{ var('effective_end_date_default') }} AS eff_end_dt,
        'Y' AS ACTIVE_FLAG,
        CAST(NULL AS DECIMAL(10,0)) AS created_batch_no,
        CAST(NULL AS DECIMAL(10,0)) AS updated_batch_no,
        CURRENT_TIMESTAMP() AS created_dt,
        CURRENT_TIMESTAMP() AS updated_dt,
        {{ var('pipeline_name') }} AS created_by,
        {{ var('pipeline_name') }} AS updated_by,
        {{ var('source_system_cd_d365') }} AS source_system_cd,
        CAST(NULL AS STRING) AS upsert_flag,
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
    LEFT JOIN {{ source('lh_sc_d365', 'markupautotable') }} mat ON mat.accountrelation = vt.accountnum 
        AND mat.accountcode = 0
        AND mat.moduletype = 2
    LEFT JOIN {{ source('lh_sc_d365', 'GlobalOptionsetMetadata') }} AS gom_vsn
        ON gom_vsn.EntityName = 'metvendtable'
        AND gom_vsn.OptionSetName = 'vendstatenationalsuppliersetting'
        AND gom_vsn.Option = mvt.vendstatenationalsuppliersetting
    LEFT JOIN {{ source('lh_sc_d365', 'GlobalOptionsetMetadata') }} AS gom_pct
        ON gom_pct.EntityName = 'metvendtable'
        AND gom_pct.OptionSetName = 'promclaimtype'
        AND gom_pct.Option = mvt.promclaimtype
    LEFT JOIN {{ source('lh_sc_d365', 'GlobalOptionsetMetadata') }} AS gom
        ON gom.EntityName = 'metvendtable' 
        AND gom.OptionSetName = 'metpayfinancetier' 
        AND gom.Option = mvt.metpayfinancetier
    WHERE vt.dataareaid IN (1000, 2000)
        AND vt.vendgroup IN ('ZNIC', 'ZTV1', 'TVBF')
        AND vt.IsDelete IS NULL
        --AND dpl.ispostaladdress = 0
)

SELECT *
FROM vendor_d365