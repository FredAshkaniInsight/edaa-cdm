{{
    config(
        materialized='table'
    )
}}

WITH logisticspostaladdress AS (
    SELECT * FROM {{ source('lh_sc_d365', 'logisticspostaladdress') }}
),
logisticslocation AS (
    SELECT * FROM {{ source('lh_sc_d365', 'logisticslocation') }}
),
dirpartylocation AS (
    SELECT * FROM {{ source('lh_sc_d365', 'dirpartylocation') }}
),
dirpartylocationrole AS (
    SELECT * FROM {{ source('lh_sc_d365', 'dirpartylocationrole') }}
),
logisticslocationrole AS (
    SELECT * FROM {{ source('lh_sc_d365', 'logisticslocationrole') }}
),
custtable AS (
    SELECT * FROM {{ source('lh_sc_d365', 'custtable') }}
),
metcusttable AS (
    SELECT * FROM {{ source('lh_sc_d365', 'metcusttable') }}
),
smmbusrelchaingroup AS (
    SELECT * FROM {{ source('lh_sc_d365', 'smmbusrelchaingroup') }}
),
dirpartytable AS (
    SELECT * FROM {{ source('lh_sc_d365', 'dirpartytable') }}
),
metretailerchannel AS (
    SELECT * FROM {{ source('lh_sc_d365', 'metretailerchannel') }}
),
logisticselectronicaddress AS (
    SELECT * FROM {{ source('lh_sc_d365', 'logisticselectronicaddress') }}
),
companyinfo AS (
    SELECT * FROM {{ source('lh_sc_d365', 'companyinfo') }}
),
contactperson AS (
    SELECT * FROM {{ source('lh_sc_d365', 'contactperson') }}
),
metcustomeroperationsgroup AS (
    SELECT * FROM {{ source('lh_sc_d365', 'metcustomeroperationsgroup') }}
),
logisticsaddressstate AS (
    SELECT * FROM {{ source('lh_sc_d365', 'logisticsaddressstate') }}
),
metstoretable AS (
    SELECT * FROM {{ source('lh_sc_d365', 'metstoretable') }}
),
met_industrykeysetup AS (
    SELECT * FROM {{ source('lh_sc_d365', 'met_industrykeysetup') }}
),
metcustomerlicence AS (
    SELECT * FROM {{ source('lh_sc_d365', 'metcustomerlicence') }}
),
paymterm AS (
    SELECT * FROM {{ source('lh_sc_d365', 'paymterm') }}
),
custgroup AS (
    SELECT * FROM {{ source('lh_sc_d365', 'custgroup') }}
),
credmancustguaranteeinsurance AS (
    SELECT * FROM {{ source('lh_sc_d365', 'credmancustguaranteeinsurance') }}
),
custvendexternalitem AS (
    SELECT * FROM {{ source('lh_sc_d365', 'custvendexternalitem') }}
),
dimensionattributevalueset AS (
    SELECT * FROM {{ source('lh_sc_d365', 'dimensionattributevalueset') }}
),
dimensionattributevaluesetitem AS (
    SELECT * FROM {{ source('lh_sc_d365', 'dimensionattributevaluesetitem') }}
),
dimensionattributevalue AS (
    SELECT * FROM {{ source('lh_sc_d365', 'dimensionattributevalue') }}
),
dimensionattribute AS (
    SELECT * FROM {{ source('lh_sc_d365', 'dimensionattribute') }}
),
hcmworker AS (
    SELECT * FROM {{ source('lh_sc_d365', 'hcmworker') }}
),
taxregistration AS (
    SELECT * FROM {{ source('lh_sc_d365', 'taxregistration') }}
),
taxregistrationtype AS (
    SELECT * FROM {{ source('lh_sc_d365', 'taxregistrationtype') }}
),
customerinstancevalue AS (
    SELECT * FROM {{ source('lh_sc_d365', 'customerinstancevalue') }}
),
ecoresattributevalue AS (
    SELECT * FROM {{ source('lh_sc_d365', 'ecoresattributevalue') }}
),
ecorestextvalue AS (
    SELECT * FROM {{ source('lh_sc_d365', 'ecorestextvalue') }}
),
ecoresbooleanvalue AS (
    SELECT * FROM {{ source('lh_sc_d365', 'ecoresbooleanvalue') }}
),
ecoresattribute AS (
    SELECT * FROM {{ source('lh_sc_d365', 'ecoresattribute') }}
),

cte_delivery AS (
    SELECT
        party,
        street,
        countryregionid,
        city,
        state,
        zipcode
    FROM (
        SELECT
            ROW_NUMBER() OVER (PARTITION BY dlvpartyLocation.party ORDER BY dlvpartyLocation.party) AS rn,
            dlvpartyLocation.party AS party,
            dlvlogisticsPostalAddress.street AS street,
            dlvlogisticsPostalAddress.countryregionid AS countryregionid,
            dlvlogisticsPostalAddress.city AS city,
            dlvlogisticsPostalAddress.state AS state,
            dlvlogisticsPostalAddress.zipcode AS zipcode
        FROM logisticspostaladdress AS dlvlogisticsPostalAddress
        LEFT JOIN logisticslocation AS dlvlocation
            ON dlvlocation.recid = dlvlogisticsPostalAddress.location
        JOIN dirpartylocation AS dlvpartyLocation
            ON dlvpartyLocation.location = dlvlocation.recid
        LEFT JOIN dirpartylocationrole AS dlvpartyLocationRole
            ON dlvpartyLocationRole.partylocation = dlvpartyLocation.recid
            AND dlvpartyLocationRole.locationrole = dlvpartyLocation.recid
        LEFT JOIN (
            SELECT
                dplrd.*,
                llrd.name AS llrd_name,
                llrd.type AS llrd_type
            FROM dirpartylocationrole dplrd
            INNER JOIN logisticslocationrole llrd
                ON llrd.recid = dplrd.locationrole
                AND llrd.type = 2
        ) dplrdi
            ON dplrdi.partylocation = dlvpartyLocation.recid
        WHERE
            dlvlogisticsPostalAddress.validfrom <= CURRENT_TIMESTAMP()
            AND dlvlogisticsPostalAddress.validto >= CURRENT_TIMESTAMP()
            AND llrd_type = 2
    ) D
    WHERE rn = 1
),

cte_invoice AS (
    SELECT
        party,
        street,
        countryregionid,
        city,
        state,
        zipcode
    FROM (
        SELECT
            ROW_NUMBER() OVER (PARTITION BY invpartyLocation.party ORDER BY invpartyLocation.party) AS rn,
            invpartyLocation.party AS party,
            invlogisticsPostalAddress.street AS street,
            invlogisticsPostalAddress.countryregionid AS countryregionid,
            invlogisticsPostalAddress.city AS city,
            invlogisticsPostalAddress.state AS state,
            invlogisticsPostalAddress.zipcode AS zipcode
        FROM logisticspostaladdress AS invlogisticsPostalAddress
        LEFT JOIN logisticslocation AS invlocation
            ON invlocation.recid = invlogisticsPostalAddress.location
        JOIN dirpartylocation AS invpartyLocation
            ON invpartyLocation.location = invlocation.recid
        LEFT JOIN dirpartylocationrole AS invpartyLocationRole
            ON invpartyLocationRole.partylocation = invpartyLocation.recid
            AND invpartyLocationRole.locationrole = invpartyLocation.recid
        LEFT JOIN (
            SELECT
                dplrii.*,
                llri.name AS llri_name,
                llri.type AS llri_type
            FROM dirpartylocationrole dplrii
            INNER JOIN logisticslocationrole llri
                ON llri.recid = dplrii.locationrole
                AND llri.type = 1
        ) dplri
            ON dplri.partylocation = invpartyLocation.recid
        WHERE
            invlogisticsPostalAddress.validfrom <= CURRENT_TIMESTAMP()
            AND invlogisticsPostalAddress.validto >= CURRENT_TIMESTAMP()
            AND llri_type = 1
    ) D
    WHERE rn = 1
),

cte_business AS (
    SELECT
        party,
        street,
        countryregionid,
        city,
        state,
        zipcode,
        address
    FROM (
        SELECT
            ROW_NUMBER() OVER (PARTITION BY buspartyLocation.party ORDER BY buspartyLocation.party) AS rn,
            buspartyLocation.party AS party,
            buslogisticsPostalAddress.street AS street,
            buslogisticsPostalAddress.countryregionid AS countryregionid,
            buslogisticsPostalAddress.city AS city,
            buslogisticsPostalAddress.state AS state,
            buslogisticsPostalAddress.zipcode AS zipcode,
            buslogisticsPostalAddress.address AS address
        FROM logisticspostaladdress AS buslogisticsPostalAddress
        LEFT JOIN logisticslocation AS buslocation
            ON buslocation.recid = buslogisticsPostalAddress.location
        JOIN dirpartylocation AS buspartyLocation
            ON buspartyLocation.location = buslocation.recid
            AND isprimary = 1
        LEFT JOIN dirpartylocationrole AS buspartyLocationRole
            ON buspartyLocationRole.partylocation = buspartyLocation.recid
            AND buspartyLocationRole.locationrole = buspartyLocation.recid
        LEFT JOIN (
            SELECT
                dplrb.*,
                llrb.name AS llrb_name,
                llrb.type AS llrb_type
            FROM dirpartylocationrole dplrb
            INNER JOIN logisticslocationrole llrb
                ON llrb.recid = dplrb.locationrole
                AND llrb.type = 9
        ) dplrbi
            ON dplrbi.partylocation = buspartyLocation.recid
        WHERE
            buslogisticsPostalAddress.validfrom <= CURRENT_TIMESTAMP()
            AND buslogisticsPostalAddress.validto >= CURRENT_TIMESTAMP()
            AND llrb_type = 9
    ) D
    WHERE rn = 1
),

final AS (
    SELECT
        NULL AS customer_sk,
        NULL AS store_sk,
        ct.dataareaid AS dataareaid,
        ct.accountnum AS customer_cd,
        NULL AS mn_comp_cd,
        NULL AS mn_comp_nm,
        cd.countryregionid AS country_cd,
        NULL AS country_nm,
        NULL AS mnc_comp_nm,
        NULL AS comp_cd,
        dpt.name AS comp_nm,
        miks.met_businesspillar AS bus_pillar_cd,
        NULL AS bus_pillar_nm,
        cd.state AS pillar_state_cd,
        las.metstateprefixstr AS pillar_state_num,
        las.name AS pillar_state_nm,
        NULL AS supp_division_cd,
        NULL AS supp_division_nm,
        dpt.name AS customer_nm,
        leap.locator AS customer_phone_num,
        leaf.locator AS customer_fax_num,
        NULL AS customer_typ,
        NULL AS trade_stat_cd,
        CASE ct.blocked WHEN '0' THEN 'N' ELSE 'Y' END AS no_ord_ind,
        ct.metcustopergroupid AS ban_grp_cd,
        NULL AS ban_grp_abbr_nm,
        mcog.description AS ban_grp_nm,
        NULL AS ban_grp_cover_nm,
        NULL AS ban_grp_typ_nm,
        NULL AS owner_cd,
        NULL AS owner_nm,
        NULL AS owner_struc_nm,
        NULL AS manager_cd,
        NULL AS manager_nm,
        NULL AS mgr_struc_nm,
        NULL AS alt_ban_grp_cd,
        NULL AS alt_ban_grp_nm,
        NULL AS supp_brch_num,
        NULL AS gro_supp_brch_num,
        NULL AS per_supp_brch_num,
        NULL AS gm_supp_brch_num,
        mct.salesrepcode AS sales_representative_cd,
        mct.salesrepname AS sales_representative_nm,
        NULL AS lion_nath_rep_ind,
        NULL AS debtor_cd,
        NULL AS ws_price_cd,
        NULL AS ret_price_cd,
        NULL AS alt_ws_price_cd,
        NULL AS mnm_price_cd,
        NULL AS prev_mnm_price_cd,
        NULL AS hotel_assoc_ind,
        mct.bondnumber AS bond_num,
        NULL AS tax_exempt_ind,
        NULL AS dir_allow_ind,
        NULL AS bonus_scheme_ind,
        NULL AS gst_exempt_ind,
        NULL AS svc_customer_ind,
        ct.createddatetime AS create_dt,
        ct.vatnum AS abn_num,
        NULL AS hs_item_typ,
        NULL AS hs_promo_grp_cd,
        NULL AS hs_comments_text,
        NULL AS hs_price_freq_cd,
        NULL AS hs_sub_grp_ind,
        NULL AS hs_version_ind,
        NULL AS hs_inv_ind,
        NULL AS hs_ord_ind,
        NULL AS hs_1st_connect_dt,
        NULL AS hs_ws_cd,
        NULL AS hs_sw_nm,
        COALESCE(mcl_l.licencenumber, NULL) AS liq_lic_num,
        NULL AS debtor_owner_nm,
        COALESCE(mcl_l.licencecategory, NULL) AS liq_lic_type_cd,
        CASE
            WHEN mcl_l.licencecategory = 0 THEN 'Blank'
            WHEN mcl_l.licencecategory = 1 THEN 'Retail'
            WHEN mcl_l.licencecategory = 2 THEN 'Supplier/Wholesale'
            WHEN mcl_l.licencecategory = 3 THEN 'Booth/Permit'
            WHEN mcl_l.licencecategory = 4 THEN 'Exempt'
            WHEN mcl_l.licencecategory = 5 THEN 'Diplomatic'
            WHEN mcl_l.licencecategory = 6 THEN 'Government'
            WHEN mcl_l.licencecategory = 7 THEN 'Export'
            WHEN mcl_l.licencecategory = 8 THEN 'Internal/Staff'
            WHEN mcl_l.licencecategory = 9 THEN 'Unlicenced'
            ELSE NULL
        END AS liq_lic_type_nm,
        NULL AS mega_channel_cd,
        NULL AS mega_channel_nm,
        mct.retailerchannelid AS channel_cd,
        sbrcg.description AS channel_nm,
        NULL AS sub_channel_cd,
        NULL AS sub_channel_nm,
        NULL AS bottleshp_tgt_mkt,
        NULL AS restr_food_style,
        NULL AS restr_mkt_seg_nm,
        NULL AS customer_owner_nm,
        NULL AS user_locy_typ,
        cd.street AS main_address_line_1_txt,
        NULL AS main_address_line_2_txt,
        cd.city AS main_address_suburb_txt,
        cd.zipcode AS main_address_post_code_txt,
        cd.state AS main_address_state_txt,
        cd.countryregionid AS main_address_country_txt,
        NULL AS trading_status_eff_dt,
        NULL AS origin_country_cd,
        NULL AS original_customer_cd,
        NULL AS master_customer_cd,
        NULL AS mega_banner_group_cd,
        NULL AS mega_banner_group_nm,
        CASE WHEN ertv.name = 'Customer Super Group' THEN ertv.textvalue ELSE NULL END AS super_banner_group_cd,
        CASE WHEN ertv.name = 'Customer Super Group' THEN ertv.textvalue ELSE NULL END AS super_banner_group_nm,
        NULL AS current_banner_group_cd,
        NULL AS current_banner_group_nm,
        NULL AS representative_status_cd,
        NULL AS representative_status_eff_dt,
        NULL AS outlet_cd,
        NULL AS sales_manager_cd,
        NULL AS customer_representative_cd,
        NULL AS banner_group_status_cd,
        NULL AS banner_group_status_eff_dt,
        NULL AS local_host_location_nm,
        NULL AS sales_representative_typ,
        NULL AS sales_representative_lookup_cd,
        cin.street AS bill_to_address_line_1_txt,
        NULL AS bill_to_address_line_2_txt,
        cin.city AS bill_to_address_suburb_txt,
        cin.state AS bill_to_address_state_txt,
        cin.zipcode AS bill_to_address_post_code_txt,
        NULL AS village_cd,
        NULL AS village_dsc,
        NULL AS business_ownership_cd,
        NULL AS business_ownership_dsc,
        mct.storeid AS erp_store_num,
        mst.storename AS erp_store_dsc,
        NULL AS store_smtrs,
        NULL AS business_type_cd,
        NULL AS business_type_dsc,
        NULL AS customer_class_cd,
        NULL AS customer_class_dsc,
        NULL AS baron_cd,
        ct.paymtermid AS term_cd,
        pt.description AS term_desc,
        ct.companychainid AS mso_cd,
        sbrcg.description AS mso_desc,
        mst.custfirstorderdate AS first_ord_dt,
        NULL AS last_ord_dt,
        NULL AS trade_model_flag,
        CASE ct.custgroup WHEN 'MT11' THEN 'Y' ELSE 'N' END AS internal_flag,
        NULL AS customer_int_branch,
        -- Additional D365 fields not in HANA
        CASE WHEN mct.allowchargethrough = 0 THEN 'No' ELSE 'Yes' END AS approved_direct_ship,
        ct.credmanaccountstatusid AS account_status_id,
        cvei.externalitemid AS allow_item_map,
        dpt.name AS ar_contact_details_name,
        CASE WHEN leae.electronicaddressroles LIKE '%%Statement%%' THEN leae.locator ELSE NULL END AS ar_contact_details_email_address,
        CASE WHEN leap.electronicaddressroles LIKE '%%Bill to%%' THEN leap.locator ELSE NULL END AS phone,
        ct.creditmax AS credit_limit,
        mct.customertype AS customer_type,
        ct.inventsiteid AS loc,
        CASE WHEN leap.electronicaddressroles LIKE '%%Statement%%' THEN leap.locator ELSE NULL END AS ar_contact_details_phone,
        CASE WHEN leap.electronicaddressroles LIKE '%%Delivery%%' THEN leap.locator ELSE NULL END AS ship_to_details_phone_number,
        CASE WHEN leaf.electronicaddressroles LIKE '%%Delivery%%' THEN leaf.locator ELSE NULL END AS ship_to_details_fax_number,
        CASE WHEN leae.electronicaddressroles LIKE '%%Delivery%%' THEN leae.locator ELSE NULL END AS customer_service_email,
        mct.salesrepname AS sales_rep_name,
        CASE WHEN ertv.name = 'Store number' THEN ertv.textvalue ELSE NULL END AS store_number,
        mct.excisenumber AS excise_number,
        tr.registrationnumber AS acn,
        cmcgi.value AS bank_g_tee_amount,
        cmcgi.validto AS bank_g_tee_end_date,
        cmcgi.validfrom AS bank_g_tee_start_date,
        COALESCE(mcl_l.licenceexpirydate, NULL) AS liquor_lic_expiry,
        CASE WHEN leap.electronicaddressroles LIKE '%%Business%%' THEN leap.locator ELSE NULL END AS owners_contact_mobile_number,
        CASE WHEN leap.electronicaddressroles LIKE '%%Business%%' THEN leap.locator ELSE NULL END AS owners_contact_phone_number,
        CASE WHEN leae.electronicaddressroles LIKE '%%Business%%' THEN leae.locator ELSE NULL END AS owners_details_email,
        tr.registrationnumber AS trust_abn,
        COALESCE(mcl_t.licenceexpirydate, NULL) AS tobacco_lic_expiry,
        ct.accountstatement AS statement_id,
        mct.tobaccopaymtermid AS tobacco_grace_days,
        mcl_l.industryidentifier AS lmaa_number,
        CASE WHEN ertv.name = 'Mail Brochure' THEN ertv.booleanvalue ELSE NULL END AS mail_brochure_flag,
        COALESCE(mcl_t.licencenumber, NULL) AS tobacco_lic_no,
        CASE WHEN ertv.name = 'PSRP Type' THEN ertv.textvalue ELSE NULL END AS psrp_type,
        CASE WHEN ertv.name = 'SRP compliance' THEN ertv.booleanvalue ELSE NULL END AS srp_compliance_status,
        ct.accountstatement AS account_statement,
        ct.credmanstatusreasonid AS account_status_reason,
        mct.amexbalance AS amex_balance,
        mct.amexchargeaccount AS amex_charge_account,
        cd.zipcode AS contact_postcode,
        CASE WHEN ertv.name = 'Control Brands (PRR)' THEN ertv.booleanvalue ELSE NULL END AS control_brands_prr,
        ct.credmancreditlimitdate AS credit_limit_change_date,
        ct.credmangroupid AS credit_management_group,
        mct.csaccountnum AS cs_account_num,
        ct.currency AS currency,
        cg.custgroup AS custgroup,
        CASE WHEN ertv.name = 'Customer Super Group' THEN ertv.textvalue ELSE NULL END AS customer_super_group,
        CASE WHEN da.name = 'department' THEN davsi.displayvalue ELSE NULL END AS department,
        CASE WHEN da.name = 'departmentvalue' THEN davsi.displayvalue ELSE NULL END AS departmentvalue,
        hcmw.personnelnumber AS employee_responsible,
        ct.taxgroup AS gst_group,
        mct.industrykey AS industry_key,
        cmcgi.metcashdeprcvdate AS insurance_or_guarantee_cash_deposit_received,
        cmcgi.metcashdepreldate AS insurance_or_guarantee_cash_deposit_released,
        cmcgi.guaranteenumber AS insurance_or_guarantee_identification,
        ct.invoiceaccount AS invoice_account,
        ct.lineofbusinessid AS line_of_business,
        mct.loanaccount AS loan_account,
        mct.loanvaluenotdue AS loan_value_not_due,
        mct.loanvaluenotduedate AS loan_value_not_due_date,
        ct.paymmode AS method_of_payment,
        mct.multipillar AS multi_pillar,
        CASE WHEN da.name = 'pillarvalue' THEN davsi.displayvalue ELSE NULL END AS pillarvalue,
        trt.taxregstrationtype AS registration_type,
        ct.vendaccount AS remittance_vendor_account,
        ct.segmentid AS segment,
        CASE WHEN da.name = 'statevalue' THEN davsi.displayvalue ELSE NULL END AS state_value,
        ct.inventlocation AS warehouse,
        ct.modifieddatetime AS modified_date_and_time,
        ct.modifiedby AS erp_modified_by,
        mct.createdby AS erp_created_by,
        COALESCE(cb.address, NULL) AS registered_address,
        mct.retailerchannelid AS retailer_channel_id,
        mrc.description AS retailer_channel_description,
        CASE WHEN ertv.name = 'Duty Free' THEN ertv.booleanvalue END AS duty_free_customer_flag,
        NULL AS eff_start_dt,
        NULL AS eff_end_dt,
        'Y' AS active_flag,
        NULL AS created_batch_no,
        NULL AS updated_batch_no,
        CURRENT_TIMESTAMP AS created_dt,
        CURRENT_TIMESTAMP AS updated_dt,
        'MANUAL' AS created_by,
        'MANUAL' AS updated_by,
        20 AS source_system_cd
    FROM custtable ct
    LEFT JOIN metcusttable mct
        ON ct.accountnum = mct.accountnum
        AND ct.dataareaid = mct.dataareaid
    LEFT JOIN smmbusrelchaingroup sbrcg
        ON ct.companychainid = sbrcg.chainid
        AND ct.dataareaid = sbrcg.dataareaid
    LEFT JOIN dirpartytable dpt
        ON ct.party = dpt.recid
    LEFT JOIN metretailerchannel mrc
        ON mct.retailerchannelid = mrc.retailerchannelid
        AND mct.dataareaid = mrc.dataareaid
    LEFT JOIN logisticselectronicaddress leap
        ON dpt.primarycontactphone = leap.recid
    LEFT JOIN logisticselectronicaddress leaf
        ON dpt.primarycontactfax = leaf.recid
    LEFT JOIN logisticselectronicaddress leae
        ON dpt.primarycontactemail = leae.recid
    LEFT JOIN companyinfo ci
        ON ct.dataareaid = ci.dataareaid
    LEFT JOIN contactperson cp
        ON ct.contactpersonid = cp.contactpersonid
        AND ct.dataareaid = cp.dataareaid
    LEFT JOIN metcustomeroperationsgroup mcog
        ON ct.metcustopergroupid = mcog.customeroperationsgroup
        AND ct.dataareaid = mcog.dataareaid
    LEFT JOIN cte_delivery cd
        ON cd.party = dpt.recid
    LEFT JOIN cte_invoice cin
        ON cin.party = dpt.recid
    LEFT JOIN cte_business cb
        ON cb.party = dpt.recid
    LEFT JOIN logisticsaddressstate las
        ON cd.state = las.stateid
        AND cd.countryregionid = las.countryregionid
    LEFT JOIN metstoretable mst
        ON mct.storeid = mst.storeid
        AND mst.dataareaid = mct.dataareaid
    LEFT JOIN met_industrykeysetup miks
        ON miks.met_industrykey = mct.industrykey
        AND miks.met_companyname = mct.dataareaid
    LEFT JOIN metcustomerlicence mcl_l
        ON ct.accountnum = mcl_l.custaccount
        AND ct.dataareaid = mcl_l.dataareaid
        AND mcl_l.type = '1'
        AND cd.state = mcl_l.stateid
        AND mcl_l.licenceexpirydate > CURRENT_TIMESTAMP()
    LEFT JOIN metcustomerlicence mcl_t
        ON ct.accountnum = mcl_t.custaccount
        AND ct.dataareaid = mcl_t.dataareaid
        AND mcl_t.type = '0'
        AND cd.state = mcl_t.stateid
        AND mcl_t.licenceexpirydate > CURRENT_TIMESTAMP()
    LEFT JOIN paymterm pt
        ON ct.paymtermid = pt.paymtermid
        AND pt.dataareaid = ct.dataareaid
    LEFT JOIN custgroup cg
        ON ct.custgroup = cg.custgroup
        AND ct.dataareaid = cg.dataareaid
    LEFT JOIN credmancustguaranteeinsurance cmcgi
        ON cmcgi.custaccount = ct.accountnum
        AND ct.dataareaid = cmcgi.dataareaid
    LEFT JOIN custvendexternalitem cvei
        ON ct.accountnum = cvei.custvendrelation
        AND cvei.moduletype = 4
        AND ct.dataareaid = cvei.dataareaid
    LEFT JOIN dimensionattributevalueset davs
        ON davs.recid = ct.defaultdimension
        AND ct.dataareaid = davs.dataareaid
    LEFT JOIN dimensionattributevaluesetitem davsi
        ON davsi.dimensionattributevalueset = davs.recid
        AND ct.dataareaid = davsi.dataareaid
    LEFT JOIN dimensionattributevalue dav
        ON dav.recid = davsi.dimensionattributevalue
        AND ct.dataareaid = dav.dataareaid
    LEFT JOIN dimensionattribute da
        ON da.recid = dav.dimensionattribute
        AND da.name IN ('department', 'departmentvalue', 'pillarvalue', 'statevalue')
        AND ct.dataareaid = da.dataareaid
    LEFT JOIN hcmworker hcmw
        ON hcmw.recid = ct.maincontactworker
        AND ct.dataareaid = hcmw.dataareaid
    LEFT JOIN dirpartylocation dpl
        ON ct.party = dpl.party
        AND dpl.isprimary = 1
    LEFT JOIN taxregistration tr
        ON dpl.recid = tr.dirpartylocation
        AND ct.dataareaid = tr.dataareaid
    LEFT JOIN taxregistrationtype trt
        ON tr.taxregistrationtypeapplicabilityrule = trt.recid
        AND ct.dataareaid = trt.dataareaid
    LEFT JOIN (
        SELECT DISTINCT
            civ.accountnum,
            era.name,
            ertv.textvalue,
            erbv.booleanvalue
        FROM customerinstancevalue civ
        INNER JOIN ecoresattributevalue erav
            ON erav.instancevalue = civ.recid
        INNER JOIN ecorestextvalue ertv
            ON erav.value = ertv.recid
        INNER JOIN ecoresbooleanvalue erbv
            ON erav.value = erbv.recid
        INNER JOIN ecoresattribute era
            ON era.recid = erav.attribute
        WHERE era.name IN ('Duty Free', 'Customer Super Group', 'Store Number', 'Mail Brochure', 'PSRP Type', 'SRP compliance', 'Control Brands (PRR)')
    ) ertv
        ON ct.accountnum = ertv.accountnum
    WHERE ct.dataareaid IN ('1000', '2000')
        AND ct.accountnum NOT LIKE '99%%'
)

SELECT * FROM final
