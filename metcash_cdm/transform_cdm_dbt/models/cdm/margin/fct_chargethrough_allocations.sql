{{
    config(
        materialized = 'table'
    )
}}
------------------------------------------------ HANA ------------------------------------------------
---------------- hana reference tables ----------------
WITH product_managers AS (
    SELECT 
        DPM.PRODUCT_MANAGER_SK AS PRO_MGR_SK,
        DPM.PRODUCT_MANAGER_GROUP_CD AS PRO_MGR_GRP_CD,
        DPM.PRODUCT_MANAGER_CD AS PRO_MGR_CD,
        DPM.PRODUCT_MANAGER_NM AS PRO_MGR_NM,
        CASE 
            WHEN (TRIM(DPM.GENERAL_MANAGER_NM) IS NULL OR TRIM(DPM.GENERAL_MANAGER_NM) = '-') 
            THEN 'Unknown' 
            ELSE TRIM(DPM.GENERAL_MANAGER_NM) 
        END AS GENERAL_MANAGER_NM,
        CASE 
            WHEN (TRIM(DPM.HEAD_OF_MERCHANDISE_NM) IS NULL OR TRIM(DPM.HEAD_OF_MERCHANDISE_NM) = '-') 
            THEN 'Unknown' 
            ELSE TRIM(DPM.HEAD_OF_MERCHANDISE_NM) 
        END AS HEAD_OF_MERCHANDISE_NM,
        DPM.MANAGER_TYP AS MGR_TYP,
        CASE 
            WHEN (TRIM(PMG.SEGMENT_GM) IS NULL OR TRIM(PMG.SEGMENT_GM) = '-' OR TRIM(PMG.SEGMENT_GM) = '') 
            THEN 'Unknown' 
            ELSE TRIM(PMG.SEGMENT_GM) 
        END AS GENERAL_MANAGER_SEGMENT_NM,
        CASE 
            WHEN (TRIM(PMG.SEGMENT_HOM) IS NULL OR TRIM(PMG.SEGMENT_HOM) = '-' OR TRIM(PMG.SEGMENT_HOM) = '') 
            THEN 'Unknown' 
            ELSE TRIM(PMG.SEGMENT_HOM) 
        END AS HEAD_OF_MERCHANDISE_SEGMENT_NM,
        CASE 
            WHEN (TRIM(PMG.FRESH_FLAG) IS NULL OR TRIM(PMG.FRESH_FLAG) = '-' OR TRIM(PMG.FRESH_FLAG) = '') 
            THEN 'Unknown' 
            ELSE TRIM(PMG.FRESH_FLAG) 
        END AS FRESH_FLAG,
        CASE 
            WHEN (TRIM(PMG.TOBACCO_FLAG) IS NULL OR TRIM(PMG.TOBACCO_FLAG) = '-' OR TRIM(PMG.TOBACCO_FLAG) = '') 
            THEN 'Unknown' 
            ELSE TRIM(PMG.TOBACCO_FLAG) 
        END AS TOBACCO_FLAG
    FROM {{ source('lh_cdm_stg', 'HANA_DIM_PRODUCT_MANAGER') }} DPM
    LEFT OUTER JOIN {{ source('lh_cdm_stg', 'HANA_DIM_PMG_CD') }} PMG 
        ON DPM.PRODUCT_MANAGER_GROUP_CD = PMG.PRODUCT_MANAGER_GROUP_CD
),
category_split AS (
    SELECT
        CAST(CAST(VENDOR_NO AS INTEGER) AS VARCHAR(10)) AS sa_cd,
        CASE 
            WHEN (CATEGORY_MANAGER_CD IS NULL OR CATEGORY_MANAGER_CD = '' OR CATEGORY_MANAGER_CD = '-') 
            THEN 'Unknown' 
            ELSE CATEGORY_MANAGER_CD --LTRIM('0', CATEGORY_MANAGER_CD) 
        END AS mcatm,
        SUM(CATEGORY_SPLIT_PERCENTAGE) AS mrper
    FROM {{ source('lh_cdm_stg', 'MAN_REF_CATEGORY_SPLIT') }} 
    WHERE VENDOR_NO IS NOT NULL
    GROUP BY 
        VENDOR_NO, 
        CATEGORY_MANAGER_CD

    UNION ALL


    SELECT
        CAST(CAST(VENDOR_NO AS INTEGER) AS VARCHAR(10)) AS sa_cd,
        'Unknown' AS mcatm,
        100 AS mrper
    FROM {{ source('lh_cdm_stg', 'MAN_REF_CATEGORY_SPLIT') }} 
    WHERE VENDOR_NO IS NOT NULL
        AND CATEGORY_MANAGER_TYPE = 'P'
        AND VENDOR_NO NOT IN (
            SELECT DISTINCT VENDOR_NO 
            FROM {{ source('lh_cdm_stg', 'MAN_REF_CATEGORY_SPLIT') }} 
            WHERE CATEGORY_MANAGER_TYPE = 'C'
        )
    GROUP BY 
        VENDOR_NO, 
        CATEGORY_MANAGER_CD
),

---------------- hana source facts ----------------
direct_invoice_ln AS (
    SELECT
        PK_HASH_SK                                                      AS pk_hash_sk,
        CUSTOMER_BRANCH_SK                                              AS customer_branch_sk,
        ORDER_BY_CUSTOMER_SK                                            AS order_by_customer_sk,
        SUPPLIER_SK                                                     AS supplier_sk,
        PRODUCT_SK                                                      AS product_sk,
        DIR_INV_LN_DATE_SK                                              AS dir_inv_ln_date_sk,
        DIRECT_INV_NUM                                                  AS direct_inv_num,
        LINE_SEQUENCE_NUM                                               AS line_sequence_num,
        SUPPLIER_INV_NUM                                                AS supplier_inv_num,
        SUPPLIER_INV_DATE                                               AS supplier_inv_date,
        BANNER_GROUP_CD                                                 AS banner_group_cd,
        RATABILITY_CD                                                   AS ratability_cd,
        LIQUOR_LICENSE_TYPE_CD                                          AS liquor_license_type_cd,
        LINE_OR_PROD_DESC                                               AS line_or_prod_desc,
        GL_BRANCH_ID                                                    AS gl_branch_id,
        DIR_INV_MODE_CD                                                 AS dir_inv_mode_cd,
        STORE_ID                                                        AS store_id,
        PRODUCT_LEVY_TYPE                                               AS product_levy_type,
        EXT_LITRE_QTY                                                   AS ext_litre_qty,
        QTY_SUPPLIED                                                    AS qty_supplied,
        EXTENDED_CUST_AMT                                               AS extended_cust_amt,
        EXT_CUST_GST_AMT                                                AS ext_cust_gst_amt,
        EXT_CUST_WET_AMT                                                AS ext_cust_wet_amt,
        SUPP_INVOICE_GST                                                AS supp_invoice_gst,
        FEE_CD                                                          AS fee_cd,
        ORD_LINE_NUM                                                    AS ord_line_num,
        CT_SALES_AMOUNT                                                 AS ct_sales_amount,
        CT_SERVICE_FEES                                                 AS ct_service_fees,
        CT_COGS                                                         AS ct_cogs,
        CT_DISCOUNT                                                     AS ct_discount,
        GST_DISC_AMOUNT                                                 AS gst_disc_amount,
        DFEE_CD                                                         AS dfee_cd,
        DFEE_DESC                                                       AS dfee_desc,
        SUPPLIER_INV_INT                                                AS supplier_inv_int,
        PRODUCT_CAT_CD                                                  AS product_cat_cd,
        INV_LN_CREATION_DATE                                            AS inv_ln_creation_date,
        INV_LN_CREATION_TIME                                            AS inv_ln_creation_time,
        INV_LN_SPARE_ALPHA                                              AS inv_ln_spare_alpha,
        CT_SETTLMT_DISC_AMOUNT                                          AS ct_settlmt_disc_amount,
        GST_SETTLMT_DISC_AMOUNT                                         AS gst_settlmt_disc_amount,
        EXTRACT_DAY_NUM                                                 AS extract_day_num,
        CREATED_BATCH_NO                                                AS created_batch_no,
        UPDATED_BATCH_NO                                                AS updated_batch_no,
        CREATED_DT                                                      AS created_dt,
        UPDATED_DT                                                      AS updated_dt,
        CREATED_BY                                                      AS created_by,
        UPDATED_BY                                                      AS updated_by,
        SOURCE_SYSTEM_CD                                                AS source_system_cd
    FROM {{ source('lh_cdm_stg', 'HANA_FCT_DIRECT_INVOICE_LN') }}
),

---------------- hana allocations (HANA_FCT_DIRECTS_ALLOCATION) ----------------
hana_allocations_base AS (
    SELECT
        FDIL.pk_hash_sk                                                 AS PK_HASH_SK, 
        FDIL.customer_branch_sk                                         AS CUSTOMER_BRANCH_SK,
        FDIL.order_by_customer_sk                                       AS ORDER_BY_CUSTOMER_SK,
        FDIL.supplier_sk                                                AS SUPPLIER_SK,
        FDIL.product_sk                                                 AS PRODUCT_SK,
        FDIL.ct_sales_amount                                            AS CT_SALES_AMOUNT,
        FDIL.ct_cogs                                                    AS CT_COGS,
        FDIL.dir_inv_ln_date_sk                                         AS DIR_INV_LN_DATE_SK,
        FDIL.inv_ln_creation_date                                       AS INV_LN_CREATION_DATE,
        FDIL.inv_ln_creation_time                                       AS INV_LN_CREATION_TIME,
        'External'                                                      AS INTERNAL_SALES_IND,
        'Charge Through Sales'                                          AS TRANS_TYPE,
        'Non-Promo'                                                     AS PROMO_PRICE_IND_DESC,
        DS.SUPPLIER_CD                                                  AS SUPPLIER_CD,
        DS.SUPPLIER_NM                                                  AS SUPPLIER_NM,
        DS.SA_CD                                                        AS SA_CD,
        DS.SA_NM                                                        AS SA_NM,
        MRCS.mcatm                                                      AS MCATM,
        MRCS.mrper                                                      AS MRPER,
        CASE
            WHEN (MRCS.mrper IS NULL) THEN FDIL.CT_SALES_AMOUNT 
            ELSE (FDIL.CT_SALES_AMOUNT * MRCS.mrper / 100) 
        END                                                             AS CHARGE_THROUGH_SALES,
        CASE
            WHEN (MRCS.mcatm = 'IN0F7P') THEN 'Proprietary Bread' 
            ELSE 'Non Proprietary Bread' 
        END                                                             AS PROPRIETARY_BREAD_FLAG,
        CASE
            WHEN (MRCS.mrper IS NULL) THEN FDIL.CT_COGS 
            ELSE (FDIL.CT_COGS * MRCS.mrper / 100) 
        END                                                             AS CHARGE_THROUGH_COGS,
        DPM.PRO_MGR_SK                                                  AS PRO_MGR_SK,
        DPM.PRO_MGR_GRP_CD                                              AS PRO_MGR_GRP_CD,
        DPM.PRO_MGR_CD                                                  AS PRO_MGR_CD,
        DPM.PRO_MGR_NM                                                  AS PRO_MGR_NM,
        DPM.GENERAL_MANAGER_NM                                          AS GENERAL_MANAGER_NM,
        DPM.HEAD_OF_MERCHANDISE_NM                                      AS HEAD_OF_MERCHANDISE_NM,
        DPM.MGR_TYP                                                     AS MGR_TYP,
        DPM.GENERAL_MANAGER_SEGMENT_NM                                  AS GENERAL_MANAGER_SEGMENT_NM,
        DPM.HEAD_OF_MERCHANDISE_SEGMENT_NM                              AS HEAD_OF_MERCHANDISE_SEGMENT_NM,
        DPM.FRESH_FLAG                                                  AS FRESH_FLAG,
        DPM.TOBACCO_FLAG                                                AS TOBACCO_FLAG,
        DB.BRANCH_NUM                                                   AS BRANCH_NUM,
        DC.STORE_SK                                                     AS STORE_SK,
        DC.CUSTOMER_CD                                                  AS CUSTOMER_CD,  
        FDIL.created_dt                                                 AS CREATED_DT,
        FDIL.updated_dt                                                 AS UPDATED_DT,
        FDIL.created_by                                                 AS CREATED_BY,
        FDIL.updated_by                                                 AS UPDATED_BY,
        FDIL.source_system_cd                                           AS SOURCE_SYSTEM_CD

    FROM direct_invoice_ln FDIL
    INNER JOIN {{ source('lh_cdm_stg', 'HANA_DIM_SUPPLIER') }} DS 
        ON FDIL.SUPPLIER_SK = DS.SUPPLIER_SK
    INNER JOIN {{ source('lh_cdm_stg', 'HANA_DIM_BRANCH') }} DB
        ON FDIL.CUSTOMER_BRANCH_SK = DB.BRANCH_SK
    INNER JOIN {{ source('lh_cdm_stg', 'HANA_DIM_CUSTOMER') }} DC
        ON FDIL.ORDER_BY_CUSTOMER_SK = DC.CUSTOMER_SK  
    LEFT OUTER JOIN category_split MRCS
        ON DS.SA_CD = MRCS.sa_cd
    LEFT OUTER JOIN product_managers DPM
        ON MRCS.mcatm = DPM.PRO_MGR_GRP_CD
    WHERE 
        DS.SUPPLIER_CD NOT IN ('1130518','1230518','1238974')
),
hana_allocations AS (
    SELECT
        PK_HASH_SK                                                          AS pk_hash_sk,
        DIR_INV_LN_DATE_SK                                                  AS date_sk,
        CUSTOMER_BRANCH_SK                                                  AS branch_sk,
        ORDER_BY_CUSTOMER_SK                                                AS customer_sk,
        SUPPLIER_SK                                                         AS supplier_sk,
        PRODUCT_SK                                                          AS product_sk,
        STORE_SK                                                            AS store_sk,
        CUSTOMER_CD                                                         AS customer_cd,
        INTERNAL_SALES_IND                                                  AS internal_sales_ind,
        TO_TIMESTAMP(
            CONCAT(
                CAST(INV_LN_CREATION_DATE AS STRING), ' ',
                SUBSTR(LPAD(CAST(INV_LN_CREATION_TIME AS STRING), 6, '0'), 1, 2), ':',
                SUBSTR(LPAD(CAST(INV_LN_CREATION_TIME AS STRING), 6, '0'), 3, 2), ':',
                SUBSTR(LPAD(CAST(INV_LN_CREATION_TIME AS STRING), 6, '0'), 5, 2)
            ),
            'yyyyMMdd HH:mm:ss'
        )                                                                   AS transaction_date,
        CASE
            WHEN (MGR_TYP = 'P') THEN NULL 
            ELSE 
                CASE
                    WHEN (PRO_MGR_GRP_CD IS NULL OR trim(PRO_MGR_GRP_CD) = '' ) THEN 'Unknown' 
                    ELSE PRO_MGR_GRP_CD 
                END 
        END                                                                 AS category_manager_cd,
        CASE
            WHEN (MGR_TYP = 'P') THEN NULL 
            ELSE 
                CASE
                    WHEN (PRO_MGR_NM IS NULL OR trim(PRO_MGR_NM) = '' ) THEN 'Unknown' 
                    ELSE PRO_MGR_NM 
                END 
        END                                                                 AS category_manager_nm,
        CASE
            WHEN(TRIM(GENERAL_MANAGER_SEGMENT_NM) IS NULL or TRIM(GENERAL_MANAGER_SEGMENT_NM)='') THEN 'Unknown' 
            ELSE TRIM(GENERAL_MANAGER_SEGMENT_NM) 
        END                                                                 AS segment_general_manager_nm,
        CASE
            WHEN(TRIM(HEAD_OF_MERCHANDISE_SEGMENT_NM) IS NULL or TRIM(HEAD_OF_MERCHANDISE_SEGMENT_NM)='') THEN 'Unknown' 
            ELSE TRIM(HEAD_OF_MERCHANDISE_SEGMENT_NM) 
        END                                                                 AS segment_head_of_merchandise_nm,
        CASE
            WHEN (MGR_TYP = 'P') THEN NULL 
            ELSE 
                CASE
                    WHEN (GENERAL_MANAGER_NM IS NULL OR trim(GENERAL_MANAGER_NM) = '' ) THEN 'Unknown' 
                    ELSE GENERAL_MANAGER_NM 
                END 
        END                                                                 AS general_manager_nm,
        CASE
            WHEN(TRIM(HEAD_OF_MERCHANDISE_NM) IS NULL or TRIM(HEAD_OF_MERCHANDISE_NM)='') THEN 'Unknown' 
            ELSE TRIM(HEAD_OF_MERCHANDISE_NM) 
        END                                                                 AS head_of_merchandise_nm,
        CASE
            WHEN(TRIM(FRESH_FLAG) IS NULL or TRIM(FRESH_FLAG)='') THEN 'Non Fresh' 
            ELSE TRIM(FRESH_FLAG) 
        END                                                                 AS fresh_flag,
        CASE
            WHEN(TRIM(TOBACCO_FLAG) IS NULL or TRIM(TOBACCO_FLAG)='') THEN 'Non Tobacco' 
            ELSE TRIM(TOBACCO_FLAG) 
        END                                                                 AS tobacco_flag,
        PROPRIETARY_BREAD_FLAG                                              AS proprietary_bread_flag,
        PROMO_PRICE_IND_DESC                                                AS promotion_price_ind,
        SUM(CHARGE_THROUGH_SALES)                                           AS charge_through_sales_xmt,
        SUM(CHARGE_THROUGH_COGS)                                            AS charge_through_cogs_xmt,
        CASE
            WHEN (MGR_TYP = 'C') THEN NULL 
            ELSE 
                CASE
                    WHEN (PRO_MGR_GRP_CD IS NULL OR trim(PRO_MGR_GRP_CD) = '' ) THEN 'Unknown' 
                    ELSE PRO_MGR_GRP_CD 
                END 
        END                                                                 AS private_label_code,
        CASE
            WHEN (MGR_TYP = 'C') THEN NULL 
            ELSE 
                CASE
                    WHEN (PRO_MGR_NM IS NULL OR trim(PRO_MGR_NM) = '' ) THEN 'Unknown' 
                    ELSE PRO_MGR_NM 
            END 
        END                                                                 AS private_label_pdm,
        CASE
            WHEN (MGR_TYP = 'C') THEN NULL 
            ELSE 
                CASE
                    WHEN (GENERAL_MANAGER_NM IS NULL OR trim(GENERAL_MANAGER_NM) = '' ) THEN 'Unknown' 
                    ELSE GENERAL_MANAGER_NM 
                END 
        END                                                                 AS final_private_label_gm,
        CASE
            WHEN (MGR_TYP IS NULL OR MGR_TYP = '' ) THEN 'C' 
            ELSE LTRIM(MGR_TYP) 
        END                                                                 AS mgr_typ,
        SUPPLIER_CD                                                         AS supplier_cd,
        SUPPLIER_NM                                                         AS supplier_nm,
        BRANCH_NUM                                                          AS warehouse,
        CURRENT_TIMESTAMP()                                                 AS sink_modified_on,
        CREATED_DT                                                          AS created_dt,
        CREATED_BY                                                          AS created_by,
        UPDATED_DT                                                          AS updated_dt,
        UPDATED_BY                                                          AS updated_by,
        SOURCE_SYSTEM_CD                                                    AS source_system_cd

    FROM hana_allocations_base
    GROUP BY
        PK_HASH_SK,
        DIR_INV_LN_DATE_SK,
        CUSTOMER_BRANCH_SK,
        ORDER_BY_CUSTOMER_SK,
        SUPPLIER_SK,
        PRODUCT_SK,
        STORE_SK,
        CUSTOMER_CD,
        INTERNAL_SALES_IND,
        PRO_MGR_GRP_CD,
        PRO_MGR_NM,
        GENERAL_MANAGER_SEGMENT_NM,
        HEAD_OF_MERCHANDISE_SEGMENT_NM,
        GENERAL_MANAGER_NM,
        HEAD_OF_MERCHANDISE_NM,
        FRESH_FLAG,
        TOBACCO_FLAG,
        PROPRIETARY_BREAD_FLAG,
        PROMO_PRICE_IND_DESC,
        SOURCE_SYSTEM_CD,
        INV_LN_CREATION_DATE,
        INV_LN_CREATION_TIME,
        SUPPLIER_CD,
        SUPPLIER_NM,
        BRANCH_NUM,
        MGR_TYP,
        CREATED_DT,
        CREATED_BY,
        UPDATED_DT,
        UPDATED_BY,
        SOURCE_SYSTEM_CD,
        CURRENT_TIMESTAMP()
),

------------------------------------------------ D365 ------------------------------------------------
---------------- d365 source facts ----------------
deduped_mth AS (
    SELECT *
    FROM (
        SELECT *, row_number() OVER (PARTITION BY refsalesid ORDER BY SinkCreatedOn DESC) AS rn
        FROM {{ source('lh_sc_d365', 'metcbctinvoiceheadertable') }}
    ) k
    WHERE
        rn = 1
        AND refsalesid IS NOT NULL
        AND error = 0
),
ct_invoice_lines_d365 AS (
    SELECT
        mth.recid,
        mth.customeraccount,
        mtc.inventlocationid,
        mth.vendoraccount,
        mth.transactiondate,
        mtc.amount,
        mth.vendinvoiceamtinclgst,
        mth.refsalesid,
        mth.dataareaid,
        mtc.SinkModifiedOn
    FROM deduped_mth AS mth
    LEFT JOIN {{ source('lh_sc_d365', 'metcbctinvoiceline') }} mtc
        ON mtc.headernumber = mth.number
        AND mtc.recid = mth.recid
    WHERE
        mth.dataareaid = '1000'
        -- AND mtc.dataareaid = '1000'
        -- AND mtc.vendcusttype = 1 -- filter for customer Charge Through lines
),

---------------- d365 enriched with hana reference tables ----------------
enriched_ct_lines AS (
    SELECT
        ct.customeraccount,
        ct.inventlocationid,
        ct.vendoraccount,
        ct.transactiondate,
        ct.dataareaid,
        dv.supplier_cd,
        dv.supplier_nm,
        dv.sa_cd,
        dv.sa_nm,
        cs.mcatm,
        cs.mrper,
        -- calculate allocated sales amount
        CASE
            WHEN cs.mrper IS NULL
            THEN ct.amount
            ELSE (ct.amount * cs.mrper / 100)
        END AS charge_through_sales,
        CASE
            WHEN cs.mcatm = 'IN0F7P'
            THEN 'Proprietary Bread'
            ELSE 'NON Proprietary Bread'
        END AS proprietary_bread_flag,
        ct.amount AS ct_sales_amount,
        ct.vendinvoiceamtinclgst AS charge_through_cogs,
        -- Product manager attributes
        pm.PRO_MGR_SK,
        pm.PRO_MGR_GRP_CD,
        pm.PRO_MGR_CD,
        pm.PRO_MGR_NM,
        pm.GENERAL_MANAGER_NM,
        pm.HEAD_OF_MERCHANDISE_NM,
        pm.MGR_TYP,
        pm.GENERAL_MANAGER_SEGMENT_NM,
        pm.HEAD_OF_MERCHANDISE_SEGMENT_NM,
        pm.FRESH_FLAG,
        pm.TOBACCO_FLAG,
        -- for later joins
        ct.refsalesid,
        ct.SinkModifiedOn

    FROM ct_invoice_lines_d365 ct
    INNER JOIN {{ ref('dim_vendor') }} dv
        ON dv.supplier_cd = ct.vendoraccount
        AND dv.assigned_wh = ct.inventlocationid
    LEFT OUTER JOIN category_split cs
        ON dv.sa_cd = cs.sa_cd
    LEFT OUTER JOIN product_managers pm
        ON cs.mcatm = pm.PRO_MGR_GRP_CD
    WHERE 
        dv.supplier_cd NOT IN ('1130518', '1230518', '1238974')
),

---------------- d365 allocations ----------------
d365_allocations AS (
    SELECT
        {{ 
            generate_hash_key([
                'cdl_d.date_sk',
                'cdl_l.location_sk',
                'cdl_c.customer_sk',
                'cdl_v.vendor_sk',
                'ect.transactiondate',
                'ect.inventlocationid',
                'ect.customeraccount',
                'ect.vendoraccount',
                'ect.refsalesid',
                'ect.MGR_TYP'
            ])
        }}                                                              AS pk_hash_sk,
        cdl_d.date_sk                                                   AS date_sk,
        cdl_l.location_sk                                               AS location_sk,
        cdl_c.customer_sk                                               AS customer_sk,
        cdl_v.vendor_sk                                                 AS vendor_sk,
        cdl_c.store_sk                                                  AS store_sk,
        ect.transactiondate                                             AS transaction_date,
        ect.inventlocationid                                            AS warehouse,
        ect.customeraccount                                             AS customer_account,
        ect.vendoraccount                                               AS vendor_account,
        ect.supplier_cd                                                 AS supplier_cd,
        ect.supplier_nm                                                 AS supplier_nm,
        CASE
            WHEN ect.MGR_TYP = 'P' THEN NULL
            ELSE CASE
                WHEN (ect.PRO_MGR_GRP_CD IS NULL OR TRIM(ect.PRO_MGR_GRP_CD) = '') THEN 'Unknown'
                ELSE ect.PRO_MGR_GRP_CD
            END
        END                                                         AS category_manager_cd,
        CASE
            WHEN ect.MGR_TYP = 'P' THEN NULL
            ELSE CASE
                WHEN (ect.PRO_MGR_NM IS NULL OR TRIM(ect.PRO_MGR_NM) = '') THEN 'Unknown'
                ELSE ect.PRO_MGR_NM
            END
        END                                                         AS category_manager_nm,
        CASE
            WHEN (TRIM(ect.GENERAL_MANAGER_SEGMENT_NM) IS NULL OR TRIM(ect.GENERAL_MANAGER_SEGMENT_NM) = '')
            THEN 'Unknown'
            ELSE TRIM(ect.GENERAL_MANAGER_SEGMENT_NM)
        END                                                         AS segment_general_manager_nm,
        CASE
            WHEN (TRIM(ect.HEAD_OF_MERCHANDISE_SEGMENT_NM) IS NULL OR TRIM(ect.HEAD_OF_MERCHANDISE_SEGMENT_NM) = '')
            THEN 'Unknown'
            ELSE TRIM(ect.HEAD_OF_MERCHANDISE_SEGMENT_NM)
        END                                                         AS segment_head_of_merchandise_nm,
        CASE
            WHEN MGR_TYP = 'P' THEN NULL
            ELSE CASE
                WHEN (ect.GENERAL_MANAGER_NM IS NULL OR TRIM(ect.GENERAL_MANAGER_NM) = '') THEN 'Unknown'
                ELSE ect.GENERAL_MANAGER_NM
            END
        END                                                         AS general_manager_nm,
        CASE
            WHEN (TRIM(ect.HEAD_OF_MERCHANDISE_NM) IS NULL OR TRIM(ect.HEAD_OF_MERCHANDISE_NM) = '')
            THEN 'Unknown'
            ELSE TRIM(ect.HEAD_OF_MERCHANDISE_NM)
        END                                                         AS head_of_merchandise_nm,
        CASE
            WHEN (TRIM(ect.FRESH_FLAG) IS NULL OR TRIM(ect.FRESH_FLAG) = '')
            THEN 'NON Fresh'
            ELSE TRIM(ect.FRESH_FLAG)
        END                                                         AS final_fresh_flag,
        CASE
            WHEN (TRIM(ect.TOBACCO_FLAG) IS NULL OR TRIM(ect.TOBACCO_FLAG) = '')
            THEN 'NON Tobacco'
            ELSE TRIM(ect.TOBACCO_FLAG)
        END                                                         AS final_tobacco_flag,
        ect.PROPRIETARY_BREAD_FLAG                                      AS proprietary_bread_flag,
        SUM(ect.charge_through_sales)                                   AS charge_through_sales_xmt,
        SUM(ect.charge_through_cogs)                                    AS sum_charge_through_cogs,
        CASE
            WHEN ect.MGR_TYP = 'C' THEN NULL
            ELSE CASE
                WHEN (ect.PRO_MGR_GRP_CD IS NULL OR TRIM(ect.PRO_MGR_GRP_CD) = '') THEN 'Unknown'
                ELSE ect.PRO_MGR_GRP_CD
            END
        END                                                         AS private_label_code,
        CASE
            WHEN ect.MGR_TYP = 'C' THEN NULL
            ELSE CASE
                WHEN (ect.PRO_MGR_NM IS NULL OR TRIM(ect.PRO_MGR_NM) = '') THEN 'Unknown'
                ELSE ect.PRO_MGR_NM
            END
        END                                                         AS private_label_pdm,
        CASE
            WHEN ect.MGR_TYP = 'C' THEN NULL
            ELSE CASE
                WHEN (ect.GENERAL_MANAGER_NM IS NULL OR TRIM(ect.GENERAL_MANAGER_NM) = '') THEN 'Unknown'
                ELSE ect.GENERAL_MANAGER_NM
            END
        END                                                         AS final_private_label_gm,
        CASE
            WHEN (ect.MGR_TYP IS NULL OR ect.MGR_TYP = '') THEN 'C'
            ELSE LTRIM(ect.MGR_TYP)
        END                                                         AS mgr_typ,
        'External'                                                  AS internal_sales_ind,
        'Non-Promo'                                                 AS promo_price_ind_desc,
        ect.SinkModifiedOn

    FROM enriched_ct_lines ect

    LEFT JOIN {{ source('lh_sc_d365', 'custinvoicejour') }} cij
        ON cij.salesid = ect.refsalesid
    LEFT JOIN {{ ref('dim_date') }} cdl_d 
        ON cdl_d.greg_date = cij.invoicedate
    LEFT JOIN {{ ref('dim_location') }} cdl_l 
        ON cdl_l.branch_num = ect.inventlocationid
    LEFT JOIN {{ ref('dim_customer') }} cdl_c
        ON cdl_c.customer_cd = ect.customeraccount
    LEFT JOIN {{ ref('dim_vendor') }} cdl_v
        ON cdl_v.supplier_cd = ect.vendoraccount
        AND cdl_v.assigned_wh = ect.inventlocationid

    GROUP BY
        pk_hash_sk,
        cdl_d.date_sk,
        cdl_l.location_sk,
        cdl_c.customer_sk,
        cdl_v.vendor_sk,
        cdl_c.store_sk,  
        ect.customeraccount,
        ect.inventlocationid,
        ect.vendoraccount,
        ect.transactiondate,
        ect.supplier_cd,
        ect.supplier_nm,
        pro_mgr_grp_cd,
        pro_mgr_nm,
        general_manager_segment_nm,
        head_of_merchandise_segment_nm,
        general_manager_nm,
        head_of_merchandise_nm,
        fresh_flag,
        tobacco_flag,
        proprietary_bread_flag,
        mgr_typ,
        ect.SinkModifiedOn
)

SELECT 

    pk_hash_sk,
    COALESCE(date_sk, -1)           AS date_sk,  
    COALESCE(branch_sk, -1)         AS location_sk,   
    COALESCE(customer_sk, -1)       AS customer_sk,      
    COALESCE(supplier_sk, -1)       AS vendor_sk,
    COALESCE(store_sk, -1)          AS store_sk,   
    transaction_date,
    warehouse, -- inventlocationid/branch_num from dim_location
    customer_cd AS customer_account, -- not mapped in HANA
    supplier_cd AS vendor_account, -- vendor_account from d365 joined on supplier_cd, so this effectively a duplicate column?
    supplier_cd,
    supplier_nm,      
    category_manager_cd,    
    category_manager_nm,
    segment_general_manager_nm,
    segment_head_of_merchandise_nm,
    general_manager_nm,    
    head_of_merchandise_nm,      
    fresh_flag AS final_fresh_flag,      
    tobacco_flag AS final_tobacco_flag,    
    proprietary_bread_flag,      
    charge_through_sales_xmt,     
    charge_through_cogs_xmt AS sum_charge_through_cogs,    
    private_label_code,    
    private_label_pdm,   
    final_private_label_gm,      
    mgr_typ,     
    internal_sales_ind,   
    promotion_price_ind AS promo_price_ind_desc,
    -- metadata
    sink_modified_on,
    created_dt,
    created_by,
    updated_dt,
    updated_by,
    source_system_cd

FROM hana_allocations

UNION ALL 

SELECT 

    pk_hash_sk,
    COALESCE(date_sk, -1)           AS date_sk,  
    COALESCE(location_sk, -1)         AS location_sk,   
    COALESCE(customer_sk, -1)       AS customer_sk,      
    COALESCE(vendor_sk, -1)       AS vendor_sk,
    COALESCE(store_sk, -1)          AS store_sk,   
    transaction_date,          
    warehouse,   
    customer_account,    
    vendor_account,    
    supplier_cd,
    supplier_nm,      
    category_manager_cd,    
    category_manager_nm,
    segment_general_manager_nm,
    segment_head_of_merchandise_nm,
    general_manager_nm,    
    head_of_merchandise_nm,      
    final_fresh_flag,      
    final_tobacco_flag,    
    proprietary_bread_flag,      
    charge_through_sales_xmt,     
    sum_charge_through_cogs,    
    private_label_code,    
    private_label_pdm,   
    final_private_label_gm,      
    mgr_typ,     
    internal_sales_ind,   
    promo_price_ind_desc,
    -- metadata
    SinkModifiedOn                                                  AS sink_modified_on,
    CURRENT_TIMESTAMP()                                             AS created_dt,
    CURRENT_TIMESTAMP()                                             AS updated_dt,
    {{ var('platform_created_by_default') }}                        AS created_by,
    {{ var('platform_created_by_default') }}                        AS updated_by,
    {{ var('source_system_cd_d365') }}                              AS source_system_cd

FROM d365_allocations