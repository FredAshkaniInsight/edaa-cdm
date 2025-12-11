{{
    config(
        materialized = 'table',
    )
}}

WITH dim_product_alm_denorm as(

    SELECT *
    FROM {{ source('lh_cdm_stg', 'HANA_DIM_PRODUCT_ALM_DENORM') }}
)


SELECT
    PRODUCT_SK                     AS product_sk,
    PRODUCT_CD                     AS product_cd,
    PRODUCT_DESC                   AS product_desc,
    ACTIVE_FLAG                    AS active_flag,
    ITEM_TYPE_CD                   AS item_type_cd,
    ITEM_TYPE_DESC                 AS item_type_desc,
    CORPORATE_BRAND_CD             AS corporate_brand_cd,
    CORPORATE_BRAND_DSC            AS corporate_brand_dsc,
    MSC_SUB_COMM_CD                AS msc_sub_comm_cd,
    MSC_SUB_COMM_NM                AS msc_sub_comm_nm,
    MSC_COMMODITY_CD               AS msc_commodity_cd,
    MSC_COMMODITY_NM               AS msc_commodity_nm,
    MSC_CATEGORY_CD                AS msc_category_cd,
    MSC_CATEGORY_NM                AS msc_category_nm,
    MSC_SECTION_CD                 AS msc_section_cd,
    MSC_SECTION_NM                 AS msc_section_nm,
    SUB_RANGE_CD                   AS sub_range_cd,
    SUB_RANGE_NM                   AS sub_range_nm,
    MSC_DEPT_CD_ORIG               AS msc_dept_cd_orig,
    MSC_DEPT_NM_ORIG               AS msc_dept_nm_orig,
    FINANCE_DEPARTMENT_CD          AS finance_department_cd,
    FINANCE_DEPARTMENT_NM          AS finance_department_nm,
    FP_RETAIL_PRODUCT_CATEGORY_CD  AS fp_retail_product_category_cd,
    TOBACCO_FLAG                   AS tobacco_flag,
    LIQUOR_FLAG                    AS liquor_flag,
    COUNT                          AS count,
    MSO_BRAND                      AS mso_brand,
    CORPORATE_BRAND_TYPE           AS corporate_brand_type,
    PRIVATE_LABEL_TYPE             AS private_label_type,
    CATEGORY_MANAGER               AS category_manager,
    CATEGORY_MANAGER_CODE          AS category_manager_code,
    SEGMENT_GM                     AS segment_gm,
    SEGMENT_HOM                    AS segment_hom,
    PRIVATE_LABEL_GM               AS private_label_gm,
    PRIVATE_LABEL_PDM              AS private_label_pdm,
    PDM_CODE                       AS pdm_code,
    CATEGORY_MANAGER_CODE01        AS category_manager_code01,
    SEGMENT_GM01                   AS segment_gm01,
    SEGMENT_HOM01                  AS segment_hom01,
    GENERAL_MANAGER_NM01           AS general_manager_nm01,
    HOM_NM01                       AS hom_nm01,
    FRESH_FLAG                     AS fresh_flag,
    CDS_ITEM_IND                   AS cds_item_ind,
    PROD_MAT_CD                    AS prod_mat_cd,
    PROD_MAT_NM                    AS prod_mat_nm,
    CONSUMER_UNIT_QTY              AS consumer_unit_qty,
    SLOT_AREA                      AS slot_area,
    PRODUCT_STORAGE_TYP            AS product_storage_typ,
    ORDER_SPLIT_CATEGORY_CD        AS order_split_category_cd,
    BUS_PILLAR_CD                  AS bus_pillar_cd,
    PILLAR_STATE_CD                AS pillar_state_cd,
    BRANCH_NUM                     AS branch_num,
    CONTRACT_BOTTLER_FLG           AS contract_bottler_flg,
    SUPPLIER_CDS_LEVY_AMT          AS supplier_cds_levy_amt,
    ALM_CATEGORY_CD                AS alm_category_cd,
    ALM_CATEGORY_NM                AS alm_category_nm,
    INNER_GTIN                     AS inner_gtin,
    OUTER_GTIN                     AS outer_gtin,
    UNIT_SHAPE_CODE                AS unit_shape_code,
    UNIT_SHAPE_DESC                AS unit_shape_desc,
    DUTY_COUNTRY_OF_ORIGIN         AS duty_country_of_origin,
    GRAPE_VARIETY_CD               AS grape_variety_cd,
    ALCOHOL_STRENGTH_CD            AS alcohol_strength_cd,
    WET_APPLICABLE_IND             AS wet_applicable_ind,
    MAX_ORDER_QTY                  AS max_order_qty,
    PACKAGE_TYPE                   AS package_type,
    PRODUCT_PACK_QTY               AS product_pack_qty

FROM dim_product_alm_denorm