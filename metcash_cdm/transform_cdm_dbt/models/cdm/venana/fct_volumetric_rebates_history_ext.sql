{{
    config(
        materialized='table',
     pre_hook = [
            '{{ handle_unknown_dimension(
             "`lh_cdm_cmn`.`dim_location`",
             id_column="location_sk",
             id_value=-1,
             columns_list=["branch_long_nm", "created_dt", "updated_dt"],
             values_list=["\'unknown\'", "current_timestamp()", "current_timestamp()"]    
            ) }}',

           '{{ handle_unknown_dimension(
             "`lh_cdm_cmn`.`dim_item`",
             id_column="item_sk",
             id_value=-1,
             columns_list=["product_cd", "created_dt", "updated_dt"],
             values_list=["\'unknown\'", "current_timestamp()", "current_timestamp()"]    
            )  }}'

        ]
    )
}}

/* The source contains duplicate records that are valid. Adding a row number to each record to allow for differentiation. */
WITH ref_volumetric_rebates_ext AS (
    SELECT ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS row_num, * FROM {{ source('lh_cdm_stg', 'PE_FCT_REPORT_G34R3') }}
),

dim_location AS (
    SELECT * FROM {{ ref('dim_location') }}
    WHERE active_flag = 'Y'
),

dim_item AS (
    SELECT * FROM {{ ref('dim_item') }}
    WHERE active_flag = 'Y'
),

dim_date AS (
    SELECT * FROM {{ ref('dim_date') }}
)

SELECT
    rvre.row_num AS row_num,
    COALESCE(dl.location_sk, -1) AS location_sk,
    COALESCE(di.item_sk, -1) AS item_sk,
    COALESCE(dd.date_sk, -1) AS date_sk,
    rvre.FISC_WK_END_DT_SK AS fisc_wk_end_dt_sk,
    rvre.PRODUCT_SK AS product_sk,
    rvre.BRANCH_SK AS branch_sk,
    rvre.SUPPLIER_SK AS supplier_sk,
    rvre.BUS_PILLAR_CD AS bus_pillar_cd,
    rvre.BRANCH_CODE AS branch_code,
    rvre.FISC_YEAR AS fisc_year,
    rvre.FISC_PERIOD AS fisc_period,
    rvre.BRANCH_NM AS branch_nm,
    rvre.STATE_CD AS state_cd,
    rvre.ITEM_EXCLUSION AS item_exclusion,
    rvre.VENDOR_NO AS vendor_no,
    rvre.VENDOR_NM AS vendor_nm,
    rvre.ITEM_NO AS item_no,
    rvre.ITEM_DESC AS item_desc,
    rvre.REBATE_NO AS rebate_no,
    rvre.REBATE_CD AS rebate_cd,
    rvre.REBATE_DESC AS rebate_desc,
    rvre.REBATE_RATE AS rebate_rate,
    rvre.DOLLAR_OR_PERCENT AS dollar_or_percent,
    rvre.EXT_CATCH_WEIGHT AS ext_catch_weight,
    rvre.CASES AS cases,
    rvre.PURCHASE_VALUE AS purchase_value,
    rvre.REBATE_AMOUNT AS rebate_amount,
    rvre.GST AS gst,
    rvre.EXTENDED_TOTAL AS extended_total,
    rvre.CLAIM_NO AS claim_no,
    rvre.GENERIC_FLG AS generic_flg,
    rvre.METCASH_ITEM_TYPE AS metcash_item_type,
    rvre.ITEM_TYPE_DESC AS item_type_desc,
    rvre.CLASS_CD AS class_cd,
    rvre.ITEM_CLASS_DESC AS item_class_desc,
    rvre.PO_NO AS po_no,
    rvre.RECEIVER AS receiver,
    rvre.CREATED_DT AS created_dt,
    rvre.CREATED_BY AS created_by,
    rvre.UPDATED_DT AS updated_dt,
    rvre.UPDATED_BY AS updated_by,
    rvre.rec_counter AS rec_counter,
    rvre.P_YEAR AS p_year,
    rvre.P_MONTH AS p_month,
    rvre.P_DATE AS p_date
FROM ref_volumetric_rebates_ext AS rvre
LEFT JOIN dim_location AS dl
    ON dl.branch_num = rvre.BRANCH_CODE
LEFT JOIN dim_item AS di
    ON di.product_cd = rvre.ITEM_NO
    AND di.brch_num = rvre.BRANCH_CODE
    AND di.source_system_cd IN (1, 20)
LEFT JOIN dim_date AS dd
    ON dd.date_sk = rvre.FISC_WK_END_DT_SK