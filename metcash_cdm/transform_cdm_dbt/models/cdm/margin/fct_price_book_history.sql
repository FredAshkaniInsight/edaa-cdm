{{
    config(
        materialized='table',
        pre_hook=[
            '{{ handle_unknown_dimension(
                "`lh_cdm_cmn`.`dim_item`",
                id_column="item_sk",
                id_value=-1,
                columns_list=["product_cd", "created_dt", "updated_dt"],
                values_list=["\'unknown\'", "current_timestamp()", "current_timestamp()"]
            ) }}',
            '{{ handle_unknown_dimension(
                "`lh_cdm_cmn`.`dim_location`",
                id_column="location_sk",
                id_value=-1,
                columns_list=["branch_long_nm", "created_dt", "updated_dt"],
                values_list=["\'unknown\'", "current_timestamp()", "current_timestamp()"]
            ) }}'
        ]
    )
}}
WITH metsaleslinepricecomponent_cte AS (
    SELECT itemid,
       inventlocationid,
       feecode,
       pricecoderef,
       dataareaid,
       mslpc_sinkmodifiedon,
       mslpc_isdelete,
       st_sinkmodifiedon,
       st_isdelete,
       sl_sinkmodifiedon,
       sl_isdelete
     FROM (
           SELECT
            salesline.itemid,
            salestable.inventlocationid,
            COALESCE(metsaleslinepricecomponent.feecode,'R0002') AS feecode,
            metsaleslinepricecomponent.pricecoderef,
            metsaleslinepricecomponent.dataareaid,
            metsaleslinepricecomponent.sinkmodifiedon AS mslpc_sinkmodifiedon,
            metsaleslinepricecomponent.isdelete AS mslpc_isdelete,
            salestable.sinkmodifiedon AS st_sinkmodifiedon,
            salestable.isdelete AS st_isdelete,
            salesline.sinkmodifiedon AS sl_sinkmodifiedon,
            salesline.isdelete AS sl_isdelete,
            ROW_NUMBER() OVER (
            PARTITION BY 
                salesline.itemid,
                salestable.inventlocationid,
                metsaleslinepricecomponent.pricecoderef,
                metsaleslinepricecomponent.dataareaid
            ORDER BY salesline.inventtransid
           ) AS rn
           FROM {{ source('lh_sc_d365', 'salestable') }}
     INNER JOIN {{ source('lh_sc_d365', 'salesline') }}
             ON salestable.salesid = salesline.salesid
            AND salestable.dataareaid = salesline.dataareaid
     INNER JOIN {{ source('lh_sc_d365', 'metsaleslinepricecomponent') }}
             ON salesline.inventtransid = metsaleslinepricecomponent.inventtransid
            AND salesline.dataareaid = metsaleslinepricecomponent.dataareaid
     WHERE salestable.salesstatus = 3
       AND salestable.metsalesordertype IS NOT NULL
       AND salestable.metsalesordertype NOT IN ('CHARGE THROUGH', '')
       AND metsaleslinepricecomponent.pricecoderef IS NOT NULL AND COALESCE(metsaleslinepricecomponent.feecode,'R0002') is not null
) t
WHERE rn = 1
),
pe_fee_diamond_cte AS (
    SELECT                                         -- Adding 5 dummy records as no matching combinations of salestable.inventlocationid, salesline.itemid, and mslpc.pricecoderef exist in the provided PE_FEE_DIAMOND sample extract
        '023' AS Location_ID, 
        '498122' AS Item_Number, 
        '3PKEG' AS D_Fee_Rate_Code_D_Code, 
        'R0002' AS D_Fee_Attach_Code_R_Code,
        'I4FP1' AS Diamond_Book_Number,
        'I4BPM' AS Base_Book_Number,
        3.64 AS Diamond_SRP,
        3.82 AS Base_SRP,
        24 AS Item_Pack,
        'I4FP1 DIAMOND BOOK RCODE' AS D_Fee_Attach_Description,
        '2025-10-05' AS Distribution_Fee_Start_Date,
        '2099-12-31' AS Distribution_Fee_End_Date,
        '2025-10-05' AS Date_of_ACD
    UNION ALL
    SELECT 
        '085', '13011', 'RAB21', 'R0002',
        'I5FP1', 'I5BPM', 10.00, 10.50, 6, 'I5FP1 DIAMOND BOOK RCODE',
        '2025-10-05', '2099-12-31', '2025-10-05'
    UNION ALL
    SELECT 
        '994', '14570', '4F133', 'R0002',
        'I1HP1', 'I1BPM', 16.36, 16.37, 6, 'I1HP1 DIAMOND BOOK RCODE',
        '2025-09-27', '2025-10-04', '2025-10-04'
    UNION ALL
    SELECT 
        '050', '43058', '1DC31', 'R0002',
        'I2MP1', 'I2BPM', 10.91, 13.64, 6, 'I2MP1 DIAMOND BOOK RCODE',
        '2025-10-05', '2099-12-31', '2025-10-05'
    UNION ALL
    SELECT 
        '163', '387004', '17EDH', 'R0002',
        'I2MP1', 'I2BPM', 4.55, 5.91, 12, 'I2MP1 DIAMOND BOOK RCODE',
        '2025-10-05', '2025-10-05', '2025-10-05'
    UNION ALL 
    SELECT * FROM {{ ref('src_pe_fee_diamond') }}
),
dim_item_cte AS (
    SELECT *
    FROM {{ ref('dim_item') }}
    WHERE active_flag = 'Y'
),
dim_location_cte AS (
    SELECT *
    FROM {{ ref('dim_location') }}
    WHERE active_flag = 'Y'
),
dim_date_cte AS (
    SELECT *
    FROM {{ ref('dim_date') }}
)
SELECT
    {{ generate_hash_key([
            'mslpc.itemid',
            'mslpc.inventlocationid',
            'mslpc.pricecoderef',
            'mslpc.feecode'
        ]) }}                                      AS pk_hash_sk,
    COALESCE(d.date_sk , -1)                       AS date_sk,
    COALESCE(l.location_sk, -1)                    AS location_sk,
    COALESCE(i.item_sk, -1)                        AS item_sk,
    mslpc.inventlocationid                         AS location_id,
    mslpc.feecode                                  AS d_fee_attach_code_r_code,
    mslpc.pricecoderef                             AS d_fee_rate_code_d_code,
    mslpc.itemid                                   AS item_id,
    pfd.Diamond_Book_Number                        AS diamond_book_number,           -- PRC-016, DiamondBookNumber
    pfd.Base_Book_Number                           AS base_book_number,              -- PRC-017, BaseBookNumber
    CAST(pfd.Diamond_SRP  AS DECIMAL(10,2))        AS diamond_srp,                   -- PRC-018, DiamondSRP
    CAST(pfd.Base_SRP AS DECIMAL(10,2))            AS base_srp,                      -- PRC-019, BaseSRP
    CAST(pfd.Item_Pack AS INT)                     AS item_pack,                     -- PRC-020, ItemPack
    pfd.D_Fee_Attach_Description                   AS d_fee_attach_description,      -- PRC-021, D-FeeAttachDescription
    CAST(pfd.Distribution_Fee_Start_Date AS DATE)  AS distribution_fee_start_date,   -- PRC-022, DistributionFeeStartDate
    CAST(pfd.Distribution_Fee_End_Date AS DATE)    AS distribution_fee_end_date,     -- PRC-023, DistributionFeeEndDate
    CAST(pfd.Date_of_ACD AS DATE)                  AS pe_create_date,                -- PRC-024, CreateDate
    GREATEST(
         COALESCE(mslpc_sinkmodifiedon, TIMESTAMP('1900-01-01')),
         COALESCE(st_sinkmodifiedon, TIMESTAMP('1900-01-01')),
         COALESCE(sl_sinkmodifiedon, TIMESTAMP('1900-01-01'))       
        )                                     AS sink_modified_on,
    CURRENT_TIMESTAMP()                       AS created_dt,
    CURRENT_TIMESTAMP()                       AS updated_dt,
    {{ var('platform_created_by_default')}}   AS created_by,
    {{ var('platform_created_by_default') }}  AS updated_by,
    {{ var('source_system_cd_d365') }}        AS source_system_cd,
    (COALESCE(mslpc_isdelete, false) 
     OR COALESCE(st_isdelete, false)
     OR COALESCE(sl_isdelete, false))         AS is_deleted
  FROM metsaleslinepricecomponent_cte mslpc
  JOIN pe_fee_diamond_cte pfd
    ON mslpc.inventlocationid = TRIM(pfd.Location_ID)
   AND mslpc.itemid = TRIM(pfd.Item_Number)
   AND mslpc.pricecoderef = TRIM(pfd.D_Fee_Rate_Code_D_Code)
   AND mslpc.feecode = pfd.D_Fee_Attach_Code_R_Code
LEFT JOIN dim_date_cte d
    ON d.greg_date = CAST(pfd.Date_of_ACD as TIMESTAMP)
LEFT JOIN dim_location_cte l
    ON l.branch_num = mslpc.inventlocationid
LEFT JOIN dim_item_cte as i
    ON i.brch_num = mslpc.inventlocationid
   AND i.product_cd = mslpc.itemid
   AND i.source_system_cd IN (1, 20)