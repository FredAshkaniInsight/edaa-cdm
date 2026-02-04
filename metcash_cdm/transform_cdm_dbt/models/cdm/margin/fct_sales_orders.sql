{{
    config(
        materialized='incremental',
        unique_key='pk_hash_sk',
        incremental_strategy='merge',
        merge_exclude_columns=['created_dt', 'created_by'],
        pre_hook=[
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
            ) }}',

            '{{ handle_unknown_dimension(
                "`lh_cdm_cmn`.`dim_customer`",
                id_column="customer_sk",
                id_value=-1,
                columns_list=["customer_cd", "created_dt", "updated_dt"],
                values_list=["\'unknown\'", "current_timestamp()", "current_timestamp()"]
            ) }}',

            '{{ handle_unknown_dimension(
                "`lh_cdm_cmn`.`dim_vendor`",
                id_column="vendor_sk",
                id_value=-1,
                columns_list=["supplier_nm", "created_dt", "updated_dt"],
                values_list=["\'unknown\'", "current_timestamp()", "current_timestamp()"]
            ) }}'
        ]    
    )
}}

WITH salestable AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'salestable') }}
),

salesline AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'salesline') }}
),

metsalesline AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'metsalesline') }}
),

metsalestable AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'metsalestable') }}
),

logisticspostaladdress AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'logisticspostaladdress') }}
),

mcrreturnsalestable AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'mcrreturnsalestable') }}
),

inventdim AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'inventdim') }}
),

hcmworker AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'hcmworker') }}
),

dirpartytable AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'dirpartytable') }}
),

retailsalesline AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'retailsalesline') }}
),

globaloptionsetmetadata AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'GlobalOptionsetMetadata') }}
),

markuptrans AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'markuptrans') }}
),

dim_location AS (
    SELECT *
    FROM {{ ref('dim_location') }}
    WHERE active_flag = 'Y'
),

dim_customer AS (
    SELECT *
    FROM {{ ref('dim_customer') }}
    WHERE active_flag = 'Y'
),

dim_item AS (
    SELECT *
    FROM {{ ref('dim_item') }}
    WHERE active_flag = 'Y'
),

dim_vendor AS (
    SELECT *
    FROM {{ ref('dim_vendor') }}
    WHERE active_flag = 'Y'
),

final AS (
    SELECT
        {{ generate_hash_key([
            'st.dataareaid',
            'sl.inventtransid'
        ]) }} AS pk_hash_sk,

        -- Surrogate Keys
        {{ generate_date_surrogate_key('st.createddatetime') }} AS date_sk,
        COALESCE(dl.location_sk, -1) AS location_sk,
        COALESCE(dc.customer_sk, -1) AS customer_sk,
        COALESCE(di.item_sk, -1) AS item_sk,
        COALESCE(dv.vendor_sk, -1) AS vendor_sk,

        -- Keys
        st.dataareaid AS data_area_id,
        st.salesid AS sales_id,
        sl.linenum AS order_number_line,
        sl.inventtransid AS invent_trans_id,

        -- Order Fields
        st.salesoriginid AS sales_origin_id,
        st.intercompanyorder AS inter_company_order,
        st.currencycode AS currency_code,
        COALESCE(gom_orderprocessingstatus.LocalizedLabel, 'Unknown') AS order_processing_status,
        COALESCE(gom_salesstatus.LocalizedLabel, 'Unknown') AS sales_status,
        st.custaccount AS cust_account,
        st.customerref AS customer_ref,
        st.invoiceaccount AS invoice_account,
        sl.salescategory AS category_code,
        sl.salesunit AS sales_unit,
        CASE WHEN msl.substitutioncode = 0 THEN 'N'
             ELSE 'Y'
        END AS item_substitute_flag,
        msl.substitutioncode AS substitution_code,
        CASE WHEN sl.isfreeitemline = 0 THEN 'N'
             WHEN sl.isfreeitemline = 1 THEN 'Y'
        END AS is_bonus_item,
        CASE WHEN sl.metbrokencaseforclaims = 0 THEN 'N'
             ELSE 'Y'
        END AS broken_case_flag,
        sl.qtyordered AS qty_ordered,
        sl.salesqty AS sold_units_sales_order,
        CASE WHEN sl.pdscwqty = 0 THEN sl.salesqty
             ELSE sl.pdscwqty
        END AS ordered_qty_in_sales_unit,
        sl.salesprice AS unit_price,
        sl.lineamount AS order_line_amount,
        COALESCE((SELECT SUM(value)
         FROM markuptrans mt
         WHERE mt.transtableid = sl.tableid
           AND mt.transrecid = sl.recid
           AND mt.dataareaid = sl.dataareaid), 0) AS line_charge,
        COALESCE((SELECT SUM(value)
         FROM markuptrans mt
         WHERE mt.transtableid = st.tableid
           AND mt.transrecid = st.recid
           AND mt.dataareaid = st.dataareaid), 0) AS header_line_charges,
        msl.valueofduty AS case_inventory_price_including_duty,
        msl.salesunitweight AS sales_unit_weight,
        st.metroute AS met_route,
        st.metroutestopnum AS met_route_stop,
        msl.transferordernumber AS transfer_order_number,
        st.metcreditchecksalesorder AS met_credit_check_sales_order,
        st.metsalesordertype AS met_sales_order_type,
        mst.eventid AS event_id,
        hw.personnelnumber AS sales_responsible_id,
        dpt.name AS sales_rep_name,
        st.salesname AS sales_name,

        -- Dimensional Attributes
        di.cds_item_ind AS cds_item_ind,
        di.prod_mat_nm AS prod_mat_nm,
        di.consumer_unit_qty AS consumer_unit_qty,
        di.contract_bottler_flg AS hist_contract_bottler_flg,
        di.prod_mat_cd AS prod_mat_cd,

        -- Dates
        st.createddatetime AS sales_created_date_time,
        st.modifieddatetime AS sales_modified_date_time,
        st.receiptdaterequested AS receipt_date_requested,
        st.receiptdateconfirmed AS receipt_date_confirmed,
        st.shippingdaterequested AS shipping_date_requested,
        st.shippingdateconfirmed AS shipping_date_confirmed,

        -- User Tracking
        st.createdby AS sales_created_by,
        st.modifiedby AS sales_modified_by,

        -- Metadata
        GREATEST(
            COALESCE(st.sinkmodifiedon, TIMESTAMP('1900-01-01')),
            COALESCE(sl.sinkmodifiedon, TIMESTAMP('1900-01-01')),
            COALESCE(msl.sinkmodifiedon, TIMESTAMP('1900-01-01')),
            COALESCE(mst.sinkmodifiedon, TIMESTAMP('1900-01-01'))
        ) AS sink_modified_on,
        CURRENT_TIMESTAMP() AS created_dt,
        CURRENT_TIMESTAMP() AS updated_dt,
        {{ var('platform_created_by_default') }} AS created_by,
        {{ var('platform_created_by_default') }} AS updated_by,
        {{ var('source_system_cd_d365') }} AS source_system_cd,
        (COALESCE(st.isdelete, false) OR COALESCE(sl.isdelete, false)) AS is_deleted

    FROM salestable st
    JOIN salesline sl
        ON sl.salesid = st.salesid
        AND sl.dataareaid = st.dataareaid
    JOIN metsalesline msl
        ON msl.salesline = sl.recid
        AND msl.dataareaid = sl.dataareaid
    JOIN metsalestable mst
        ON mst.salestable = st.recid
        AND mst.dataareaid = st.dataareaid
    LEFT JOIN logisticspostaladdress lpa
        ON st.deliverypostaladdress = lpa.recid
    LEFT JOIN mcrreturnsalestable mrst
        ON mrst.salestable = st.recid
    LEFT JOIN inventdim idm
        ON sl.inventdimid = idm.inventdimid
    LEFT JOIN hcmworker hw
        ON hw.recid = st.workersalesresponsible
    LEFT JOIN dirpartytable dpt
        ON dpt.recid = hw.person
    LEFT JOIN retailsalesline rsl
        ON rsl.salesline = sl.recid
    LEFT JOIN globaloptionsetmetadata gom_salesstatus
        ON gom_salesstatus.entityname = 'salestable'
        AND gom_salesstatus.optionsetname = 'salesstatus'
        AND gom_salesstatus.option = st.salesstatus
    LEFT JOIN globaloptionsetmetadata gom_salestype
        ON gom_salestype.entityname = 'salestable'
        AND gom_salestype.optionsetname = 'salestype'
        AND gom_salestype.option = st.salestype
    LEFT JOIN globaloptionsetmetadata gom_orderprocessingstatus
        ON gom_orderprocessingstatus.entityname = 'metsalestable'
        AND gom_orderprocessingstatus.optionsetname = 'orderprocessingstatus'
        AND gom_orderprocessingstatus.option = mst.orderprocessingstatus
    LEFT JOIN dim_location dl
        ON dl.branch_num = st.inventlocationid
    LEFT JOIN dim_customer dc
        ON dc.customer_cd = st.custaccount
        AND dc.bus_pillar_cd = dl.bus_pillar_cd -- get business pillar from dim location
    LEFT JOIN dim_item di
        ON di.product_cd = sl.itemid
        AND di.brch_num=st.inventlocationid
        AND di.source_system_cd IN (1, 20)
    LEFT JOIN dim_vendor dv
        ON dv.supplier_cd = di.buyfrom_vendor
        AND dv.assigned_wh = st.inventlocationid
    WHERE st.dataareaid IN ('1000', '2000')
        AND st.salestype = 3  -- Sales orders only
        AND st.metsalesordertype IS NOT NULL -- No missing order types
        AND st.metsalesordertype NOT IN ('CHARGE THROUGH', '') -- No charge through orders
)

SELECT *
FROM final
WHERE sink_modified_on >= COALESCE((SELECT DATE_SUB(MAX(sink_modified_on), 1) FROM {{ this }}), '1900-01-01')