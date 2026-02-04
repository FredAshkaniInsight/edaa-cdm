{{ config(
    materialized = 'incremental',
    incremental_strategy = 'merge',
    unique_key = ['pk_hash_sk'],
    merge_exclude_columns=['created_dt', 'created_by'],
    pre_hook = [
       "SET spark.sql.legacy.parquet.datetimeRebaseModeInWrite = LEGACY",
       "SET spark.sql.legacy.parquet.datetimeRebaseModeInRead = LEGACY",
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
          ) }}'
     ]
) }}

WITH inventtransfertable AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'inventtransfertable') }}
),

met_inventtransfertableext AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'metinventtransfertableext') }}
),

inventtransferline AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'inventtransferline') }}
),

whs_inventtransferline AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'whsinventtransferline') }}
),

met_inventtransferline AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'metinventtransferline') }}
),

pds_catchweightitem AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'pdscatchweightitem') }}
),

inventtransorigin AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'inventtransorigin') }}
),

inventtrans AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'inventtrans') }}
),

dim_location AS (
    SELECT *
    FROM {{ ref('dim_location') }}
    WHERE active_flag = 'Y'
),

dim_item AS (
    SELECT *
    FROM {{ ref('dim_item') }}
    WHERE active_flag = 'Y'
),

dim_date AS (
    SELECT *
    FROM {{ ref('dim_date') }}
),

dim_customer AS (
    SELECT *
    FROM {{ ref('dim_customer') }}
    WHERE active_flag = 'Y'
),

final AS (
    SELECT 
        {{ generate_hash_key([
            'itt.TransferId',
            'itt.dataareaid'
        ]) }} AS pk_hash_sk,
        COALESCE(dl_frm.location_sk, -1) AS location_from_sk,
        COALESCE(dl_to.location_sk, -1) AS location_to_sk,
        COALESCE(di.item_sk, -1) AS item_sk,
        COALESCE(dd_rec.date_sk, -1) AS receipt_date_sk,
        COALESCE(dd_shp.date_sk, -1) AS ship_date_sk,
        COALESCE(dc.customer_sk, -1) AS customer_sk,
        itt.recid AS record_id,
        itt.ShipDate AS ship_date,
        itt.ReceiveDate AS receive_date,
        itt.InventLocationIdFrom AS invent_location_id_from,
        itt.InventLocationIdTo AS invent_location_id_to,
        itl.ItemId AS item_id,
        itt.TransferId AS transfer_number,
        itt.TransferStatus AS transfer_status,
        itt.InventLocationIdTransit AS transit_warehouse,
        mitte.TransferType AS transfer_type,
        mitte.AppointmentId AS appointment_id,
        mitte.AppointmentStartDateTime AS appointment_start_date_time,
        mitte.AppointmentEndDateTime AS appointment_end_date_time,
        itl.QtyTransfer AS transfer_qty,
        witl.PackingQty AS packing_qty,
        mitl.ItemType AS item_type,
        mitl.WarehouseCategory AS warehouse_category,
        mitl.Cases AS case_qty,
        mitl.BrokenCase AS broken_case,
        itl.LineNum AS line_number,
        mitl.SalesId AS sales_order_number,
        itl.PdsCWQtyTransfer AS cw_transfer_qty,
        pcwi.PdsCWUnitId AS cw_unit,
        itl.UnitId AS inventory_unit,
        itl.QtyShipped AS shipped_qty,
        itl.QtyRemainShip AS remaining_qty,
        itl.QtyReceived AS received_qty,
        it.CostAmountPosted AS cost_amount,
        NULL AS upsert_flag,
        GREATEST(
            COALESCE(itt.sinkmodifiedon, TIMESTAMP('1900-01-01')),
            COALESCE(mitl.sinkmodifiedon, TIMESTAMP('1900-01-01'))
        ) AS sink_modified_on,
        CURRENT_TIMESTAMP() AS created_dt,
        CURRENT_TIMESTAMP() AS updated_dt,
        {{ var('platform_created_by_default') }} AS created_by,
        {{ var('platform_created_by_default') }} AS updated_by,
        {{ var('source_system_cd_d365') }} AS source_system_cd,
        (COALESCE(itt.isdelete, false) OR COALESCE(itl.isdelete, false)) AS is_deleted
    FROM inventtransfertable AS itt
    LEFT JOIN inventtransferline as itl ON itl.TransferId = itt.TransferId
        AND itl.dataareaid = itt.dataareaid
        AND itt.recid = itl.recid 
    -- lookup tables
    LEFT JOIN inventtransorigin as ito
        ON ito.InventTransId = itl.InventTransId
        AND ito.dataareaid = itl.dataareaid
    LEFT JOIN met_inventtransferline as mitl
        ON mitl.InventTransferLine = itl.RecId
        AND mitl.dataareaid = itl.dataareaid
    LEFT JOIN met_inventtransfertableext as mitte
        ON mitte.InventTransferTable = itt.RecId
        AND mitte.dataareaid = itt.dataareaid
    LEFT JOIN inventtrans as it
        ON it.InventTransOrigin = ito.RecId
        AND it.dataareaid = ito.dataareaid
    LEFT JOIN pds_catchweightitem as pcwi
        ON pcwi.ItemId = itl.ItemID
        AND pcwi.dataareaid = itl.dataareaid
    LEFT JOIN whs_inventtransferline as witl
        ON witl.InventTransferLine = itl.RecId
        AND witl.dataareaid = itl.dataareaid 
    -- dim tables
    LEFT JOIN dim_location AS dl_frm
        ON dl_frm.branch_num = itt.InventLocationIdFrom
    LEFT JOIN dim_location AS dl_to
        ON dl_to.branch_num = itt.InventLocationIdTo
    LEFT JOIN dim_item AS di
        ON di.product_cd = itl.ItemId
        AND di.brch_num = itt.InventLocationIdTo
        AND di.source_system_cd IN (1, 20)
    LEFT JOIN dim_date AS dd_rec
        ON dd_rec.GREG_DATE = itl.receivedate
    LEFT JOIN dim_date AS dd_shp
        ON dd_shp.GREG_DATE = itl.shipdate
   LEFT JOIN dim_customer AS dc
       ON dc.customer_cd = mitte.InternalCustomer
       AND dc.bus_pillar_cd = dl_to.bus_pillar_cd
    WHERE itt.TransferStatus = 2 -- created = 0, shipped = 1, received = 2
)

SELECT *
FROM final
WHERE sink_modified_on >= COALESCE((SELECT DATE_SUB(MAX(sink_modified_on), 1) FROM {{ this }}), '1900-01-01')