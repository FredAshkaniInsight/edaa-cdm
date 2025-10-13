# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   }
# META }

# MARKDOWN ********************

# [comment]: # (Attach Default Lakehouse Markdown Cell)
# # 📌 Attach Default Lakehouse
# ❗**Note the code in the cell that follows is required to programatically attach the lakehouse and enable the running of spark.sql(). If this cell fails simply restart your session as this cell MUST be the first command executed on session start.**

# CELL ********************

# MAGIC %%configure
# MAGIC {
# MAGIC     "defaultLakehouse": {  
# MAGIC         "name": "lh_cdm_cmn",
# MAGIC     }
# MAGIC }

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# # 📦 Pip
# Pip installs reqired specifically for this template should occur here

# CELL ********************

# No pip installs needed for this notebook

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# # 🔗 Imports

# CELL ********************

from notebookutils import mssparkutils # type: ignore

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# # #️⃣ Functions

# CELL ********************

def pre_execute_notebook(notebook_file):

    try:
        mssparkutils.notebook.run(notebook_file, {{ notebook_timeout }})
        status = 'PreExecute Notebook Executed'
        error = None
    except Exception as e:
        status = 'No PreExecute Notebook Found'
        error = str(e)

    return status

def post_execute_notebook(notebook_file):

    try:
        mssparkutils.notebook.run(notebook_file, {{ notebook_timeout }})
        status = 'PostExecute Notebook Executed'
        error = None
    except Exception as e:
        status = 'No PostExecute Notebook Found'
        error = str(e)

    return status

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# # Pre-Execution Python Script

# MARKDOWN ********************

# # Declare and Execute Pre-Execution Notebook

# CELL ********************

#Read the context of the notebook
notebook_info = mssparkutils.runtime.context

# Extract the currentNotebookName from the dictionary
current_notebook_name = notebook_info.get("currentNotebookName")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Execute Pre-Execute Notebook
preexecute_notebook_name  = current_notebook_name+ ".preexecute"
pre_execute_notebook(preexecute_notebook_name)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# # Declare and Execute SQL Statements

# CELL ********************


sql = '''
CREATE TABLE IF NOT EXISTS lh_cdm_invtry.fct_inventory_sum (
          pk_hash_sk STRING,
          date_sk BIGINT,
          location_sk BIGINT,
          item_sk BIGINT,
          vendor_sk BIGINT,
          dataarea_id STRING,
          inventlocation_id STRING,
          inventsite_id STRING,
          item_id STRING,
          invent_dim_id STRING,
          total_stock_on_hand_in_cases FLOAT,
          total_stock_on_hand_in_units FLOAT,
          qty_stock_on_hand_in_broken_cases DECIMAL(7,0),
          qty_stock_on_hand_in_cases DECIMAL(7,0),
          total_stock_on_hand_value FLOAT,
          stock_on_order_case_qty FLOAT,
          total_stock_on_order_case_value FLOAT,
          total_reserved_cost_value FLOAT,
          on_order_qty_in_units STRING,
          pds_cw_on_order STRING,
          pds_cw_physical_invent STRING,
          pds_cw_reserv_ordered STRING,
          reserv_ordered STRING,
          reserv_physical STRING,
          duty_total STRING,
          on_order_value FLOAT,
          total_sticks FLOAT,
          on_order_full_case FLOAT,
          on_hand_full_cases FLOAT,
          sink_modified_on TIMESTAMP,
          created_dt TIMESTAMP,
          updated_dt TIMESTAMP,
          created_by STRING,
          updated_by STRING,
          source_system_cd INT,
          is_deleted BOOLEAN
      )
      partitioned by (date_sk)'''

for s in sql.split(';\n'):
    spark.sql(s)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


sql = '''
    create or replace temporary view fct_inventory_sum__dbt_tmp as
WITH inventsum_cte AS (
    SELECT *
    FROM lh_sc_d365.inventsum
    WHERE dataareaid IN (1000, 2000)
),
metinventtable_cte AS (
    SELECT cigsleevecontents , ivts.*
      FROM lh_sc_d365.metinventtable m JOIN inventsum_cte ivts
        ON m.itemid = ivts.itemid
       AND m.dataareaid = ivts.dataareaid
     WHERE m.dataareaid IN (1000, 2000)
),
gupitembaseprice_cte AS (
    SELECT * ,  ROW_NUMBER() OVER (PARTITION BY itemid, accountrelation, dataareaid, pricetype ORDER BY createddatetime DESC) AS RankWithinItem
    FROM lh_sc_d365.gupitembaseprice
    WHERE pricetype = '2'
      AND dataareaid IN (1000, 2000)
      AND fromdate <= current_timestamp()
      AND (
            COALESCE(todate, DATE('1900-01-01')) = DATE('1900-01-01')
            OR COALESCE(todate, DATE('1900-01-01')) >= current_timestamp()
          )
),
dim_item_cte AS (
    SELECT * 
    FROM lh_cdm_cmn.dim_item
    WHERE active_flag = 'Y'
),
dim_location_cte AS (
    SELECT *
    FROM lh_cdm_cmn.dim_location
    WHERE active_flag = 'Y'
),
dim_vendor_cte AS (
    SELECT *
    FROM lh_cdm_cmn.dim_vendor
    WHERE active_flag = 'Y'
)
SELECT
    SHA2(CONCAT(COALESCE(CAST(item_id AS STRING), '_null'), '||', COALESCE(CAST(invent_dim_id AS STRING), '_null'), '||', COALESCE(CAST(dataarea_id AS STRING), '_null'), '||', COALESCE(CAST(date_sk AS STRING), '_null')), 256) AS pk_hash_sk,
    date_sk,
    location_sk,
    item_sk,
    vendor_sk, 
    dataarea_id,
    inventlocation_id,
    inventsite_id,
    item_id,
    invent_dim_id,
    total_stock_on_hand_in_cases,
    total_stock_on_hand_in_units,
    qty_stock_on_hand_in_broken_cases,
    qty_stock_on_hand_in_cases,
    total_stock_on_hand_value,
    stock_on_order_case_qty,
    total_stock_on_order_case_value,
    total_reserved_cost_value,
    on_order_qty_in_units,
    pds_cw_on_order,
    pds_cw_physical_invent,
    pds_cw_reserv_ordered,
    reserv_ordered,
    reserv_physical,
    '' AS duty_total, -- placeholder for iteration 2
    on_order_value,
    total_sticks,
    on_order_full_case,
    on_hand_full_cases,
    -- Platform fields
    GREATEST(
        COALESCE(sink_modified_on_ivts, TIMESTAMP('1900-01-01')),
        COALESCE(sink_modified_on_gbp, TIMESTAMP('1900-01-01'))
    )                                                                 AS sink_modified_on,
    CURRENT_TIMESTAMP()                                               AS created_dt,
    CURRENT_TIMESTAMP()                                               AS updated_dt,
    'MANUAL'                          AS created_by,
    'MANUAL'                          AS updated_by,
    20                                AS source_system_cd,
    (COALESCE(isdelete_ivts, false) OR COALESCE(isdelete_gbp, false)) AS is_deleted
FROM (
    SELECT
        CASE 
        WHEN current_timestamp() IS NULL THEN 19000101
        ELSE CAST(DATE_FORMAT(current_timestamp(), 'yyyyMMdd') AS INT)
    END    AS date_sk,
        location_sk,
        item_sk,
        vendor_sk,
        ivts.dataareaid                                             AS dataarea_id,
        ivts.inventlocationid                                       AS inventlocation_id,
        ivts.inventsiteid                                           AS inventsite_id,
        ivts.itemid                                                 AS item_id,
        ivts.inventdimid                                            AS invent_dim_id,
        CAST(SUM(ivts.physicalinvent) AS INT)                       AS total_stock_on_hand_in_cases,
        CAST(SUM(ivts.physicalinvent) / MAX(i.item_pack) AS INT)    AS qty_stock_on_hand_in_cases,
        CAST(SUM(ivts.onorder) / MAX(i.item_pack) AS INT) * MAX(gbp.price) AS total_stock_on_order_case_value,
        (SUM(ivts.physicalinvent) % MAX(i.item_pack))              AS qty_stock_on_hand_in_broken_cases,
        SUM(ivts.physicalinvent)                                    AS total_stock_on_hand_in_units,
        SUM(ivts.reservphysical) / MAX(gbp.price)                   AS total_reserved_cost_value,
        SUM(ivts.physicalinvent) * MAX(gbp.price)                   AS total_stock_on_hand_value,
        CAST(SUM(ivts.onorder) / MAX(i.item_pack) AS INT)           AS stock_on_order_case_qty,
        SUM(ivts.onorder)                                           AS on_order_qty_in_units,
        SUM(ivts.pdscwonorder)                                      AS pds_cw_on_order,
        SUM(ivts.pdscwphysicalinvent)                               AS pds_cw_physical_invent,
        SUM(ivts.pdscwreservordered)                                AS pds_cw_reserv_ordered,
        SUM(ivts.reservordered)                                     AS reserv_ordered,
        SUM(ivts.reservphysical)                                    AS reserv_physical,
        MAX(ivts.sinkmodifiedon)                                    AS sink_modified_on_ivts,
        MAX(gbp.sinkmodifiedon)                                     AS sink_modified_on_gbp,
        MAX(ivts.isdelete)                                          AS isdelete_ivts,
        MAX(gbp.isdelete)                                           AS isdelete_gbp,
        SUM(ivts.onorder) * MAX(gbp.price)                          AS on_order_value,
        (SUM(ivts.physicalinvent) % MAX(i.item_pack)) * MAX(mt.cigsleevecontents)  AS total_sticks,
        SUM(ivts.onorder) / MAX(i.item_pack)                        AS on_order_full_case,
        CAST(SUM(ivts.physicalinvent) / MAX(i.item_pack) AS INT)    AS on_hand_full_cases     
    FROM inventsum_cte ivts
    LEFT JOIN dim_item_cte i
           ON i.brch_num    = ivts.inventlocationid
          AND i.product_cd = ivts.itemid
          AND i.dataareaid = ivts.dataareaid
    LEFT JOIN gupitembaseprice_cte gbp
           ON gbp.itemid = ivts.itemid
          AND gbp.accountrelation = i.buyfrom_vendor
          AND gbp.dataareaid      = ivts.dataareaid
          AND gbp.dataareaid      = i.dataareaid
          AND RankWithinItem =1 -- Multiple records found with same createddate timestamp or same price with different createddate timestamps
    LEFT JOIN metinventtable_cte mt
           ON ivts.inventsiteid   = mt.inventsiteid
          AND ivts.itemid         = mt.itemid
    LEFT JOIN dim_location_cte l
           ON l.branch_num   = ivts.inventlocationid
          AND l.dataarea_id = ivts.dataareaid
         JOIN dim_vendor_cte v
           ON i.buyfrom_vendor       = v.supplier_cd
          AND ivts.inventlocationid = v.assigned_wh
          AND i.dataareaid          = v.dataarea_id
          AND ivts.dataareaid       = v.dataarea_id
    GROUP BY
        date_sk,
        location_sk,
        item_sk,
        vendor_sk,
        ivts.dataareaid,
        ivts.inventlocationid,
        ivts.inventsiteid,
        ivts.itemid,
        ivts.inventdimid
) sub
WHERE date_sk > COALESCE((SELECT MAX(date_sk) FROM lh_cdm_invtry.fct_inventory_sum), '19900101')'''

for s in sql.split(';\n'):
    spark.sql(s)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


sql = '''
    insert into table lh_cdm_invtry.fct_inventory_sum (pk_hash_sk, date_sk, location_sk, item_sk, vendor_sk, dataarea_id, inventlocation_id, inventsite_id, item_id, invent_dim_id, total_stock_on_hand_in_cases, total_stock_on_hand_in_units, qty_stock_on_hand_in_broken_cases, qty_stock_on_hand_in_cases, total_stock_on_hand_value, stock_on_order_case_qty, total_stock_on_order_case_value, total_reserved_cost_value, on_order_qty_in_units, pds_cw_on_order, pds_cw_physical_invent, pds_cw_reserv_ordered, reserv_ordered, reserv_physical, duty_total, on_order_value, total_sticks, on_order_full_case, on_hand_full_cases, sink_modified_on, created_dt, updated_dt, created_by, updated_by, source_system_cd, is_deleted)
    select pk_hash_sk, date_sk, location_sk, item_sk, vendor_sk, dataarea_id, inventlocation_id, inventsite_id, item_id, invent_dim_id, total_stock_on_hand_in_cases, total_stock_on_hand_in_units, qty_stock_on_hand_in_broken_cases, qty_stock_on_hand_in_cases, total_stock_on_hand_value, stock_on_order_case_qty, total_stock_on_order_case_value, total_reserved_cost_value, on_order_qty_in_units, pds_cw_on_order, pds_cw_physical_invent, pds_cw_reserv_ordered, reserv_ordered, reserv_physical, duty_total, on_order_value, total_sticks, on_order_full_case, on_hand_full_cases, sink_modified_on, created_dt, updated_dt, created_by, updated_by, source_system_cd, is_deleted from fct_inventory_sum__dbt_tmp'''

for s in sql.split(';\n'):
    spark.sql(s)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# # 🛑 Execution Stop

# CELL ********************

# Execute Post-Execute Notebook
postexecute_notebook_name  = current_notebook_name + ".postexecute"
post_execute_notebook(postexecute_notebook_name)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

#Exit to prevent spark sql debug cell running 
mssparkutils.notebook.exit("value string")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# # SPARK SQL Cells for Debugging

# CELL ********************

# MAGIC %%sql
# MAGIC CREATE TABLE IF NOT EXISTS lh_cdm_invtry.fct_inventory_sum (
# MAGIC           pk_hash_sk STRING,
# MAGIC           date_sk BIGINT,
# MAGIC           location_sk BIGINT,
# MAGIC           item_sk BIGINT,
# MAGIC           vendor_sk BIGINT,
# MAGIC           dataarea_id STRING,
# MAGIC           inventlocation_id STRING,
# MAGIC           inventsite_id STRING,
# MAGIC           item_id STRING,
# MAGIC           invent_dim_id STRING,
# MAGIC           total_stock_on_hand_in_cases FLOAT,
# MAGIC           total_stock_on_hand_in_units FLOAT,
# MAGIC           qty_stock_on_hand_in_broken_cases DECIMAL(7,0),
# MAGIC           qty_stock_on_hand_in_cases DECIMAL(7,0),
# MAGIC           total_stock_on_hand_value FLOAT,
# MAGIC           stock_on_order_case_qty FLOAT,
# MAGIC           total_stock_on_order_case_value FLOAT,
# MAGIC           total_reserved_cost_value FLOAT,
# MAGIC           on_order_qty_in_units STRING,
# MAGIC           pds_cw_on_order STRING,
# MAGIC           pds_cw_physical_invent STRING,
# MAGIC           pds_cw_reserv_ordered STRING,
# MAGIC           reserv_ordered STRING,
# MAGIC           reserv_physical STRING,
# MAGIC           duty_total STRING,
# MAGIC           on_order_value FLOAT,
# MAGIC           total_sticks FLOAT,
# MAGIC           on_order_full_case FLOAT,
# MAGIC           on_hand_full_cases FLOAT,
# MAGIC           sink_modified_on TIMESTAMP,
# MAGIC           created_dt TIMESTAMP,
# MAGIC           updated_dt TIMESTAMP,
# MAGIC           created_by STRING,
# MAGIC           updated_by STRING,
# MAGIC           source_system_cd INT,
# MAGIC           is_deleted BOOLEAN
# MAGIC       )
# MAGIC       partitioned by (date_sk)

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC     create or replace temporary view fct_inventory_sum__dbt_tmp as
# MAGIC WITH inventsum_cte AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_sc_d365.inventsum
# MAGIC     WHERE dataareaid IN (1000, 2000)
# MAGIC ),
# MAGIC metinventtable_cte AS (
# MAGIC     SELECT cigsleevecontents , ivts.*
# MAGIC       FROM lh_sc_d365.metinventtable m JOIN inventsum_cte ivts
# MAGIC         ON m.itemid = ivts.itemid
# MAGIC        AND m.dataareaid = ivts.dataareaid
# MAGIC      WHERE m.dataareaid IN (1000, 2000)
# MAGIC ),
# MAGIC gupitembaseprice_cte AS (
# MAGIC     SELECT * ,  ROW_NUMBER() OVER (PARTITION BY itemid, accountrelation, dataareaid, pricetype ORDER BY createddatetime DESC) AS RankWithinItem
# MAGIC     FROM lh_sc_d365.gupitembaseprice
# MAGIC     WHERE pricetype = '2'
# MAGIC       AND dataareaid IN (1000, 2000)
# MAGIC       AND fromdate <= current_timestamp()
# MAGIC       AND (
# MAGIC             COALESCE(todate, DATE('1900-01-01')) = DATE('1900-01-01')
# MAGIC             OR COALESCE(todate, DATE('1900-01-01')) >= current_timestamp()
# MAGIC           )
# MAGIC ),
# MAGIC dim_item_cte AS (
# MAGIC     SELECT * 
# MAGIC     FROM lh_cdm_cmn.dim_item
# MAGIC     WHERE active_flag = 'Y'
# MAGIC ),
# MAGIC dim_location_cte AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_cdm_cmn.dim_location
# MAGIC     WHERE active_flag = 'Y'
# MAGIC ),
# MAGIC dim_vendor_cte AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_cdm_cmn.dim_vendor
# MAGIC     WHERE active_flag = 'Y'
# MAGIC )
# MAGIC SELECT
# MAGIC     SHA2(CONCAT(COALESCE(CAST(item_id AS STRING), '_null'), '||', COALESCE(CAST(invent_dim_id AS STRING), '_null'), '||', COALESCE(CAST(dataarea_id AS STRING), '_null'), '||', COALESCE(CAST(date_sk AS STRING), '_null')), 256) AS pk_hash_sk,
# MAGIC     date_sk,
# MAGIC     location_sk,
# MAGIC     item_sk,
# MAGIC     vendor_sk, 
# MAGIC     dataarea_id,
# MAGIC     inventlocation_id,
# MAGIC     inventsite_id,
# MAGIC     item_id,
# MAGIC     invent_dim_id,
# MAGIC     total_stock_on_hand_in_cases,
# MAGIC     total_stock_on_hand_in_units,
# MAGIC     qty_stock_on_hand_in_broken_cases,
# MAGIC     qty_stock_on_hand_in_cases,
# MAGIC     total_stock_on_hand_value,
# MAGIC     stock_on_order_case_qty,
# MAGIC     total_stock_on_order_case_value,
# MAGIC     total_reserved_cost_value,
# MAGIC     on_order_qty_in_units,
# MAGIC     pds_cw_on_order,
# MAGIC     pds_cw_physical_invent,
# MAGIC     pds_cw_reserv_ordered,
# MAGIC     reserv_ordered,
# MAGIC     reserv_physical,
# MAGIC     '' AS duty_total, -- placeholder for iteration 2
# MAGIC     on_order_value,
# MAGIC     total_sticks,
# MAGIC     on_order_full_case,
# MAGIC     on_hand_full_cases,
# MAGIC     -- Platform fields
# MAGIC     GREATEST(
# MAGIC         COALESCE(sink_modified_on_ivts, TIMESTAMP('1900-01-01')),
# MAGIC         COALESCE(sink_modified_on_gbp, TIMESTAMP('1900-01-01'))
# MAGIC     )                                                                 AS sink_modified_on,
# MAGIC     CURRENT_TIMESTAMP()                                               AS created_dt,
# MAGIC     CURRENT_TIMESTAMP()                                               AS updated_dt,
# MAGIC     'MANUAL'                          AS created_by,
# MAGIC     'MANUAL'                          AS updated_by,
# MAGIC     20                                AS source_system_cd,
# MAGIC     (COALESCE(isdelete_ivts, false) OR COALESCE(isdelete_gbp, false)) AS is_deleted
# MAGIC FROM (
# MAGIC     SELECT
# MAGIC         CASE 
# MAGIC         WHEN current_timestamp() IS NULL THEN 19000101
# MAGIC         ELSE CAST(DATE_FORMAT(current_timestamp(), 'yyyyMMdd') AS INT)
# MAGIC     END    AS date_sk,
# MAGIC         location_sk,
# MAGIC         item_sk,
# MAGIC         vendor_sk,
# MAGIC         ivts.dataareaid                                             AS dataarea_id,
# MAGIC         ivts.inventlocationid                                       AS inventlocation_id,
# MAGIC         ivts.inventsiteid                                           AS inventsite_id,
# MAGIC         ivts.itemid                                                 AS item_id,
# MAGIC         ivts.inventdimid                                            AS invent_dim_id,
# MAGIC         CAST(SUM(ivts.physicalinvent) AS INT)                       AS total_stock_on_hand_in_cases,
# MAGIC         CAST(SUM(ivts.physicalinvent) / MAX(i.item_pack) AS INT)    AS qty_stock_on_hand_in_cases,
# MAGIC         CAST(SUM(ivts.onorder) / MAX(i.item_pack) AS INT) * MAX(gbp.price) AS total_stock_on_order_case_value,
# MAGIC         (SUM(ivts.physicalinvent) % MAX(i.item_pack))              AS qty_stock_on_hand_in_broken_cases,
# MAGIC         SUM(ivts.physicalinvent)                                    AS total_stock_on_hand_in_units,
# MAGIC         SUM(ivts.reservphysical) / MAX(gbp.price)                   AS total_reserved_cost_value,
# MAGIC         SUM(ivts.physicalinvent) * MAX(gbp.price)                   AS total_stock_on_hand_value,
# MAGIC         CAST(SUM(ivts.onorder) / MAX(i.item_pack) AS INT)           AS stock_on_order_case_qty,
# MAGIC         SUM(ivts.onorder)                                           AS on_order_qty_in_units,
# MAGIC         SUM(ivts.pdscwonorder)                                      AS pds_cw_on_order,
# MAGIC         SUM(ivts.pdscwphysicalinvent)                               AS pds_cw_physical_invent,
# MAGIC         SUM(ivts.pdscwreservordered)                                AS pds_cw_reserv_ordered,
# MAGIC         SUM(ivts.reservordered)                                     AS reserv_ordered,
# MAGIC         SUM(ivts.reservphysical)                                    AS reserv_physical,
# MAGIC         MAX(ivts.sinkmodifiedon)                                    AS sink_modified_on_ivts,
# MAGIC         MAX(gbp.sinkmodifiedon)                                     AS sink_modified_on_gbp,
# MAGIC         MAX(ivts.isdelete)                                          AS isdelete_ivts,
# MAGIC         MAX(gbp.isdelete)                                           AS isdelete_gbp,
# MAGIC         SUM(ivts.onorder) * MAX(gbp.price)                          AS on_order_value,
# MAGIC         (SUM(ivts.physicalinvent) % MAX(i.item_pack)) * MAX(mt.cigsleevecontents)  AS total_sticks,
# MAGIC         SUM(ivts.onorder) / MAX(i.item_pack)                        AS on_order_full_case,
# MAGIC         CAST(SUM(ivts.physicalinvent) / MAX(i.item_pack) AS INT)    AS on_hand_full_cases     
# MAGIC     FROM inventsum_cte ivts
# MAGIC     LEFT JOIN dim_item_cte i
# MAGIC            ON i.brch_num    = ivts.inventlocationid
# MAGIC           AND i.product_cd = ivts.itemid
# MAGIC           AND i.dataareaid = ivts.dataareaid
# MAGIC     LEFT JOIN gupitembaseprice_cte gbp
# MAGIC            ON gbp.itemid = ivts.itemid
# MAGIC           AND gbp.accountrelation = i.buyfrom_vendor
# MAGIC           AND gbp.dataareaid      = ivts.dataareaid
# MAGIC           AND gbp.dataareaid      = i.dataareaid
# MAGIC           AND RankWithinItem =1 -- Multiple records found with same createddate timestamp or same price with different createddate timestamps
# MAGIC     LEFT JOIN metinventtable_cte mt
# MAGIC            ON ivts.inventsiteid   = mt.inventsiteid
# MAGIC           AND ivts.itemid         = mt.itemid
# MAGIC     LEFT JOIN dim_location_cte l
# MAGIC            ON l.branch_num   = ivts.inventlocationid
# MAGIC           AND l.dataarea_id = ivts.dataareaid
# MAGIC          JOIN dim_vendor_cte v
# MAGIC            ON i.buyfrom_vendor       = v.supplier_cd
# MAGIC           AND ivts.inventlocationid = v.assigned_wh
# MAGIC           AND i.dataareaid          = v.dataarea_id
# MAGIC           AND ivts.dataareaid       = v.dataarea_id
# MAGIC     GROUP BY
# MAGIC         date_sk,
# MAGIC         location_sk,
# MAGIC         item_sk,
# MAGIC         vendor_sk,
# MAGIC         ivts.dataareaid,
# MAGIC         ivts.inventlocationid,
# MAGIC         ivts.inventsiteid,
# MAGIC         ivts.itemid,
# MAGIC         ivts.inventdimid
# MAGIC ) sub
# MAGIC WHERE date_sk > COALESCE((SELECT MAX(date_sk) FROM lh_cdm_invtry.fct_inventory_sum), '19900101')

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC     insert into table lh_cdm_invtry.fct_inventory_sum (pk_hash_sk, date_sk, location_sk, item_sk, vendor_sk, dataarea_id, inventlocation_id, inventsite_id, item_id, invent_dim_id, total_stock_on_hand_in_cases, total_stock_on_hand_in_units, qty_stock_on_hand_in_broken_cases, qty_stock_on_hand_in_cases, total_stock_on_hand_value, stock_on_order_case_qty, total_stock_on_order_case_value, total_reserved_cost_value, on_order_qty_in_units, pds_cw_on_order, pds_cw_physical_invent, pds_cw_reserv_ordered, reserv_ordered, reserv_physical, duty_total, on_order_value, total_sticks, on_order_full_case, on_hand_full_cases, sink_modified_on, created_dt, updated_dt, created_by, updated_by, source_system_cd, is_deleted)
# MAGIC     select pk_hash_sk, date_sk, location_sk, item_sk, vendor_sk, dataarea_id, inventlocation_id, inventsite_id, item_id, invent_dim_id, total_stock_on_hand_in_cases, total_stock_on_hand_in_units, qty_stock_on_hand_in_broken_cases, qty_stock_on_hand_in_cases, total_stock_on_hand_value, stock_on_order_case_qty, total_stock_on_order_case_value, total_reserved_cost_value, on_order_qty_in_units, pds_cw_on_order, pds_cw_physical_invent, pds_cw_reserv_ordered, reserv_ordered, reserv_physical, duty_total, on_order_value, total_sticks, on_order_full_case, on_hand_full_cases, sink_modified_on, created_dt, updated_dt, created_by, updated_by, source_system_cd, is_deleted from fct_inventory_sum__dbt_tmp

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }
