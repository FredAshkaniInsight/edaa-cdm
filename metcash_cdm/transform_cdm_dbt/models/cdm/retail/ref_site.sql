{{
    config(
        materialized = 'table'
    )
}}

WITH RS_Site AS (
    SELECT *
    FROM {{ source('lh_cdm_stg', 'RS_Site')}}
)

SELECT
    SiteId AS siteid,
    SiteName AS sitename,
    ABN AS abn,
    POSVendorName AS posvendorname,
    POSProductName AS posproductname,
    POSProductVersion AS posproductversion,
    EffectiveFrom AS effectivefrom,
    EffectiveUntil AS effectiveuntil,
    CreatedTimestamp AS createdtimestamp,
    DataLakeModified_DateTime AS datalakemodified_datetime,
    DML_Action AS dml_action,
    RECID AS recid,
    Pipeline_Run_Id AS pipeline_run_id,
    Is_Delete_Flag AS is_delete_flag,
    Is_Current_Flag AS is_current_flag,
    Batch_Run_Datetime AS batch_run_datetime,
    Source_System_Valid_From_Datetime AS source_system_valid_from_datetime,
    Source_System_Valid_To_Datetime AS source_system_valid_to_datetime
FROM RS_Site