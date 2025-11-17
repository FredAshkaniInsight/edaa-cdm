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
    SiteId,
    SiteName,
    ABN,
    POSVendorName,
    POSProductName,
    POSProductVersion,
    EffectiveFrom,
    EffectiveUntil,
    CreatedTimestamp,
    DataLakeModified_DateTime,
    DML_Action,
    RECID,
    Pipeline_Run_Id,
    Is_Delete_Flag,
    Is_Current_Flag,
    Batch_Run_Datetime,
    Source_System_Valid_From_Datetime,
    Source_System_Valid_To_Datetime,
    P_YEAR,
    P_MONTH
FROM RS_Site