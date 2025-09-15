{{
    config(
        materialized = 'table',
    )
}}


SELECT
    Location                      AS Location,
    Description                   AS Description,
    Type                          AS Type,
    StartDate                     AS StartDate,
    EndDate                       AS EndDate,
    Monday                        AS Monday,
    Tuesday                       AS Tuesday,
    Wednesday                     AS Wednesday,
    Thursday                      AS Thursday,
    Friday                        AS Friday,
    Saturday                      AS Saturday,
    Sunday                        AS Sunday,
    CreatedDT                     AS CreatedDT,
    UpdatedDT                     AS UpdatedDT

FROM {{ source('lh_cdm_stg', 'BY_DCInboundCapacities')}}  
