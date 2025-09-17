{{
    config(
        materialized = 'table',
    )
}}


SELECT
    Location                      AS location,
    Description                   AS description,
    Type                          AS type,
    StartDate                     AS startdate,
    EndDate                       AS enddate,
    Monday                        AS monday,
    Tuesday                       AS tuesday,
    Wednesday                     AS wednesday,
    Thursday                      AS thursday,
    Friday                        AS friday,
    Saturday                      AS saturday,
    Sunday                        AS sunday,
    CreatedDT                     AS createddt,
    UpdatedDT                     AS updateddt

FROM {{ source('lh_cdm_stg', 'BY_DCInboundCapacities')}}  
