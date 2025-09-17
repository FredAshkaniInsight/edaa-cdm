{{
    config(
        materialized = 'table',
    )
}}


SELECT
    State                     AS state,
    Whse                      AS whse,
    BuyerNo                   AS buyerno,
    BuyerName                 AS buyername,
    Team                      AS team,
    Manager                   AS manager,
    CreatedDt                 AS createddt

FROM {{ source('lh_cdm_stg', 'BY_TeamMembers')}}  
