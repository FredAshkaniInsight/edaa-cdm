SELECT
    State                     AS State,
    Whse                      AS Whse,
    BuyerNo                   AS BuyerNo,
    BuyerName                 AS BuyerName,
    Team                      AS Team,
    Manager                   AS Manager,
    CreatedDt                 AS CreatedDt

FROM {{ source('lh_cdm_dmplan', 'ref_teammembers')}}  
