SELECT
    state                     AS State,
    whse                      AS Whse,
    buyerno                   AS BuyerNo,
    buyername                 AS BuyerName,
    team                      AS Team,
    manager                   AS Manager,
    createddt                 AS CreatedDt

FROM {{ source('lh_cdm_dmplan', 'ref_teammembers')}}  
