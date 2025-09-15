SELECT
    Div                           AS Div,
    State                         AS State,
    Location                      AS Location,
    CustGroup                     AS CustGroup,
    ForecastGroup                 AS ForecastGroup,
    PriceGroup                    AS PriceGroup,
    CreatedDt                     AS CreatedDt


FROM {{ source('lh_cdm_dmplan', 'ref_forecastcustomergroup')}}  

