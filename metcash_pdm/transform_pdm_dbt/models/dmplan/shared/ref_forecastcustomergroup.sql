SELECT
    div                           AS Div,
    state                         AS State,
    location                      AS Location,
    custgroup                     AS CustGroup,
    forecastgroup                 AS ForecastGroup,
    pricegroup                    AS PriceGroup,
    createddt                     AS CreatedDt


FROM {{ source('lh_cdm_dmplan', 'ref_forecastcustomergroup')}}  

