{{
    config(
        materialized = 'table',
    )
}}


SELECT
    Div                           AS div,
    State                         AS state,
    Location                      AS location,
    CustGroup                     AS custgroup,
    ForecastGroup                 AS forecastgroup,
    PriceGroup                    AS pricegroup,
    CreatedDt                     AS createddt


FROM {{ source('lh_cdm_stg', 'BY_ForecastCustomerGroup')}}  
