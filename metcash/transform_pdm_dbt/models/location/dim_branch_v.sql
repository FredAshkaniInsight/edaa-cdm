{{
    config(
        materialized='view'
    )
}}
SELECT
     Location_SK                            AS Branch_SK
    ,[DataArea Id]                          AS DataArea_Id
    ,[Pillar ID]                            AS Business_Pillar_Code
    ,[Distribution Centre ID]               AS Distribution_Centre
    ,[Warehouse Liquor Licence Number]      AS Liquor_Licence_Number
    ,[Warehouse State ID]                   AS Pillar_State_Code
    ,[Primary Fax]                          AS Primary_Fax_Number
    ,[Suburb]                               AS Suburb_State
    ,[Primary Phone]                        AS Primary_Phone_Number
    ,[Post ID]                              AS Post_Code
    ,[Address]                              AS [Address]
    ,[Warehouse ID]                         AS Warehouse_Branch_Number
    ,[Warehouse Name]                       AS Warehouse_Name
    ,[Metcash Division ID]                  AS Metcash_Division_ID
    {# ,[Warehouse Branch ID]                  AS Warehouse_Branch_Number #}
    ,[Dallas Warehouse ID]                  AS Dallas_Warehouse_ID
    ,ACTIVE_FLAG                            AS Active_Flag
FROM {{ ref('dim_location') }}
