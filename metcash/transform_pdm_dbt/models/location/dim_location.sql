
SELECT
     LOCATION_SK                   AS Location_SK   
    ,DATAAREA_ID                   AS [DataArea Id]
    ,BUS_PILLAR_CD                 AS [Pillar ID]
    ,DISTRIBUTION_CENTRE_CD        AS [Distribution Centre ID]
    ,LIQ_LIC_NUM                   AS [Warehouse Liquor Licence Number]
    ,PILLAR_STATE_CD               AS [Warehouse State ID]
    ,PRIM_FAX_NUM                  AS [Primary Fax]
    ,PRIM_LOCY_NM                  AS [Suburb]
    ,PRIM_PHONE_NUM                AS [Primary Phone]
    ,PRIM_POST_CD                  AS [Post ID]
    ,PRIM_ST_LINE                  AS [Address]
    ,BRANCH_NUM                    AS [Warehouse ID]
    ,BRANCH_SHORT_NM               AS [Warehouse Name]
    ,DIVISION_CD                   AS [Metcash Division ID]
    ,WAREHOUSE_BRANCH_CD           AS [Warehouse Branch ID]
    ,WAREHOUSE_CD                  AS [Dallas Warehouse ID]
    ,SOURCE_SYSTEM_CD
    ,ACTIVE_FLAG
    ,IS_DELETED
    ,IS_CURRENT
    ,EFF_START_DT
    ,EFF_END_DT
    ,CREATED_DT
    ,UPDATED_DT
    ,CREATED_BY
    ,UPDATED_BY
FROM {{ source('lh_cdm_cmn', 'dim_location') }}
