{{
    config(
        materialized = 'table',
    )
}}


SELECT
    Location                              AS location,
    Chamber                               AS chamber,
    ReserveCountPerLocPerChamber          AS reservecountperlocperchamber,
    PickSlotCountPerLocPerChamber         AS pickslotcountperlocperchamber,
    MSC_SECTION_CD                        AS msc_section_cd,
    MSC_CATEGORY_CD                       AS msc_category_cd,
    CreatedDT                             AS createddt,
    Location_Sk                           AS location_sk

FROM {{ source('lh_cdm_stg', 'BY_LocationChamberStorageCapacities')}}  
