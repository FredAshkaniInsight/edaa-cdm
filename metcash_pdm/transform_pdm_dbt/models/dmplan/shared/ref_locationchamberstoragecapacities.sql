SELECT
    CONCAT([location], [msc_section_cd], [msc_category_cd])             AS locchamber_key,
    location                                                            AS Location,
    chamber                                                             AS Chamber,
    reservecountperlocperchamber                                        AS ReserveCountPerLocPerChamber,
    pickslotcountperlocperchamber                                       AS PickSlotCountPerLocPerChamber,
    [reservecountperlocperchamber] + [pickslotcountperlocperchamber]    AS Chamber_Capacity,
    msc_section_cd                                                      AS MSC_SECTION_CD,
    msc_category_cd                                                     AS MSC_CATEGORY_CD,
    createddt                                                           AS CreatedDT,
    location_sk                                                         AS Location_Sk

FROM {{ source('lh_cdm_dmplan', 'ref_locationchamberstoragecapacities')}}  