SELECT
    CONCAT([Location], [MSC_SECTION_CD], [MSC_CATEGORY_CD])             AS locchamber_key,
    Location                                                            AS Location,
    Chamber                                                             AS Chamber,
    ReserveCountPerLocPerChamber                                        AS ReserveCountPerLocPerChamber,
    PickSlotCountPerLocPerChamber                                       AS PickSlotCountPerLocPerChamber,
    [ReserveCountPerLocPerChamber] + [PickSlotCountPerLocPerChamber]    AS Chamber_Capacity,
    MSC_SECTION_CD                                                      AS MSC_SECTION_CD,
    MSC_CATEGORY_CD                                                     AS MSC_CATEGORY_CD,
    CreatedDT                                                           AS CreatedDT,
    Location_Sk                                                         AS Location_Sk

FROM {{ source('lh_cdm_dmplan', 'ref_locationchamberstoragecapacities')}}  