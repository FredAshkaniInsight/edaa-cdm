{{
    config(
        materialized = 'table'
    )
}}

WITH ref_stibo_locationitem AS (
    SELECT *
    FROM {{ source('lh_cdm_stg', 'Ref_STIBO_LocationItem')}}
)

SELECT
    id,
    name,
    attr_itemnumber,
    attr_loc_pillar,
    attr_loc_state,
    attr_loc_location,
    attr_fullitemdescription,
    attr_itemdescription,
    attr_itemdelete_status,
    attr_packsize,
    attr_outergtin,
    attr_innergtin,
    attr_consumergtin,
    buy_from_supplier_id,
    buy_from_supplier_name,
    attr_item_consumer_pack_form,
    attr_firstpromobrochure_ind,
    attr_firstpromodate,
    attr_item_inner_pack_form,
    attr_item_inner_pack_mat,
    attr_item_outer_pack_form,
    attr_item_outer_pack_mat,
    CASE 
        WHEN attr_targetinstoredate < '1900-01-01' THEN DATE('1900-01-01') -- Ancient timestamps in this field example '0020-10-30'
        ELSE attr_targetinstoredate
    END AS attr_targetinstoredate,
    attr_underbondproduct_ind,
    attr_masterbuyingpack,
    attr_isgs1item,
    attr_childtype,
    attr_releasedate,
    createddate
FROM ref_stibo_locationitem