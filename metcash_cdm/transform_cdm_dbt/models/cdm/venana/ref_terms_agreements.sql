{{
    config(
        materialized = 'incremental',
        incremental_strategy = 'merge',
        unique_key = ['pk_hash_sk'],
        merge_exclude_columns=['created_dt','created_by']
    )
}}

WITH tamrebateline AS (
    SELECT *
    FROM {{ source('lh_sc_d365', 'tamrebateline') }}
    WHERE NOT IFNULL(isdelete,False)
),

tamrebatedate AS (
    SELECT *
    FROM {{ source('lh_sc_d365','tamrebatedate') }}
    WHERE NOT IFNULL(isdelete,False)
),

tamrebatedeal AS (
    SELECT *
    FROM {{ source('lh_sc_d365','tamrebatedeal') }}
    WHERE NOT IFNULL(isdelete,False)
),

tamrebatetable AS (
    SELECT *
    FROM {{ source('lh_sc_d365','tamrebatetable') }}
    WHERE NOT IFNULL(isdelete,False)
),

metvendorrebatetype AS (
    SELECT *
    FROM {{ source('lh_sc_d365','metvendorrebatetype') }}
    WHERE NOT IFNULL(isdelete,False)
),

tamrebateposting AS (
    SELECT *
    FROM {{ source('lh_sc_d365','tamrebateposting') }}
    WHERE NOT IFNULL(isdelete,False)
),

inventdim AS (
    SELECT *
    FROM {{ source('lh_sc_d365','inventdim') }}
    WHERE NOT IFNULL(isdelete,False)
),
dim_vendor AS (
    SELECT *, ROW_NUMBER() OVER (PARTITION BY supplier_cd ORDER BY vendor_sk DESC) AS rn
    FROM {{ ref('dim_vendor') }}
    WHERE active_flag = 'Y'
),

final AS (
    SELECT
        {{ generate_hash_key([
                    'rl.rebateid',
                    'rl.reflinenum',
                    'rl.rebateamount',
                    'rl.rebatefrom',
                    'rl.rebatelimit',
                    'rl.rebatemethod'
        ]) }}   AS pk_hash_sk,
        -- TODO: CHANGE IN ITERATION 2
        COALESCE(dv.vendor_sk, -1) AS vendor_sk,
        rl.rebateid AS deal,
        rl.reflinenum AS linenum,
        rl.rebateamount,
        rl.rebatemethod,
        rl.rebatelimit,
        rl.rebatefrom,
        rdt.rebatefromdate,
        rdt.rebatetodate,
        rdt.rebateperiodcode,
        rdt.rebatestartingdayofweek,
        rdt.rebateclaimby,
        rd.metexternalrebatedealreference,
        rd.description AS dealdescription,
        rd.rebatecurrencycode,
        rd.statusid,
        rd.rebateagreementtype,
        rd.recipient,
        rd.metvendaccount,
        rd.recid,
        rt.description AS rebatedescription,
        rt.inventdimid,
        rt.documentnotes,
        rt.rebatecompanyid,
        rt.rebatepostingid,
        rt.pricecomponentcombination,
        rt.metpricecomponentcode,
        rt.metpriceattributegroupcombination,
        vrt.description AS rebatetypedescription,
        rp.moduleinventcustvend,
        rp.description AS postingprofiledescription,
        rp.ledgerjournalnameid,
        rp.rebatecompany AS companyid,
        id.inventsiteid,
        -- Platform fields
        GREATEST(
        COALESCE(rl.sinkmodifiedon,TIMESTAMP('1900-01-01')),
        COALESCE(rdt.sinkmodifiedon,TIMESTAMP('1900-01-01')),
        COALESCE(rd.sinkmodifiedon,TIMESTAMP('1900-01-01')),
        COALESCE(rt.sinkmodifiedon,TIMESTAMP('1900-01-01')),
        COALESCE(vrt.sinkmodifiedon,TIMESTAMP('1900-01-01')),
        COALESCE(rp.sinkmodifiedon,TIMESTAMP('1900-01-01')),
        COALESCE(id.sinkmodifiedon,TIMESTAMP('1900-01-01'))
                                      ) AS sink_modified_on,
        CURRENT_TIMESTAMP()             AS created_dt,
        CURRENT_TIMESTAMP()             AS updated_dt,
        {{ var('platform_created_by_default') }} AS created_by,
        {{ var('platform_created_by_default') }} AS updated_by,
        {{ var('source_system_cd_d365') }}       AS source_system_cd,
        COALESCE(rl.isdelete,false)              AS is_deleted
    FROM tamrebateline AS rl
LEFT JOIN tamrebatedate AS rdt
   ON rdt.rebateid = rl.rebateid
    AND rdt.linenum = rl.reflinenum
    AND rdt.dataareaid = rl.dataareaid
LEFT JOIN tamrebatedeal AS rd
    ON rd.deal = rl.rebateid
    AND rd.dataareaid = rl.dataareaid
LEFT JOIN tamrebatetable AS rt
    ON rt.rebateid = rl.rebateid
    -- TODO: UNCOMMENT WHEN THE DATAREAIDS ARE FIXED
    -- rt.dataareaid = rd.datareaid
LEFT JOIN metvendorrebatetype AS vrt
    ON vrt.typeid = rt.metvendrebatetypeid
    -- TODO: REMOVE WHEN THE DATAREADIDS ARE IN tamrebatetable ARE FIXED
    AND vrt.dataareaid IN (1000)
    -- TODO: UNCOMMENT WHEN THE DATAREADIDS ARE IN tamrebatetable ARE FIXED
    -- VRT.dataareaid = rt.datareaid
LEFT JOIN tamrebateposting AS rp
    ON rp.moduleinventcustvend = rt.moduleinventcustvend
    AND rp.rebatetype = rt.rebatetype
    AND rp.rebatepostingid = rd.rebatepostingid
    -- TODO: UNCOMMENT WHEN THE DATAREAIDS ARE FIXED
    --AND rp.dataareaid = rd.dataareaid
LEFT JOIN inventdim AS id
    ON id.inventdimid = rt.inventdimid
    -- TODO: UNCOMMENT WHEN THE DATAREAIDS ARE FIXED
    --AND id.dataareaid = rt.dataareaid
    -- TODO: REMOVE WHEN THE DATAREADIDS ARE IN tamrebateline ARE FIXED
    AND id.dataareaid IN (1000)
LEFT JOIN dim_vendor AS dv 
    ON dv.supplier_cd = rt.metvendaccount
    -- TODO: UNCOMMENT WHEN THE DATAREAIDS ARE FIXED
    -- AND dv.dataarea_id = rd.rebatecompanyid
    -- TODO: FIX FOR ITERATION 2
    AND dv.rn = 1
)

SELECT *
FROM final
WHERE sink_modified_on >= COALESCE((SELECT DATE_SUB(MAX(sink_modified_on),1) FROM {{ this }}),'1900-01-01')