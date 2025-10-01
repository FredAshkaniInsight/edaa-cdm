{{
    config(
        materialized = 'incremental',
        incremental_strategy = 'merge',
        unique_key = ['checklist_sk']
    )
}}

SELECT 
    CHECKLIST_SK                            AS checklist_sk,
    CHECKLIST_LOOKUP_CD                     AS checklist_lookup_cd,    
    CHECKLIST_LEVEL                         AS checklist_level,    
    CHECKLIST_LEVEL_1_LBL                   AS checklist_level_1_lbl,    
    CHECKLIST_LEVEL_2_LBL                   AS checklist_level_2_lbl,    
    CHECKLIST_LEVEL_2_SEQ                   AS checklist_level_2_seq,   
    CHECKLIST_LEVEL_2_CD                    AS checklist_level_2_cd,     
    CHECKLIST_LEVEL_3_LBL                   AS checklist_level_3_lbl,    
    CHECKLIST_LEVEL_3_SEQ                   AS checklist_level_3_seq,  
    CHECKLIST_LEVEL_3_CD                    AS checklist_level_3_cd,    
    CHECKLIST_LEVEL_4_LBL                   AS checklist_level_4_lbl,    
    CHECKLIST_LEVEL_4_SEQ                   AS checklist_level_4_seq,   
    CHECKLIST_LEVEL_5_CD                    AS checklist_level_5_cd,     
    CREATED_BATCH_NO                        AS created_batch_no,        
    UPDATED_BATCH_NO                        AS updated_batch_no,        
    CREATED_DT                              AS created_dt,               
    UPDATED_DT                              AS updated_dt,              
    CREATED_BY                              AS created_by,               
    UPDATED_BY                              AS updated_by,               
    SOURCE_SYSTEM_CD                        AS source_system_cd,        
    UPSERT_FLAG                             AS upsert_flag,             
    ACTIVE_FLAG                             AS active_flag             

FROM 
    {{ source('lh_cdm_stg', 'HANA_DIM_CHECKLIST') }};

