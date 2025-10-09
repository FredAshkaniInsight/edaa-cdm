# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   }
# META }

# MARKDOWN ********************

# [comment]: # (Attach Default Lakehouse Markdown Cell)
# # 📌 Attach Default Lakehouse
# ❗**Note the code in the cell that follows is required to programatically attach the lakehouse and enable the running of spark.sql(). If this cell fails simply restart your session as this cell MUST be the first command executed on session start.**

# CELL ********************

# MAGIC %%configure
# MAGIC {
# MAGIC     "defaultLakehouse": {  
# MAGIC         "name": "lh_cdm_cmn",
# MAGIC     }
# MAGIC }

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# # 📦 Pip
# Pip installs reqired specifically for this template should occur here

# CELL ********************

# No pip installs needed for this notebook

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# # 🔗 Imports

# CELL ********************

from notebookutils import mssparkutils # type: ignore

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# # #️⃣ Functions

# CELL ********************

def pre_execute_notebook(notebook_file):

    try:
        mssparkutils.notebook.run(notebook_file, {{ notebook_timeout }})
        status = 'PreExecute Notebook Executed'
        error = None
    except Exception as e:
        status = 'No PreExecute Notebook Found'
        error = str(e)

    return status

def post_execute_notebook(notebook_file):

    try:
        mssparkutils.notebook.run(notebook_file, {{ notebook_timeout }})
        status = 'PostExecute Notebook Executed'
        error = None
    except Exception as e:
        status = 'No PostExecute Notebook Found'
        error = str(e)

    return status

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# # Pre-Execution Python Script

# MARKDOWN ********************

# # Declare and Execute Pre-Execution Notebook

# CELL ********************

#Read the context of the notebook
notebook_info = mssparkutils.runtime.context

# Extract the currentNotebookName from the dictionary
current_notebook_name = notebook_info.get("currentNotebookName")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Execute Pre-Execute Notebook
preexecute_notebook_name  = current_notebook_name+ ".preexecute"
pre_execute_notebook(preexecute_notebook_name)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# # Declare and Execute SQL Statements

# CELL ********************


sql = '''
        create or replace table lh_cdm_logstc.dim_checklist
      as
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
    lh_cdm_stg.HANA_DIM_CHECKLIST'''

for s in sql.split(';\n'):
    spark.sql(s)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# # 🛑 Execution Stop

# CELL ********************

# Execute Post-Execute Notebook
postexecute_notebook_name  = current_notebook_name + ".postexecute"
post_execute_notebook(postexecute_notebook_name)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

#Exit to prevent spark sql debug cell running 
mssparkutils.notebook.exit("value string")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# # SPARK SQL Cells for Debugging

# CELL ********************

# MAGIC %%sql
# MAGIC         create or replace table lh_cdm_logstc.dim_checklist
# MAGIC       as
# MAGIC SELECT 
# MAGIC     CHECKLIST_SK                            AS checklist_sk,
# MAGIC     CHECKLIST_LOOKUP_CD                     AS checklist_lookup_cd,    
# MAGIC     CHECKLIST_LEVEL                         AS checklist_level,    
# MAGIC     CHECKLIST_LEVEL_1_LBL                   AS checklist_level_1_lbl,    
# MAGIC     CHECKLIST_LEVEL_2_LBL                   AS checklist_level_2_lbl,    
# MAGIC     CHECKLIST_LEVEL_2_SEQ                   AS checklist_level_2_seq,   
# MAGIC     CHECKLIST_LEVEL_2_CD                    AS checklist_level_2_cd,     
# MAGIC     CHECKLIST_LEVEL_3_LBL                   AS checklist_level_3_lbl,    
# MAGIC     CHECKLIST_LEVEL_3_SEQ                   AS checklist_level_3_seq,  
# MAGIC     CHECKLIST_LEVEL_3_CD                    AS checklist_level_3_cd,    
# MAGIC     CHECKLIST_LEVEL_4_LBL                   AS checklist_level_4_lbl,    
# MAGIC     CHECKLIST_LEVEL_4_SEQ                   AS checklist_level_4_seq,   
# MAGIC     CHECKLIST_LEVEL_5_CD                    AS checklist_level_5_cd,     
# MAGIC     CREATED_BATCH_NO                        AS created_batch_no,        
# MAGIC     UPDATED_BATCH_NO                        AS updated_batch_no,        
# MAGIC     CREATED_DT                              AS created_dt,               
# MAGIC     UPDATED_DT                              AS updated_dt,              
# MAGIC     CREATED_BY                              AS created_by,               
# MAGIC     UPDATED_BY                              AS updated_by,               
# MAGIC     SOURCE_SYSTEM_CD                        AS source_system_cd,        
# MAGIC     UPSERT_FLAG                             AS upsert_flag,             
# MAGIC     ACTIVE_FLAG                             AS active_flag             
# MAGIC FROM 
# MAGIC     lh_cdm_stg.HANA_DIM_CHECKLIST

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }
