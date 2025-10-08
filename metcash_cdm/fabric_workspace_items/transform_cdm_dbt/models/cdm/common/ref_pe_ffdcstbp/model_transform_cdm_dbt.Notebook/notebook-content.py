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
        create or replace table lh_cdm_cmn.ref_pe_ffdcstbp
      as
WITH pe_ffdcstbp AS (
    SELECT *
    FROM lh_cdm_stg.PE_FFDCSTBP
)
SELECT
  ffdcmpn,
  ffddivn,
  ffddptn,
  ffdcusn,
  ffdshcd,
  ffdcnmb,
  ffdca1b,
  ffdca2b,
  ffdctyb,
  ffdsteb,
  ffdzpcb,
  ffdscem,
  ffdscws,
  ffdscac,
  ffdsaem,
  ffdscpa,
  ffdspem,
  ffdwhsn,
  ffdalyn,
  ffdalty,
  ffdphnb,
  ffdslnb,
  ffdmfof,
  ffdznes,
  ffdznep,
  ffdznec,
  ffdzneg,
  ffdpcde,
  ffdmkup,
  ffdmupt,
  ffdcscd,
  ffdpbdc,
  ffdlcdc,
  ffdtrmc,
  ffdctpe,
  ffdhcde,
  ffdxaly,
  ffdstxc,
  ffdttxa,
  ffdinsi,
  ffdwkdc,
  ffdcltm,
  ffdchld,
  ffdnpcu,
  ffdpamp,
  ffdcusf,
  ffdcusc,
  ffdstrn,
  ffdtusg,
  ffdicys,
  ffdpcac,
  ffdidcd,
  ffdsbcc,
  ffdsmpu,
  ffdbord,
  ffdathi,
  ffddcha,
  ffdfrti,
  ffdsteg,
  ffdprtz,
  ffdogtf,
  ffdlife,
  ffddtei,
  ffddtel,
  ffddtbc,
  ffddsoa,
  ffddgtc,
  ffdflgc,
  ffdamdu,
  ffdage0,
  ffdage1,
  ffdage2,
  ffdage3,
  ffdage4,
  ffdphnf,
  ffdexmp,
  ffdpstm,
  ffdmcde,
  ffdarcd,
  ffdutxa,
  ffdorgn,
  ffdrepr,
  ffduser,
  ffdctme,
  ffdcdte,
  ffdcmtx,
  ffdlspy,
  ffdbcmc,
  ffdcbdp,
  ffdupog,
  ffdinsq,
  ffdcrsf,
  ffdcsid,
  ffdcada,
  ffdvndu,
  ffdedif,
  ffdtsos,
  ffdsobc,
  ffdcocd,
  ffdbtot,
  ffdctot,
  ffdtjcd,
  ffdofcf,
  ffddivs,
  ffddpts,
  ffdwhsv,
  ffddivp,
  ffddptp,
  ffdwhsr,
  ffdasvf,
  ffdscpk,
  ffdpalb,
  ffdllat,
  ffdllng,
  ffdopnt,
  ffdclst,
  ffddws1,
  ffddwe1,
  ffddws2,
  ffddwe2,
  ffdcccr,
  ffdjtps,
  ffdeftf,
  ffdeftp,
  ffdcnty,
  ffdfaxf,
  ffdporf,
  ffdcurc,
  ffdgtxc,
  ffdppsl,
  ffdgvtf,
  ffdseaf,
  ffdlpdy,
  ffdpblf,
  ffdrntf,
  ffdcorf,
  ffdcgls,
  ffdsctn,
  ffdgltn,
  ffdfstn,
  ffdpvtn,
  ffdgste,
  ffdgsps,
  ffdcgrp,
  ffdpupf,
  ffdcboi,
  ffdstsc,
  ffdstsi,
  ffdbbnd,
  ffdcbnd,
  ffdbjcd,
  ffdsoir,
  ffdsprs,
  ffddtem,
  ffdtime,
  ffdpsby,
  ffdpzby,
  ffdaacf,
  ffdrtxc,
  ffdibty,
  ffdcntf,
  ffdvdsf,
  ffdsopo,
  ffdbyso,
  ffddfcf,
  ffdrocn,
  ffdexpc,
  ffdpccd,
  ffdiacd,
  ffdpcc1,
  ffdiac1,
  ffdzha1,
  ffdzha3,
  ffdzha5,
  ffdzhat,
  ffdzhn3,
  ffdzhn5,
  ffdzhn6,
  ffdzhn9,
  ffdzhnf,
  ffdzhnt,
  ffdzua1,
  ffdzua3,
  ffdzua5,
  ffdzuat,
  ffdzun3,
  ffdzun5,
  ffdzun6,
  ffdzun9,
  ffdzunf,
  ffdzunt,
  ffdgrpr,
  ffdchlc,
  ffddlch,
  ffdachl,
  ffdwete,
  ffdwexn,
  ffdgexn,
  ffdbond,
  ffdalgp,
  ffdmbin,
  ffdtxex,
  ffddrct,
  ffdabnb,
  ffdasnr,
  ffdcwcf,
  ffdbcup,
  ffdbcct,
  ffddnpi,
  ffdwebp,
  ffdeisp,
  ffdeids,
  ffdeisd,
  ffdeicd,
  ffdeifl,
  ffdeafl,
  ffdins2,
  ffdslrq,
  ffdslpr,
  ffdslbr,
  ffdsltp,
  ffdburo,
  ffdchnc,
  ffdllcn,
  ffdlste,
  ffdlqtp,
  ffdcmbr,
  ffdbpbc,
  ffdbpcr,
  ffdcusr,
  ffdcrpb,
  ffdcrlb,
  ffdcrhs,
  ffdtrad,
  ffdnwst,
  ffdbpin,
  ffdcicf,
  ffdxczn,
  ffdeied,
  ffdprim,
  ffdsvrq,
  ffdbppf,
  ffdhasf,
  ffdm5a1,
  ffdhcpy,
  ffdpmtd,
  ffdpmac,
  ffdstrq,
  ffdsfcc,
  ffdsfia,
  ffdsfax,
  ffdrtin,
  ffdwsin,
  ffdwins,
  ffdeisb,
  ffdeicb,
  ffdeifb,
  ffdmbib,
  ffdeidb,
  ffdbyst,
  ffdzhb1,
  ffdzhb3,
  ffdzhb5,
  ffdzhbt,
  ffdzub1,
  ffdzub3,
  ffdzub5,
  ffdzubt,
  ffdctya,
  ffdpcci,
  ffdiaci,
  ffdphni,
  created_dt,
  updated_dt,
  created_by,
  updated_by,
  ld_file_nm
FROM pe_ffdcstbp'''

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
# MAGIC         create or replace table lh_cdm_cmn.ref_pe_ffdcstbp
# MAGIC       as
# MAGIC WITH pe_ffdcstbp AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_cdm_stg.PE_FFDCSTBP
# MAGIC )
# MAGIC SELECT
# MAGIC   ffdcmpn,
# MAGIC   ffddivn,
# MAGIC   ffddptn,
# MAGIC   ffdcusn,
# MAGIC   ffdshcd,
# MAGIC   ffdcnmb,
# MAGIC   ffdca1b,
# MAGIC   ffdca2b,
# MAGIC   ffdctyb,
# MAGIC   ffdsteb,
# MAGIC   ffdzpcb,
# MAGIC   ffdscem,
# MAGIC   ffdscws,
# MAGIC   ffdscac,
# MAGIC   ffdsaem,
# MAGIC   ffdscpa,
# MAGIC   ffdspem,
# MAGIC   ffdwhsn,
# MAGIC   ffdalyn,
# MAGIC   ffdalty,
# MAGIC   ffdphnb,
# MAGIC   ffdslnb,
# MAGIC   ffdmfof,
# MAGIC   ffdznes,
# MAGIC   ffdznep,
# MAGIC   ffdznec,
# MAGIC   ffdzneg,
# MAGIC   ffdpcde,
# MAGIC   ffdmkup,
# MAGIC   ffdmupt,
# MAGIC   ffdcscd,
# MAGIC   ffdpbdc,
# MAGIC   ffdlcdc,
# MAGIC   ffdtrmc,
# MAGIC   ffdctpe,
# MAGIC   ffdhcde,
# MAGIC   ffdxaly,
# MAGIC   ffdstxc,
# MAGIC   ffdttxa,
# MAGIC   ffdinsi,
# MAGIC   ffdwkdc,
# MAGIC   ffdcltm,
# MAGIC   ffdchld,
# MAGIC   ffdnpcu,
# MAGIC   ffdpamp,
# MAGIC   ffdcusf,
# MAGIC   ffdcusc,
# MAGIC   ffdstrn,
# MAGIC   ffdtusg,
# MAGIC   ffdicys,
# MAGIC   ffdpcac,
# MAGIC   ffdidcd,
# MAGIC   ffdsbcc,
# MAGIC   ffdsmpu,
# MAGIC   ffdbord,
# MAGIC   ffdathi,
# MAGIC   ffddcha,
# MAGIC   ffdfrti,
# MAGIC   ffdsteg,
# MAGIC   ffdprtz,
# MAGIC   ffdogtf,
# MAGIC   ffdlife,
# MAGIC   ffddtei,
# MAGIC   ffddtel,
# MAGIC   ffddtbc,
# MAGIC   ffddsoa,
# MAGIC   ffddgtc,
# MAGIC   ffdflgc,
# MAGIC   ffdamdu,
# MAGIC   ffdage0,
# MAGIC   ffdage1,
# MAGIC   ffdage2,
# MAGIC   ffdage3,
# MAGIC   ffdage4,
# MAGIC   ffdphnf,
# MAGIC   ffdexmp,
# MAGIC   ffdpstm,
# MAGIC   ffdmcde,
# MAGIC   ffdarcd,
# MAGIC   ffdutxa,
# MAGIC   ffdorgn,
# MAGIC   ffdrepr,
# MAGIC   ffduser,
# MAGIC   ffdctme,
# MAGIC   ffdcdte,
# MAGIC   ffdcmtx,
# MAGIC   ffdlspy,
# MAGIC   ffdbcmc,
# MAGIC   ffdcbdp,
# MAGIC   ffdupog,
# MAGIC   ffdinsq,
# MAGIC   ffdcrsf,
# MAGIC   ffdcsid,
# MAGIC   ffdcada,
# MAGIC   ffdvndu,
# MAGIC   ffdedif,
# MAGIC   ffdtsos,
# MAGIC   ffdsobc,
# MAGIC   ffdcocd,
# MAGIC   ffdbtot,
# MAGIC   ffdctot,
# MAGIC   ffdtjcd,
# MAGIC   ffdofcf,
# MAGIC   ffddivs,
# MAGIC   ffddpts,
# MAGIC   ffdwhsv,
# MAGIC   ffddivp,
# MAGIC   ffddptp,
# MAGIC   ffdwhsr,
# MAGIC   ffdasvf,
# MAGIC   ffdscpk,
# MAGIC   ffdpalb,
# MAGIC   ffdllat,
# MAGIC   ffdllng,
# MAGIC   ffdopnt,
# MAGIC   ffdclst,
# MAGIC   ffddws1,
# MAGIC   ffddwe1,
# MAGIC   ffddws2,
# MAGIC   ffddwe2,
# MAGIC   ffdcccr,
# MAGIC   ffdjtps,
# MAGIC   ffdeftf,
# MAGIC   ffdeftp,
# MAGIC   ffdcnty,
# MAGIC   ffdfaxf,
# MAGIC   ffdporf,
# MAGIC   ffdcurc,
# MAGIC   ffdgtxc,
# MAGIC   ffdppsl,
# MAGIC   ffdgvtf,
# MAGIC   ffdseaf,
# MAGIC   ffdlpdy,
# MAGIC   ffdpblf,
# MAGIC   ffdrntf,
# MAGIC   ffdcorf,
# MAGIC   ffdcgls,
# MAGIC   ffdsctn,
# MAGIC   ffdgltn,
# MAGIC   ffdfstn,
# MAGIC   ffdpvtn,
# MAGIC   ffdgste,
# MAGIC   ffdgsps,
# MAGIC   ffdcgrp,
# MAGIC   ffdpupf,
# MAGIC   ffdcboi,
# MAGIC   ffdstsc,
# MAGIC   ffdstsi,
# MAGIC   ffdbbnd,
# MAGIC   ffdcbnd,
# MAGIC   ffdbjcd,
# MAGIC   ffdsoir,
# MAGIC   ffdsprs,
# MAGIC   ffddtem,
# MAGIC   ffdtime,
# MAGIC   ffdpsby,
# MAGIC   ffdpzby,
# MAGIC   ffdaacf,
# MAGIC   ffdrtxc,
# MAGIC   ffdibty,
# MAGIC   ffdcntf,
# MAGIC   ffdvdsf,
# MAGIC   ffdsopo,
# MAGIC   ffdbyso,
# MAGIC   ffddfcf,
# MAGIC   ffdrocn,
# MAGIC   ffdexpc,
# MAGIC   ffdpccd,
# MAGIC   ffdiacd,
# MAGIC   ffdpcc1,
# MAGIC   ffdiac1,
# MAGIC   ffdzha1,
# MAGIC   ffdzha3,
# MAGIC   ffdzha5,
# MAGIC   ffdzhat,
# MAGIC   ffdzhn3,
# MAGIC   ffdzhn5,
# MAGIC   ffdzhn6,
# MAGIC   ffdzhn9,
# MAGIC   ffdzhnf,
# MAGIC   ffdzhnt,
# MAGIC   ffdzua1,
# MAGIC   ffdzua3,
# MAGIC   ffdzua5,
# MAGIC   ffdzuat,
# MAGIC   ffdzun3,
# MAGIC   ffdzun5,
# MAGIC   ffdzun6,
# MAGIC   ffdzun9,
# MAGIC   ffdzunf,
# MAGIC   ffdzunt,
# MAGIC   ffdgrpr,
# MAGIC   ffdchlc,
# MAGIC   ffddlch,
# MAGIC   ffdachl,
# MAGIC   ffdwete,
# MAGIC   ffdwexn,
# MAGIC   ffdgexn,
# MAGIC   ffdbond,
# MAGIC   ffdalgp,
# MAGIC   ffdmbin,
# MAGIC   ffdtxex,
# MAGIC   ffddrct,
# MAGIC   ffdabnb,
# MAGIC   ffdasnr,
# MAGIC   ffdcwcf,
# MAGIC   ffdbcup,
# MAGIC   ffdbcct,
# MAGIC   ffddnpi,
# MAGIC   ffdwebp,
# MAGIC   ffdeisp,
# MAGIC   ffdeids,
# MAGIC   ffdeisd,
# MAGIC   ffdeicd,
# MAGIC   ffdeifl,
# MAGIC   ffdeafl,
# MAGIC   ffdins2,
# MAGIC   ffdslrq,
# MAGIC   ffdslpr,
# MAGIC   ffdslbr,
# MAGIC   ffdsltp,
# MAGIC   ffdburo,
# MAGIC   ffdchnc,
# MAGIC   ffdllcn,
# MAGIC   ffdlste,
# MAGIC   ffdlqtp,
# MAGIC   ffdcmbr,
# MAGIC   ffdbpbc,
# MAGIC   ffdbpcr,
# MAGIC   ffdcusr,
# MAGIC   ffdcrpb,
# MAGIC   ffdcrlb,
# MAGIC   ffdcrhs,
# MAGIC   ffdtrad,
# MAGIC   ffdnwst,
# MAGIC   ffdbpin,
# MAGIC   ffdcicf,
# MAGIC   ffdxczn,
# MAGIC   ffdeied,
# MAGIC   ffdprim,
# MAGIC   ffdsvrq,
# MAGIC   ffdbppf,
# MAGIC   ffdhasf,
# MAGIC   ffdm5a1,
# MAGIC   ffdhcpy,
# MAGIC   ffdpmtd,
# MAGIC   ffdpmac,
# MAGIC   ffdstrq,
# MAGIC   ffdsfcc,
# MAGIC   ffdsfia,
# MAGIC   ffdsfax,
# MAGIC   ffdrtin,
# MAGIC   ffdwsin,
# MAGIC   ffdwins,
# MAGIC   ffdeisb,
# MAGIC   ffdeicb,
# MAGIC   ffdeifb,
# MAGIC   ffdmbib,
# MAGIC   ffdeidb,
# MAGIC   ffdbyst,
# MAGIC   ffdzhb1,
# MAGIC   ffdzhb3,
# MAGIC   ffdzhb5,
# MAGIC   ffdzhbt,
# MAGIC   ffdzub1,
# MAGIC   ffdzub3,
# MAGIC   ffdzub5,
# MAGIC   ffdzubt,
# MAGIC   ffdctya,
# MAGIC   ffdpcci,
# MAGIC   ffdiaci,
# MAGIC   ffdphni,
# MAGIC   created_dt,
# MAGIC   updated_dt,
# MAGIC   created_by,
# MAGIC   updated_by,
# MAGIC   ld_file_nm
# MAGIC FROM pe_ffdcstbp

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }
