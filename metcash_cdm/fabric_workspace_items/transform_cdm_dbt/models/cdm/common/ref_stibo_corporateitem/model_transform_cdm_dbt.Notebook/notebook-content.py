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
        create or replace table lh_cdm_cmn.ref_stibo_corporateitem
      as
WITH ref_stibo_corporateitem AS (
    SELECT *
    FROM lh_cdm_stg.Ref_STIBO_CorporateItem
)
SELECT
    id,
    name,
    attr_itemnumber,
    attr_fullitemdescription,
    attr_itemdescription,
    attr_itemdelete_status,
    attr_packsize,
    attr_outergtin,
    attr_innergtin,
    attr_consumergtin,
    attr_allergenstatement,
    attr_masterbuyingpack,
    attr_cdslevyenddate,
    attr_governanceapprovaldate,
    attr_governanceapproved,
    attr_ingredientstatement,
    attr_issingleuseplasticitem,
    attr_childtype,
    attr_netcontent,
    attr_pre_packitem,
    attr_prodmethodclaim,
    attr_prodstarrating,
    attr_scanningcoderequired_ind,
    attr_shlflifeaftrthwd,
    attr_suppliergln,
    attr_underbondproduct_ind,
    attr_countryoforigin_statement,
    attr_isgs1item,
    attr_islikeitemrequired,
    like_item_product_reference_description,
    attr_dietaryclaims,
    attr_environmentalclaim,
    attr_marketingmessage,
    attr_nutritionalclaim,
    attr_warningstatement,
    attr_cons_rcmnd_use,
    attr_cons_strg_instructions,
    attr_cons_usg_instruction,
    attr_prep_cons_precautions,
    attr_preparationinstructions,
    attr_preparationtype,
    attr_allergenstatement2,
    attr_ingredientstatement2,
    attr_alrgn_lvl_containment_code,
    attr_allergentypecode,
    attr_nutrient_basis_qty,
    attr_preparationstate,
    attr_prepareddescription,
    attr_servingsize,
    attr_nutrient_basis_qty_per100g,
    attr_preparationstate_per100g,
    attr_prep_dscptn_per100g,
    attr_daily_val_intake_ptg,
    attr_nutrient_mnt_pcsn_code_per100g,
    attr_nutrient_mnt_pcsn_code,
    attr_nutrient_qty_per100g,
    attr_nutrientquantity,
    attr_nutrienttypecode,
    prepack_content_qty,
    attr_awards,
    attr_foodmatching,
    attr_occasion,
    attr_producttags,
    attr_alcoholrange,
    attr_alcoholrestricted,
    attr_closuretype,
    attr_countryoforiginliquor,
    attr_flavour,
    attr_liquorstyle,
    attr_nonalcoholicflag,
    attr_regionoforiginsuppitem,
    attr_regionoforigin,
    attr_standarddrinks,
    attr_stateoforigin,
    attr_grapevarietalsuppitem,
    attr_othergrapevarietal,
    attr_winebody,
    attr_winestyle,
    createddate
FROM ref_stibo_corporateitem'''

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
# MAGIC         create or replace table lh_cdm_cmn.ref_stibo_corporateitem
# MAGIC       as
# MAGIC WITH ref_stibo_corporateitem AS (
# MAGIC     SELECT *
# MAGIC     FROM lh_cdm_stg.Ref_STIBO_CorporateItem
# MAGIC )
# MAGIC SELECT
# MAGIC     id,
# MAGIC     name,
# MAGIC     attr_itemnumber,
# MAGIC     attr_fullitemdescription,
# MAGIC     attr_itemdescription,
# MAGIC     attr_itemdelete_status,
# MAGIC     attr_packsize,
# MAGIC     attr_outergtin,
# MAGIC     attr_innergtin,
# MAGIC     attr_consumergtin,
# MAGIC     attr_allergenstatement,
# MAGIC     attr_masterbuyingpack,
# MAGIC     attr_cdslevyenddate,
# MAGIC     attr_governanceapprovaldate,
# MAGIC     attr_governanceapproved,
# MAGIC     attr_ingredientstatement,
# MAGIC     attr_issingleuseplasticitem,
# MAGIC     attr_childtype,
# MAGIC     attr_netcontent,
# MAGIC     attr_pre_packitem,
# MAGIC     attr_prodmethodclaim,
# MAGIC     attr_prodstarrating,
# MAGIC     attr_scanningcoderequired_ind,
# MAGIC     attr_shlflifeaftrthwd,
# MAGIC     attr_suppliergln,
# MAGIC     attr_underbondproduct_ind,
# MAGIC     attr_countryoforigin_statement,
# MAGIC     attr_isgs1item,
# MAGIC     attr_islikeitemrequired,
# MAGIC     like_item_product_reference_description,
# MAGIC     attr_dietaryclaims,
# MAGIC     attr_environmentalclaim,
# MAGIC     attr_marketingmessage,
# MAGIC     attr_nutritionalclaim,
# MAGIC     attr_warningstatement,
# MAGIC     attr_cons_rcmnd_use,
# MAGIC     attr_cons_strg_instructions,
# MAGIC     attr_cons_usg_instruction,
# MAGIC     attr_prep_cons_precautions,
# MAGIC     attr_preparationinstructions,
# MAGIC     attr_preparationtype,
# MAGIC     attr_allergenstatement2,
# MAGIC     attr_ingredientstatement2,
# MAGIC     attr_alrgn_lvl_containment_code,
# MAGIC     attr_allergentypecode,
# MAGIC     attr_nutrient_basis_qty,
# MAGIC     attr_preparationstate,
# MAGIC     attr_prepareddescription,
# MAGIC     attr_servingsize,
# MAGIC     attr_nutrient_basis_qty_per100g,
# MAGIC     attr_preparationstate_per100g,
# MAGIC     attr_prep_dscptn_per100g,
# MAGIC     attr_daily_val_intake_ptg,
# MAGIC     attr_nutrient_mnt_pcsn_code_per100g,
# MAGIC     attr_nutrient_mnt_pcsn_code,
# MAGIC     attr_nutrient_qty_per100g,
# MAGIC     attr_nutrientquantity,
# MAGIC     attr_nutrienttypecode,
# MAGIC     prepack_content_qty,
# MAGIC     attr_awards,
# MAGIC     attr_foodmatching,
# MAGIC     attr_occasion,
# MAGIC     attr_producttags,
# MAGIC     attr_alcoholrange,
# MAGIC     attr_alcoholrestricted,
# MAGIC     attr_closuretype,
# MAGIC     attr_countryoforiginliquor,
# MAGIC     attr_flavour,
# MAGIC     attr_liquorstyle,
# MAGIC     attr_nonalcoholicflag,
# MAGIC     attr_regionoforiginsuppitem,
# MAGIC     attr_regionoforigin,
# MAGIC     attr_standarddrinks,
# MAGIC     attr_stateoforigin,
# MAGIC     attr_grapevarietalsuppitem,
# MAGIC     attr_othergrapevarietal,
# MAGIC     attr_winebody,
# MAGIC     attr_winestyle,
# MAGIC     createddate
# MAGIC FROM ref_stibo_corporateitem

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }
