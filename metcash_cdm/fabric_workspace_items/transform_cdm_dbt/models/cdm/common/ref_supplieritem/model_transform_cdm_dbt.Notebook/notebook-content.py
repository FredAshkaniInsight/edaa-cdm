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
        SET spark.sql.legacy.parquet.datetimeRebaseModeInWrite = LEGACY'''

for s in sql.split(';\n'):
    spark.sql(s)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


sql = '''
        SET spark.sql.legacy.parquet.datetimeRebaseModeInRead = LEGACY'''

for s in sql.split(';\n'):
    spark.sql(s)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


sql = '''
        create or replace table lh_cdm_cmn.ref_supplieritem
      as
SELECT 
    ID,
    Name,
    Parent_ID,
    Object_Type_Name,
    attr_itemnumber,
    attr_fullitemdescription,
    attr_itemdescription,
    attr_paytosupplierId,
    attr_paytosupplierName,
    attr_ptspDetails,
    attr_supplieritemstatus,
    attr_packsize,
    attr_outergtin,
    attr_innergtin,
    attr_consumergtin,
    attr_IntRangeWithALM,
    attr_IntRangeWithCCC,
    attr_IntRangeWithCSD,
    attr_IntALMStates,
    attr_IntCCCStates,
    attr_IntStatesCSD,
    attr_rangeWithALM,
    attr_rangeWithCCC,
    attr_rangeWithCSD,
    attr_rangeWithIGA,
    attr_ALMStates,
    attr_CCCStates,
    attr_IGAStates,
    attr_deletionreason,
    attr_item_price_eff_dt,
    attr_proformacost,
    attr_marketcost,
    attr_act_mktspreadcalccode,
    attr_act_mktspreadcalcrate,
    attr_gstrate,
    attr_newlinesrp,
    attr_listpricevariation,
    attr_itemdelete_status_dt,
    attr_cdslevy_dollar_perunit_act,
    attr_additionalphrase,
    attr_additivename,
    attr_alcoholstrength_percentage,
    attr_allergenstatement,
    attr_allergentype,
    attr_area_appelationname,
    attr_australiancontent_percentage,
    attr_cartonsperlayer_ti,
    attr_productregistration_num,
    attr_cdslevyenddate,
    attr_materialtype,
    attr_cigssleevecontents,
    attr_item_consumer_dim_dt,
    attr_item_consumer_dim_gross_wt,
    attr_consumergstexempt,
    attr_item_consumer_dim_ht,
    attr_item_consumer_dim_net_wt,
    attr_item_consumer_pack_form,
    attr_item_consumer_dim_width,
    attr_containerdeposititem_ind,
    attr_countryoforigin_duty,
    attr_countryoforiginitem_ind,
    attr_dangerousgoodsclass,
    attr_dangerousgoodspackgrp,
    attr_dngrsgoodsshpngname,
    attr_dangerousgoodssubrisk,
    attr_dangerousgoodsunno,
    attr_dietcertificate,
    attr_dispatchlimitrule,
    attr_distributionnotes,
    attr_emscodefireschedule,
    attr_emscodespillageschd,
    attr_excisable_customs,
    attr_expectedavgweeklysales,
    attr_firstorderquantity,
    attr_firstpromobrochure_ind,
    attr_firstpromodate,
    attr_flashpointdegreecelsius,
    attr_flashpointoperand,
    attr_flashpointtext,
    attr_flashpointtype,
    attr_gs1ErrorMsg,
    attr_isGS1Item,
    attr_hazardousidentifier,
    attr_hazardouspacktype,
    attr_hazardousunitsize,
    attr_hazardousunittype,
    attr_heac,
    attr_importedgoodflag,
    attr_ingredientstatement,
    attr_autoInitateSItems,
    attr_item_inner_dim_dt,
    attr_item_inner_dim_gross_wt,
    attr_item_inner_dim_ht,
    attr_item_inner_dim_net_wt,
    attr_item_inner_pack_form,
    attr_item_inner_pack_mat,
    attr_item_inner_dim_width,
    attr_wb_locationranged,
    attr_isdangerous_or_hazardousgoods_item,
    attr_isSingleUsePlasticItem,
    attr_itembrand,
    attr_itemdistributionmethod,
    attr_itemmarkfordelete_dt,
    attr_itemsrangedinexternalsystemsonly,
    attr_subrangeImpactedSItem,
    attr_itemsubbrand,
    attr_countryoforigin,
    attr_labellinglogo,
    attr_layers_hi,
    attr_leadtime,
    attr_linkeditemnumber,
    attr_locations_ranged,
    attr_loc_ranged_at_supplier,
    attr_locations_rangeextension,
    attr_marinepollutant,
    attr_marketsegment,
    attr_maximumshelflife,
    attr_maxtemperature,
    attr_minimumorderquantity,
    attr_multi_pack_liquor,
    attr_multi_pack_tobbaco,
    attr_netcontent,
    attr_cdslevy_dollar_perunit_nsw,
    attr_noofChildCodeforLiquor,
    attr_noofChildCodeforTobacco,
    attr_masterpack,
    attr_item_outer_dim_dt,
    attr_item_outer_dim_gross_wt,
    attr_item_outer_dim_ht,
    attr_item_outer_dim_net_wt,
    attr_item_outer_pack_form,
    attr_item_outer_pack_mat,
    attr_item_outer_dim_width,
    attr_packagingdesc,
    attr_packedstatement,
    attr_poisonousbyinhalation,
    attr_pre_packitem,
    attr_preventreinstate,
    attr_privatelabel_ind,
    attr_prodDietClaim,
    attr_prodMethodClaim,
    attr_prodStarRating,
    attr_productname,
    attr_prodNutritionalClaim,
    attr_purchasingitemavailabledate,
    attr_cdslevy_dollar_perunit_qld,
    attr_randomweight,
    attr_receivinglimit,
    attr_retailpacksize,
    attr_retailunit_lucpack,
    attr_msdsexpirydate,
    attr_msdsissuedate,
    attr_msdsrequired,
    attr_msdsuploaddate,
    attr_shlflifeaftrthwd,
    attr_hasshelflifeinfo_ind,
    attr_skipConsumerGtin,
    attr_standardcost,
    attr_submissionStatusTM,
    attr_subrangeId,
    attr_subrangeStatusTM,
    attr_vendoritemnumber,
    attr_supplierabsorbinglevy,
    attr_price_suppliercomments,
    attr_supplieritemnumber,
    attr_targetinstoredate,
    attr_tariffcode,
    attr_temp_locations_ranged,
    attr_underbondproduct_ind,
    attr_valueforduty,
    attr_rangeextension,
    attr_cdslevy_dollar_perunit_wa,
    attr_wetrate,
    attr_haspackedondateinfo_ind,
    attr_vintageyearnumber,
    attr_trdmgrassignee,
    attr_item_igaPrice_eff_dt,
    attr_bulkintiatedate,
    attr_catchweight,
    attr_commonsrpflag,
    attr_item_consumer_pckg_tare_wt,
    attr_countryoforigin_statement,
    attr_cpiind,
    attr_curt_sp_name,
    attr_currentWorkflowQueue,
    attr_dispatchlimit,
    attr_governanceapprovaldate,
    attr_gp,
    attr_itemendstatusdate,
    attr_mdgComments,
    metcash_Amend_Requested,
    attr_receivedDate_mcDisc,
    attr_currentUsername_newLine,
    attr_receivedDate_newLine,
    attr_userType_newLine,
    attr_ordersplitcategorycode,
    attr_item_outer_wd_pack_config,
    attr_perm_dispatchlimit,
    attr_perm_receivinglimit,
    attr_supplierActivityLogID,
    attr_priceChangeTM,
    attr_action_priceChange,
    attr_currentUsername_priceChange,
    attr_CurrentWorkflowCycleID,
    attr_receivedDate_priceChange,
    attr_userType_priceChange,
    attr_priority,
    attr_suppliergln,
    attr_currentUsername_siDisc,
    attr_receivedDate_siDisc,
    attr_userType_siDisc,
    attr_supplierSubmissionDetailsAmend,
    attr_supplierSubmissionDetailsPricing,
    attr_SuppToInnerLoc,
    attr_SuppToInnerLoc_ItemNumber,
    attr_SuppToLoc,
    attr_SuppToOuterLoc,
    attr_SuppToOuterrLoc_ItemNumber,
    attr_SupplierToPillarState,
    attr_temp_dispatchlimit,
    attr_temp_receivinglimit,
    attr_temp_ReceivinglimitDt,
    attr_hazardousunitmeasure,
    attr_catmgrcomments,
    attr_disc_tmcomments,
    attr_price_tmcomments,
    Supplier_Link,
    Supplier_Item_To_Location_item_Product_Reference_ID,
    Supplier_Item_To_Location_item_Product_Reference_Description,
    Supplier_Item_To_Inner_Location_item_Product_Reference_ID,
    Supplier_Item_To_Inner_Location_item_Product_Reference_Description,
    Supplier_Item_To_Outer_Location_item_Product_Reference_ID,
    Supplier_Item_To_Outer_Location_item_Product_Reference_Description,
    Supplier_Item_To_Corporate_Item_Product_Reference_ID,
    Supplier_Item_To_Corporate_Item_Product_Reference_Description,
    Supplier_Item_To_Inner_Corporate_Item_Product_Reference_ID,
    Supplier_Item_To_Inner_Corporate_Item_Product_Reference_Description,
    Supplier_Item_To_Outer_Corporate_Item_Product_Reference_ID,
    Supplier_Item_To_Outer_Corporate_Item_Product_Reference_Description,
    Prepack_Change_Itm_To_Itm_Product_Reference_ID,
    Prepack_Change_Itm_To_Itm_Product_Reference_Description,
    Supplier_Item_To_MSC_Subcommodity,
    Supplier_Item_To_Supplier_Item_Price_External_Old_Product_Reference_ID,
    Supplier_Item_To_Supplier_Item_Price_External_Old_Product_Reference_Description,
    Supplier_Item_To_Supplier_Item_Price_Internal_Old_Product_Reference_ID,
    Supplier_Item_To_Supplier_Item_Price_Internal_Old_Product_Reference_Description,
    Supplier_Item_To_PillarState_Classification_Reference_ID,
    Supplier_Item_To_PillarState_Classification_Reference_Description,
    MSC_National_Private_Label_Mgr_Link_Classification_Reference_ID,
    MSC_National_Private_Label_Mgr_Link_Classification_Reference_Description,
    MSC_National_Trade_Mgr_For_Food_Link_Classification_Reference_ID,
    MSC_National_Trade_Mgr_For_Food_Link_Classification_Reference_Description,
    MSC_National_Trade_Mgr_For_Liquor_Link_Classification_Reference_ID,
    MSC_National_Trade_Mgr_For_Liquor_Link_Classification_Reference_Description,
    attr_currentActionPriceChange,
    attr_dq_itemdescription,
    attr_dq_netcontent,
    attr_dq_privatelabel_ind,
    attr_dq_masterpack,
    attr_dq_packsize_and_retailunitluc,
    attr_dq_retailpacksize,
    attr_dq_gstcode,
    attr_dq_metcashitemtype,
    attr_dq_mlc_ccc,
    attr_dq_mlc_csd,
    attr_dq_mlc_iga_ec,
    attr_dq_mlc_iga_sa,
    attr_dq_mlc_iga_wa,
    attr_dq_msc,
    attr_dq_buyfromsupplierId,
    attr_dq_paytosuppliername,
    attr_dq_gp_perct,
    attr_dq_po_listcost,
    attr_dq_srp,
    attr_dq_productregistration_num,
    attr_dq_cdslevy_dollar_perunit,
    attr_dq_cdsmaterialtype,
    attr_dq_rangingprohibiteditem,
    attr_dq_countryoforiginitem_ind,
    attr_dq_bvreport_attached,
    attr_dq_sds_attached,
    attr_dq_compostable_cert,
    attr_dq_comments,
    attr_currentActionWorkflow,
    attr_action_amend,
    attr_workflowRejectionCount,
    attr_CurrNewamendWordflowCycleID,
    attr_ImportBasePurchasePrice,
    attr_CurrencyCode,
    attr_CurrencyCode_Listcost,
    Consumer_BVR_Asset_Reference_Name,
    Country_Of_Origin_Certificate_Asset_Reference_Name,
    Free_Trade_Agreement_Asset_Reference_Name,
    Head_Of_Trade_Priority_Approval_Email_Attachment_Asset_Reference_Name,
    Image_2_Asset_Reference_Name,
    Image_3_Asset_Reference_Name,
    Inner_BVR_Asset_Reference_Name,
    Outer_BVR_Asset_Reference_Name,
    Primary_Product_Image_Asset_Reference_Name,
    Product_Image_Asset_Reference_Name,
    Safety_Data_Sheet_Asset_Reference_Name,
    Single_Use_Plastic_Certificate_Asset_Reference_Name,
    attr_SupplierSubmissionUser,
    attr_SupplierSubmissionDate,
    attr_TMApprovalUser,
    attr_TMApprovalDate,
    attr_preferenceRule,
    attr_preferenceScheme,
    attr_ui_msc_department,
    attr_ui_msc_category,
    attr_ui_msc_commodity,
    attr_ui_msc_subcommodity,
    attr_createItem_WorkType_Latest,
    attr_dietaryClaims,
    attr_environmentalClaim,
    attr_marketingMessage,
    attr_nutritionalClaim,
    attr_warningStatement,
    attr_cons_rcmnd_use,
    attr_cons_strg_instructions,
    attr_cons_usg_instruction,
    attr_prep_cons_precautions,
    attr_preparationInstructions,
    attr_preparationType,
    attr_allergenStatement2,
    attr_ingredientStatement2,
    attr_alrgn_lvl_containment_code,
    attr_allergenTypeCode,
    attr_nutrient_basis_qty,
    attr_preparationState,
    attr_preparedDescription,
    attr_servingSize,
    attr_nutrient_basis_qty_per100g,
    attr_preparationState_per100g,
    attr_prep_dscptn_per100g,
    attr_daily_val_intake_ptg,
    attr_nutrient_mnt_pcsn_code_per100g,
    attr_nutrient_mnt_pcsn_code,
    attr_nutrient_qty_per100g,
    attr_nutrientQuantity,
    attr_nutrientTypeCode,
    attr_awards,
    attr_foodmatching,
    attr_occasion,
    attr_producttags,
    attr_alcoholrange,
    attr_closuretype,
    attr_countryoforiginliquor,
    attr_flavour,
    attr_liquorage,
    attr_liquorstyle,
    attr_regionoforiginsuppitem,
    attr_standarddrinks,
    attr_stateoforigin,
    attr_grapevarietalsuppitem,
    attr_winebody,
    attr_winestyle,
    attr_releasedate,
    DataLakeModified_DateTime,
    DML_Action,
    RECID,
    Pipeline_Run_Id,
    Is_Delete_Flag,
    Is_Current_Flag,
    Batch_Run_Datetime,
    Source_System_Valid_From_Datetime,
    Source_System_Valid_To_Datetime
FROM lh_cdm_stg.STIBO_SupplierItem'''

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
# MAGIC         SET spark.sql.legacy.parquet.datetimeRebaseModeInWrite = LEGACY

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC         SET spark.sql.legacy.parquet.datetimeRebaseModeInRead = LEGACY

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC         create or replace table lh_cdm_cmn.ref_supplieritem
# MAGIC       as
# MAGIC SELECT 
# MAGIC     ID,
# MAGIC     Name,
# MAGIC     Parent_ID,
# MAGIC     Object_Type_Name,
# MAGIC     attr_itemnumber,
# MAGIC     attr_fullitemdescription,
# MAGIC     attr_itemdescription,
# MAGIC     attr_paytosupplierId,
# MAGIC     attr_paytosupplierName,
# MAGIC     attr_ptspDetails,
# MAGIC     attr_supplieritemstatus,
# MAGIC     attr_packsize,
# MAGIC     attr_outergtin,
# MAGIC     attr_innergtin,
# MAGIC     attr_consumergtin,
# MAGIC     attr_IntRangeWithALM,
# MAGIC     attr_IntRangeWithCCC,
# MAGIC     attr_IntRangeWithCSD,
# MAGIC     attr_IntALMStates,
# MAGIC     attr_IntCCCStates,
# MAGIC     attr_IntStatesCSD,
# MAGIC     attr_rangeWithALM,
# MAGIC     attr_rangeWithCCC,
# MAGIC     attr_rangeWithCSD,
# MAGIC     attr_rangeWithIGA,
# MAGIC     attr_ALMStates,
# MAGIC     attr_CCCStates,
# MAGIC     attr_IGAStates,
# MAGIC     attr_deletionreason,
# MAGIC     attr_item_price_eff_dt,
# MAGIC     attr_proformacost,
# MAGIC     attr_marketcost,
# MAGIC     attr_act_mktspreadcalccode,
# MAGIC     attr_act_mktspreadcalcrate,
# MAGIC     attr_gstrate,
# MAGIC     attr_newlinesrp,
# MAGIC     attr_listpricevariation,
# MAGIC     attr_itemdelete_status_dt,
# MAGIC     attr_cdslevy_dollar_perunit_act,
# MAGIC     attr_additionalphrase,
# MAGIC     attr_additivename,
# MAGIC     attr_alcoholstrength_percentage,
# MAGIC     attr_allergenstatement,
# MAGIC     attr_allergentype,
# MAGIC     attr_area_appelationname,
# MAGIC     attr_australiancontent_percentage,
# MAGIC     attr_cartonsperlayer_ti,
# MAGIC     attr_productregistration_num,
# MAGIC     attr_cdslevyenddate,
# MAGIC     attr_materialtype,
# MAGIC     attr_cigssleevecontents,
# MAGIC     attr_item_consumer_dim_dt,
# MAGIC     attr_item_consumer_dim_gross_wt,
# MAGIC     attr_consumergstexempt,
# MAGIC     attr_item_consumer_dim_ht,
# MAGIC     attr_item_consumer_dim_net_wt,
# MAGIC     attr_item_consumer_pack_form,
# MAGIC     attr_item_consumer_dim_width,
# MAGIC     attr_containerdeposititem_ind,
# MAGIC     attr_countryoforigin_duty,
# MAGIC     attr_countryoforiginitem_ind,
# MAGIC     attr_dangerousgoodsclass,
# MAGIC     attr_dangerousgoodspackgrp,
# MAGIC     attr_dngrsgoodsshpngname,
# MAGIC     attr_dangerousgoodssubrisk,
# MAGIC     attr_dangerousgoodsunno,
# MAGIC     attr_dietcertificate,
# MAGIC     attr_dispatchlimitrule,
# MAGIC     attr_distributionnotes,
# MAGIC     attr_emscodefireschedule,
# MAGIC     attr_emscodespillageschd,
# MAGIC     attr_excisable_customs,
# MAGIC     attr_expectedavgweeklysales,
# MAGIC     attr_firstorderquantity,
# MAGIC     attr_firstpromobrochure_ind,
# MAGIC     attr_firstpromodate,
# MAGIC     attr_flashpointdegreecelsius,
# MAGIC     attr_flashpointoperand,
# MAGIC     attr_flashpointtext,
# MAGIC     attr_flashpointtype,
# MAGIC     attr_gs1ErrorMsg,
# MAGIC     attr_isGS1Item,
# MAGIC     attr_hazardousidentifier,
# MAGIC     attr_hazardouspacktype,
# MAGIC     attr_hazardousunitsize,
# MAGIC     attr_hazardousunittype,
# MAGIC     attr_heac,
# MAGIC     attr_importedgoodflag,
# MAGIC     attr_ingredientstatement,
# MAGIC     attr_autoInitateSItems,
# MAGIC     attr_item_inner_dim_dt,
# MAGIC     attr_item_inner_dim_gross_wt,
# MAGIC     attr_item_inner_dim_ht,
# MAGIC     attr_item_inner_dim_net_wt,
# MAGIC     attr_item_inner_pack_form,
# MAGIC     attr_item_inner_pack_mat,
# MAGIC     attr_item_inner_dim_width,
# MAGIC     attr_wb_locationranged,
# MAGIC     attr_isdangerous_or_hazardousgoods_item,
# MAGIC     attr_isSingleUsePlasticItem,
# MAGIC     attr_itembrand,
# MAGIC     attr_itemdistributionmethod,
# MAGIC     attr_itemmarkfordelete_dt,
# MAGIC     attr_itemsrangedinexternalsystemsonly,
# MAGIC     attr_subrangeImpactedSItem,
# MAGIC     attr_itemsubbrand,
# MAGIC     attr_countryoforigin,
# MAGIC     attr_labellinglogo,
# MAGIC     attr_layers_hi,
# MAGIC     attr_leadtime,
# MAGIC     attr_linkeditemnumber,
# MAGIC     attr_locations_ranged,
# MAGIC     attr_loc_ranged_at_supplier,
# MAGIC     attr_locations_rangeextension,
# MAGIC     attr_marinepollutant,
# MAGIC     attr_marketsegment,
# MAGIC     attr_maximumshelflife,
# MAGIC     attr_maxtemperature,
# MAGIC     attr_minimumorderquantity,
# MAGIC     attr_multi_pack_liquor,
# MAGIC     attr_multi_pack_tobbaco,
# MAGIC     attr_netcontent,
# MAGIC     attr_cdslevy_dollar_perunit_nsw,
# MAGIC     attr_noofChildCodeforLiquor,
# MAGIC     attr_noofChildCodeforTobacco,
# MAGIC     attr_masterpack,
# MAGIC     attr_item_outer_dim_dt,
# MAGIC     attr_item_outer_dim_gross_wt,
# MAGIC     attr_item_outer_dim_ht,
# MAGIC     attr_item_outer_dim_net_wt,
# MAGIC     attr_item_outer_pack_form,
# MAGIC     attr_item_outer_pack_mat,
# MAGIC     attr_item_outer_dim_width,
# MAGIC     attr_packagingdesc,
# MAGIC     attr_packedstatement,
# MAGIC     attr_poisonousbyinhalation,
# MAGIC     attr_pre_packitem,
# MAGIC     attr_preventreinstate,
# MAGIC     attr_privatelabel_ind,
# MAGIC     attr_prodDietClaim,
# MAGIC     attr_prodMethodClaim,
# MAGIC     attr_prodStarRating,
# MAGIC     attr_productname,
# MAGIC     attr_prodNutritionalClaim,
# MAGIC     attr_purchasingitemavailabledate,
# MAGIC     attr_cdslevy_dollar_perunit_qld,
# MAGIC     attr_randomweight,
# MAGIC     attr_receivinglimit,
# MAGIC     attr_retailpacksize,
# MAGIC     attr_retailunit_lucpack,
# MAGIC     attr_msdsexpirydate,
# MAGIC     attr_msdsissuedate,
# MAGIC     attr_msdsrequired,
# MAGIC     attr_msdsuploaddate,
# MAGIC     attr_shlflifeaftrthwd,
# MAGIC     attr_hasshelflifeinfo_ind,
# MAGIC     attr_skipConsumerGtin,
# MAGIC     attr_standardcost,
# MAGIC     attr_submissionStatusTM,
# MAGIC     attr_subrangeId,
# MAGIC     attr_subrangeStatusTM,
# MAGIC     attr_vendoritemnumber,
# MAGIC     attr_supplierabsorbinglevy,
# MAGIC     attr_price_suppliercomments,
# MAGIC     attr_supplieritemnumber,
# MAGIC     attr_targetinstoredate,
# MAGIC     attr_tariffcode,
# MAGIC     attr_temp_locations_ranged,
# MAGIC     attr_underbondproduct_ind,
# MAGIC     attr_valueforduty,
# MAGIC     attr_rangeextension,
# MAGIC     attr_cdslevy_dollar_perunit_wa,
# MAGIC     attr_wetrate,
# MAGIC     attr_haspackedondateinfo_ind,
# MAGIC     attr_vintageyearnumber,
# MAGIC     attr_trdmgrassignee,
# MAGIC     attr_item_igaPrice_eff_dt,
# MAGIC     attr_bulkintiatedate,
# MAGIC     attr_catchweight,
# MAGIC     attr_commonsrpflag,
# MAGIC     attr_item_consumer_pckg_tare_wt,
# MAGIC     attr_countryoforigin_statement,
# MAGIC     attr_cpiind,
# MAGIC     attr_curt_sp_name,
# MAGIC     attr_currentWorkflowQueue,
# MAGIC     attr_dispatchlimit,
# MAGIC     attr_governanceapprovaldate,
# MAGIC     attr_gp,
# MAGIC     attr_itemendstatusdate,
# MAGIC     attr_mdgComments,
# MAGIC     metcash_Amend_Requested,
# MAGIC     attr_receivedDate_mcDisc,
# MAGIC     attr_currentUsername_newLine,
# MAGIC     attr_receivedDate_newLine,
# MAGIC     attr_userType_newLine,
# MAGIC     attr_ordersplitcategorycode,
# MAGIC     attr_item_outer_wd_pack_config,
# MAGIC     attr_perm_dispatchlimit,
# MAGIC     attr_perm_receivinglimit,
# MAGIC     attr_supplierActivityLogID,
# MAGIC     attr_priceChangeTM,
# MAGIC     attr_action_priceChange,
# MAGIC     attr_currentUsername_priceChange,
# MAGIC     attr_CurrentWorkflowCycleID,
# MAGIC     attr_receivedDate_priceChange,
# MAGIC     attr_userType_priceChange,
# MAGIC     attr_priority,
# MAGIC     attr_suppliergln,
# MAGIC     attr_currentUsername_siDisc,
# MAGIC     attr_receivedDate_siDisc,
# MAGIC     attr_userType_siDisc,
# MAGIC     attr_supplierSubmissionDetailsAmend,
# MAGIC     attr_supplierSubmissionDetailsPricing,
# MAGIC     attr_SuppToInnerLoc,
# MAGIC     attr_SuppToInnerLoc_ItemNumber,
# MAGIC     attr_SuppToLoc,
# MAGIC     attr_SuppToOuterLoc,
# MAGIC     attr_SuppToOuterrLoc_ItemNumber,
# MAGIC     attr_SupplierToPillarState,
# MAGIC     attr_temp_dispatchlimit,
# MAGIC     attr_temp_receivinglimit,
# MAGIC     attr_temp_ReceivinglimitDt,
# MAGIC     attr_hazardousunitmeasure,
# MAGIC     attr_catmgrcomments,
# MAGIC     attr_disc_tmcomments,
# MAGIC     attr_price_tmcomments,
# MAGIC     Supplier_Link,
# MAGIC     Supplier_Item_To_Location_item_Product_Reference_ID,
# MAGIC     Supplier_Item_To_Location_item_Product_Reference_Description,
# MAGIC     Supplier_Item_To_Inner_Location_item_Product_Reference_ID,
# MAGIC     Supplier_Item_To_Inner_Location_item_Product_Reference_Description,
# MAGIC     Supplier_Item_To_Outer_Location_item_Product_Reference_ID,
# MAGIC     Supplier_Item_To_Outer_Location_item_Product_Reference_Description,
# MAGIC     Supplier_Item_To_Corporate_Item_Product_Reference_ID,
# MAGIC     Supplier_Item_To_Corporate_Item_Product_Reference_Description,
# MAGIC     Supplier_Item_To_Inner_Corporate_Item_Product_Reference_ID,
# MAGIC     Supplier_Item_To_Inner_Corporate_Item_Product_Reference_Description,
# MAGIC     Supplier_Item_To_Outer_Corporate_Item_Product_Reference_ID,
# MAGIC     Supplier_Item_To_Outer_Corporate_Item_Product_Reference_Description,
# MAGIC     Prepack_Change_Itm_To_Itm_Product_Reference_ID,
# MAGIC     Prepack_Change_Itm_To_Itm_Product_Reference_Description,
# MAGIC     Supplier_Item_To_MSC_Subcommodity,
# MAGIC     Supplier_Item_To_Supplier_Item_Price_External_Old_Product_Reference_ID,
# MAGIC     Supplier_Item_To_Supplier_Item_Price_External_Old_Product_Reference_Description,
# MAGIC     Supplier_Item_To_Supplier_Item_Price_Internal_Old_Product_Reference_ID,
# MAGIC     Supplier_Item_To_Supplier_Item_Price_Internal_Old_Product_Reference_Description,
# MAGIC     Supplier_Item_To_PillarState_Classification_Reference_ID,
# MAGIC     Supplier_Item_To_PillarState_Classification_Reference_Description,
# MAGIC     MSC_National_Private_Label_Mgr_Link_Classification_Reference_ID,
# MAGIC     MSC_National_Private_Label_Mgr_Link_Classification_Reference_Description,
# MAGIC     MSC_National_Trade_Mgr_For_Food_Link_Classification_Reference_ID,
# MAGIC     MSC_National_Trade_Mgr_For_Food_Link_Classification_Reference_Description,
# MAGIC     MSC_National_Trade_Mgr_For_Liquor_Link_Classification_Reference_ID,
# MAGIC     MSC_National_Trade_Mgr_For_Liquor_Link_Classification_Reference_Description,
# MAGIC     attr_currentActionPriceChange,
# MAGIC     attr_dq_itemdescription,
# MAGIC     attr_dq_netcontent,
# MAGIC     attr_dq_privatelabel_ind,
# MAGIC     attr_dq_masterpack,
# MAGIC     attr_dq_packsize_and_retailunitluc,
# MAGIC     attr_dq_retailpacksize,
# MAGIC     attr_dq_gstcode,
# MAGIC     attr_dq_metcashitemtype,
# MAGIC     attr_dq_mlc_ccc,
# MAGIC     attr_dq_mlc_csd,
# MAGIC     attr_dq_mlc_iga_ec,
# MAGIC     attr_dq_mlc_iga_sa,
# MAGIC     attr_dq_mlc_iga_wa,
# MAGIC     attr_dq_msc,
# MAGIC     attr_dq_buyfromsupplierId,
# MAGIC     attr_dq_paytosuppliername,
# MAGIC     attr_dq_gp_perct,
# MAGIC     attr_dq_po_listcost,
# MAGIC     attr_dq_srp,
# MAGIC     attr_dq_productregistration_num,
# MAGIC     attr_dq_cdslevy_dollar_perunit,
# MAGIC     attr_dq_cdsmaterialtype,
# MAGIC     attr_dq_rangingprohibiteditem,
# MAGIC     attr_dq_countryoforiginitem_ind,
# MAGIC     attr_dq_bvreport_attached,
# MAGIC     attr_dq_sds_attached,
# MAGIC     attr_dq_compostable_cert,
# MAGIC     attr_dq_comments,
# MAGIC     attr_currentActionWorkflow,
# MAGIC     attr_action_amend,
# MAGIC     attr_workflowRejectionCount,
# MAGIC     attr_CurrNewamendWordflowCycleID,
# MAGIC     attr_ImportBasePurchasePrice,
# MAGIC     attr_CurrencyCode,
# MAGIC     attr_CurrencyCode_Listcost,
# MAGIC     Consumer_BVR_Asset_Reference_Name,
# MAGIC     Country_Of_Origin_Certificate_Asset_Reference_Name,
# MAGIC     Free_Trade_Agreement_Asset_Reference_Name,
# MAGIC     Head_Of_Trade_Priority_Approval_Email_Attachment_Asset_Reference_Name,
# MAGIC     Image_2_Asset_Reference_Name,
# MAGIC     Image_3_Asset_Reference_Name,
# MAGIC     Inner_BVR_Asset_Reference_Name,
# MAGIC     Outer_BVR_Asset_Reference_Name,
# MAGIC     Primary_Product_Image_Asset_Reference_Name,
# MAGIC     Product_Image_Asset_Reference_Name,
# MAGIC     Safety_Data_Sheet_Asset_Reference_Name,
# MAGIC     Single_Use_Plastic_Certificate_Asset_Reference_Name,
# MAGIC     attr_SupplierSubmissionUser,
# MAGIC     attr_SupplierSubmissionDate,
# MAGIC     attr_TMApprovalUser,
# MAGIC     attr_TMApprovalDate,
# MAGIC     attr_preferenceRule,
# MAGIC     attr_preferenceScheme,
# MAGIC     attr_ui_msc_department,
# MAGIC     attr_ui_msc_category,
# MAGIC     attr_ui_msc_commodity,
# MAGIC     attr_ui_msc_subcommodity,
# MAGIC     attr_createItem_WorkType_Latest,
# MAGIC     attr_dietaryClaims,
# MAGIC     attr_environmentalClaim,
# MAGIC     attr_marketingMessage,
# MAGIC     attr_nutritionalClaim,
# MAGIC     attr_warningStatement,
# MAGIC     attr_cons_rcmnd_use,
# MAGIC     attr_cons_strg_instructions,
# MAGIC     attr_cons_usg_instruction,
# MAGIC     attr_prep_cons_precautions,
# MAGIC     attr_preparationInstructions,
# MAGIC     attr_preparationType,
# MAGIC     attr_allergenStatement2,
# MAGIC     attr_ingredientStatement2,
# MAGIC     attr_alrgn_lvl_containment_code,
# MAGIC     attr_allergenTypeCode,
# MAGIC     attr_nutrient_basis_qty,
# MAGIC     attr_preparationState,
# MAGIC     attr_preparedDescription,
# MAGIC     attr_servingSize,
# MAGIC     attr_nutrient_basis_qty_per100g,
# MAGIC     attr_preparationState_per100g,
# MAGIC     attr_prep_dscptn_per100g,
# MAGIC     attr_daily_val_intake_ptg,
# MAGIC     attr_nutrient_mnt_pcsn_code_per100g,
# MAGIC     attr_nutrient_mnt_pcsn_code,
# MAGIC     attr_nutrient_qty_per100g,
# MAGIC     attr_nutrientQuantity,
# MAGIC     attr_nutrientTypeCode,
# MAGIC     attr_awards,
# MAGIC     attr_foodmatching,
# MAGIC     attr_occasion,
# MAGIC     attr_producttags,
# MAGIC     attr_alcoholrange,
# MAGIC     attr_closuretype,
# MAGIC     attr_countryoforiginliquor,
# MAGIC     attr_flavour,
# MAGIC     attr_liquorage,
# MAGIC     attr_liquorstyle,
# MAGIC     attr_regionoforiginsuppitem,
# MAGIC     attr_standarddrinks,
# MAGIC     attr_stateoforigin,
# MAGIC     attr_grapevarietalsuppitem,
# MAGIC     attr_winebody,
# MAGIC     attr_winestyle,
# MAGIC     attr_releasedate,
# MAGIC     DataLakeModified_DateTime,
# MAGIC     DML_Action,
# MAGIC     RECID,
# MAGIC     Pipeline_Run_Id,
# MAGIC     Is_Delete_Flag,
# MAGIC     Is_Current_Flag,
# MAGIC     Batch_Run_Datetime,
# MAGIC     Source_System_Valid_From_Datetime,
# MAGIC     Source_System_Valid_To_Datetime
# MAGIC FROM lh_cdm_stg.STIBO_SupplierItem

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }
