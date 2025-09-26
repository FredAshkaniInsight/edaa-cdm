{{
    config(
        materialized = 'table'
    )
}}

WITH hana_dim_customer_denorm_cds_audit AS (
    SELECT *
    FROM {{ source('lh_cdm_stg', 'HANA_DIM_CUSTOMER_DENORM_CDS_AUDIT')}}
)

SELECT
	customer_sk
	,customer_cd
	,customer_nm
	,store_id
	,recent_store_nm
	,administration_state_cd
	,dsa_commencement
	,dsa_exit_dt
	,exception_type
	,mso_cd
	,mso_nm
	,product_range_type
	,program_type
	,rebate_type
	,retail_smtrs
	,store_channel_cd
	,store_status_dsc
	,village_cd
	,village_dsc
	,store_smtrs
	,reference_basket
	,mso
	,store_channel
	,dsa_commencement_date
	,dsa_exit_date
	,bus_pillar_cd
	,ban_grp_cd
	,main_address_line_1_txt
	,main_address_line_2_txt
	,main_address_suburb_txt
	,main_address_post_code_txt
	,main_address_state_txt
	,bill_to_address_line_1_txt
	,bill_to_address_line_2_txt
	,bill_to_address_suburb_txt
	,bill_to_address_post_code_txt
	,bill_to_address_state_txt
	,liq_lic_num
	,sales_representative_cd
	,national_banner_group
	,sales_rep_type
	,sales_representative_nm
	,ban_grp_nm
	,current_cds_state_cd
	,history_cds_state_cd
	,cds_include_flg
	,qld_cds_include_flg
	,natfin_year_num
	,extract_day_num
	,created_dt
	,wa_cds_include_flg
FROM hana_dim_customer_denorm_cds_audit