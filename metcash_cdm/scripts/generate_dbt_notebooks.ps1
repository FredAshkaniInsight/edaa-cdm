# Generate and convert metadata
ingen_fab deploy get-metadata --all 

ingen_fab dbt convert-metadata --dbt-project transform_cdm_dbt --skip-profile-confirmation

# Clean target directory for local build activities
"y" | ingen_fab dbt exec -- stage run clean --project-dir transform_cdm_dbt

# Build dbt project and initialise profile. Once prompted select edw (LH_CDM_CMN) Lakehouse by number
"`n`n" | ingen_fab dbt exec -- stage run build --project-dir transform_cdm_dbt

# Generate Fabric notebooks to prepare for deployment
"`n`n" | ingen_fab dbt exec -- stage run post-scripts --project-dir transform_cdm_dbt

# Create Fabric notebook to be deployed to workspace
"`n`n" | ingen_fab dbt create-notebooks --dbt-project transform_cdm_dbt