# Generate and convert metadata
ingen_fab deploy get-metadata --all

ingen_fab dbt convert-metadata --dbt-project transform_cdm_dbt --skip-profile-confirmation

# Clean target directory for local build activities
ECHO 'Y' | ingen_fab dbt exec --skip-profile-confirmation -- stage run clean --project-dir transform_cdm_dbt --profiles-dir transform_cdm_dbt/profiles

# Build dbt project and initialise profile. Once prompted select edw (LH_CDM_CMN) Lakehouse by number
ECHO 'Y' | ingen_fab dbt exec --skip-profile-confirmation -- stage run build --project-dir transform_cdm_dbt --profiles-dir transform_cdm_dbt/profiles

# Generate Fabric notebooks to prepare for deployment
ECHO 'Y' | ingen_fab dbt exec --skip-profile-confirmation -- stage run post-scripts --project-dir transform_cdm_dbt --profiles-dir transform_cdm_dbt/profiles

ECHO 'Y' | ingen_fab dbt exec --skip-profile-confirmation -- stage run upload-artifacts --project-dir transform_cdm_dbt --profiles-dir transform_cdm_dbt/profiles

# Create Fabric notebook to be deployed to workspace
ingen_fab dbt create-notebooks --dbt-project transform_cdm_dbt  --skip-profile-confirmation