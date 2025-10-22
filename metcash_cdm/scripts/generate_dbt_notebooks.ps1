param(
    [ValidateSet('development', 'qa')]
    [string]$Target = 'development'
)

$ErrorActionPreference = 'Stop'

# Generate and convert metadata
ingen_fab deploy get-metadata --all
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }

ingen_fab dbt convert-metadata --dbt-project transform_cdm_dbt --skip-profile-confirmation
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }

# Clean target directory for local build activities
ECHO 'Y' | ingen_fab dbt exec --skip-profile-confirmation -- stage run clean --project-dir transform_cdm_dbt --profiles-dir transform_cdm_dbt/profiles --target $Target
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }

# Build dbt project and initialise profile.
ECHO 'Y' | ingen_fab dbt exec --skip-profile-confirmation -- stage run build --project-dir transform_cdm_dbt --profiles-dir transform_cdm_dbt/profiles --target $Target
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }

# Generate Fabric notebooks to prepare for deployment
ECHO 'Y' | ingen_fab dbt exec --skip-profile-confirmation -- stage run post-scripts --project-dir transform_cdm_dbt --profiles-dir transform_cdm_dbt/profiles --target $Target
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }

ECHO 'Y' | ingen_fab dbt exec --skip-profile-confirmation -- stage run upload-artifacts --project-dir transform_cdm_dbt --profiles-dir transform_cdm_dbt/profiles --target $Target
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }

# Create Fabric notebook to be deployed to workspace
ingen_fab dbt create-notebooks --dbt-project transform_cdm_dbt --skip-profile-confirmation --target $Target
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }