# Introduction 
TODO 

# User Guides
- [Insight's Ingenious for Fabric](https://blog.insight-services-apac.dev/Insight_Ingenious_For_Fabric/)
- [Insight's DbtFabricSparkNb](https://blog.insight-services-apac.dev/APAC-Capability-DAI-DbtFabricSparkNb/)

# Getting Started
## Prerequisites
- Python 3.12+
- Git
- Microsoft Fabric workspace
- ODBC Driver for SQL Server v18

## Installation
### Create and activate virtual environment
```pwsh
# Create a virtual environment
python -m venv .venv

./.venv/Scripts/Activate.ps1
```

### Install dependencies

#### Method 1: uv (Recommended)

```pwsh
# Install uv if you haven't already
pip install uv

uv pip install -r requirements.txt --prerelease=allow 
```

#### Method 2: Using pip
```pwsh
pip install -r requirements.txt
```


### Initialise development environment
#### Environment Variables
```pwsh
# Project Location
$ENV:FABRIC_WORKSPACE_REPO_DIR="edaa-cdm\metcash_cdm"

# Target environment
$ENV:FABRIC_ENVIRONMENT="development"
```

#### Login to Azure CLI to connect to workspace
```
az login --tenant 4e8bf66f-8b02-4b25-9c5a-8ae5ba17b931 --allow-no-subscriptions 
```
#### Define and sync deployment workspace to codebase
```pwsh
# Initialise deployment workspace
ingen_fab init workspace --workspace-name <workspace_name>

# Sync workspace to codebase
ingen_fab deploy deploy
```

#### Install Dependencies
```pwsh
# DBT dependencies
dbt deps --project-dir ".\metcash_cdm\transform_cdm_dbt\"
```

#### Initialise dbt project
```pwsh
# Generate and convert metadata
ingen_fab deploy get-metadata --all 

ingen_fab dbt convert-metadata --dbt-project transform_cdm_dbt


# Build dbt project and initialise profile. Once prompted select edw (lh_cdm_cmn) Lakehouse by number
ingen_fab dbt exec -- stage run build --project-dir transform_cdm_dbt
```

!!! Update the profiles.yml file to have the project name: transform_cdm_dbt

```pwsh
# Generate Fabric notebooks to prepare for deployment
ingen_fab dbt exec -- stage run post-scripts --project-dir transform_cdm_dbt

# Create Fabric notebooks to be deployed to workspace
ingen_fab dbt create-notebooks --dbt-project transform_cdm_dbt

# Deploy notebooks if needed to workspace
ingen_fab deploy deploy

```

# Build and Test
TODO

# Contribute
TODO
