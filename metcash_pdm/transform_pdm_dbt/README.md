# PDM dbt Project
## Install dbt-fabric (Windows)
```pwsh
pip install dbt-fabric==1.9.6
```
## User Guides
- [MS Fabric Warehouse Setup](https://docs.getdbt.com/docs/core/connect-data-platform/fabric-setup)

## Profile Setup
The following is an example of the dbt profile setup:
```yaml
transform_pdm_dbt:
  outputs:
    dev:
      authentication: CLI                                       # Use az login to authenticate from CLI on local machine
      database: wh_pdm                                          # Warehouse name. Do not change
      driver: ODBC Driver 18 for SQL Server                     # ODBC Driver. Do not change
      port: 1433                                                # Default port. Do not change
      schema: dbo                                               # Default schema. Can be overridden in model configurations
      server: n73iwtqcrmsuxhc2rls3uf5zge-bwvkzndegjgupalmarafl2epee.datawarehouse.fabric.microsoft.com  # Warehouse specific SQL endpoint. Change to reflect individual workspace warehouse SQL endpoint
      threads: 10                                               # Default number of threads
      type: fabric                                              # dbt Fabric Warehouse adapter
  target: dev

```
### Common commands
```pwsh
## Run all dbt models
dbt run

## Run specific model e.g. dim_location
dbt run --select dim_location

## Run dbt tests
dbt test
```

### Resources:
- Learn more about dbt [in the docs](https://docs.getdbt.com/docs/introduction)
- Check out [Discourse](https://discourse.getdbt.com/) for commonly asked questions and answers
- Join the [chat](https://community.getdbt.com/) on Slack for live discussions and support
- Find [dbt events](https://events.getdbt.com) near you
- Check out [the blog](https://blog.getdbt.com/) for the latest news on dbt's development and best practices
