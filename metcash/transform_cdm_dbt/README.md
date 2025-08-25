# CDM dbt Project
## User Guides
- [Dbt Adapter for Fabric Spark - By Insight](https://blog.insight-services-apac.dev/APAC-Capability-DAI-DbtFabricSparkNb/user_guide/initial_setup/)

## Profile Setup
The following is an example of the dbt profile setup:
```yaml
transform_cdm_dbt:
  outputs:
    dev:
      auth: CLI             # Use az login to authenticate from CLI on local machine
      connect_retries: 10   # Default value. Do not change
      connect_timeout: 10   # Default value. Do not change
      endpoint: https://api.fabric.microsoft.com/v1 # Default value. Do not change
      lakehouse: lh_cdm_cmn                         # Default value. Do not change
      lakehouseid: 8205da55-7a02-48d4-8a27-504c268c5770 # Workspace specific CDM Common lakehouse GUID. For developers this should be fetched from developer specific workspaces e.g. EDAA_CDM_DEV_020
      log_lakehouse: config         
      schema: dbo                       # Default value. Do not change
      sql_endpoint: n73iwtqcrmsuxhc2rls3uf5zge-3bedj3w3dc7e3jzor765oyn72i   # SQL endpoint for the lh_cdm_cmn lakehouse. Has to be in this format
      tenant_id: 4e8bf66f-8b02-4b25-9c5a-8ae5ba17b931   # Tenant GUID. Do not change
      threads: 10                                       # Number of threads to use for the connection
      type: fabricsparknb                               # Use dbt-fabricspark notebook adapter
      workspaceid: b4acaa0d-3264-474d-816c-044055e88f21 # Developer workspace GUID
  target: dev

```
### Development and Deployment: Ingenious for Fabric specific instructions
[Generate dbt Notebooks](/README.md)

### Resources:
- Learn more about dbt [in the docs](https://docs.getdbt.com/docs/introduction)
- Check out [Discourse](https://discourse.getdbt.com/) for commonly asked questions and answers
- Join the [chat](https://community.getdbt.com/) on Slack for live discussions and support
- Find [dbt events](https://events.getdbt.com) near you
- Check out [the blog](https://blog.getdbt.com/) for the latest news on dbt's development and best practices
