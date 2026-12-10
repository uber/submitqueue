# Azure Pipelines build runner

The `azuredevops` runner queues one Azure Pipelines build per speculative build attempt. It reads the pipeline definition from a trusted ref. A single head batch can have several speculative bases, so the pipeline must assemble and test the tree described by each dispatch.

## Orchestrator configuration

Select the runner in the queue's `buildRunner` entry in `profiles.yaml`.

```yaml
queues:
  - name: release
    buildRunner:
      type: azuredevops
      baseUrl: https://dev.azure.com/example/project
      pipeline: "31"
```

`baseUrl` is the Azure DevOps project URL and `pipeline` is the numeric pipeline ID. SubmitQueue supplies the API paths and version. The optional `ref` selects the full source ref and defaults to `refs/heads/main`. The optional `timeout` sets the HTTP request timeout as a Go duration.

### Entra workload identity

The orchestrator uses workload identity when `tokenEnv` is omitted. Register a Microsoft Entra application in the tenant that backs the Azure DevOps organization and federate it with the orchestrator's service account. Configure the federated credential with the deployment's OIDC issuer, the service account subject, and audience `api://AzureADTokenExchange`. Add the application's service principal to the Azure DevOps organization and grant **View builds**, **Queue builds**, and **Stop builds** on the configured pipeline.

Set `AZURE_DEVOPS_TENANT_ID` and `AZURE_DEVOPS_CLIENT_ID` to that application's tenant and client IDs. Set `AZURE_FEDERATED_TOKEN_FILE` to the projected service account token file. The orchestrator uses the Azure SDK to acquire and refresh access tokens for Azure DevOps and sends them as bearer tokens.

### Personal access token

Set `tokenEnv: AZURE_DEVOPS_PAT` to use a PAT with **Build (Read & execute)** scope. The PAT identity needs the same pipeline permissions. Inject the named environment variable into the orchestrator process. For Docker Compose, pass it through to `orchestrator-service`.

## Pipeline contract

Declare these four YAML runtime parameters with type `string`.

| Parameter | Value |
| --- | --- |
| `sq_base_uris` | JSON array of pinned dependency change URIs in application order, or `[]` for an empty base |
| `sq_head_uris` | JSON array of pinned change URIs in the batch under test, in application order |
| `sq_queue` | SubmitQueue queue name |
| `sq_metadata` | JSON object of caller-supplied string attributes, or `{}` |

Pass the parameters to the build script as data through the step environment. From the queue's target branch, apply the pinned changes from `sq_base_uris` first, then those from `sq_head_uris`, and run the repository's checks on that tree. A failure to resolve or apply any change must fail the build. Azure records a REST-queued build as a manual run, so the validation jobs must run for that trigger reason.

SubmitQueue polls by Azure build ID and includes the build's web link in request history when Azure supplies it. Only a completed `succeeded` result passes. A partially successful build fails the path. Azure can accept a dispatch before SubmitQueue receives its ID, so a redelivery after an ambiguous failure can queue another build.

To verify a deployment, use a test queue with a dependency change that introduces a symbol and a head change whose test uses it. Follow the build links in request history. The path containing both changes should pass, and the same head built on a target that lacks the dependency should fail.
