# DB-as-a-SaaS API

FastAPI service that provisions PostgreSQL instances in an existing Kubernetes cluster. The API has a control-plane PostgreSQL database for tenant, instance, database, and operation metadata. New database clusters are managed by the CloudNativePG Kubernetes operator.

## What is implemented

- An administrator creates tenants and issues tenant API keys.
- Each tenant is assigned a dedicated Kubernetes namespace.
- A tenant can request multiple PostgreSQL instances.
- Each new instance starts with three PostgreSQL instances: one primary and two replicas, with one synchronous standby required for commits.
- CloudNativePG provides read/write and read-only Services. A metrics-driven autoscaler adjusts the cluster's replica count.
- Each instance can contain multiple logical databases.
- Instance provisioning is asynchronous; additional logical database creation is synchronous.
- Instance credentials are returned through a separate, one-time API request.

This is an MVP, not a fully managed database service. Private customer networking, backups/restore, quotas, restrictive network policies, and database password rotation are not implemented. Synchronous replication and operator-managed failover improve availability but do not guarantee zero interruption. Do not expose this service to customer networks without TLS and a reviewed network/security setup.

## Requirements

- Windows PowerShell (commands below use PowerShell syntax)
- Python 3.11 or newer (examples use Python 3.12)
- PostgreSQL reachable by the API for control-plane metadata
- Kubernetes cluster reachable using the active kubeconfig context
- `kubectl` configured for that cluster
- Kubernetes Metrics Server available when autoscaling is enabled (`kubectl top pods` works)
- At least three schedulable worker nodes for PostgreSQL pod anti-affinity

The API's Kubernetes identity needs permission to get/create namespaces and Secrets, create/get CloudNativePG Cluster resources, read Cluster status, patch the instance count, list PostgreSQL pods, execute commands in PostgreSQL pods (`pods/exec`) to create logical databases, and read Pod Metrics from `metrics.k8s.io`. The platform install endpoint additionally needs cluster-scoped permissions to apply the CloudNativePG CRDs, ClusterRoles and bindings, webhook configurations, namespace, Services, ServiceAccount, and Deployment. These elevated permissions belong only to the API's platform identity; tenant API keys cannot use them.

When the first PostgreSQL instance is provisioned, the API checks for CloudNativePG and automatically applies the bundled, pinned operator manifest if it is missing, then waits for the operator and Cluster CRD to become ready before creating the tenant cluster. The API's Kubernetes identity therefore needs cluster-scoped permissions to apply the CloudNativePG 1.31.0 resources, including CRDs, RBAC, webhooks, and the operator Deployment. Tenant API keys cannot call the separate admin install/status endpoints. The API refuses to replace an already-present different operator version; upgrades must be planned separately. The Kubernetes cluster itself must already exist and be reachable by the API process; customers do not need Kubernetes access.

For local development with Docker Desktop Kubernetes:

```powershell
kubectl config current-context
kubectl cluster-info
kubectl get nodes
```

The API uses the active kubeconfig context, or the path specified by `KUBECONFIG`. The API does not create Kubernetes nodes or a Kubernetes cluster.

## Start the API on Windows

Run these steps from the `db-as-saas-api` repository root.

### 1. Create a Python environment and install dependencies

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
python -m pip install -e ".[dev]"
```

### 2. Configure PostgreSQL and the administrator key

Copy the example configuration, then edit `.env`:

```powershell
if (-not (Test-Path .env)) { Copy-Item .env.example .env }
notepad .env
```

Set at least:

```dotenv
DATABASE_URL=postgresql://postgres:URL_ENCODED_PASSWORD@localhost:5432/postgres
ADMIN_API_KEY=replace_with_a_long_random_secret
```

Generate a random key with:

```powershell
python -c "import secrets; print(secrets.token_urlsafe(48))"
```

Keep the administrator key private. The API reads `.env` at startup; environment variables override values in `.env`. URL-encode reserved characters in the PostgreSQL URL password (for example `@`, `:` or `/`). The PostgreSQL user must be allowed to create and update the API metadata tables.

For local development, the API defaults to digest-pinned official CloudNativePG PostgreSQL images hosted on the public GHCR registry for PostgreSQL 16 and 17. Kubernetes nodes pull the selected image when a cluster is created. If your `.env` explicitly sets `POSTGRES_IMAGE_MAP` (including to `{}`), that value overrides the built-in defaults; remove the setting or replace it with your approved digest-pinned image map to use different images. Private registries must be accessible to Kubernetes nodes.

Verify the control-plane PostgreSQL connection:

```powershell
psql -h localhost -U postgres -d postgres -c "SELECT 1;"
```

### 3. Verify Kubernetes access

```powershell
kubectl config current-context
kubectl cluster-info
kubectl get nodes
kubectl top pods -A
```

`kubectl top pods` confirms Metrics Server is available for autoscaling. If needed, set `KUBECONFIG` to the kubeconfig file used by `kubectl`. HA instances need at least three eligible nodes; SINGLE instances need one. The API identity needs permission to list cluster nodes for the instance-capacity preflight. The API does not create Kubernetes nodes or clusters, or install Metrics Server.

### 4. Start the server

```powershell
.\.venv\Scripts\Activate.ps1
uvicorn db_as_saas.app:app --reload --host 127.0.0.1 --port 8080
```

The API binds to loopback in this local setup. At startup it creates/migrates metadata tables and resumes interrupted instance provisioning operations. Interactive API documentation is at `http://127.0.0.1:8080/docs`.

The application emits timestamped lifecycle logs to the console, including the provisioning operation ID and operator, Kubernetes resource, readiness, success, and failure stages. Set `LOG_LEVEL` to `DEBUG`, `INFO`, `WARNING`, `ERROR`, or `CRITICAL`; never log API keys or database credentials. Uvicorn access logs are separate and can be disabled during local polling with `--no-access-log` to avoid repetitive status GET entries.

The administrator key must also be available in the PowerShell session used to call the admin API. Set it in that second session:

```powershell
$env:ADMIN_API_KEY = "the_same_admin_key_configured_for_the_server"
$baseUrl = "http://127.0.0.1:8080"
$adminHeaders = @{ "X-Admin-API-Key" = $env:ADMIN_API_KEY }
```

### 5. (Optional) Preinstall or check CloudNativePG as an administrator

Tenant instance provisioning automatically installs CloudNativePG when it is absent and waits for readiness; Company A does not need to call this endpoint. A platform administrator can optionally install it ahead of the first tenant request. The API bundles the official CloudNativePG 1.31.0 release manifest and applies it to its configured Kubernetes cluster. The API process must have the cluster-scoped Kubernetes permissions described above, and Kubernetes nodes must be able to pull `ghcr.io/cloudnative-pg/cloudnative-pg:1.31.0`.

Request installation:

```powershell
$operatorInstall = Invoke-RestMethod `
  -Method Post `
  -Uri "$baseUrl/v1/admin/platform/operators/cloudnative-pg/install" `
  -Headers $adminHeaders

$operatorInstall
```

The endpoint applies the manifest using server-side apply and returns `202 Accepted` with a status URL. It is safe to retry for the same version. It does not silently upgrade a different installed version.

Poll until the operator is ready:

```powershell
do {
  Start-Sleep -Seconds 5
  $operatorStatus = Invoke-RestMethod `
    -Uri "$baseUrl$($operatorInstall.statusUrl)" `
    -Headers $adminHeaders
} while ($operatorStatus.status -eq "INSTALLING")

if ($operatorStatus.status -ne "READY") {
  throw "CloudNativePG is not ready: $($operatorStatus.status)"
}
```

The status response reports the expected and installed operator image, whether the Cluster CRD is established, and the operator Deployment's ready replica count. Status is `NOT_INSTALLED`, `INSTALLING`, `READY`, `FAILED`, or `VERSION_CONFLICT`. A different already-installed version returns `409 Conflict` from the install endpoint; plan operator upgrades separately. Installation errors return an explicit API error; check API logs and cluster events to diagnose missing cluster-wide permissions or image-pull failures.

Do not use plain HTTP or expose the development server directly to customer networks. Configure TLS at a trusted reverse proxy before any network deployment.

## Configuration

| Environment variable | Default | Purpose |
| --- | --- | --- |
| `DATABASE_URL` | `postgresql://postgres:@localhost:5432/postgres` | Control-plane metadata database |
| `ADMIN_API_KEY` | unset | Required for tenant administration; if unset, admin endpoints are disabled |
| `LOG_LEVEL` | `INFO` | Application log verbosity |
| `KUBERNETES_NAMESPACE` | `db-as-saas` | Legacy namespace used when migrating existing instances |
| `POSTGRES_DEFAULT_VERSION` | `16` | PostgreSQL major version used when not specified |
| `POSTGRES_SUPPORTED_VERSIONS` | `16,17` | Allowed PostgreSQL major versions |
| `POSTGRES_STORAGE_SIZE` | `1Gi` | Persistent volume request per instance |
| `POSTGRES_IMAGE_MAP` | Pinned CloudNativePG GHCR images for versions 16 and 17 | Optional JSON map overriding the built-in version-to-image catalog |
| `WORKER_INTERVAL_SECONDS` | `2` | Provisioning worker polling interval |
| `PROVISIONING_TIMEOUT_SECONDS` | `600` | Time to wait for a PostgreSQL pod to become ready |
| `AUTOSCALING_ENABLED` | `true` | Enable read-replica autoscaling |
| `AUTOSCALING_MIN_INSTANCES` | `3` | Minimum cluster instances; must be at least three |
| `AUTOSCALING_MAX_INSTANCES` | `5` | Maximum cluster instances |
| `AUTOSCALING_HIGH_CPU_PERCENT` | `70` | Average read-replica CPU threshold for scale-up |
| `AUTOSCALING_LOW_CPU_PERCENT` | `30` | Average read-replica CPU threshold for scale-down |
| `AUTOSCALING_HIGH_SAMPLES` | `3` | Consecutive high samples needed to add an instance |
| `AUTOSCALING_LOW_SAMPLES` | `10` | Consecutive low samples needed to remove an instance |
| `AUTOSCALING_COOLDOWN_SECONDS` | `300` | Minimum wait between scaling actions |
| `AUTOSCALING_INTERVAL_SECONDS` | `30` | Metrics sampling interval |
| `KUBECONFIG` | Kubernetes client default | Optional kubeconfig file path |

`nodeSize` controls PostgreSQL pod resource requests and limits; it does not change Kubernetes node size:

| `nodeSize` | CPU request / limit | Memory request / limit |
| --- | --- | --- |
| `small` | 250m / 500m | 256Mi / 512Mi |
| `medium` | 500m / 1 CPU | 512Mi / 1Gi |
| `large` | 1 / 2 CPU | 1Gi / 2Gi |

CloudNativePG runs the PostgreSQL image selected for the requested engine version. The built-in development catalog pins versions 16 and 17 to official CloudNativePG images in GHCR. To override it, set `POSTGRES_IMAGE_MAP` to a JSON object mapping every enabled major version to an image pinned by SHA-256 digest, for example `{"16":"registry.example/postgresql:16.x@sha256:<64-hex-digest>"}`. The application rejects image references that are not digest-pinned. Kubernetes nodes need access to the selected registry.

The autoscaler samples average CPU use across ready read replicas, relative to each pod's CPU request. It adds one instance after three consecutive samples at or above 70%, and removes one after ten consecutive samples at or below 30%, subject to a five-minute cooldown and the configured bounds. Samples are taken every 30 seconds. Metrics Server must be installed. Autoscaling changes replica count, not primary CPU/memory or storage. Applications must send eligible read-only queries to the `readHost`; reads sent to the read/write `host` remain on the primary.

The initial cluster has three instances and requires one synchronous standby. Required anti-affinity keeps cluster instances on separate worker nodes. If three nodes are unavailable, provisioning can remain pending and eventually fail. A single-node local Kubernetes cluster is not suitable for this HA profile.

## API authentication

### Administrator API key

Platform administration requests use:

```http
X-Admin-API-Key: <ADMIN_API_KEY>
```

The administrator can create tenants, list tenant metadata, rotate a tenant's API key, and check Kubernetes connectivity. The administrator key is configured outside the database; store it as a secret and do not commit it.

### Tenant API key

Tenant requests use:

```http
Authorization: Bearer <tenant-api-key>
```

Create a tenant with the admin endpoint below. Its API key is returned once and is not stored in plaintext by the service. Store it securely. If it is lost, an administrator must rotate it; rotation immediately invalidates the old key.

Tenant identity is derived from the API key. There is no `tenantId` request field, and customers cannot choose their Kubernetes namespace. The namespace is derived from a DNS-safe slug of the tenant display name plus a short tenant-ID suffix; spaces and punctuation in a company display name become hyphens. Existing tenants keep their current namespace. A request for another tenant's instance or operation returns `404`.

## Step-by-step API usage

Examples below use PowerShell and assume the server is running.

### 1. Create a tenant (administrator)

```powershell
$tenant = Invoke-RestMethod `
  -Method Post `
  -Uri "$baseUrl/v1/admin/tenants" `
  -Headers $adminHeaders `
  -ContentType "application/json" `
  -Body (@{ tenantName = "Company A" } | ConvertTo-Json)

$tenant
```

Example response:

```json
{
  "id": "c0a80123-4567-4890-8123-456789abcdef",
  "name": "Company A",
  "namespace": "tenant-company-a-c0a801234567",
  "createdAt": "2026-12-26T06:30:00Z",
  "apiKey": "<shown-once-tenant-key>"
}
```

The namespace name is generated and stored as metadata by the service. For a new tenant, the Kubernetes namespace itself is created when that tenant first provisions an instance. Existing tenant namespaces are not renamed.

Save the returned API key securely and create the tenant headers:

```powershell
$tenantHeaders = @{ Authorization = "Bearer $($tenant.apiKey)" }
```

The response uses `Cache-Control: no-store`. Avoid printing, logging, or sharing the API key.

### 2. Request a PostgreSQL instance (tenant)

An instance is one PostgreSQL cluster/server. The optional `databaseName` is the first logical database created inside that instance; it defaults to `postgres`. If a company wants another independent PostgreSQL server, it makes another `POST /v1/instances` request with a different instance `name`. If it wants another logical database inside the same server, it calls `POST /v1/instances/{instanceId}/databases` after that instance is available.

The API connects to one Kubernetes cluster, which can host many tenant namespaces and PostgreSQL instances. Each instance has an explicit `availabilityMode`:

- `HA` (default): three PostgreSQL pods, synchronous replication, and required pod anti-affinity. The Kubernetes cluster needs at least three schedulable nodes for each HA instance.
- `SINGLE`: one PostgreSQL pod, no synchronous replication, and no required anti-affinity. It can run on a one-node local cluster, but has no replica failover and is not highly available. Single-mode instances are excluded from replica autoscaling.

For example:

- `POST /v1/instances` with `name: "production"` and `databaseName: "app_db"` creates one PostgreSQL cluster with the initial database `app_db`.
- Add `availabilityMode: "SINGLE"` to that request for a one-pod local-development instance.
- A second `POST /v1/instances` with `name: "staging"` creates another independent PostgreSQL cluster for the same tenant.
- `POST /v1/instances/{productionInstanceId}/databases` with `name: "reporting"` creates a logical database inside the existing production cluster; it does not create another cluster.

Before accepting an instance, the API checks for enough Ready, schedulable, untainted nodes for its availability mode. If there are too few, it returns `503` with `code: "INSUFFICIENT_CAPACITY"` and does not create an instance record or operation. This is an early node-count check, not a reservation: available CPU/memory, storage, quotas, or scheduling changes can still prevent a pod from starting, so the asynchronous worker continues to verify readiness.

Each accepted instance request is asynchronous and gets its own operation URL. The current API process has one provisioning worker, so accepted instance operations are queued and processed sequentially by that process. Additional logical-database creation is synchronous and only works after its instance is `AVAILABLE`.

```powershell
$instanceRequest = @{
  name = "production"
  engineVersion = "16"
  databaseName = "app_db"
  nodeSize = "small"
  availabilityMode = "HA"
} | ConvertTo-Json

$created = Invoke-RestMethod `
  -Method Post `
  -Uri "$baseUrl/v1/instances" `
  -Headers $tenantHeaders `
  -ContentType "application/json" `
  -Body $instanceRequest

$created
```

The response is `202 Accepted`, because instance provisioning runs asynchronously:

```json
{
  "instanceId": "c0a80123-4567-4890-8123-456789abcdef",
  "clusterId": "c0a80123-4567-4890-8123-456789abcdef",
  "name": "production",
  "operationId": "d0a80123-4567-4890-8123-456789abcdef",
  "databaseName": "app_db",
  "engineVersion": "16",
  "size": "small",
  "status": "PENDING",
  "operationStatus": "PENDING",
  "operationUrl": "/v1/operations/d0a80123-4567-4890-8123-456789abcdef"
}
```

The `clusterId` property is retained as a compatibility alias; use `instanceId` for new clients.

### 3. Poll the operation

```powershell
$operationUrl = "$baseUrl$($created.operationUrl)"
do {
  Start-Sleep -Seconds 2
  $operation = Invoke-RestMethod `
    -Uri $operationUrl `
    -Headers $tenantHeaders
} while ($operation.status -in @("PENDING", "RUNNING"))

if ($operation.status -eq "FAILED") {
  throw "Provisioning failed: $($operation.errorCode) - $($operation.errorMessage)"
}
```

Operation states are `PENDING`, `RUNNING`, `SUCCEEDED`, and `FAILED`. Instance states are `PENDING`, `PROVISIONING`, `AVAILABLE`, and `FAILED`.

### 4. Read instance details

```powershell
$instance = Invoke-RestMethod `
  -Uri "$baseUrl/v1/instances/$($created.instanceId)" `
  -Headers $tenantHeaders

$instance
```

The response includes the instance status, namespace, Kubernetes-internal read/write hostname (`host`), and—on new CloudNativePG instances—a read-only hostname (`readHost`). These are not reachable from an ordinary customer machine; private networking is not included in this MVP. Read replicas may lag behind the primary, so route only safe read-only transactions to `readHost`.

List all instances owned by the authenticated tenant:

```powershell
$instances = Invoke-RestMethod `
  -Uri "$baseUrl/v1/instances" `
  -Headers $tenantHeaders
```

### 5. Create and list additional logical databases

Database creation completes synchronously and returns `201 Created` when PostgreSQL confirms it:

```powershell
$database = Invoke-RestMethod `
  -Method Post `
  -Uri "$baseUrl/v1/instances/$($created.instanceId)/databases" `
  -Headers $tenantHeaders `
  -ContentType "application/json" `
  -Body (@{ name = "reporting" } | ConvertTo-Json)
```

Database names must start with a letter or underscore and contain only letters, digits, or underscores (up to 63 characters).

List the instance databases:

```powershell
$databases = Invoke-RestMethod `
  -Uri "$baseUrl/v1/instances/$($created.instanceId)/databases" `
  -Headers $tenantHeaders
```

### 6. Reveal instance credentials once

After the instance is `AVAILABLE`, retrieve its generated credentials:

```powershell
$credentials = Invoke-RestMethod `
  -Method Post `
  -Uri "$baseUrl/v1/instances/$($created.instanceId)/credentials/reveal" `
  -Headers $tenantHeaders
```

Response:

```json
{
  "username": "appuser",
  "password": "<generated-password>"
}
```

New CloudNativePG instances return the `appuser` credentials generated for the initial database; the PostgreSQL superuser is not exposed through this API. Existing legacy instances may still return their prior `postgres` credentials. A successful reveal is allowed only once per instance. The password is stored in a Kubernetes Secret. The response is `no-store`; save it securely. If the response is lost, database-password rotation is not currently available.

### 7. Connect locally for development

The Kubernetes Service is internal to the cluster. For local development only, run this in another PowerShell window:

```powershell
kubectl -n $instance.namespace port-forward "svc/$($instance.serviceName)" 15432:5432
```

In a third PowerShell window, connect using `psql` and enter the revealed password when prompted:

```powershell
psql -h 127.0.0.1 -p 15432 -U $credentials.username -d app_db -W
```

For a database created in step 5, use `-d reporting`. Port forwarding is a development/testing technique, not the customer connectivity solution.

### Administrator operations

List tenant metadata:

```powershell
Invoke-RestMethod -Uri "$baseUrl/v1/admin/tenants" -Headers $adminHeaders
```

Rotate a tenant API key. The response contains the new key once, and the previous key stops authenticating immediately:

```powershell
$rotated = Invoke-RestMethod `
  -Method Post `
  -Uri "$baseUrl/v1/admin/tenants/$($tenant.id)/api-key/rotate" `
  -Headers $adminHeaders
```

After fixing the cause of a failed provision (for example, adding schedulable Kubernetes nodes), an administrator can requeue the same operation and cluster:

```powershell
Invoke-RestMethod `
  -Method Post `
  -Uri "$baseUrl/v1/admin/operations/$operationId/retry" `
  -Headers $adminHeaders
```

This returns `202 Accepted` and the existing operation URL. Retry is allowed only for `FAILED` operations; it does not create a second instance. The worker reuses the existing CloudNativePG cluster if present and checks it again. If the underlying issue is not fixed, the operation can fail again after the configured timeout.

For a failed HA instance that must run on a one-node development cluster, an administrator can explicitly retry it in `SINGLE` mode instead. This changes that existing PostgreSQL cluster to one pod and removes synchronous replication; it is not an HA configuration:

```powershell
$retryBody = @{ availabilityMode = "SINGLE" } | ConvertTo-Json
Invoke-RestMethod `
  -Method Post `
  -Uri "$baseUrl/v1/admin/operations/$operationId/retry" `
  -Headers $adminHeaders `
  -ContentType "application/json" `
  -Body $retryBody
```

Check Kubernetes connectivity:

```powershell
Invoke-RestMethod -Uri "$baseUrl/api/kubernetes/status" -Headers $adminHeaders
```

## API reference

All API request and response bodies use JSON.

| Method and route | Authentication | Behavior |
| --- | --- | --- |
| `POST /v1/admin/tenants` | Admin key | Create tenant; return its API key once (`201`). |
| `GET /v1/admin/tenants` | Admin key | List tenant metadata, never API keys. |
| `POST /v1/admin/tenants/{tenantId}/api-key/rotate` | Admin key | Rotate tenant API key; old key is invalidated immediately. |
| `POST /v1/admin/operations/{operationId}/retry` | Admin key | Requeue a failed provisioning operation for its existing instance (`202`). |
| `POST /v1/admin/platform/operators/cloudnative-pg/install` | Admin key | Apply the bundled CloudNativePG 1.31.0 operator manifest (`202`). |
| `GET /v1/admin/platform/operators/cloudnative-pg` | Admin key | Read CloudNativePG installation/readiness status. |
| `POST /v1/instances` | Tenant key | Enqueue instance provisioning (`202`); returns an operation URL. |
| `GET /v1/instances` | Tenant key | List the caller's instances. |
| `GET /v1/instances/{instanceId}` | Tenant key | Read the caller's instance details and status. |
| `POST /v1/instances/{instanceId}/databases` | Tenant key | Create a logical database (`201`, synchronous). |
| `GET /v1/instances/{instanceId}/databases` | Tenant key | List logical databases for the instance. |
| `GET /v1/operations/{operationId}` | Tenant key | Read operation status and failure details. |
| `POST /v1/instances/{instanceId}/credentials/reveal` | Tenant key | Reveal credentials once (`Cache-Control: no-store`). |
| `GET /api/kubernetes/status` | Admin key | Check the configured Kubernetes connection. |

`POST /v1/instances` accepts `availabilityMode` values `HA` and `SINGLE`; it defaults to `HA` for existing clients.

Error responses use Problem Details JSON. Common statuses are `400` for invalid input, `401` for missing/invalid keys, `404` for missing or non-owned resources, `409` for duplicate names or invalid resource state, `410` for credentials already revealed, and `503` when Kubernetes or provisioning is unavailable. An insufficient node-count preflight returns `503` with `code: "INSUFFICIENT_CAPACITY"`, the requested `availabilityMode`, and required/eligible node counts.

The legacy `/api/clusters` routes remain temporarily as tenant-authenticated compatibility aliases. New clients should use `/v1`.

## Testing

The automated tests use fake metadata and Kubernetes services; they do not provision real resources:

```powershell
.\.venv\Scripts\python.exe -m pytest -q
```

## Current limitations

- Autoscaling uses CPU as a proxy for read workload; it does not inspect query latency, connection saturation, or I/O pressure, and does not scale primary compute/storage.
- Existing legacy instances are not migrated to CloudNativePG automatically.
- High availability depends on separate worker nodes, reliable storage, the CloudNativePG operator, Metrics Server, and a configured image registry.
- No automated backup/restore is configured by this application.
- Database Services are Kubernetes-internal. Customer VPN/network routing or a database gateway must be designed and deployed separately.
- No per-tenant resource quotas, restrictive NetworkPolicies, billing, audit trail, or rate limiting.
- Tenant API keys are organization-level credentials, not individual user identities.
- Credential reveal exposes the initial database owner once; there is no database-password rotation or vault integration yet.
- Database creation is synchronous; instance provisioning is asynchronous.
- Existing instances discovered during startup migration are assigned to a disabled `legacy-unassigned` tenant and are not accessible through customer tenant keys.
