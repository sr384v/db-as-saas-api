import hashlib
from datetime import datetime, timezone
from uuid import UUID

import pytest
from fastapi.testclient import TestClient

from db_as_saas.app import create_app, tenant_namespace
from db_as_saas.provisioner import InsufficientKubernetesCapacityError
from db_as_saas.settings import Settings


class FakeStore:
    def __init__(self):
        self.cluster_id = UUID("c0a80123-4567-4890-8123-456789abcdef")
        self.operation_id = UUID("d0a80123-4567-4890-8123-456789abcdef")
        self.tenant_id = UUID("12345678-9abc-4def-8123-456789abcdef")
        self.other_tenant_id = UUID("abcdefab-1234-4def-8123-456789abcdef")
        self.namespace = "tenant-123456789abc"
        self.credentials_retrieved = False
        self.created_databases = []
        self.last_create_values = None
        self.operation_status = "SUCCEEDED"
        self.availability_mode = "HA"
        self.oidc_memberships = {}
        self.owner_emails = {}
        self.api_key_hashes = {
            hashlib.sha256(b"test-api-key").hexdigest(): self.tenant_id,
            hashlib.sha256(b"other-api-key").hexdigest(): self.other_tenant_id,
        }

    def initialize(self):
        pass

    def recover_interrupted_operations(self):
        pass

    def get_tenant_by_api_key_hash(self, key_hash):
        tenant_id = self.api_key_hashes.get(key_hash)
        if tenant_id == self.tenant_id:
            return {
                "id": self.tenant_id,
                "name": "Company A",
                "namespace": self.namespace,
            }
        if tenant_id == self.other_tenant_id:
            return {
                "id": self.other_tenant_id,
                "name": "Company B",
                "namespace": "tenant-abcdefab1234",
            }
        return None

    def create_cluster(self, **values):
        self.last_create_values = values
        self.cluster_id = values["cluster_id"]
        self.operation_id = values["operation_id"]
        self.operation_status = "PENDING"
        self.availability_mode = values["availability_mode"]
        return {
            "clusterId": self.cluster_id,
            "operationId": self.operation_id,
            "clusterIdentifier": values["identifier"],
            "databaseName": values["database_name"],
            "availabilityMode": values["availability_mode"],
            "status": "PENDING",
            "operationStatus": "PENDING",
            "operationUrl": f"/api/operations/{self.operation_id}",
        }

    def create_tenant(
        self,
        tenant_id,
        name,
        namespace,
        api_key_hash,
        owner_email=None,
        keycloak_subject=None,
        keycloak_username=None,
        role="tenant_owner",
    ):
        if api_key_hash:
            self.api_key_hashes[api_key_hash] = tenant_id
        if owner_email:
            self.owner_emails[owner_email] = tenant_id
        if keycloak_subject:
            self.oidc_memberships[keycloak_subject] = tenant_id
        tenant = {
            "id": tenant_id,
            "name": name,
            "namespace": namespace,
            "created_at": datetime.now(timezone.utc),
        }
        return tenant

    def get_tenant_by_oidc_identity(self, subject, email, email_verified):
        tenant_id = self.oidc_memberships.get(subject)
        if tenant_id is None and email and email_verified:
            tenant_id = self.owner_emails.get(email)
            if tenant_id is not None:
                self.oidc_memberships[subject] = tenant_id
        if tenant_id == self.tenant_id:
            return {
                "id": self.tenant_id,
                "name": "Company A",
                "namespace": self.namespace,
                "role": "tenant_owner",
            }
        if tenant_id:
            return {
                "id": tenant_id,
                "name": "Company C",
                "namespace": "tenant-company-c-123456789abc",
                "role": "tenant_owner",
            }
        return None

    def list_tenants(self):
        return []

    def rotate_tenant_api_key(self, tenant_id, api_key_hash):
        if tenant_id != self.tenant_id:
            return False
        self.api_key_hashes = {
            digest: owner
            for digest, owner in self.api_key_hashes.items()
            if owner != tenant_id
        }
        self.api_key_hashes[api_key_hash] = tenant_id
        return True

    def get_operation(self, operation_id, tenant_id, team_id=None):
        if operation_id != self.operation_id or tenant_id != self.tenant_id:
            return None
        return {
            "operationId": operation_id,
            "clusterId": self.cluster_id,
            "status": self.operation_status,
            "errorCode": None,
            "errorMessage": None,
            "createdAt": datetime.now(timezone.utc),
            "updatedAt": datetime.now(timezone.utc),
        }

    def retry_failed_operation(self, operation_id, availability_mode=None):
        if operation_id != self.operation_id:
            return None
        if self.operation_status != "FAILED":
            return {
                "clusterId": self.cluster_id,
                "status": self.operation_status,
                "availabilityMode": self.availability_mode,
                "retried": False,
            }
        if availability_mode is not None:
            self.availability_mode = availability_mode
        self.operation_status = "PENDING"
        return {
            "clusterId": self.cluster_id,
            "status": "PENDING",
            "availabilityMode": self.availability_mode,
            "retried": True,
        }

    def get_cluster(self, cluster_id, tenant_id, team_id=None):
        if cluster_id != self.cluster_id or tenant_id != self.tenant_id:
            return None
        return {
            "id": self.cluster_id,
            "clusterIdentifier": "development",
            "databaseName": "app_db",
            "engineVersion": "16",
            "nodeSize": "small",
            "status": "AVAILABLE",
            "namespace": self.namespace,
            "serviceName": "pg-c0a801234567",
            "host": f"pg-c0a801234567.{self.namespace}.svc.cluster.local",
            "readHost": f"pg-c0a801234567-ro.{self.namespace}.svc.cluster.local",
            "port": 5432,
            "createdAt": datetime.now(timezone.utc),
        }

    def get_cluster_job(self, _cluster_id, _tenant_id):
        return {
            "cluster_id": _cluster_id,
            "namespace": self.namespace,
            "stateful_set_name": "pg-c0a801234567",
        }

    def mark_credentials_retrieved(self, cluster_id, tenant_id):
        if (
            cluster_id != self.cluster_id
            or tenant_id != self.tenant_id
            or self.credentials_retrieved
        ):
            return False
        self.credentials_retrieved = True
        return True

    def list_clusters(self, tenant_id, team_id=None):
        return [{"instanceId": self.cluster_id}] if tenant_id == self.tenant_id else []

    def create_database(self, database_id, tenant_id, cluster_id, name):
        if tenant_id != self.tenant_id or cluster_id != self.cluster_id:
            raise LookupError
        self.created_databases.append(
            {"databaseId": database_id, "name": name, "status": "PROVISIONING"}
        )

    def finish_database_creation(self, database_id, new_status):
        for database in self.created_databases:
            if database["databaseId"] == database_id:
                database["status"] = new_status

    def list_databases(self, cluster_id, tenant_id):
        if cluster_id != self.cluster_id or tenant_id != self.tenant_id:
            return []
        return self.created_databases


class FakeProvisioner:
    def supports_version(self, version):
        return version in {"16", "17"}

    def check_connection(self):
        return "v1.30.0"

    def check_capacity(self, _availability_mode):
        pass

    def postgres_image(self, version):
        return f"registry.invalid/postgres:{version}@sha256:{'a' * 64}"

    def install_cloudnativepg(self):
        return {
            "name": "cloudnative-pg",
            "version": "1.31.0",
            "status": "INSTALLING",
            "crdReady": True,
            "readyReplicas": 0,
            "installedImage": None,
        }

    def cloudnativepg_status(self):
        return {
            "name": "cloudnative-pg",
            "version": "1.31.0",
            "status": "READY",
            "crdReady": True,
            "readyReplicas": 1,
            "installedImage": "ghcr.io/cloudnative-pg/cloudnative-pg:1.31.0",
        }

    def read_credentials(self, _):
        return {"username": "postgres", "password": "test-password"}

    def create_database(self, _job, _database_name):
        pass


@pytest.fixture
def client():
    settings = Settings(
        database_url="unused",
        kubernetes_namespace="db-as-saas",
        postgres_default_version="16",
        postgres_supported_versions=frozenset({"16", "17"}),
        postgres_storage_size="1Gi",
        worker_interval_seconds=0.01,
        provisioning_timeout_seconds=1,
        admin_api_key="test-admin-key",
        postgres_image_map={
            version: f"registry.invalid/postgres:{version}@sha256:{'a' * 64}"
            for version in ("16", "17")
        },
    )
    store = FakeStore()
    app = create_app(settings, store, FakeProvisioner(), start_worker=False)
    with TestClient(app) as test_client:
        yield test_client, store


def tenant_headers(api_key="test-api-key"):
    return {"Authorization": f"Bearer {api_key}"}


def test_create_cluster_returns_accepted_and_operation_location(client):
    test_client, _ = client
    response = test_client.post(
        "/api/clusters",
        json={
            "clusterIdentifier": "development",
            "nodeSize": "small",
            "databaseName": "app_db",
        },
        headers=tenant_headers(),
    )

    assert response.status_code == 202
    assert response.headers["location"] == response.json()["operationUrl"]
    assert response.json()["status"] == "PENDING"
    assert response.json()["operationStatus"] == "PENDING"
    assert response.json()["databaseName"] == "app_db"
    assert response.json()["availabilityMode"] == "HA"


def test_instance_creation_accepts_single_availability_mode(client):
    test_client, store = client
    response = test_client.post(
        "/v1/instances",
        json={
            "name": "local-dev",
            "nodeSize": "small",
            "availabilityMode": "single",
        },
        headers=tenant_headers(),
    )

    assert response.status_code == 202
    assert store.last_create_values["availability_mode"] == "SINGLE"
    assert response.json()["availabilityMode"] == "SINGLE"


def test_instance_creation_rejects_insufficient_capacity_before_enqueue(
    client, monkeypatch
):
    test_client, store = client

    def reject_for_insufficient_capacity(_self, availability_mode):
        raise InsufficientKubernetesCapacityError(
            availability_mode, required_nodes=3, eligible_nodes=1
        )

    monkeypatch.setattr(
        FakeProvisioner, "check_capacity", reject_for_insufficient_capacity
    )
    response = test_client.post(
        "/v1/instances",
        json={"name": "production", "nodeSize": "small"},
        headers=tenant_headers(),
    )

    assert response.status_code == 503
    assert response.json()["code"] == "INSUFFICIENT_CAPACITY"
    assert response.json()["availabilityMode"] == "HA"
    assert response.json()["requiredSchedulableNodes"] == 3
    assert response.json()["eligibleSchedulableNodes"] == 1
    assert store.last_create_values is None


def test_create_cluster_rejects_invalid_identifier(client):
    test_client, _ = client
    response = test_client.post(
        "/api/clusters",
        json={"clusterIdentifier": "Not DNS!", "nodeSize": "small"},
        headers=tenant_headers(),
    )

    assert response.status_code == 400
    assert "lowercase DNS name" in response.json()["detail"]


def test_get_operation_and_cluster_details(client):
    test_client, store = client
    operation = test_client.get(
        f"/api/operations/{store.operation_id}", headers=tenant_headers()
    )
    cluster = test_client.get(
        f"/api/clusters/{store.cluster_id}", headers=tenant_headers()
    )

    assert operation.status_code == 200
    assert operation.json()["status"] == "SUCCEEDED"
    assert cluster.status_code == 200
    assert cluster.json()["host"] == "pg-c0a801234567.tenant-123456789abc.svc.cluster.local"
    assert cluster.json()["readHost"] == "pg-c0a801234567-ro.tenant-123456789abc.svc.cluster.local"
    assert cluster.json()["port"] == 5432


def test_credentials_are_no_store_and_can_only_be_revealed_once(client):
    test_client, store = client
    path = f"/api/clusters/{store.cluster_id}/credentials/reveal"

    first = test_client.post(path, headers=tenant_headers())
    second = test_client.post(path, headers=tenant_headers())

    assert first.status_code == 200
    assert first.headers["cache-control"] == "no-store"
    assert first.json() == {"username": "postgres", "password": "test-password"}
    assert second.status_code == 410


def test_kubernetes_status_reports_connected_cluster(client):
    test_client, _ = client

    response = test_client.get(
        "/api/kubernetes/status", headers={"X-Admin-API-Key": "test-admin-key"}
    )

    assert response.status_code == 200
    assert response.json() == {"ready": True, "serverVersion": "v1.30.0"}

def test_admin_can_install_cloudnativepg_and_poll_status(client):
    test_client, _ = client
    headers = {"X-Admin-API-Key": "test-admin-key"}

    install = test_client.post(
        "/v1/admin/platform/operators/cloudnative-pg/install",
        headers=headers,
    )
    operator_status = test_client.get(
        "/v1/admin/platform/operators/cloudnative-pg",
        headers=headers,
    )

    assert install.status_code == 202
    assert install.headers["location"] == "/v1/admin/platform/operators/cloudnative-pg"
    assert install.json()["status"] == "INSTALLING"
    assert operator_status.status_code == 200
    assert operator_status.json()["status"] == "READY"


def test_cloudnativepg_install_requires_admin_key(client):
    test_client, _ = client

    response = test_client.post(
        "/v1/admin/platform/operators/cloudnative-pg/install"
    )

    assert response.status_code == 401


def test_admin_can_retry_failed_operation(client):
    test_client, store = client
    store.operation_status = "FAILED"

    response = test_client.post(
        f"/v1/admin/operations/{store.operation_id}/retry",
        headers={"X-Admin-API-Key": "test-admin-key"},
        json={"availabilityMode": "single"},
    )

    assert response.status_code == 202
    assert response.headers["location"] == f"/v1/operations/{store.operation_id}"
    assert response.json() == {
        "operationId": str(store.operation_id),
        "clusterId": str(store.cluster_id),
        "status": "PENDING",
        "availabilityMode": "SINGLE",
        "operationUrl": f"/v1/operations/{store.operation_id}",
    }
    assert store.operation_status == "PENDING"


def test_retry_requires_admin_key_and_only_accepts_failed_operations(client):
    test_client, store = client
    store.operation_status = "FAILED"

    unauthorized = test_client.post(
        f"/v1/admin/operations/{store.operation_id}/retry"
    )
    assert unauthorized.status_code == 401
    assert store.operation_status == "FAILED"

    accepted_retry = test_client.post(
        f"/v1/admin/operations/{store.operation_id}/retry",
        headers={"X-Admin-API-Key": "test-admin-key"},
        json={"availabilityMode": "SINGLE"},
    )
    assert accepted_retry.status_code == 202

    conflict = test_client.post(
        f"/v1/admin/operations/{store.operation_id}/retry",
        headers={"X-Admin-API-Key": "test-admin-key"},
    )
    assert conflict.status_code == 409


def test_retry_unknown_operation_returns_not_found(client):
    test_client, _ = client

    response = test_client.post(
        f"/v1/admin/operations/{UUID(int=1)}/retry",
        headers={"X-Admin-API-Key": "test-admin-key"},
    )

    assert response.status_code == 404


def test_unknown_operation_returns_not_found(client):
    test_client, _ = client

    response = test_client.get(
        f"/api/operations/{UUID(int=1)}", headers=tenant_headers()
    )

    assert response.status_code == 404
    assert response.json()["status"] == 404


def test_unsupported_engine_version_is_rejected(client):
    test_client, _ = client
    response = test_client.post(
        "/api/clusters",
        json={
            "clusterIdentifier": "development",
            "nodeSize": "small",
            "engineVersion": "15",
        },
        headers=tenant_headers(),
    )

    assert response.status_code == 400
    assert "not supported" in response.json()["detail"]


def test_tenant_routes_reject_missing_or_invalid_api_keys(client):
    test_client, _ = client

    missing = test_client.get("/v1/instances")
    invalid = test_client.get(
        "/v1/instances", headers=tenant_headers("not-a-valid-key")
    )

    assert missing.status_code == 401
    assert missing.headers["www-authenticate"] == "Bearer"
    assert invalid.status_code == 401


def test_tenant_cannot_read_another_tenants_instance(client):
    test_client, store = client
    response = test_client.get(
        f"/v1/instances/{store.cluster_id}",
        headers=tenant_headers("other-api-key"),
    )

    assert response.status_code == 404


def test_instance_creation_uses_tenant_namespace(client):
    test_client, store = client
    response = test_client.post(
        "/v1/instances",
        json={"name": "production", "nodeSize": "small"},
        headers=tenant_headers(),
    )

    assert response.status_code == 202
    assert store.last_create_values["namespace"] == store.namespace
    assert response.json()["operationUrl"].startswith("/v1/operations/")


def test_instance_creation_requires_digest_pinned_postgres_image():
    settings = Settings(
        database_url="unused",
        kubernetes_namespace="db-as-saas",
        postgres_default_version="16",
        postgres_supported_versions=frozenset({"16", "17"}),
        postgres_storage_size="1Gi",
        worker_interval_seconds=0.01,
        provisioning_timeout_seconds=1,
        admin_api_key="test-admin-key",
    )
    app = create_app(settings, FakeStore(), FakeProvisioner(), start_worker=False)
    with TestClient(app) as test_client:
        response = test_client.post(
            "/v1/instances",
            json={"name": "production", "nodeSize": "small"},
            headers=tenant_headers(),
        )

    assert response.status_code == 503
    assert "POSTGRES_IMAGE_MAP" in response.json()["detail"]


def test_admin_can_create_tenant_and_receives_api_key_once(client):
    test_client, _ = client

    response = test_client.post(
        "/v1/admin/tenants",
        json={"tenantName": "Company C"},
        headers={"X-Admin-API-Key": "test-admin-key"},
    )

    assert response.status_code == 201
    assert response.headers["cache-control"] == "no-store"
    assert response.json()["name"] == "Company C"
    assert response.json()["namespace"].startswith("tenant-company-c-")
    assert len(response.json()["namespace"]) <= 63
    assert len(response.json()["apiKey"]) >= 40


def test_keycloak_admin_creates_tenant_without_returning_an_api_key(
    monkeypatch,
):
    settings = Settings(
        database_url="unused",
        kubernetes_namespace="db-as-saas",
        postgres_default_version="16",
        postgres_supported_versions=frozenset({"16", "17"}),
        postgres_storage_size="1Gi",
        worker_interval_seconds=0.01,
        provisioning_timeout_seconds=1,
        keycloak_issuer_url="http://localhost:8081/realms/db-saas",
        keycloak_admin_username="local-admin",
        keycloak_admin_password="test-password",
    )
    store = FakeStore()
    monkeypatch.setattr(
        "db_as_saas.app.KeycloakTokenVerifier.verify",
        lambda _self, _token: {
            "sub": "platform-admin-sub",
            "realm_access": {"roles": ["platform-admin"]},
        },
    )
    monkeypatch.setattr(
        "db_as_saas.app.KeycloakAdminClient.create_tenant_admin",
        lambda _self, _username, _password: "tenant-admin-sub",
    )
    app = create_app(settings, store, FakeProvisioner(), start_worker=False)
    with TestClient(app) as test_client:
        response = test_client.post(
            "/v1/admin/tenants",
            json={
                "tenantName": "Company OIDC",
                "tenantAdminUsername": "tenant-admin",
                "tenantAdminTemporaryPassword": "temporary-password",
            },
            headers={"Authorization": "Bearer admin-access-token"},
        )

    assert response.status_code == 201
    assert response.json()["tenantAdminUsername"] == "tenant-admin"
    assert "apiKey" not in response.json()
    assert str(store.oidc_memberships["tenant-admin-sub"]) == response.json()["id"]


def test_keycloak_admin_must_assign_an_owner_email(monkeypatch):
    settings = Settings(
        database_url="unused",
        kubernetes_namespace="db-as-saas",
        postgres_default_version="16",
        postgres_supported_versions=frozenset({"16", "17"}),
        postgres_storage_size="1Gi",
        worker_interval_seconds=0.01,
        provisioning_timeout_seconds=1,
        keycloak_issuer_url="http://localhost:8081/realms/db-saas",
        keycloak_admin_username="local-admin",
        keycloak_admin_password="test-password",
    )
    monkeypatch.setattr(
        "db_as_saas.app.KeycloakTokenVerifier.verify",
        lambda _self, _token: {
            "sub": "platform-admin-sub",
            "realm_access": {"roles": ["platform-admin"]},
        },
    )
    app = create_app(settings, FakeStore(), FakeProvisioner(), start_worker=False)
    with TestClient(app) as test_client:
        response = test_client.post(
            "/v1/admin/tenants",
            json={"tenantName": "Company without owner"},
            headers={"Authorization": "Bearer admin-access-token"},
        )

    assert response.status_code == 422
    assert "tenantAdminUsername" in response.json()["detail"]


def test_keycloak_tenant_owner_is_bound_on_verified_email_first_login(
    monkeypatch,
):
    settings = Settings(
        database_url="unused",
        kubernetes_namespace="db-as-saas",
        postgres_default_version="16",
        postgres_supported_versions=frozenset({"16", "17"}),
        postgres_storage_size="1Gi",
        worker_interval_seconds=0.01,
        provisioning_timeout_seconds=1,
        keycloak_issuer_url="http://localhost:8081/realms/db-saas",
    )
    store = FakeStore()
    store.owner_emails["owner@example.com"] = store.tenant_id
    monkeypatch.setattr(
        "db_as_saas.app.KeycloakTokenVerifier.verify",
        lambda _self, _token: {
            "sub": "tenant-owner-sub",
            "email": "owner@example.com",
            "email_verified": True,
            "realm_access": {"roles": []},
        },
    )
    app = create_app(settings, store, FakeProvisioner(), start_worker=False)
    with TestClient(app) as test_client:
        response = test_client.get(
            "/v1/me", headers={"Authorization": "Bearer tenant-access-token"}
        )

    assert response.status_code == 200
    assert response.json() == {
        "tenantId": str(store.tenant_id),
        "tenantName": "Company A",
        "role": "tenant_owner",
    }
    assert store.oidc_memberships["tenant-owner-sub"] == store.tenant_id


def test_keycloak_user_without_verified_owner_email_has_no_tenant_access(monkeypatch):
    settings = Settings(
        database_url="unused",
        kubernetes_namespace="db-as-saas",
        postgres_default_version="16",
        postgres_supported_versions=frozenset({"16", "17"}),
        postgres_storage_size="1Gi",
        worker_interval_seconds=0.01,
        provisioning_timeout_seconds=1,
        keycloak_issuer_url="http://localhost:8081/realms/db-saas",
    )
    store = FakeStore()
    store.owner_emails["owner@example.com"] = store.tenant_id
    monkeypatch.setattr(
        "db_as_saas.app.KeycloakTokenVerifier.verify",
        lambda _self, _token: {
            "sub": "tenant-owner-sub",
            "email": "owner@example.com",
            "email_verified": False,
            "realm_access": {"roles": []},
        },
    )
    app = create_app(settings, store, FakeProvisioner(), start_worker=False)
    with TestClient(app) as test_client:
        response = test_client.get(
            "/v1/me", headers={"Authorization": "Bearer tenant-access-token"}
        )

    assert response.status_code == 403
    assert "not assigned to a tenant" in response.json()["detail"]
    assert not store.oidc_memberships


def test_keycloak_user_without_platform_admin_role_cannot_list_tenants(monkeypatch):
    settings = Settings(
        database_url="unused",
        kubernetes_namespace="db-as-saas",
        postgres_default_version="16",
        postgres_supported_versions=frozenset({"16", "17"}),
        postgres_storage_size="1Gi",
        worker_interval_seconds=0.01,
        provisioning_timeout_seconds=1,
        keycloak_issuer_url="http://localhost:8081/realms/db-saas",
    )
    monkeypatch.setattr(
        "db_as_saas.app.KeycloakTokenVerifier.verify",
        lambda _self, _token: {
            "sub": "tenant-owner-sub",
            "realm_access": {"roles": []},
        },
    )
    app = create_app(settings, FakeStore(), FakeProvisioner(), start_worker=False)
    with TestClient(app) as test_client:
        response = test_client.get(
            "/v1/admin/tenants",
            headers={"Authorization": "Bearer tenant-access-token"},
        )

    assert response.status_code == 403


def test_ui_cors_preflight_allows_configured_origin(client):
    test_client, _ = client
    response = test_client.options(
        "/v1/instances",
        headers={
            "Origin": "http://localhost:5173",
            "Access-Control-Request-Method": "POST",
            "Access-Control-Request-Headers": "authorization,content-type",
        },
    )

    assert response.status_code == 200
    assert response.headers["access-control-allow-origin"] == "http://localhost:5173"


def test_ui_cors_preflight_does_not_allow_unconfigured_origin(client):
    test_client, _ = client
    response = test_client.options(
        "/v1/instances",
        headers={
            "Origin": "https://untrusted.example",
            "Access-Control-Request-Method": "POST",
            "Access-Control-Request-Headers": "authorization,content-type",
        },
    )

    assert "access-control-allow-origin" not in response.headers


def test_tenant_namespace_slug_is_dns_safe_and_bounded():
    namespace = tenant_namespace(
        "A Very Long Company Name " * 8,
        UUID("c0a80123-4567-4890-8123-456789abcdef"),
    )

    assert len(namespace) <= 63
    assert namespace.startswith("tenant-a-very-long-company-name-")
    assert namespace.endswith("c0a801234567")
    assert namespace == namespace.lower()


def test_admin_can_rotate_tenant_key_and_old_key_stops_working(client):
    test_client, store = client
    response = test_client.post(
        f"/v1/admin/tenants/{store.tenant_id}/api-key/rotate",
        headers={"X-Admin-API-Key": "test-admin-key"},
    )
    new_key = response.json()["apiKey"]
    new_key_result = test_client.get(
        "/v1/instances", headers=tenant_headers(new_key)
    )
    old_key_result = test_client.get("/v1/instances", headers=tenant_headers())

    assert response.status_code == 200
    assert response.headers["cache-control"] == "no-store"
    assert new_key_result.status_code == 200
    assert old_key_result.status_code == 401


def test_database_can_be_created_and_listed_for_instance(client):
    test_client, store = client
    create = test_client.post(
        f"/v1/instances/{store.cluster_id}/databases",
        json={"name": "reporting"},
        headers=tenant_headers(),
    )
    listed = test_client.get(
        f"/v1/instances/{store.cluster_id}/databases",
        headers=tenant_headers(),
    )

    assert create.status_code == 201
    assert create.json()["name"] == "reporting"
    assert listed.status_code == 200
    assert listed.json()[0]["status"] == "AVAILABLE"
