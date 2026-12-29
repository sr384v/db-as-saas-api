import asyncio
import hashlib
import logging
import os
import re
import secrets
from contextlib import asynccontextmanager
from typing import Any, Literal
from uuid import UUID, uuid4

from fastapi import Depends, FastAPI, Header, HTTPException, Request, Response
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from pydantic import BaseModel, field_validator
import psycopg
from jwt.exceptions import (
    InvalidTokenError,
    PyJWKClientConnectionError,
    PyJWKClientError,
)
from kubernetes.utils.quantity import parse_quantity
from starlette import status
from starlette.middleware.cors import CORSMiddleware

from db_as_saas.auth import KeycloakTokenVerifier
from db_as_saas.keycloak_admin import KeycloakAdminClient, KeycloakAdminError
from db_as_saas.provisioner import (
    CredentialsSecretError,
    DatabaseAlreadyExistsError as ProvisionedDatabaseExistsError,
    DatabaseProvisioningError,
    InsufficientKubernetesCapacityError,
    KubernetesProvisioner,
    KubernetesOperatorVersionConflict,
    KubernetesUnavailableError,
    process_autoscaling_once,
    process_next_operation,
)
from db_as_saas.settings import Settings
from db_as_saas.store import (
    ClusterAlreadyExistsError,
    DatabaseAlreadyExistsError,
    MetadataStore,
    TenantAlreadyExistsError,
    TenantOwnerAlreadyAssignedError,
)

LOGGER = logging.getLogger(__name__)
DATABASE_NAME_PATTERN = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,62}\Z")
CLUSTER_IDENTIFIER_PATTERN = re.compile(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\Z")
EMAIL_PATTERN = re.compile(r"[^@\s]+@[^@\s]+\.[^@\s]+\Z")


def tenant_namespace(tenant_name: str, tenant_id: UUID) -> str:
    slug = re.sub(r"[^a-z0-9]+", "-", tenant_name.lower()).strip("-") or "company"
    suffix = tenant_id.hex[:12]
    max_slug_length = 63 - len("tenant-") - 1 - len(suffix)
    slug = slug[:max_slug_length].rstrip("-") or "company"
    return f"tenant-{slug}-{suffix}"


def configure_logging() -> None:
    level_name = os.getenv("LOG_LEVEL", "INFO").upper()
    level = getattr(logging, level_name, None)
    if not isinstance(level, int):
        raise ValueError("LOG_LEVEL must be DEBUG, INFO, WARNING, ERROR, or CRITICAL.")
    logging.basicConfig(
        level=level,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%S%z",
    )


def validate_database_name(value: str | None) -> str | None:
    if value is not None and not DATABASE_NAME_PATTERN.fullmatch(value):
        raise ValueError(
            "Database name must start with a letter or underscore and contain "
            "only letters, digits, or underscores (up to 63 characters)."
        )
    return value


class ClusterCreateRequest(BaseModel):
    clusterIdentifier: str
    nodeSize: Literal["small", "medium", "large"]
    engineVersion: str | None = None
    databaseName: str | None = None
    availabilityMode: Literal["HA", "SINGLE"] = "HA"

    @field_validator("clusterIdentifier")
    @classmethod
    def validate_cluster_identifier(cls, value: str) -> str:
        if not CLUSTER_IDENTIFIER_PATTERN.fullmatch(value):
            raise ValueError(
                "Instance name must be a lowercase DNS name containing "
                "letters, digits, and hyphens (up to 63 characters)."
            )
        return value

    @field_validator("nodeSize", mode="before")
    @classmethod
    def normalize_node_size(cls, value: Any) -> Any:
        return value.lower() if isinstance(value, str) else value

    @field_validator("engineVersion", "databaseName", mode="before")
    @classmethod
    def normalize_optional_values(cls, value: Any) -> Any:
        return None if isinstance(value, str) and not value.strip() else value

    @field_validator("databaseName")
    @classmethod
    def validate_db_name(cls, value: str | None) -> str | None:
        return validate_database_name(value)

    @field_validator("availabilityMode", mode="before")
    @classmethod
    def normalize_availability_mode(cls, value: Any) -> Any:
        return value.upper() if isinstance(value, str) else value


class InstanceCreateRequest(BaseModel):
    name: str
    nodeSize: Literal["small", "medium", "large"]
    engineVersion: str | None = None
    databaseName: str | None = None
    availabilityMode: Literal["HA", "SINGLE"] = "HA"
    teamId: UUID | None = None

    @field_validator("name")
    @classmethod
    def validate_name(cls, value: str) -> str:
        if not CLUSTER_IDENTIFIER_PATTERN.fullmatch(value):
            raise ValueError(
                "Instance name must be a lowercase DNS name containing "
                "letters, digits, and hyphens (up to 63 characters)."
            )
        return value

    @field_validator("nodeSize", mode="before")
    @classmethod
    def normalize_node_size(cls, value: Any) -> Any:
        return value.lower() if isinstance(value, str) else value

    @field_validator("engineVersion", "databaseName", mode="before")
    @classmethod
    def normalize_optional_values(cls, value: Any) -> Any:
        return None if isinstance(value, str) and not value.strip() else value

    @field_validator("databaseName")
    @classmethod
    def validate_db_name(cls, value: str | None) -> str | None:
        return validate_database_name(value)

    @field_validator("availabilityMode", mode="before")
    @classmethod
    def normalize_availability_mode(cls, value: Any) -> Any:
        return value.upper() if isinstance(value, str) else value


class DatabaseCreateRequest(BaseModel):
    name: str

    @field_validator("name")
    @classmethod
    def validate_name(cls, value: str) -> str:
        if not DATABASE_NAME_PATTERN.fullmatch(value):
            raise ValueError(
                "Database name must start with a letter or underscore and contain "
                "only letters, digits, or underscores (up to 63 characters)."
            )
        return value


class TenantCreateRequest(BaseModel):
    tenantName: str
    ownerEmail: str | None = None
    tenantAdminUsername: str | None = None
    tenantAdminTemporaryPassword: str | None = None

    @field_validator("tenantName")
    @classmethod
    def validate_tenant_name(cls, value: str) -> str:
        value = value.strip()
        if not value or len(value) > 100:
            raise ValueError("Tenant name must be between 1 and 100 characters.")
        return value

    @field_validator("ownerEmail")
    @classmethod
    def validate_owner_email(cls, value: str | None) -> str | None:
        if value is None:
            return None
        email = value.strip().lower()
        if len(email) > 320 or not EMAIL_PATTERN.fullmatch(email):
            raise ValueError("ownerEmail must be a valid email address.")
        return email

    @field_validator("tenantAdminUsername")
    @classmethod
    def validate_tenant_admin_username(cls, value: str | None) -> str | None:
        if value is None:
            return None
        value = value.strip()
        if not value or len(value) > 255:
            raise ValueError("tenantAdminUsername is invalid.")
        return value

    @field_validator("tenantAdminTemporaryPassword")
    @classmethod
    def validate_tenant_admin_password(cls, value: str | None) -> str | None:
        if value is None:
            return None
        if len(value) < 8:
            raise ValueError("tenantAdminTemporaryPassword must be at least 8 characters.")
        return value


class TeamCreateRequest(BaseModel):
    teamName: str

    @field_validator("teamName")
    @classmethod
    def validate_team_name(cls, value: str) -> str:
        value = value.strip()
        if not value or len(value) > 100:
            raise ValueError("teamName must be between 1 and 100 characters.")
        return value


class TeamUserCreateRequest(BaseModel):
    username: str
    temporaryPassword: str

    @field_validator("username")
    @classmethod
    def validate_username(cls, value: str) -> str:
        value = value.strip()
        if not value or len(value) > 255:
            raise ValueError("username is invalid.")
        return value

    @field_validator("temporaryPassword")
    @classmethod
    def validate_password(cls, value: str) -> str:
        if len(value) < 8:
            raise ValueError("temporaryPassword must be at least 8 characters.")
        return value



class OperationRetryRequest(BaseModel):
    availabilityMode: Literal["HA", "SINGLE"] | None = None

    @field_validator("availabilityMode", mode="before")
    @classmethod
    def normalize_availability_mode(cls, value: Any) -> Any:
        return value.upper() if isinstance(value, str) else value


def create_app(
    settings: Settings | None = None,
    store: Any | None = None,
    provisioner: Any | None = None,
    start_worker: bool = True,
) -> FastAPI:
    configure_logging()
    app_settings = settings or Settings.from_env()
    metadata_store = store or MetadataStore(app_settings.database_url)
    kubernetes_provisioner = provisioner or KubernetesProvisioner(app_settings)

    async def run_worker() -> None:
        while True:
            try:
                await asyncio.to_thread(
                    process_next_operation,
                    metadata_store,
                    kubernetes_provisioner,
                    app_settings,
                )
            except Exception:
                LOGGER.exception("Provisioning worker iteration failed")
            await asyncio.sleep(app_settings.worker_interval_seconds)

    async def run_autoscaler() -> None:
        while True:
            try:
                await asyncio.to_thread(
                    process_autoscaling_once,
                    metadata_store,
                    kubernetes_provisioner,
                    app_settings,
                )
            except Exception:
                LOGGER.exception("Read-replica autoscaling iteration failed")
            await asyncio.sleep(app_settings.autoscaling_interval_seconds)

    @asynccontextmanager
    async def lifespan(_: FastAPI):
        LOGGER.info("service_startup_started")
        metadata_store.initialize()
        metadata_store.recover_interrupted_operations()
        worker_task = asyncio.create_task(run_worker()) if start_worker else None
        autoscaler_task = (
            asyncio.create_task(run_autoscaler())
            if start_worker and app_settings.autoscaling_enabled
            else None
        )
        LOGGER.info(
            "service_startup_complete provisioning_worker_enabled=%s autoscaler_enabled=%s",
            worker_task is not None,
            autoscaler_task is not None,
        )
        try:
            yield
        finally:
            tasks = [task for task in (worker_task, autoscaler_task) if task is not None]
            for task in tasks:
                task.cancel()
            for task in tasks:
                try:
                    await task
                except asyncio.CancelledError:
                    pass

    application = FastAPI(
        title="DB-as-a-SaaS API",
        description="Tenant-scoped PostgreSQL instance and database provisioning.",
        version="0.2.0",
        lifespan=lifespan,
    )
    application.state.metadata_store = metadata_store
    application.add_middleware(
        CORSMiddleware,
        allow_origins=list(app_settings.cors_allowed_origins),
        allow_credentials=False,
        allow_methods=["GET", "POST", "OPTIONS"],
        allow_headers=["Authorization", "Content-Type", "X-Admin-API-Key"],
    )
    token_verifier = (
        KeycloakTokenVerifier(
            app_settings.keycloak_issuer_url, app_settings.keycloak_audience
        )
        if app_settings.keycloak_issuer_url
        else None
    )
    keycloak_admin = (
        KeycloakAdminClient(
            app_settings.keycloak_issuer_url,
            app_settings.keycloak_admin_username,
            app_settings.keycloak_admin_password,
            app_settings.keycloak_admin_realm,
            app_settings.keycloak_admin_client_id,
        )
        if app_settings.keycloak_issuer_url
        and app_settings.keycloak_admin_username
        and app_settings.keycloak_admin_password
        else None
    )

    def verify_oidc_token(raw_token: str) -> dict[str, Any]:
        if token_verifier is None:
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="Keycloak bearer-token authentication is not configured.",
                headers={"WWW-Authenticate": "Bearer"},
            )
        try:
            return token_verifier.verify(raw_token)
        except PyJWKClientConnectionError as exc:
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail="Keycloak signing keys are unavailable.",
            ) from exc
        except (InvalidTokenError, PyJWKClientError) as exc:
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="The Keycloak access token is invalid or expired.",
                headers={"WWW-Authenticate": "Bearer"},
            ) from exc

    def bearer_token(authorization: str | None) -> str | None:
        if not authorization:
            return None
        scheme, separator, credentials = authorization.partition(" ")
        if separator and scheme.lower() == "bearer" and credentials.strip():
            return credentials.strip()
        return None

    def require_tenant(
        request: Request,
        authorization: str | None = Header(default=None),
    ) -> dict[str, Any]:
        raw_token = bearer_token(authorization)
        if raw_token is None:
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="A valid tenant bearer token is required.",
                headers={"WWW-Authenticate": "Bearer"},
            )
        key_hash = hashlib.sha256(raw_token.encode("utf-8")).hexdigest()
        tenant = request.app.state.metadata_store.get_tenant_by_api_key_hash(key_hash)
        if tenant is not None:
            return tenant

        claims = verify_oidc_token(raw_token)
        email = claims.get("email")
        tenant = request.app.state.metadata_store.get_tenant_by_oidc_identity(
            claims["sub"],
            email.lower() if isinstance(email, str) else None,
            claims.get("email_verified") is True,
        )
        if tenant is None:
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail="This Keycloak user is not assigned to a tenant.",
            )
        return tenant

    def require_admin(
        authorization: str | None = Header(default=None),
        x_admin_api_key: str | None = Header(default=None),
    ) -> dict[str, Any]:
        configured_key = app_settings.admin_api_key
        if x_admin_api_key:
            if configured_key and secrets.compare_digest(
                x_admin_api_key, configured_key
            ):
                return {"method": "api_key"}
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="A valid administrator API key is required.",
                headers={"WWW-Authenticate": "ApiKey"},
            )
        raw_token = bearer_token(authorization)
        if raw_token:
            claims = verify_oidc_token(raw_token)
            realm_access = claims.get("realm_access")
            roles = (
                realm_access.get("roles", [])
                if isinstance(realm_access, dict)
                else []
            )
            if not isinstance(roles, list):
                roles = []
            if "platform-admin" not in roles:
                raise HTTPException(
                    status_code=status.HTTP_403_FORBIDDEN,
                    detail="The Keycloak user does not have the platform-admin role.",
                )
            return {"method": "oidc", "subject": claims["sub"]}
        if not configured_key and token_verifier is None:
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail="Tenant administration requires ADMIN_API_KEY or Keycloak configuration.",
            )
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Administrator authentication is required.",
            headers={"WWW-Authenticate": "Bearer"},
        )

    @application.exception_handler(RequestValidationError)
    async def handle_invalid_request(
        _: Request, exception: RequestValidationError
    ) -> JSONResponse:
        details = exception.errors()
        detail = details[0]["msg"] if details else "Request validation failed."
        return problem(status.HTTP_400_BAD_REQUEST, detail)

    @application.exception_handler(HTTPException)
    async def handle_http_error(_: Request, exception: HTTPException) -> JSONResponse:
        detail = exception.detail if isinstance(exception.detail, str) else str(exception.detail)
        result = problem(exception.status_code, detail)
        if exception.headers:
            result.headers.update(exception.headers)
        return result

    @application.exception_handler(ClusterAlreadyExistsError)
    async def handle_duplicate_cluster(
        _: Request, exception: ClusterAlreadyExistsError
    ) -> JSONResponse:
        return problem(status.HTTP_409_CONFLICT, f"Instance '{exception}' already exists.")

    @application.exception_handler(TenantAlreadyExistsError)
    async def handle_duplicate_tenant(
        _: Request, exception: TenantAlreadyExistsError
    ) -> JSONResponse:
        return problem(status.HTTP_409_CONFLICT, f"Tenant '{exception}' already exists.")

    @application.exception_handler(TenantOwnerAlreadyAssignedError)
    async def handle_duplicate_tenant_owner(
        _: Request, exception: TenantOwnerAlreadyAssignedError
    ) -> JSONResponse:
        return problem(
            status.HTTP_409_CONFLICT,
            f"Keycloak email '{exception}' is already assigned to a tenant.",
        )

    @application.exception_handler(KubernetesOperatorVersionConflict)
    async def handle_operator_version_conflict(
        _: Request, exception: KubernetesOperatorVersionConflict
    ) -> JSONResponse:
        return problem(status.HTTP_409_CONFLICT, str(exception))

    @application.exception_handler(DatabaseAlreadyExistsError)
    async def handle_duplicate_database(
        _: Request, exception: DatabaseAlreadyExistsError
    ) -> JSONResponse:
        return problem(status.HTTP_409_CONFLICT, f"Database '{exception}' already exists.")

    @application.exception_handler(KubernetesUnavailableError)
    async def handle_kubernetes_unavailable(
        _request: Request, _exception: KubernetesUnavailableError
    ) -> JSONResponse:
        LOGGER.warning(
            "Kubernetes is unavailable for request %s (%s)",
            _request.url.path,
            type(_exception.__cause__ or _exception).__name__,
        )
        return problem(
            status.HTTP_503_SERVICE_UNAVAILABLE,
            "Kubernetes is unavailable. Check the selected kubeconfig context and cluster permissions.",
        )

    @application.exception_handler(InsufficientKubernetesCapacityError)
    async def handle_insufficient_capacity(
        _: Request, exception: InsufficientKubernetesCapacityError
    ) -> JSONResponse:
        return problem(
            status.HTTP_503_SERVICE_UNAVAILABLE,
            str(exception),
            {
                "code": "INSUFFICIENT_CAPACITY",
                "availabilityMode": exception.availability_mode,
                "requiredSchedulableNodes": exception.required_nodes,
                "eligibleSchedulableNodes": exception.eligible_nodes,
            },
        )

    @application.exception_handler(CredentialsSecretError)
    async def handle_missing_credentials(
        _: Request, exception: CredentialsSecretError
    ) -> JSONResponse:
        return problem(status.HTTP_500_INTERNAL_SERVER_ERROR, str(exception))

    @application.post("/v1/admin/tenants", status_code=status.HTTP_201_CREATED)
    def create_tenant(
        request: TenantCreateRequest,
        response: Response,
        administrator: dict[str, Any] = Depends(require_admin),
    ) -> dict[str, Any]:
        oidc_admin = administrator["method"] == "oidc"
        if oidc_admin and (
            not request.tenantAdminUsername
            or not request.tenantAdminTemporaryPassword
        ):
            raise HTTPException(
                status_code=422,
                detail="tenantAdminUsername and tenantAdminTemporaryPassword are required.",
            )
        keycloak_subject = None
        if oidc_admin:
            if keycloak_admin is None:
                raise HTTPException(
                    status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                    detail="Keycloak Admin API is not configured.",
                )
            try:
                keycloak_subject = keycloak_admin.create_tenant_admin(
                    request.tenantAdminUsername,
                    request.tenantAdminTemporaryPassword,
                )
            except KeycloakAdminError as exc:
                raise HTTPException(
                    status_code=status.HTTP_502_BAD_GATEWAY,
                    detail=f"Keycloak user creation failed: {exc}",
                ) from exc
        tenant_id = uuid4()
        api_key = secrets.token_urlsafe(32) if not oidc_admin else None
        try:
            tenant = metadata_store.create_tenant(
                tenant_id=tenant_id,
                name=request.tenantName,
                namespace=tenant_namespace(request.tenantName, tenant_id),
                api_key_hash=(
                    hashlib.sha256(api_key.encode("utf-8")).hexdigest()
                    if api_key is not None
                    else None
                ),
                owner_email=request.ownerEmail,
                keycloak_subject=keycloak_subject,
                keycloak_username=request.tenantAdminUsername,
                role="tenant_admin" if keycloak_subject else "tenant_owner",
            )
        except (TenantAlreadyExistsError, TenantOwnerAlreadyAssignedError) as exc:
            if keycloak_subject:
                try:
                    keycloak_admin.delete_user(keycloak_subject)
                except KeycloakAdminError as cleanup_error:
                    raise HTTPException(
                        status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                        detail=f"Tenant creation failed and Keycloak cleanup failed: {cleanup_error}",
                    ) from cleanup_error
            raise
        except psycopg.Error as exc:
            if keycloak_subject:
                try:
                    keycloak_admin.delete_user(keycloak_subject)
                except KeycloakAdminError as cleanup_error:
                    raise HTTPException(
                        status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                        detail=f"Tenant creation failed and Keycloak cleanup failed: {cleanup_error}",
                    ) from cleanup_error
            raise HTTPException(
                status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                detail="Tenant creation failed.",
            ) from exc
        response.headers["Cache-Control"] = "no-store"
        result = {**tenant}
        if request.ownerEmail:
            result["ownerEmail"] = request.ownerEmail
        if request.tenantAdminUsername:
            result["tenantAdminUsername"] = request.tenantAdminUsername
        if api_key is not None:
            result["apiKey"] = api_key
        return result

    @application.get("/v1/admin/tenants")
    def list_tenants(_: None = Depends(require_admin)) -> list[dict[str, Any]]:
        storage_bytes = float(parse_quantity(app_settings.postgres_storage_size))
        return [
            {
                **tenant,
                "storageAllocatedBytes": int(
                    tenant["storagePodCount"] * storage_bytes
                ),
            }
            for tenant in metadata_store.list_tenants()
        ]

    @application.post("/v1/admin/teams", status_code=status.HTTP_201_CREATED)
    def create_team(
        request: TeamCreateRequest,
        tenant: dict[str, Any] = Depends(require_tenant),
    ) -> dict[str, Any]:
        if tenant["role"] != "tenant_admin":
            raise HTTPException(status_code=403, detail="Tenant administrator role required.")
        return metadata_store.create_team(uuid4(), tenant["id"], request.teamName)

    @application.get("/v1/teams")
    def list_teams(
        tenant: dict[str, Any] = Depends(require_tenant),
    ) -> list[dict[str, Any]]:
        if tenant["role"] != "tenant_admin":
            raise HTTPException(status_code=403, detail="Tenant administrator role required.")
        return metadata_store.list_teams(tenant["id"])

    @application.post("/v1/admin/teams/{team_id}/leads")
    def create_team_lead(
        team_id: UUID,
        request: TeamUserCreateRequest,
        tenant: dict[str, Any] = Depends(require_tenant),
    ) -> dict[str, Any]:
        if tenant["role"] != "tenant_admin":
            raise HTTPException(status_code=403, detail="Tenant administrator role required.")
        if keycloak_admin is None:
            raise HTTPException(status_code=503, detail="Keycloak Admin API is not configured.")
        try:
            subject = keycloak_admin.create_realm_user(
                request.username, request.temporaryPassword, "team-lead"
            )
            metadata_store.create_team_membership(
                subject, request.username, tenant["id"], team_id, "team_lead"
            )
        except KeycloakAdminError as exc:
            raise HTTPException(status_code=502, detail=f"Keycloak user creation failed: {exc}") from exc
        return {"username": request.username, "teamId": str(team_id), "role": "team_lead"}

    @application.post("/v1/teams/{team_id}/members")
    def create_team_member(
        team_id: UUID,
        request: TeamUserCreateRequest,
        tenant: dict[str, Any] = Depends(require_tenant),
    ) -> dict[str, Any]:
        if tenant["role"] != "team_lead" or tenant.get("teamId") != team_id:
            raise HTTPException(status_code=403, detail="Team lead role required.")
        if keycloak_admin is None:
            raise HTTPException(status_code=503, detail="Keycloak Admin API is not configured.")
        try:
            subject = keycloak_admin.create_realm_user(
                request.username, request.temporaryPassword, "team-member"
            )
            metadata_store.create_team_membership(
                subject, request.username, tenant["id"], team_id, "team_member"
            )
        except KeycloakAdminError as exc:
            raise HTTPException(status_code=502, detail=f"Keycloak user creation failed: {exc}") from exc
        return {"username": request.username, "teamId": str(team_id), "role": "team_member"}

    @application.post(
        "/v1/admin/operations/{operation_id}/retry",
        status_code=status.HTTP_202_ACCEPTED,
    )
    def retry_failed_operation(
        operation_id: UUID,
        response: Response,
        request: OperationRetryRequest | None = None,
        _: None = Depends(require_admin),
    ) -> dict[str, Any]:
        retry = metadata_store.retry_failed_operation(
            operation_id,
            request.availabilityMode if request is not None else None,
        )
        if retry is None:
            raise HTTPException(status_code=404, detail="Operation was not found.")
        if not retry["retried"]:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail="Only failed provisioning operations can be retried.",
            )

        operation_url = f"/v1/operations/{operation_id}"
        response.headers["Location"] = operation_url
        LOGGER.info(
            "admin_operation_retry_enqueued operation_id=%s cluster_id=%s",
            operation_id,
            retry["clusterId"],
        )
        return {
            "operationId": operation_id,
            "clusterId": retry["clusterId"],
            "status": "PENDING",
            "availabilityMode": retry["availabilityMode"],
            "operationUrl": operation_url,
        }

    @application.post("/v1/admin/tenants/{tenant_id}/api-key/rotate")
    def rotate_tenant_api_key(
        tenant_id: UUID,
        response: Response,
        _: None = Depends(require_admin),
    ) -> dict[str, str]:
        api_key = secrets.token_urlsafe(32)
        if not metadata_store.rotate_tenant_api_key(
            tenant_id, hashlib.sha256(api_key.encode("utf-8")).hexdigest()
        ):
            raise HTTPException(status_code=404, detail="Tenant was not found.")
        response.headers["Cache-Control"] = "no-store"
        return {"apiKey": api_key}

    @application.post(
        "/v1/admin/platform/operators/cloudnative-pg/install",
        status_code=status.HTTP_202_ACCEPTED,
    )
    def install_cloudnativepg(
        response: Response,
        _: None = Depends(require_admin),
    ) -> dict[str, Any]:
        result = kubernetes_provisioner.install_cloudnativepg()
        status_url = "/v1/admin/platform/operators/cloudnative-pg"
        response.headers["Location"] = status_url
        return {**result, "statusUrl": status_url}

    @application.get("/v1/admin/platform/operators/cloudnative-pg")
    def cloudnativepg_status(
        _: None = Depends(require_admin),
    ) -> dict[str, Any]:
        return kubernetes_provisioner.cloudnativepg_status()

    def submit_instance(
        name: str,
        node_size: str,
        engine_version: str | None,
        database_name: str | None,
        availability_mode: str,
        tenant: dict[str, Any],
        response: Response,
        route_prefix: str,
        team_id: UUID | None = None,
    ) -> dict[str, Any]:
        initial_database = database_name or "postgres"
        selected_version = engine_version or app_settings.postgres_default_version
        if selected_version not in app_settings.postgres_supported_versions:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="The requested PostgreSQL engine version is not supported.",
            )
        try:
            app_settings.postgres_image(selected_version)
        except ValueError as exc:
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail=str(exc),
            ) from exc
        kubernetes_provisioner.check_connection()
        kubernetes_provisioner.check_capacity(availability_mode)

        instance_id = uuid4()
        operation_id = uuid4()
        resource_name = f"pg-{instance_id.hex[:12]}"
        result = metadata_store.create_cluster(
            tenant_id=tenant["id"],
            cluster_id=instance_id,
            operation_id=operation_id,
            identifier=name,
            database_name=initial_database,
            engine_version=selected_version,
            node_size=node_size,
            availability_mode=availability_mode,
            namespace=tenant["namespace"],
            resource_name=resource_name,
            team_id=team_id,
        )
        result["operationUrl"] = f"{route_prefix}/operations/{operation_id}"
        response.headers["Location"] = result["operationUrl"]
        LOGGER.info(
            "instance_provisioning_enqueued operation_id=%s instance_id=%s "
            "tenant_id=%s name=%s engine_version=%s node_size=%s availability_mode=%s",
            operation_id,
            instance_id,
            tenant["id"],
            name,
            selected_version,
            node_size,
            availability_mode,
        )
        return result

    @application.post("/v1/instances", status_code=status.HTTP_202_ACCEPTED)
    def create_instance(
        request: InstanceCreateRequest,
        response: Response,
        tenant: dict[str, Any] = Depends(require_tenant),
    ) -> dict[str, Any]:
        role = tenant.get("role", "tenant_owner")
        if role == "team_member":
            raise HTTPException(status_code=403, detail="Team members cannot provision instances.")
        if role == "tenant_admin":
            if request.teamId is None:
                raise HTTPException(status_code=400, detail="teamId is required for tenant administrators.")
            team_id = request.teamId
        else:
            team_id = tenant.get("teamId")
        return submit_instance(
            request.name,
            request.nodeSize,
            request.engineVersion,
            request.databaseName,
            request.availabilityMode,
            tenant,
            response,
            "/v1",
            team_id,
        )

    @application.get("/v1/instances")
    def list_instances(
        tenant: dict[str, Any] = Depends(require_tenant),
    ) -> list[dict[str, Any]]:
        role = tenant.get("role", "tenant_owner")
        team_id = None if role == "tenant_admin" else tenant.get("teamId")
        return metadata_store.list_clusters(tenant["id"], team_id)

    @application.get("/v1/me")
    def get_current_tenant(
        tenant: dict[str, Any] = Depends(require_tenant),
    ) -> dict[str, Any]:
        result = {
            "tenantId": tenant["id"],
            "tenantName": tenant["name"],
            "role": tenant.get("role", "tenant_member"),
        }
        if tenant.get("teamId") is not None:
            result["teamId"] = tenant["teamId"]
        return result

    @application.get("/v1/operations/{operation_id}")
    @application.get("/api/operations/{operation_id}", include_in_schema=False)
    def get_operation(
        operation_id: UUID,
        tenant: dict[str, Any] = Depends(require_tenant),
    ) -> dict[str, Any]:
        role = tenant.get("role", "tenant_owner")
        team_id = None if role == "tenant_admin" else tenant.get("teamId")
        operation = metadata_store.get_operation(
            operation_id, tenant["id"], team_id
        )
        if operation is None:
            raise HTTPException(status_code=404, detail="Operation was not found.")
        return operation

    @application.get("/v1/instances/{cluster_id}")
    @application.get("/api/clusters/{cluster_id}", include_in_schema=False)
    def get_instance(
        cluster_id: UUID,
        tenant: dict[str, Any] = Depends(require_tenant),
    ) -> dict[str, Any]:
        role = tenant.get("role", "tenant_owner")
        team_id = None if role == "tenant_admin" else tenant.get("teamId")
        cluster = metadata_store.get_cluster(cluster_id, tenant["id"], team_id)
        if cluster is None:
            raise HTTPException(status_code=404, detail="Instance was not found.")
        return cluster

    @application.post("/v1/instances/{cluster_id}/credentials/reveal")
    @application.post(
        "/api/clusters/{cluster_id}/credentials/reveal", include_in_schema=False
    )
    def reveal_credentials(
        cluster_id: UUID,
        response: Response,
        tenant: dict[str, Any] = Depends(require_tenant),
    ) -> dict[str, str]:
        role = tenant.get("role", "tenant_owner")
        team_id = None if role == "tenant_admin" else tenant.get("teamId")
        cluster = metadata_store.get_cluster(cluster_id, tenant["id"], team_id)
        if cluster is None:
            raise HTTPException(status_code=404, detail="Instance was not found.")
        if cluster["status"] != "AVAILABLE":
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail="Instance is not ready to reveal credentials.",
            )

        job = metadata_store.get_cluster_job(cluster_id, tenant["id"])
        credentials = kubernetes_provisioner.read_credentials(job)
        if not metadata_store.mark_credentials_retrieved(cluster_id, tenant["id"]):
            raise HTTPException(
                status_code=status.HTTP_410_GONE,
                detail="Instance credentials have already been retrieved.",
            )
        response.headers["Cache-Control"] = "no-store"
        return credentials

    @application.post(
        "/v1/instances/{cluster_id}/databases", status_code=status.HTTP_201_CREATED
    )
    def create_database(
        cluster_id: UUID,
        request: DatabaseCreateRequest,
        response: Response,
        tenant: dict[str, Any] = Depends(require_tenant),
    ) -> dict[str, Any]:
        role = tenant.get("role", "tenant_owner")
        team_id = None if role == "tenant_admin" else tenant.get("teamId")
        instance = metadata_store.get_cluster(cluster_id, tenant["id"], team_id)
        if instance is None:
            raise HTTPException(status_code=404, detail="Instance was not found.")
        if instance["status"] != "AVAILABLE":
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail="Instance must be available before creating a database.",
            )
        database_id = uuid4()
        try:
            metadata_store.create_database(
                database_id, tenant["id"], cluster_id, request.name
            )
        except LookupError as exc:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail="Instance is not available for database creation.",
            ) from exc
        try:
            job = metadata_store.get_cluster_job(cluster_id, tenant["id"])
            kubernetes_provisioner.create_database(job, request.name)
        except ProvisionedDatabaseExistsError as exc:
            metadata_store.finish_database_creation(database_id, "FAILED")
            raise HTTPException(status_code=409, detail="Database already exists.") from exc
        except DatabaseProvisioningError as exc:
            metadata_store.finish_database_creation(database_id, "FAILED")
            LOGGER.exception("Database creation failed for instance %s", cluster_id)
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail="Database creation failed. Check the instance and provisioning logs.",
            ) from exc
        metadata_store.finish_database_creation(database_id, "AVAILABLE")
        response.headers["Cache-Control"] = "no-store"
        return {
            "databaseId": database_id,
            "name": request.name,
            "status": "AVAILABLE",
        }

    @application.get("/v1/instances/{cluster_id}/databases")
    def list_databases(
        cluster_id: UUID,
        tenant: dict[str, Any] = Depends(require_tenant),
    ) -> list[dict[str, Any]]:
        role = tenant.get("role", "tenant_owner")
        team_id = None if role == "tenant_admin" else tenant.get("teamId")
        instance = metadata_store.get_cluster(cluster_id, tenant["id"], team_id)
        if instance is None:
            raise HTTPException(status_code=404, detail="Instance was not found.")
        return metadata_store.list_databases(cluster_id, tenant["id"])

    @application.get("/api/kubernetes/status")
    def kubernetes_status(_: None = Depends(require_admin)) -> dict[str, Any]:
        return {
            "ready": True,
            "serverVersion": kubernetes_provisioner.check_connection(),
        }

    @application.post("/api/clusters", status_code=status.HTTP_202_ACCEPTED, include_in_schema=False)
    def create_cluster(
        request: ClusterCreateRequest,
        response: Response,
        tenant: dict[str, Any] = Depends(require_tenant),
    ) -> dict[str, Any]:
        return submit_instance(
            request.clusterIdentifier,
            request.nodeSize,
            request.engineVersion,
            request.databaseName,
            request.availabilityMode,
            tenant,
            response,
            "/v1",
        )

    return application


def problem(
    status_code: int, detail: str, extensions: dict[str, Any] | None = None
) -> JSONResponse:
    from http import HTTPStatus

    content = {
        "type": "about:blank",
        "title": HTTPStatus(status_code).phrase,
        "status": status_code,
        "detail": detail,
    }
    if extensions:
        content.update(extensions)
    return JSONResponse(
        status_code=status_code,
        content=content,
    )


app = create_app()
