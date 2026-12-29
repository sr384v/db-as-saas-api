from contextlib import contextmanager
from typing import Any
from uuid import UUID, uuid5

import psycopg
from psycopg.rows import dict_row


class ClusterAlreadyExistsError(Exception):
    pass


class TenantAlreadyExistsError(Exception):
    pass


class TenantOwnerAlreadyAssignedError(Exception):
    pass


class DatabaseAlreadyExistsError(Exception):
    pass


class MetadataStore:
    def __init__(self, database_url: str):
        self.database_url = database_url

    def _connect(self) -> psycopg.Connection[Any]:
        return psycopg.connect(self.database_url, row_factory=dict_row)

    def initialize(self) -> None:
        with self._connect() as connection:
            connection.execute(
                """
                CREATE TABLE IF NOT EXISTS tenants (
                    id UUID PRIMARY KEY,
                    name VARCHAR(100) NOT NULL UNIQUE,
                    namespace VARCHAR(63) NOT NULL UNIQUE,
                    api_key_hash CHAR(64) UNIQUE,
                    is_active BOOLEAN NOT NULL DEFAULT TRUE,
                    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
                )
                """
            )
            connection.execute(
                """
                CREATE TABLE IF NOT EXISTS tenant_memberships (
                    keycloak_subject VARCHAR(255) UNIQUE,
                    user_email VARCHAR(320) UNIQUE,
                    keycloak_username VARCHAR(255),
                    tenant_id UUID NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
                    role VARCHAR(30) NOT NULL DEFAULT 'tenant_owner',
                    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
                )
                """
            )
            connection.execute(
                """
                CREATE TABLE IF NOT EXISTS teams (
                    id UUID PRIMARY KEY,
                    tenant_id UUID NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
                    name VARCHAR(100) NOT NULL,
                    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
                    UNIQUE (tenant_id, name)
                )
                """
            )
            connection.execute(
                """
                CREATE TABLE IF NOT EXISTS team_memberships (
                    keycloak_subject VARCHAR(255) PRIMARY KEY,
                    keycloak_username VARCHAR(255) NOT NULL,
                    tenant_id UUID NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
                    team_id UUID NOT NULL REFERENCES teams(id) ON DELETE CASCADE,
                    role VARCHAR(30) NOT NULL,
                    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
                )
                """
            )
            connection.execute(
                "ALTER TABLE tenant_memberships "
                "ADD COLUMN IF NOT EXISTS keycloak_username VARCHAR(255)"
            )
            connection.execute(
                "ALTER TABLE tenant_memberships ALTER COLUMN user_email DROP NOT NULL"
            )
            connection.execute(
                """
                CREATE TABLE IF NOT EXISTS provisioned_clusters (
                    id UUID PRIMARY KEY,
                    tenant_id UUID NOT NULL REFERENCES tenants(id),
                    identifier VARCHAR(63) NOT NULL,
                    database_name VARCHAR(63) NOT NULL,
                    engine_version VARCHAR(10) NOT NULL,
                    node_size VARCHAR(10) NOT NULL,
                    availability_mode VARCHAR(10) NOT NULL DEFAULT 'HA',
                    namespace VARCHAR(63) NOT NULL,
                    stateful_set_name VARCHAR(63) NOT NULL,
                    service_name VARCHAR(63) NOT NULL,
                    secret_name VARCHAR(63) NOT NULL,
                    status VARCHAR(20) NOT NULL,
                    provisioner_type VARCHAR(30) NOT NULL DEFAULT 'legacy',
                    credentials_retrieved BOOLEAN NOT NULL DEFAULT FALSE,
                    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
                )
                """
            )
            connection.execute(
                "ALTER TABLE provisioned_clusters "
                "ADD COLUMN IF NOT EXISTS team_id UUID REFERENCES teams(id)"
            )
            connection.execute(
                """
                CREATE TABLE IF NOT EXISTS provisioning_operations (
                    id UUID PRIMARY KEY,
                    cluster_id UUID NOT NULL REFERENCES provisioned_clusters(id),
                    status VARCHAR(20) NOT NULL,
                    error_code VARCHAR(100),
                    error_message VARCHAR(500),
                    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
                    updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
                )
                """
            )
            connection.execute(
                """
                ALTER TABLE provisioned_clusters
                    ADD COLUMN IF NOT EXISTS tenant_id UUID REFERENCES tenants(id)
                """
            )
            connection.execute(
                """
                ALTER TABLE provisioned_clusters
                    ADD COLUMN IF NOT EXISTS provisioner_type VARCHAR(30) NOT NULL DEFAULT 'legacy'
                """
            )
            connection.execute(
                """
                ALTER TABLE provisioned_clusters
                    ADD COLUMN IF NOT EXISTS availability_mode VARCHAR(10) NOT NULL DEFAULT 'HA'
                """
            )
            legacy_tenant_id = UUID("00000000-0000-4000-8000-000000000001")
            connection.execute(
                """
                INSERT INTO tenants (id, name, namespace, api_key_hash, is_active)
                VALUES (%s, 'legacy-unassigned', %s, NULL, FALSE)
                ON CONFLICT (id) DO NOTHING
                """,
                (legacy_tenant_id, self._legacy_namespace(connection)),
            )
            connection.execute(
                "UPDATE provisioned_clusters SET tenant_id = %s WHERE tenant_id IS NULL",
                (legacy_tenant_id,),
            )
            connection.execute(
                "ALTER TABLE provisioned_clusters ALTER COLUMN tenant_id SET NOT NULL"
            )
            connection.execute(
                "ALTER TABLE provisioned_clusters "
                "DROP CONSTRAINT IF EXISTS provisioned_clusters_identifier_key"
            )
            connection.execute(
                """
                CREATE UNIQUE INDEX IF NOT EXISTS provisioned_clusters_tenant_identifier_idx
                ON provisioned_clusters (tenant_id, identifier)
                """
            )
            connection.execute(
                """
                CREATE TABLE IF NOT EXISTS provisioned_databases (
                    id UUID PRIMARY KEY,
                    tenant_id UUID NOT NULL REFERENCES tenants(id),
                    cluster_id UUID NOT NULL REFERENCES provisioned_clusters(id),
                    name VARCHAR(63) NOT NULL,
                    status VARCHAR(20) NOT NULL,
                    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
                    UNIQUE (cluster_id, name)
                )
                """
            )
            connection.execute(
                "ALTER TABLE provisioned_databases "
                "ADD COLUMN IF NOT EXISTS team_id UUID REFERENCES teams(id)"
            )
            connection.execute(
                """
                INSERT INTO provisioned_databases (id, tenant_id, cluster_id, name, status)
                SELECT md5(id::text || ':initial-database')::uuid,
                       tenant_id, id, database_name, status
                FROM provisioned_clusters
                ON CONFLICT (cluster_id, name) DO NOTHING
                """
            )
            connection.execute(
                """
                CREATE TABLE IF NOT EXISTS instance_autoscaling_state (
                    cluster_id UUID PRIMARY KEY REFERENCES provisioned_clusters(id) ON DELETE CASCADE,
                    high_samples INTEGER NOT NULL DEFAULT 0,
                    low_samples INTEGER NOT NULL DEFAULT 0,
                    last_scaled_at TIMESTAMPTZ
                )
                """
            )

    @staticmethod
    def _legacy_namespace(connection: psycopg.Connection[Any]) -> str:
        row = connection.execute(
            "SELECT namespace FROM provisioned_clusters ORDER BY created_at LIMIT 1"
        ).fetchone()
        return row["namespace"] if row else "db-as-saas"

    def create_tenant(
        self,
        tenant_id: UUID,
        name: str,
        namespace: str,
        api_key_hash: str | None,
        owner_email: str | None = None,
        keycloak_subject: str | None = None,
        keycloak_username: str | None = None,
        role: str = "tenant_owner",
    ) -> dict[str, Any]:
        try:
            with self._connect() as connection:
                with connection.transaction():
                    row = connection.execute(
                        """
                        INSERT INTO tenants (id, name, namespace, api_key_hash)
                        VALUES (%s, %s, %s, %s)
                        RETURNING id, name, namespace, created_at AS "createdAt"
                        """,
                        (tenant_id, name, namespace, api_key_hash),
                    ).fetchone()
                    if keycloak_subject:
                        connection.execute(
                            """
                            INSERT INTO tenant_memberships
                                (keycloak_subject, keycloak_username, tenant_id, role)
                            VALUES (%s, %s, %s, %s)
                            """,
                            (keycloak_subject, keycloak_username, tenant_id, role),
                        )
                    elif owner_email:
                        connection.execute(
                            """
                            INSERT INTO tenant_memberships
                                (user_email, tenant_id, role)
                            VALUES (%s, %s, %s)
                            """,
                            (owner_email, tenant_id, role),
                        )
            return row
        except psycopg.errors.UniqueViolation as exc:
            if (
                owner_email
                and exc.diag.constraint_name == "tenant_memberships_user_email_key"
            ):
                raise TenantOwnerAlreadyAssignedError(owner_email) from exc
            raise TenantAlreadyExistsError(name) from exc

    def create_team(
        self, team_id: UUID, tenant_id: UUID, name: str
    ) -> dict[str, Any]:
        with self._connect() as connection:
            return connection.execute(
                """
                INSERT INTO teams (id, tenant_id, name)
                VALUES (%s, %s, %s)
                RETURNING id, tenant_id AS "tenantId", name,
                          created_at AS "createdAt"
                """,
                (team_id, tenant_id, name),
            ).fetchone()

    def create_team_membership(
        self,
        subject: str,
        username: str,
        tenant_id: UUID,
        team_id: UUID,
        role: str,
    ) -> None:
        with self._connect() as connection:
            with connection.transaction():
                connection.execute(
                    """
                    INSERT INTO tenant_memberships
                        (keycloak_subject, keycloak_username, tenant_id, role)
                    VALUES (%s, %s, %s, 'tenant_member')
                    ON CONFLICT (keycloak_subject) DO NOTHING
                    """,
                    (subject, username, tenant_id),
                )
                connection.execute(
                    """
                    INSERT INTO team_memberships
                        (keycloak_subject, keycloak_username, tenant_id, team_id, role)
                    SELECT %s, %s, %s, teams.id, %s
                    FROM teams
                    WHERE teams.id = %s AND teams.tenant_id = %s
                    RETURNING keycloak_subject
                    """,
                    (subject, username, tenant_id, role, team_id, tenant_id),
                ).fetchone()
                if connection.execute(
                    """
                    SELECT 1 FROM team_memberships
                    WHERE keycloak_subject = %s
                    """,
                    (subject,),
                ).fetchone() is None:
                    raise ValueError("Team does not belong to the tenant.")

    def list_teams(self, tenant_id: UUID) -> list[dict[str, Any]]:
        with self._connect() as connection:
            return connection.execute(
                """
                SELECT id, tenant_id AS "tenantId", name,
                       created_at AS "createdAt"
                FROM teams
                WHERE tenant_id = %s
                  AND (%s IS NULL OR team_id = %s)
                ORDER BY created_at
                """,
                (tenant_id, team_id, team_id),
            ).fetchall()

    def get_tenant_by_api_key_hash(self, api_key_hash: str) -> dict[str, Any] | None:
        with self._connect() as connection:
            return connection.execute(
                """
                SELECT id, name, namespace, 'tenant_member' AS role
                FROM tenants
                WHERE api_key_hash = %s AND is_active = TRUE
                """,
                (api_key_hash,),
            ).fetchone()

    def list_tenants(self) -> list[dict[str, Any]]:
        with self._connect() as connection:
            return connection.execute(
                """
                SELECT id, name, namespace, is_active AS "isActive",
                       created_at AS "createdAt",
                       (SELECT COUNT(*)
                        FROM provisioned_clusters AS cluster
                        WHERE cluster.tenant_id = tenants.id) AS "instanceCount",
                       (SELECT COUNT(*)
                        FROM provisioned_databases AS database
                        WHERE database.tenant_id = tenants.id) AS "databaseCount",
                       (SELECT COALESCE(SUM(
                            CASE WHEN cluster.availability_mode = 'HA' THEN 3 ELSE 1 END
                        ), 0)
                        FROM provisioned_clusters AS cluster
                        WHERE cluster.tenant_id = tenants.id) AS "storagePodCount",
                       (SELECT membership.user_email
                        FROM tenant_memberships AS membership
                        WHERE membership.tenant_id = tenants.id
                          AND membership.role = 'tenant_owner'
                        ORDER BY membership.created_at
                        LIMIT 1) AS "ownerEmail"
                FROM tenants
                ORDER BY tenants.created_at
                """
            ).fetchall()

    def get_tenant_by_oidc_identity(
        self, subject: str, email: str | None, email_verified: bool
    ) -> dict[str, Any] | None:
        with self._connect() as connection:
            with connection.transaction():
                tenant = connection.execute(
                    """
                    SELECT tenant.id, tenant.name, tenant.namespace,
                           COALESCE(team_membership.role, membership.role) AS role,
                           team_membership.team_id AS "teamId"
                    FROM tenant_memberships AS membership
                    JOIN tenants AS tenant ON tenant.id = membership.tenant_id
                    LEFT JOIN team_memberships AS team_membership
                      ON team_membership.keycloak_subject = membership.keycloak_subject
                    WHERE membership.keycloak_subject = %s
                      AND tenant.is_active = TRUE
                    """,
                    (subject,),
                ).fetchone()
                if tenant:
                    return tenant
                if not email or not email_verified:
                    return None

                membership = connection.execute(
                    """
                    SELECT membership.keycloak_subject, membership.tenant_id
                    FROM tenant_memberships AS membership
                    JOIN tenants AS tenant ON tenant.id = membership.tenant_id
                    WHERE membership.user_email = %s
                      AND tenant.is_active = TRUE
                    FOR UPDATE OF membership
                    """,
                    (email,),
                ).fetchone()
                if not membership:
                    return None
                if membership["keycloak_subject"] is None:
                    connection.execute(
                        """
                        UPDATE tenant_memberships
                        SET keycloak_subject = %s
                        WHERE user_email = %s AND keycloak_subject IS NULL
                        """,
                        (subject, email),
                    )
                elif membership["keycloak_subject"] != subject:
                    return None

                return connection.execute(
                    """
                    SELECT tenant.id, tenant.name, tenant.namespace,
                           COALESCE(team_membership.role, membership.role) AS role,
                           team_membership.team_id AS "teamId"
                    FROM tenant_memberships AS membership
                    JOIN tenants AS tenant ON tenant.id = membership.tenant_id
                    LEFT JOIN team_memberships AS team_membership
                      ON team_membership.keycloak_subject = membership.keycloak_subject
                    WHERE membership.keycloak_subject = %s
                      AND tenant.is_active = TRUE
                    """,
                    (subject,),
                ).fetchone()

    def rotate_tenant_api_key(self, tenant_id: UUID, api_key_hash: str) -> bool:
        with self._connect() as connection:
            row = connection.execute(
                """
                UPDATE tenants
                SET api_key_hash = %s
                WHERE id = %s AND is_active = TRUE
                RETURNING id
                """,
                (api_key_hash, tenant_id),
            ).fetchone()
        return row is not None

    @contextmanager
    def autoscaler_lock(self):
        connection = self._connect()
        acquired = False
        try:
            row = connection.execute(
                "SELECT pg_try_advisory_lock(730184225111) AS acquired"
            ).fetchone()
            acquired = bool(row["acquired"])
            yield acquired
        finally:
            if acquired:
                connection.execute(
                    "SELECT pg_advisory_unlock(730184225111)"
                )
            connection.close()

    def recover_interrupted_operations(self) -> None:
        with self._connect() as connection:
            with connection.transaction():
                connection.execute(
                    """
                    UPDATE provisioning_operations
                    SET status = 'PENDING', updated_at = CURRENT_TIMESTAMP
                    WHERE status = 'RUNNING'
                    """
                )
                connection.execute(
                    """
                    UPDATE provisioned_clusters
                    SET status = 'PENDING'
                    WHERE status = 'PROVISIONING'
                    """
                )

    def create_cluster(
        self,
        tenant_id: UUID,
        cluster_id: UUID,
        operation_id: UUID,
        identifier: str,
        database_name: str,
        engine_version: str,
        node_size: str,
        availability_mode: str,
        namespace: str,
        resource_name: str,
        team_id: UUID | None = None,
    ) -> dict[str, Any]:
        try:
            with self._connect() as connection:
                with connection.transaction():
                    connection.execute(
                        """
                        INSERT INTO provisioned_clusters
                            (id, tenant_id, identifier, database_name, engine_version, node_size,
                             availability_mode,
                             namespace, stateful_set_name, service_name, secret_name,
                             team_id,
                             provisioner_type, status)
                        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, 'cloudnativepg', 'PENDING')
                        """,
                        (
                            cluster_id,
                            tenant_id,
                            identifier,
                            database_name,
                            engine_version,
                            node_size,
                            availability_mode,
                            namespace,
                            resource_name,
                            f"{resource_name}-rw",
                            f"{resource_name}-credentials",
                            team_id,
                        ),
                    )
                    connection.execute(
                        """
                        INSERT INTO provisioning_operations (id, cluster_id, status)
                        VALUES (%s, %s, 'PENDING')
                        """,
                        (operation_id, cluster_id),
                    )
                    connection.execute(
                        """
                        INSERT INTO provisioned_databases (id, tenant_id, cluster_id, name, status)
                        VALUES (%s, %s, %s, %s, 'PENDING')
                        """,
                        (uuid5(cluster_id, database_name), tenant_id, cluster_id, database_name),
                    )
        except psycopg.errors.UniqueViolation as exc:
            raise ClusterAlreadyExistsError(identifier) from exc

        return {
            "instanceId": cluster_id,
            "clusterId": cluster_id,
            "name": identifier,
            "operationId": operation_id,
            "clusterIdentifier": identifier,
            "databaseName": database_name,
            "engineVersion": engine_version,
            "size": node_size,
            "availabilityMode": availability_mode,
            "status": "PENDING",
            "operationStatus": "PENDING",
            "operationUrl": f"/api/operations/{operation_id}",
        }

    def claim_next_operation(self) -> dict[str, Any] | None:
        with self._connect() as connection:
            with connection.transaction():
                row = connection.execute(
                    """
                    WITH next_operation AS (
                        SELECT id
                        FROM provisioning_operations
                        WHERE status = 'PENDING'
                        ORDER BY created_at
                        LIMIT 1
                        FOR UPDATE SKIP LOCKED
                    ),
                    claimed_operation AS (
                        UPDATE provisioning_operations AS operation
                        SET status = 'RUNNING', updated_at = CURRENT_TIMESTAMP
                        FROM next_operation
                        WHERE operation.id = next_operation.id
                        RETURNING operation.id AS operation_id, operation.cluster_id,
                                  operation.created_at
                    )
                    SELECT claimed.operation_id, cluster.id AS cluster_id,
                           cluster.tenant_id,
                           cluster.identifier, cluster.database_name,
                           cluster.engine_version, cluster.node_size, cluster.namespace,
                           cluster.availability_mode,
                           cluster.stateful_set_name, cluster.service_name,
                           cluster.secret_name, cluster.provisioner_type,
                           claimed.created_at
                    FROM claimed_operation AS claimed
                    JOIN provisioned_clusters AS cluster ON cluster.id = claimed.cluster_id
                    """
                ).fetchone()
        return row

    def mark_provisioning(self, operation_id: UUID, cluster_id: UUID) -> None:
        with self._connect() as connection:
            with connection.transaction():
                connection.execute(
                    "UPDATE provisioned_clusters SET status = 'PROVISIONING' WHERE id = %s",
                    (cluster_id,),
                )
                connection.execute(
                    """
                    UPDATE provisioning_operations
                    SET updated_at = CURRENT_TIMESTAMP
                    WHERE id = %s
                    """,
                    (operation_id,),
                )

    def mark_available(self, operation_id: UUID, cluster_id: UUID) -> None:
        with self._connect() as connection:
            with connection.transaction():
                connection.execute(
                    "UPDATE provisioned_clusters SET status = 'AVAILABLE' WHERE id = %s",
                    (cluster_id,),
                )
                connection.execute(
                    """
                    UPDATE provisioned_databases SET status = 'AVAILABLE'
                    WHERE cluster_id = %s AND status = 'PENDING'
                    """,
                    (cluster_id,),
                )
                connection.execute(
                    """
                    UPDATE provisioning_operations
                    SET status = 'SUCCEEDED', updated_at = CURRENT_TIMESTAMP
                    WHERE id = %s
                    """,
                    (operation_id,),
                )

    def mark_failed(
        self,
        operation_id: UUID,
        cluster_id: UUID,
        error_code: str,
        error_message: str,
    ) -> None:
        with self._connect() as connection:
            with connection.transaction():
                connection.execute(
                    "UPDATE provisioned_clusters SET status = 'FAILED' WHERE id = %s",
                    (cluster_id,),
                )
                connection.execute(
                    """
                    UPDATE provisioned_databases SET status = 'FAILED'
                    WHERE cluster_id = %s AND status = 'PENDING'
                    """,
                    (cluster_id,),
                )
                connection.execute(
                    """
                    UPDATE provisioning_operations
                    SET status = 'FAILED', error_code = %s, error_message = %s,
                        updated_at = CURRENT_TIMESTAMP
                    WHERE id = %s
                    """,
                    (error_code, error_message[:500], operation_id),
                )

    def retry_failed_operation(
        self, operation_id: UUID, availability_mode: str | None = None
    ) -> dict[str, Any] | None:
        with self._connect() as connection:
            with connection.transaction():
                operation = connection.execute(
                    """
                    SELECT operation.cluster_id, operation.status,
                           cluster.availability_mode
                    FROM provisioning_operations AS operation
                    JOIN provisioned_clusters AS cluster
                      ON cluster.id = operation.cluster_id
                    WHERE operation.id = %s
                    FOR UPDATE
                    """,
                    (operation_id,),
                ).fetchone()
                if operation is None:
                    return None
                if operation["status"] != "FAILED":
                    return {
                        "clusterId": operation["cluster_id"],
                        "status": operation["status"],
                        "availabilityMode": operation["availability_mode"],
                        "retried": False,
                    }

                cluster_id = operation["cluster_id"]
                connection.execute(
                    """
                    UPDATE provisioning_operations
                    SET status = 'PENDING', error_code = NULL, error_message = NULL,
                        updated_at = CURRENT_TIMESTAMP
                    WHERE id = %s
                    """,
                    (operation_id,),
                )
                connection.execute(
                    """
                    UPDATE provisioned_clusters
                    SET status = 'PENDING',
                        availability_mode = COALESCE(%s, availability_mode)
                    WHERE id = %s
                    """,
                    (availability_mode, cluster_id),
                )
                connection.execute(
                    """
                    UPDATE provisioned_databases AS db
                    SET status = 'PENDING'
                    FROM provisioned_clusters AS cluster
                    WHERE db.cluster_id = cluster.id
                      AND db.cluster_id = %s
                      AND db.name = cluster.database_name
                      AND db.status = 'FAILED'
                    """,
                    (cluster_id,),
                )
                return {
                    "clusterId": cluster_id,
                    "status": "PENDING",
                    "availabilityMode": availability_mode
                    or operation["availability_mode"],
                    "retried": True,
                }

    def get_operation(
        self,
        operation_id: UUID,
        tenant_id: UUID,
        team_id: UUID | None = None,
    ) -> dict[str, Any] | None:
        with self._connect() as connection:
            return connection.execute(
                """
                SELECT operation.id AS "operationId",
                       operation.cluster_id AS "clusterId", operation.status,
                       operation.error_code AS "errorCode",
                       operation.error_message AS "errorMessage",
                       operation.created_at AS "createdAt",
                       operation.updated_at AS "updatedAt"
                FROM provisioning_operations AS operation
                JOIN provisioned_clusters AS cluster ON cluster.id = operation.cluster_id
                WHERE operation.id = %s AND cluster.tenant_id = %s
                  AND (%s IS NULL OR cluster.team_id = %s)
                """,
                (operation_id, tenant_id, team_id, team_id),
            ).fetchone()

    def get_cluster(
        self,
        cluster_id: UUID,
        tenant_id: UUID,
        team_id: UUID | None = None,
    ) -> dict[str, Any] | None:
        with self._connect() as connection:
            return connection.execute(
                """
                SELECT id AS "instanceId", id, identifier AS name,
                       identifier AS "clusterIdentifier",
                       database_name AS "databaseName", engine_version AS "engineVersion",
                       node_size AS "nodeSize", availability_mode AS "availabilityMode",
                       status, namespace,
                       credentials_retrieved AS "credentialsRetrieved",
                       provisioner_type AS "provisionerType",
                       service_name AS "serviceName",
                       service_name || '.' || namespace || '.svc.cluster.local' AS host,
                       CASE WHEN provisioner_type = 'cloudnativepg'
                            THEN stateful_set_name || '-ro.' || namespace || '.svc.cluster.local'
                            ELSE NULL END AS "readHost",
                       credentials_retrieved AS "credentialsRetrieved",
                       5432 AS port, created_at AS "createdAt"
                FROM provisioned_clusters
                WHERE id = %s AND tenant_id = %s
                  AND (%s IS NULL OR team_id = %s)
                """,
                (cluster_id, tenant_id, team_id, team_id),
            ).fetchone()

    def list_clusters(
        self, tenant_id: UUID, team_id: UUID | None = None
    ) -> list[dict[str, Any]]:
        with self._connect() as connection:
            return connection.execute(
                """
                SELECT id AS "instanceId", identifier AS name,
                       database_name AS "initialDatabaseName",
                       engine_version AS "engineVersion", node_size AS size,
                       availability_mode AS "availabilityMode",
                       status, service_name AS "serviceName", created_at AS "createdAt"
                FROM provisioned_clusters
                WHERE tenant_id = %s
                ORDER BY created_at
                """,
                (tenant_id,),
            ).fetchall()

    def get_cluster_job(self, cluster_id: UUID, tenant_id: UUID) -> dict[str, Any] | None:
        with self._connect() as connection:
            return connection.execute(
                """
                SELECT operation.id AS operation_id, cluster.id AS cluster_id,
                       cluster.identifier, cluster.database_name, cluster.engine_version,
                       cluster.node_size, cluster.availability_mode, cluster.namespace,
                       cluster.stateful_set_name,
                       cluster.service_name, cluster.secret_name,
                       cluster.provisioner_type, operation.created_at
                FROM provisioned_clusters AS cluster
                JOIN provisioning_operations AS operation ON operation.cluster_id = cluster.id
                WHERE cluster.id = %s AND cluster.tenant_id = %s
                """,
                (cluster_id, tenant_id),
            ).fetchone()

    def mark_credentials_retrieved(self, cluster_id: UUID, tenant_id: UUID) -> bool:
        with self._connect() as connection:
            row = connection.execute(
                """
                UPDATE provisioned_clusters
                SET credentials_retrieved = TRUE
                WHERE id = %s AND tenant_id = %s
                    AND status = 'AVAILABLE' AND credentials_retrieved = FALSE
                RETURNING id
                """,
                (cluster_id, tenant_id),
            ).fetchone()
        return row is not None

    def create_database(
        self, database_id: UUID, tenant_id: UUID, cluster_id: UUID, name: str
    ) -> None:
        try:
            with self._connect() as connection:
                cursor = connection.execute(
                    """
                    INSERT INTO provisioned_databases (id, tenant_id, cluster_id, name, status)
                    SELECT %s, %s, id, %s, 'PROVISIONING'
                    FROM provisioned_clusters
                    WHERE id = %s AND tenant_id = %s AND status = 'AVAILABLE'
                    """,
                    (database_id, tenant_id, name, cluster_id, tenant_id),
                )
                if cursor.rowcount != 1:
                    raise LookupError("Instance not found or not available.")
        except psycopg.errors.UniqueViolation as exc:
            raise DatabaseAlreadyExistsError(name) from exc

    def finish_database_creation(self, database_id: UUID, status: str) -> None:
        with self._connect() as connection:
            connection.execute(
                "UPDATE provisioned_databases SET status = %s WHERE id = %s",
                (status, database_id),
            )

    def list_databases(self, cluster_id: UUID, tenant_id: UUID) -> list[dict[str, Any]]:
        with self._connect() as connection:
            return connection.execute(
                """
                SELECT db.id AS "databaseId", db.name, db.status,
                       db.created_at AS "createdAt"
                FROM provisioned_databases AS db
                JOIN provisioned_clusters AS cluster ON cluster.id = db.cluster_id
                WHERE db.cluster_id = %s AND db.tenant_id = %s
                    AND cluster.tenant_id = %s
                ORDER BY db.created_at
                """,
                (cluster_id, tenant_id, tenant_id),
            ).fetchall()

    def get_autoscaling_jobs(self) -> list[dict[str, Any]]:
        with self._connect() as connection:
            return connection.execute(
                """
                SELECT id AS cluster_id, tenant_id, identifier, namespace,
                       stateful_set_name, node_size, availability_mode
                FROM provisioned_clusters
                WHERE status = 'AVAILABLE' AND provisioner_type = 'cloudnativepg'
                  AND availability_mode = 'HA'
                ORDER BY created_at
                """
            ).fetchall()

    def record_autoscaling_sample(
        self,
        cluster_id: UUID,
        cpu_percent: float,
        current_instances: int,
        minimum_instances: int,
        maximum_instances: int,
        high_threshold: float,
        low_threshold: float,
        high_samples_required: int,
        low_samples_required: int,
        cooldown_seconds: int,
    ) -> int | None:
        with self._connect() as connection:
            with connection.transaction():
                connection.execute(
                    """
                    INSERT INTO instance_autoscaling_state (cluster_id)
                    VALUES (%s) ON CONFLICT (cluster_id) DO NOTHING
                    """,
                    (cluster_id,),
                )
                state = connection.execute(
                    """
                    SELECT high_samples, low_samples, last_scaled_at,
                           last_scaled_at IS NULL OR
                             last_scaled_at <= CURRENT_TIMESTAMP - (%s * INTERVAL '1 second')
                             AS cooldown_complete
                    FROM instance_autoscaling_state
                    WHERE cluster_id = %s
                    FOR UPDATE
                    """,
                    (cooldown_seconds, cluster_id),
                ).fetchone()
                high_count = state["high_samples"] + 1 if cpu_percent >= high_threshold else 0
                low_count = state["low_samples"] + 1 if cpu_percent <= low_threshold else 0
                desired_instances = None
                if state["cooldown_complete"]:
                    if high_count >= high_samples_required and current_instances < maximum_instances:
                        desired_instances = current_instances + 1
                    elif low_count >= low_samples_required and current_instances > minimum_instances:
                        desired_instances = current_instances - 1
                connection.execute(
                    """
                    UPDATE instance_autoscaling_state
                    SET high_samples = %s, low_samples = %s
                    WHERE cluster_id = %s
                    """,
                    (high_count, low_count, cluster_id),
                )
        return desired_instances

    def mark_autoscaling_action(self, cluster_id: UUID) -> None:
        with self._connect() as connection:
            connection.execute(
                """
                INSERT INTO instance_autoscaling_state
                    (cluster_id, high_samples, low_samples, last_scaled_at)
                VALUES (%s, 0, 0, CURRENT_TIMESTAMP)
                ON CONFLICT (cluster_id) DO UPDATE SET
                    high_samples = 0,
                    low_samples = 0,
                    last_scaled_at = CURRENT_TIMESTAMP
                """,
                (cluster_id,),
            )
