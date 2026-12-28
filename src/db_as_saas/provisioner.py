import base64
import gzip
import hashlib
import importlib.resources
import logging
import os
import re
import secrets
import time
from typing import Any

import yaml
from kubernetes import client, config
from kubernetes.client.exceptions import ApiException
from kubernetes.config.config_exception import ConfigException
from kubernetes.stream import stream
from kubernetes.utils import create_from_yaml
from kubernetes.utils.quantity import parse_quantity
from urllib3.exceptions import HTTPError

from db_as_saas.settings import Settings

LOGGER = logging.getLogger(__name__)
LEGACY_TENANT_ID = "00000000-0000-4000-8000-000000000001"
CNPG_GROUP = "postgresql.cnpg.io"
CNPG_VERSION = "v1"
CNPG_PLURAL = "clusters"
CNPG_OPERATOR_VERSION = "1.31.0"
CNPG_OPERATOR_IMAGE = f"ghcr.io/cloudnative-pg/cloudnative-pg:{CNPG_OPERATOR_VERSION}"
CNPG_MANIFEST_SHA256 = "8c21ba315125dc9b32f7c7e91dd25afd417b13865d5d4b1fd924b3387a404520"

COMPUTE_PROFILES = {
    "small": {
        "requests": {"cpu": "250m", "memory": "256Mi"},
        "limits": {"cpu": "500m", "memory": "512Mi"},
    },
    "medium": {
        "requests": {"cpu": "500m", "memory": "512Mi"},
        "limits": {"cpu": "1", "memory": "1Gi"},
    },
    "large": {
        "requests": {"cpu": "1", "memory": "1Gi"},
        "limits": {"cpu": "2", "memory": "2Gi"},
    },
}


class KubernetesUnavailableError(Exception):
    pass


class InsufficientKubernetesCapacityError(Exception):
    def __init__(
        self, availability_mode: str, required_nodes: int, eligible_nodes: int
    ) -> None:
        self.availability_mode = availability_mode
        self.required_nodes = required_nodes
        self.eligible_nodes = eligible_nodes
        super().__init__(
            f"{availability_mode} mode requires at least {required_nodes} "
            f"Ready, schedulable, untainted Kubernetes nodes; "
            f"found {eligible_nodes}."
        )


class CredentialsSecretError(Exception):
    pass


class DatabaseAlreadyExistsError(Exception):
    pass


class DatabaseProvisioningError(Exception):
    pass


class KubernetesOperatorVersionConflict(Exception):
    pass


class KubernetesProvisioner:
    def __init__(self, settings: Settings):
        self.settings = settings
        self._configured = False
        self.core: Any = None
        self.apps: Any = None
        self.custom: Any = None
        self.version: Any = None
        self.api_extensions: Any = None

    def supports_version(self, version: str) -> bool:
        return version in self.settings.postgres_supported_versions

    def check_connection(self) -> str:
        try:
            self._ensure_config()
            return self.version.get_code().git_version
        except (ApiException, ConfigException, HTTPError, OSError) as exc:
            raise KubernetesUnavailableError from exc

    def check_capacity(self, availability_mode: str) -> None:
        if availability_mode not in {"HA", "SINGLE"}:
            raise ValueError(f"Unsupported availability mode: {availability_mode}")
        required_nodes = 3 if availability_mode == "HA" else 1
        try:
            self._ensure_config()
            nodes = self.core.list_node().items
        except (ApiException, ConfigException, HTTPError, OSError) as exc:
            raise KubernetesUnavailableError from exc

        eligible_nodes = 0
        for node in nodes:
            if node.spec and node.spec.unschedulable:
                continue
            ready = any(
                condition.type == "Ready" and condition.status == "True"
                for condition in ((node.status.conditions or []) if node.status else [])
            )
            blocked_by_taint = any(
                taint.effect in {"NoSchedule", "NoExecute"}
                for taint in ((node.spec.taints or []) if node.spec else [])
            )
            if ready and not blocked_by_taint:
                eligible_nodes += 1

        if eligible_nodes < required_nodes:
            raise InsufficientKubernetesCapacityError(
                availability_mode, required_nodes, eligible_nodes
            )

    def install_cloudnativepg(
        self, operation_id: str | None = None
    ) -> dict[str, Any]:
        self._ensure_config()
        current_status = self.cloudnativepg_status()
        deployment = self._read_cnpg_deployment()
        if deployment is not None:
            images = {
                container.image
                for container in deployment.spec.template.spec.containers
            }
            if CNPG_OPERATOR_IMAGE not in images:
                raise KubernetesOperatorVersionConflict(
                    "A different CloudNativePG operator version is already present. "
                    "Upgrade it through a separately planned platform upgrade."
                )
            if current_status["status"] == "READY":
                LOGGER.info(
                    "cloudnativepg_install_skipped operation_id=%s version=%s status=READY",
                    operation_id or "-",
                    CNPG_OPERATOR_VERSION,
                )
                return current_status

        manifest_path = importlib.resources.files("db_as_saas").joinpath(
            "manifests", f"cnpg-{CNPG_OPERATOR_VERSION}.yaml.gz"
        )
        compressed_manifest = manifest_path.read_bytes()
        manifest = gzip.decompress(compressed_manifest)
        if hashlib.sha256(manifest).hexdigest() != CNPG_MANIFEST_SHA256:
            raise RuntimeError(
                "The bundled CloudNativePG manifest failed its integrity check."
            )
        documents = [document for document in yaml.safe_load_all(manifest) if document]
        LOGGER.info(
            "cloudnativepg_manifest_apply_started operation_id=%s version=%s resource_count=%s",
            operation_id or "-",
            CNPG_OPERATOR_VERSION,
            len(documents),
        )
        try:
            create_from_yaml(
                self.core.api_client,
                yaml_objects=documents,
                apply=True,
                namespace=None,
            )
        except Exception as exc:
            LOGGER.exception(
                "cloudnativepg_manifest_apply_failed operation_id=%s version=%s",
                operation_id or "-",
                CNPG_OPERATOR_VERSION,
            )
            raise KubernetesUnavailableError(
                "CloudNativePG installation could not be applied. "
                "Check cluster-wide Kubernetes permissions and API-server access."
            ) from exc
        result = self.cloudnativepg_status()
        LOGGER.info(
            "cloudnativepg_manifest_apply_complete operation_id=%s version=%s status=%s crd_ready=%s ready_replicas=%s",
            operation_id or "-",
            CNPG_OPERATOR_VERSION,
            result["status"],
            result["crdReady"],
            result["readyReplicas"],
        )
        return result

    def cloudnativepg_status(self) -> dict[str, Any]:
        self._ensure_config()
        crd_ready = False
        try:
            crd = self.api_extensions.read_custom_resource_definition(
                f"{CNPG_PLURAL}.postgresql.cnpg.io"
            )
            crd_ready = any(
                condition.type == "Established" and condition.status == "True"
                for condition in (crd.status.conditions or [])
            )
        except ApiException as exc:
            if exc.status != 404:
                raise KubernetesUnavailableError from exc

        deployment = self._read_cnpg_deployment()
        if deployment is None:
            state = "INSTALLING" if crd_ready else "NOT_INSTALLED"
            ready_replicas = 0
            installed_image = None
        else:
            ready_replicas = (
                deployment.status.available_replicas or 0
                if deployment.status
                else 0
            )
            containers = (
                deployment.spec.template.spec.containers
                if deployment.spec
                and deployment.spec.template
                and deployment.spec.template.spec
                else []
            )
            images = [container.image for container in containers]
            installed_image = images[0] if images else None
            deployment_conditions = (
                getattr(deployment.status, "conditions", None)
                if deployment.status
                else []
            ) or []
            if CNPG_OPERATOR_IMAGE not in images:
                state = "VERSION_CONFLICT"
            elif any(
                condition.type == "Progressing"
                and condition.status == "False"
                and condition.reason == "ProgressDeadlineExceeded"
                for condition in deployment_conditions
            ):
                state = "FAILED"
            else:
                state = (
                    "READY"
                    if crd_ready and ready_replicas > 0
                    else "INSTALLING"
                )
        return {
            "name": "cloudnative-pg",
            "version": CNPG_OPERATOR_VERSION,
            "status": state,
            "crdReady": crd_ready,
            "readyReplicas": ready_replicas,
            "installedImage": installed_image,
        }

    def _read_cnpg_deployment(self) -> Any | None:
        try:
            return self.apps.read_namespaced_deployment(
                "cnpg-controller-manager", "cnpg-system"
            )
        except ApiException as exc:
            if exc.status == 404:
                return None
            raise KubernetesUnavailableError from exc

    def ensure_cloudnativepg_ready(self, operation_id: str | None = None) -> None:
        current_status = self.cloudnativepg_status()
        if current_status["status"] == "READY":
            LOGGER.info(
                "cloudnativepg_ready operation_id=%s version=%s action=reuse",
                operation_id or "-",
                current_status["version"],
            )
            return

        LOGGER.info(
            "cloudnativepg_install_required operation_id=%s version=%s status=%s crd_ready=%s ready_replicas=%s",
            operation_id or "-",
            current_status["version"],
            current_status["status"],
            current_status["crdReady"],
            current_status["readyReplicas"],
        )
        self.install_cloudnativepg(operation_id)
        readiness_started_at = time.monotonic()
        deadline = readiness_started_at + self.settings.provisioning_timeout_seconds
        last_status = None
        last_progress_log_at = readiness_started_at
        while True:
            current_status = self.cloudnativepg_status()
            now = time.monotonic()
            if current_status["status"] != last_status:
                LOGGER.info(
                    "cloudnativepg_readiness_status operation_id=%s status=%s crd_ready=%s ready_replicas=%s",
                    operation_id or "-",
                    current_status["status"],
                    current_status["crdReady"],
                    current_status["readyReplicas"],
                )
                last_status = current_status["status"]
            if current_status["status"] == "READY":
                return
            if current_status["status"] == "FAILED":
                raise KubernetesUnavailableError(
                    "The CloudNativePG operator Deployment failed to become ready."
                )
            if current_status["status"] == "VERSION_CONFLICT":
                raise KubernetesOperatorVersionConflict(
                    "A different CloudNativePG operator version is already present."
                )

            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise KubernetesUnavailableError(
                    "Timed out waiting for the CloudNativePG operator and Cluster CRD."
                )
            if now - last_progress_log_at >= 30:
                LOGGER.info(
                    "cloudnativepg_readiness_pending operation_id=%s elapsed_seconds=%.1f crd_ready=%s ready_replicas=%s",
                    operation_id or "-",
                    now - readiness_started_at,
                    current_status["crdReady"],
                    current_status["readyReplicas"],
                )
                last_progress_log_at = now
            time.sleep(min(self.settings.worker_interval_seconds, remaining))

    def provision(self, job: dict[str, Any]) -> None:
        self._ensure_config()
        operation_id = str(job.get("operation_id") or "-")
        LOGGER.info(
            "kubernetes_provisioning_started operation_id=%s cluster_id=%s tenant_id=%s namespace=%s provisioner=%s availability_mode=%s",
            operation_id,
            job["cluster_id"],
            job["tenant_id"],
            job["namespace"],
            job.get("provisioner_type", "legacy"),
            job.get("availability_mode", "HA"),
        )
        if job.get("provisioner_type") == "cloudnativepg":
            self.ensure_cloudnativepg_ready(operation_id)
        self._ensure_tenant_namespace(job)
        self._ensure_credentials_secret(job)
        if job.get("provisioner_type") == "cloudnativepg":
            self._create_cloudnativepg_cluster(job)
        else:
            self._create_or_replace_service(job)
            self._create_or_replace_stateful_set(job)
        LOGGER.info(
            "kubernetes_resources_submitted operation_id=%s cluster_id=%s cluster_name=%s namespace=%s",
            operation_id,
            job["cluster_id"],
            job["stateful_set_name"],
            job["namespace"],
        )

    def _ensure_tenant_namespace(self, job: dict[str, Any]) -> None:
        namespace = job["namespace"]
        try:
            existing_namespace = self.core.read_namespace(namespace)
        except ApiException as exc:
            if exc.status != 404:
                raise
            self.core.create_namespace(
                client.V1Namespace(
                    metadata=client.V1ObjectMeta(
                        name=namespace,
                        labels={
                            "app.kubernetes.io/managed-by": "db-as-saas",
                            "db-as-saas.io/tenant-id": str(job["tenant_id"]),
                        },
                    )
                )
            )
            LOGGER.info(
                "tenant_namespace_created operation_id=%s tenant_id=%s namespace=%s",
                job.get("operation_id", "-"),
                job["tenant_id"],
                namespace,
            )
            return

        namespace_tenant_id = (
            existing_namespace.metadata.labels or {}
        ).get("db-as-saas.io/tenant-id")
        if namespace_tenant_id != str(job["tenant_id"]) and not (
            namespace_tenant_id is None
            and str(job["tenant_id"]) == LEGACY_TENANT_ID
        ):
            raise KubernetesUnavailableError(
                f"Namespace {namespace} is owned by a different tenant."
            )

    def _ensure_credentials_secret(self, job: dict[str, Any]) -> None:
        try:
            self.core.read_namespaced_secret(job["secret_name"], job["namespace"])
        except ApiException as exc:
            if exc.status != 404:
                raise
        else:
            return

        is_cnpg = job.get("provisioner_type") == "cloudnativepg"
        self.core.create_namespaced_secret(
            job["namespace"],
            client.V1Secret(
                metadata=client.V1ObjectMeta(
                    name=job["secret_name"],
                    namespace=job["namespace"],
                    labels=self._labels(job),
                ),
                string_data={
                    "username": "appuser" if is_cnpg else "postgres",
                    "password": secrets.token_urlsafe(32),
                },
                type="Opaque",
            ),
        )
        LOGGER.info(
            "database_credentials_secret_created operation_id=%s cluster_id=%s namespace=%s secret_name=%s",
            job.get("operation_id", "-"),
            job["cluster_id"],
            job["namespace"],
            job["secret_name"],
        )

    def _create_cloudnativepg_cluster(self, job: dict[str, Any]) -> None:
        name = job["stateful_set_name"]
        namespace = job["namespace"]
        profile = COMPUTE_PROFILES[job["node_size"]]
        availability_mode = job.get("availability_mode", "HA")
        if availability_mode not in {"HA", "SINGLE"}:
            raise ValueError(f"Unsupported availability mode: {availability_mode}")
        is_ha = availability_mode == "HA"
        desired_instances = self.settings.autoscaling_min_instances if is_ha else 1
        cluster_spec = {
            "instances": desired_instances,
            "imageName": self.settings.postgres_image(job["engine_version"]),
            "enableSuperuserAccess": False,
            "bootstrap": {
                "initdb": {
                    "database": job["database_name"],
                    "owner": "appuser",
                    "secret": {"name": job["secret_name"]},
                }
            },
            "resources": {
                "requests": profile["requests"],
                "limits": profile["limits"],
            },
            "storage": {"size": self.settings.postgres_storage_size},
        }
        if is_ha:
            cluster_spec["postgresql"] = {
                "synchronous": {"method": "any", "number": 1},
            }
            cluster_spec["affinity"] = {
                "enablePodAntiAffinity": True,
                "podAntiAffinityType": "required",
            }
        else:
            cluster_spec["affinity"] = {"enablePodAntiAffinity": False}
        cluster = {
            "apiVersion": f"{CNPG_GROUP}/{CNPG_VERSION}",
            "kind": "Cluster",
            "metadata": {
                "name": name,
                "namespace": namespace,
                "labels": self._labels(job),
            },
            "spec": cluster_spec,
        }
        try:
            existing_cluster = self.custom.get_namespaced_custom_object(
                CNPG_GROUP, CNPG_VERSION, namespace, CNPG_PLURAL, name
            )
        except ApiException as exc:
            if exc.status != 404:
                raise
            self.custom.create_namespaced_custom_object(
                CNPG_GROUP,
                CNPG_VERSION,
                namespace,
                CNPG_PLURAL,
                cluster,
            )
            LOGGER.info(
                "cloudnativepg_cluster_created operation_id=%s cluster_id=%s cluster_name=%s namespace=%s engine_version=%s instances=%s availability_mode=%s",
                job.get("operation_id", "-"),
                job["cluster_id"],
                name,
                namespace,
                job["engine_version"],
                desired_instances,
                availability_mode,
            )
        else:
            existing_spec = existing_cluster.get("spec") or {}
            mode_changes = {
                "instances": desired_instances,
                "affinity": cluster_spec["affinity"],
            }
            if is_ha:
                mode_changes["postgresql"] = cluster_spec["postgresql"]
            else:
                mode_changes["postgresql"] = {"synchronous": None}
            if (
                existing_spec.get("instances") != desired_instances
                or (existing_spec.get("affinity") or {}).get("enablePodAntiAffinity")
                != cluster_spec["affinity"]["enablePodAntiAffinity"]
                or (
                    is_ha
                    and (existing_spec.get("postgresql") or {}).get("synchronous")
                    != cluster_spec["postgresql"]["synchronous"]
                )
                or (
                    not is_ha
                    and (existing_spec.get("postgresql") or {}).get("synchronous")
                    is not None
                )
            ):
                self.custom.patch_namespaced_custom_object(
                    CNPG_GROUP,
                    CNPG_VERSION,
                    namespace,
                    CNPG_PLURAL,
                    name,
                    {"spec": mode_changes},
                )
                LOGGER.info(
                    "cloudnativepg_cluster_mode_updated operation_id=%s cluster_id=%s cluster_name=%s namespace=%s availability_mode=%s instances=%s",
                    job.get("operation_id", "-"),
                    job["cluster_id"],
                    name,
                    namespace,
                    availability_mode,
                    desired_instances,
                )
            LOGGER.info(
                "cloudnativepg_cluster_already_exists operation_id=%s cluster_id=%s cluster_name=%s namespace=%s",
                job.get("operation_id", "-"),
                job["cluster_id"],
                name,
                namespace,
            )

    def create_database(self, job: dict[str, Any], database_name: str) -> None:
        if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,62}", database_name):
            raise DatabaseProvisioningError("Invalid database name.")
        is_cnpg = job.get("provisioner_type") == "cloudnativepg"
        pod_name = f'{job["stateful_set_name"]}-0'
        owner = "postgres"
        if is_cnpg:
            cluster = self.custom.get_namespaced_custom_object(
                CNPG_GROUP,
                CNPG_VERSION,
                job["namespace"],
                CNPG_PLURAL,
                job["stateful_set_name"],
            )
            pod_name = (cluster.get("status") or {}).get("currentPrimary") or ""
            if not pod_name:
                raise DatabaseProvisioningError(
                    "CloudNativePG has not elected a primary instance."
                )
            owner = "appuser"
        command = [
            "psql",
            "-U",
            "postgres",
            "-d",
            "postgres",
            "-v",
            "ON_ERROR_STOP=1",
            "-c",
            f'CREATE DATABASE "{database_name}" OWNER "{owner}"',
        ]
        try:
            output = stream(
                self.core.connect_get_namespaced_pod_exec,
                pod_name,
                job["namespace"],
                command=command,
                stderr=True,
                stdin=False,
                stdout=True,
                tty=False,
                _request_timeout=30,
            )
        except (ApiException, ConfigException, HTTPError, OSError) as exc:
            raise DatabaseProvisioningError(
                "Kubernetes could not execute the database creation command."
            ) from exc
        if "already exists" in output.lower():
            raise DatabaseAlreadyExistsError(database_name)
        if "ERROR:" in output or "CREATE DATABASE" not in output:
            raise DatabaseProvisioningError(
                "PostgreSQL did not confirm database creation."
            )

    def is_ready(self, job: dict[str, Any]) -> bool:
        self._ensure_config()
        if job.get("provisioner_type") == "cloudnativepg":
            cluster = self.custom.get_namespaced_custom_object(
                CNPG_GROUP,
                CNPG_VERSION,
                job["namespace"],
                CNPG_PLURAL,
                job["stateful_set_name"],
            )
            status = cluster.get("status") or {}
            minimum_ready_instances = (
                1 if job.get("availability_mode", "HA") == "SINGLE"
                else self.settings.autoscaling_min_instances
            )
            return (
                status.get("readyInstances", 0)
                >= minimum_ready_instances
            )
        stateful_set = self.apps.read_namespaced_stateful_set(
            job["stateful_set_name"], job["namespace"]
        )
        return bool(
            stateful_set.status
            and stateful_set.status.ready_replicas
            and stateful_set.status.ready_replicas >= 1
        )

    def read_credentials(self, job: dict[str, Any]) -> dict[str, str]:
        try:
            self._ensure_config()
            secret = self.core.read_namespaced_secret(
                job["secret_name"], job["namespace"]
            )
        except ApiException as exc:
            if exc.status == 404:
                raise CredentialsSecretError(
                    "The cluster credentials Secret was not found."
                ) from exc
            raise KubernetesUnavailableError from exc
        except (ConfigException, HTTPError, OSError) as exc:
            raise KubernetesUnavailableError from exc

        if not secret.data or not secret.data.get("username") or not secret.data.get("password"):
            raise CredentialsSecretError("The cluster credentials Secret is incomplete.")
        return {
            "username": base64.b64decode(secret.data["username"]).decode("utf-8"),
            "password": base64.b64decode(secret.data["password"]).decode("utf-8"),
        }

    def read_replica_cpu_percent(self, job: dict[str, Any]) -> tuple[float, int] | None:
        self._ensure_config()
        cluster = self.custom.get_namespaced_custom_object(
            CNPG_GROUP,
            CNPG_VERSION,
            job["namespace"],
            CNPG_PLURAL,
            job["stateful_set_name"],
        )
        cluster_status = cluster.get("status") or {}
        current_primary = cluster_status.get("currentPrimary")
        expected_instances = (cluster.get("spec") or {}).get("instances", 0)
        ready_instances = cluster_status.get("readyInstances", 0)
        if (
            not current_primary
            or expected_instances < self.settings.autoscaling_min_instances
            or ready_instances != expected_instances
        ):
            return None

        pods = self.core.list_namespaced_pod(
            job["namespace"],
            label_selector=f'cnpg.io/cluster={job["stateful_set_name"]}',
        ).items
        replica_pods = {
            pod.metadata.name: pod
            for pod in pods
            if pod.metadata.name != current_primary
            and pod.status
            and pod.status.phase == "Running"
            and pod.status.container_statuses
            and all(
                container.ready
                for container in pod.status.container_statuses
            )
        }
        if not replica_pods:
            return None

        metrics = self.custom.list_namespaced_custom_object(
            "metrics.k8s.io",
            "v1beta1",
            job["namespace"],
            "pods",
            label_selector=f'cnpg.io/cluster={job["stateful_set_name"]}',
        )
        utilization = []
        for item in metrics.get("items", []):
            pod_name = (item.get("metadata") or {}).get("name")
            pod = replica_pods.get(pod_name)
            if pod is None:
                continue
            container_specs = {
                container.name: container
                for container in (pod.spec.containers or [])
            }
            requested_cpu = 0.0
            used_cpu = 0.0
            for container_metric in item.get("containers", []):
                container_spec = container_specs.get(container_metric.get("name"))
                if container_spec is None:
                    continue
                cpu = (
                    (container_spec.resources.requests or {}).get("cpu")
                    if container_spec.resources
                    else None
                )
                if not cpu:
                    continue
                requested_cpu += float(parse_quantity(cpu))
                used_cpu += float(
                    parse_quantity(container_metric.get("usage", {}).get("cpu", "0"))
                )
            if requested_cpu > 0:
                utilization.append(used_cpu / requested_cpu * 100)
        if not utilization:
            return None
        return sum(utilization) / len(utilization), expected_instances

    def scale_cluster(self, job: dict[str, Any], instance_count: int) -> None:
        self._ensure_config()
        self.custom.patch_namespaced_custom_object(
            CNPG_GROUP,
            CNPG_VERSION,
            job["namespace"],
            CNPG_PLURAL,
            job["stateful_set_name"],
            {"spec": {"instances": instance_count}},
        )

    def _ensure_config(self) -> None:
        if self._configured:
            return
        if os.getenv("KUBERNETES_SERVICE_HOST"):
            config.load_incluster_config()
        else:
            config.load_kube_config()
        self.core = client.CoreV1Api()
        self.apps = client.AppsV1Api()
        self.custom = client.CustomObjectsApi()
        self.version = client.VersionApi()
        self.api_extensions = client.ApiextensionsV1Api()
        self._configured = True

    def _create_or_replace_service(self, job: dict[str, Any]) -> None:
        service_name = job["service_name"]
        namespace = job["namespace"]
        service = client.V1Service(
            metadata=client.V1ObjectMeta(
                name=service_name,
                namespace=namespace,
                labels={
                    **self._labels(job),
                    "app.kubernetes.io/name": "postgres",
                },
            ),
            spec=client.V1ServiceSpec(
                cluster_ip="None",
                type="ClusterIP",
                selector={"app.kubernetes.io/instance": job["stateful_set_name"]},
                ports=[client.V1ServicePort(name="postgres", port=5432, target_port=5432)],
            ),
        )
        try:
            existing = self.core.read_namespaced_service(service_name, namespace)
        except ApiException as exc:
            if exc.status != 404:
                raise
            self.core.create_namespaced_service(namespace, service)
            return
        service.metadata.resource_version = existing.metadata.resource_version
        self.core.replace_namespaced_service(service_name, namespace, service)

    def _create_or_replace_stateful_set(self, job: dict[str, Any]) -> None:
        name = job["stateful_set_name"]
        namespace = job["namespace"]
        labels = self._labels(job)
        resource_labels = {
            **labels,
            "app.kubernetes.io/name": "postgres",
        }
        profile = COMPUTE_PROFILES[job["node_size"]]
        secret_name = job["secret_name"]
        container = client.V1Container(
            name="postgres",
            image=f"postgres:{job['engine_version']}-alpine",
            image_pull_policy="IfNotPresent",
            ports=[client.V1ContainerPort(name="postgres", container_port=5432)],
            env=[
                client.V1EnvVar(name="POSTGRES_DB", value=job["database_name"]),
                client.V1EnvVar(
                    name="POSTGRES_USER",
                    value_from=client.V1EnvVarSource(
                        secret_key_ref=client.V1SecretKeySelector(
                            name=secret_name, key="username"
                        )
                    ),
                ),
                client.V1EnvVar(
                    name="POSTGRES_PASSWORD",
                    value_from=client.V1EnvVarSource(
                        secret_key_ref=client.V1SecretKeySelector(
                            name=secret_name, key="password"
                        )
                    ),
                ),
            ],
            resources=client.V1ResourceRequirements(**profile),
            readiness_probe=client.V1Probe(
                _exec=client.V1ExecAction(
                    command=[
                        "sh",
                        "-c",
                        'PGPASSWORD="$POSTGRES_PASSWORD" psql -U "$POSTGRES_USER" '
                        '-d "$POSTGRES_DB" -tAc "SELECT 1" | grep -qx 1',
                    ]
                ),
                initial_delay_seconds=5,
                period_seconds=5,
                timeout_seconds=2,
                failure_threshold=30,
            ),
            volume_mounts=[
                client.V1VolumeMount(name="data", mount_path="/var/lib/postgresql/data")
            ],
        )
        stateful_set = client.V1StatefulSet(
            metadata=client.V1ObjectMeta(
                name=name, namespace=namespace, labels=resource_labels
            ),
            spec=client.V1StatefulSetSpec(
                service_name=job["service_name"],
                replicas=1,
                selector=client.V1LabelSelector(
                    match_labels={"app.kubernetes.io/instance": name}
                ),
                template=client.V1PodTemplateSpec(
                    metadata=client.V1ObjectMeta(
                        labels={
                            "app.kubernetes.io/instance": name,
                            "app.kubernetes.io/name": "postgres",
                        }
                    ),
                    spec=client.V1PodSpec(
                        termination_grace_period_seconds=30,
                        containers=[container],
                    ),
                ),
                volume_claim_templates=[
                    client.V1PersistentVolumeClaim(
                        metadata=client.V1ObjectMeta(name="data"),
                        spec=client.V1PersistentVolumeClaimSpec(
                            access_modes=["ReadWriteOnce"],
                            resources=client.V1VolumeResourceRequirements(
                                requests={"storage": self.settings.postgres_storage_size}
                            ),
                        ),
                    )
                ],
            ),
        )
        try:
            existing = self.apps.read_namespaced_stateful_set(name, namespace)
        except ApiException as exc:
            if exc.status != 404:
                raise
            self.apps.create_namespaced_stateful_set(namespace, stateful_set)
            return
        stateful_set.metadata.resource_version = existing.metadata.resource_version
        self.apps.replace_namespaced_stateful_set(name, namespace, stateful_set)

    @staticmethod
    def _labels(job: dict[str, Any]) -> dict[str, str]:
        return {
            "app.kubernetes.io/managed-by": "db-as-saas",
            "db-as-saas.io/cluster-id": str(job["cluster_id"]),
            "db-as-saas.io/tenant-id": str(job["tenant_id"]),
        }


def process_autoscaling_once(
    store: Any,
    provisioner: KubernetesProvisioner,
    settings: Settings,
) -> None:
    if not settings.autoscaling_enabled:
        return
    with store.autoscaler_lock() as is_leader:
        if not is_leader:
            return
        for job in store.get_autoscaling_jobs():
            try:
                sample = provisioner.read_replica_cpu_percent(job)
                if sample is None:
                    continue
                cpu_percent, current_instances = sample
                desired_instances = store.record_autoscaling_sample(
                    cluster_id=job["cluster_id"],
                    cpu_percent=cpu_percent,
                    current_instances=current_instances,
                    minimum_instances=settings.autoscaling_min_instances,
                    maximum_instances=settings.autoscaling_max_instances,
                    high_threshold=settings.autoscaling_high_cpu_percent,
                    low_threshold=settings.autoscaling_low_cpu_percent,
                    high_samples_required=settings.autoscaling_high_samples,
                    low_samples_required=settings.autoscaling_low_samples,
                    cooldown_seconds=settings.autoscaling_cooldown_seconds,
                )
                if desired_instances is None:
                    continue
                provisioner.scale_cluster(job, desired_instances)
                store.mark_autoscaling_action(job["cluster_id"])
                LOGGER.info(
                    "Scaled PostgreSQL cluster %s from %s to %s instances "
                    "after observing %.1f%% average read-replica CPU",
                    job["stateful_set_name"],
                    current_instances,
                    desired_instances,
                    cpu_percent,
                )
            except (ApiException, ConfigException, HTTPError, OSError):
                LOGGER.warning(
                    "Could not evaluate read-replica scaling for cluster %s",
                    job["stateful_set_name"],
                    exc_info=True,
                )


def process_next_operation(
    store: Any,
    provisioner: KubernetesProvisioner,
    settings: Settings,
) -> None:
    job = store.claim_next_operation()
    if job is None:
        return

    operation_id = job["operation_id"]
    cluster_id = job["cluster_id"]
    operation_started_at = time.monotonic()
    LOGGER.info(
        "provisioning_operation_started operation_id=%s cluster_id=%s tenant_id=%s name=%s engine_version=%s node_size=%s availability_mode=%s",
        operation_id,
        cluster_id,
        job["tenant_id"],
        job["identifier"],
        job["engine_version"],
        job["node_size"],
        job.get("availability_mode", "HA"),
    )
    try:
        provisioner.provision(job)
    except Exception:
        LOGGER.exception(
            "provisioning_operation_failed operation_id=%s cluster_id=%s stage=resource_creation",
            operation_id,
            cluster_id,
        )
        store.mark_failed(
            operation_id,
            cluster_id,
            "KUBERNETES_PROVISIONING_FAILED",
            "Kubernetes could not create the PostgreSQL resources. Check Kubernetes status and namespace permissions.",
        )
        return

    store.mark_provisioning(operation_id, cluster_id)
    readiness_started_at = time.monotonic()
    last_progress_log_at = readiness_started_at
    last_readiness_error_log_at: float | None = None
    LOGGER.info(
        "postgres_readiness_wait_started operation_id=%s cluster_id=%s timeout_seconds=%s",
        operation_id,
        cluster_id,
        settings.provisioning_timeout_seconds,
    )
    deadline = time.monotonic() + settings.provisioning_timeout_seconds
    while time.monotonic() < deadline:
        try:
            if provisioner.is_ready(job):
                store.mark_available(operation_id, cluster_id)
                LOGGER.info(
                    "provisioning_operation_succeeded operation_id=%s cluster_id=%s elapsed_seconds=%.1f",
                    operation_id,
                    cluster_id,
                    time.monotonic() - operation_started_at,
                )
                return
        except (ApiException, KubernetesUnavailableError, HTTPError, OSError):
            now = time.monotonic()
            if (
                last_readiness_error_log_at is None
                or now - last_readiness_error_log_at >= 30
            ):
                LOGGER.warning(
                    "postgres_readiness_check_failed operation_id=%s cluster_id=%s",
                    operation_id,
                    cluster_id,
                    exc_info=True,
                )
                last_readiness_error_log_at = now

        now = time.monotonic()
        if now - last_progress_log_at >= 30:
            LOGGER.info(
                "postgres_readiness_pending operation_id=%s cluster_id=%s elapsed_seconds=%.1f timeout_seconds=%s",
                operation_id,
                cluster_id,
                now - readiness_started_at,
                settings.provisioning_timeout_seconds,
            )
            last_progress_log_at = now
        time.sleep(settings.worker_interval_seconds)

    store.mark_failed(
        operation_id,
        cluster_id,
        "POSTGRES_READINESS_TIMEOUT",
        "PostgreSQL did not become ready before the provisioning timeout. Inspect pod events and persistent-volume status.",
    )
    LOGGER.error(
        "provisioning_operation_failed operation_id=%s cluster_id=%s stage=postgres_readiness elapsed_seconds=%.1f timeout_seconds=%s",
        operation_id,
        cluster_id,
        time.monotonic() - operation_started_at,
        settings.provisioning_timeout_seconds,
    )
