import logging
from contextlib import contextmanager
from contextlib import contextmanager
from types import SimpleNamespace
from unittest.mock import Mock
from uuid import UUID

import pytest
from kubernetes.client.exceptions import ApiException

from db_as_saas.provisioner import (
    CNPG_OPERATOR_IMAGE,
    CNPG_OPERATOR_VERSION,
    InsufficientKubernetesCapacityError,
    KubernetesOperatorVersionConflict,
    KubernetesProvisioner,
    process_autoscaling_once,
    process_next_operation,
)
from db_as_saas.settings import Settings


@pytest.mark.parametrize(
    ("availability_mode", "should_raise"),
    [("HA", True), ("SINGLE", False)],
)
def test_check_capacity_counts_only_ready_schedulable_untainted_nodes(
    availability_mode, should_raise
):
    settings = Settings(
        database_url="unused",
        kubernetes_namespace="db-as-saas",
        postgres_default_version="16",
        postgres_supported_versions=frozenset({"16", "17"}),
        postgres_storage_size="1Gi",
        worker_interval_seconds=0.01,
        provisioning_timeout_seconds=1,
    )
    provisioner = KubernetesProvisioner(settings)
    provisioner._configured = True
    provisioner.core = Mock()
    ready = SimpleNamespace(type="Ready", status="True")
    not_ready = SimpleNamespace(type="Ready", status="False")
    provisioner.core.list_node.return_value.items = [
        SimpleNamespace(
            spec=SimpleNamespace(unschedulable=False, taints=[]),
            status=SimpleNamespace(conditions=[ready]),
        ),
        SimpleNamespace(
            spec=SimpleNamespace(unschedulable=False, taints=[]),
            status=SimpleNamespace(conditions=[ready]),
        ),
        SimpleNamespace(
            spec=SimpleNamespace(unschedulable=True, taints=[]),
            status=SimpleNamespace(conditions=[ready]),
        ),
        SimpleNamespace(
            spec=SimpleNamespace(
                unschedulable=False,
                taints=[SimpleNamespace(effect="NoSchedule")],
            ),
            status=SimpleNamespace(conditions=[ready]),
        ),
        SimpleNamespace(
            spec=SimpleNamespace(unschedulable=False, taints=[]),
            status=SimpleNamespace(conditions=[not_ready]),
        ),
    ]

    if should_raise:
        with pytest.raises(InsufficientKubernetesCapacityError) as error:
            provisioner.check_capacity(availability_mode)
        assert error.value.required_nodes == 3
        assert error.value.eligible_nodes == 2
    else:
        provisioner.check_capacity(availability_mode)


def test_provision_creates_single_postgres_stateful_set_and_secret():
    settings = Settings(
        database_url="unused",
        kubernetes_namespace="db-as-saas",
        postgres_default_version="16",
        postgres_supported_versions=frozenset({"16", "17"}),
        postgres_storage_size="1Gi",
        worker_interval_seconds=0.01,
        provisioning_timeout_seconds=1,
        postgres_image_map={
            version: f"registry.invalid/postgres:{version}@sha256:{'a' * 64}"
            for version in ("16", "17")
        },
    )
    provisioner = KubernetesProvisioner(settings)
    provisioner._configured = True
    provisioner.core = Mock()
    provisioner.apps = Mock()
    provisioner.core.read_namespace.side_effect = ApiException(status=404)
    provisioner.core.read_namespaced_secret.side_effect = ApiException(status=404)
    provisioner.core.read_namespaced_service.side_effect = ApiException(status=404)
    provisioner.apps.read_namespaced_stateful_set.side_effect = ApiException(status=404)
    job = {
        "cluster_id": UUID("12345678-9abc-4def-8123-456789abcdef"),
        "tenant_id": UUID("abcdefab-1234-4def-8123-456789abcdef"),
        "namespace": "db-as-saas",
        "stateful_set_name": "pg-123456789abc",
        "service_name": "pg-123456789abc",
        "secret_name": "pg-123456789abc-credentials",
        "database_name": "app_db",
        "engine_version": "16",
        "node_size": "small",
    }

    provisioner.provision(job)

    namespace = provisioner.core.create_namespace.call_args.args[0]
    assert namespace.metadata.labels["db-as-saas.io/tenant-id"] == str(job["tenant_id"])

    secret = provisioner.core.create_namespaced_secret.call_args.args[1]
    assert secret.string_data["username"] == "postgres"
    assert len(secret.string_data["password"]) >= 40

    stateful_set = provisioner.apps.create_namespaced_stateful_set.call_args.args[1]
    container = stateful_set.spec.template.spec.containers[0]
    assert stateful_set.spec.replicas == 1
    assert stateful_set.spec.service_name == job["service_name"]
    assert container.image == "postgres:16-alpine"
    assert container.resources.requests == {"cpu": "250m", "memory": "256Mi"}
    assert stateful_set.spec.volume_claim_templates[0].spec.resources.requests == {
        "storage": "1Gi"
    }


def test_create_database_executes_quoted_database_name_in_instance_pod(monkeypatch):
    settings = Settings(
        database_url="unused",
        kubernetes_namespace="db-as-saas",
        postgres_default_version="16",
        postgres_supported_versions=frozenset({"16", "17"}),
        postgres_storage_size="1Gi",
        worker_interval_seconds=0.01,
        provisioning_timeout_seconds=1,
    )
    provisioner = KubernetesProvisioner(settings)
    provisioner.core = Mock()
    provisioner._configured = True
    job = {
        "stateful_set_name": "pg-123456789abc",
        "namespace": "tenant-123456789abc",
    }
    calls = []

    def fake_stream(_method, pod, namespace, **kwargs):
        calls.append((pod, namespace, kwargs["command"]))
        return "CREATE DATABASE"

    monkeypatch.setattr("db_as_saas.provisioner.stream", fake_stream)

    provisioner.create_database(job, "reporting")

    assert calls == [
        (
            "pg-123456789abc-0",
            "tenant-123456789abc",
            [
                "psql",
                "-U",
                "postgres",
                "-d",
                "postgres",
                "-v",
                "ON_ERROR_STOP=1",
                "-c",
                'CREATE DATABASE "reporting" OWNER "postgres"',
            ],
        )
    ]


@pytest.mark.parametrize(
    ("availability_mode", "expected_instances"),
    [("HA", 3), ("SINGLE", 1)],
)
def test_provision_creates_cloudnativepg_cluster(availability_mode, expected_instances):
    settings = Settings(
        database_url="unused",
        kubernetes_namespace="db-as-saas",
        postgres_default_version="16",
        postgres_supported_versions=frozenset({"16", "17"}),
        postgres_storage_size="1Gi",
        worker_interval_seconds=0.01,
        provisioning_timeout_seconds=1,
        postgres_image_map={
            "16": f"registry.invalid/postgres:16.5@sha256:{'b' * 64}"
        },
    )
    provisioner = KubernetesProvisioner(settings)
    provisioner._configured = True
    provisioner.core = Mock()
    provisioner.apps = Mock()
    provisioner.custom = Mock()
    provisioner.ensure_cloudnativepg_ready = Mock()
    provisioner.core.read_namespace.side_effect = ApiException(status=404)
    provisioner.core.read_namespaced_secret.side_effect = ApiException(status=404)
    provisioner.custom.get_namespaced_custom_object.side_effect = ApiException(status=404)
    job = {
        "cluster_id": UUID("12345678-9abc-4def-8123-456789abcdef"),
        "tenant_id": UUID("abcdefab-1234-4def-8123-456789abcdef"),
        "namespace": "tenant-abcdefab1234",
        "stateful_set_name": "pg-123456789abc",
        "service_name": "pg-123456789abc-rw",
        "secret_name": "pg-123456789abc-credentials",
        "database_name": "app_db",
        "engine_version": "16",
        "node_size": "small",
        "provisioner_type": "cloudnativepg",
        "availability_mode": availability_mode,
    }

    provisioner.provision(job)

    secret = provisioner.core.create_namespaced_secret.call_args.args[1]
    assert secret.string_data["username"] == "appuser"
    cluster = provisioner.custom.create_namespaced_custom_object.call_args.args[4]
    assert cluster["kind"] == "Cluster"
    assert cluster["spec"]["instances"] == expected_instances
    assert cluster["spec"]["imageName"] == settings.postgres_image_map["16"]
    if availability_mode == "HA":
        assert cluster["spec"]["postgresql"]["synchronous"] == {
            "method": "any",
            "number": 1,
        }
        assert cluster["spec"]["affinity"]["podAntiAffinityType"] == "required"
    else:
        assert "postgresql" not in cluster["spec"]
        assert cluster["spec"]["affinity"]["enablePodAntiAffinity"] is False
    assert cluster["spec"]["enableSuperuserAccess"] is False
    provisioner.ensure_cloudnativepg_ready.assert_called_once_with("-")
    provisioner.apps.create_namespaced_stateful_set.assert_not_called()
    provisioner.core.create_namespaced_service.assert_not_called()


def test_single_mode_retry_updates_existing_cloudnativepg_cluster():
    settings = Settings(
        database_url="unused",
        kubernetes_namespace="db-as-saas",
        postgres_default_version="16",
        postgres_supported_versions=frozenset({"16", "17"}),
        postgres_storage_size="1Gi",
        worker_interval_seconds=0.01,
        provisioning_timeout_seconds=1,
        postgres_image_map={
            "16": f"registry.invalid/postgres:16@sha256:{'b' * 64}"
        },
    )
    provisioner = KubernetesProvisioner(settings)
    provisioner._configured = True
    provisioner.core = Mock()
    provisioner.apps = Mock()
    provisioner.custom = Mock()
    provisioner.ensure_cloudnativepg_ready = Mock()
    provisioner.core.read_namespace.side_effect = ApiException(status=404)
    provisioner.core.read_namespaced_secret.side_effect = ApiException(status=404)
    provisioner.custom.get_namespaced_custom_object.return_value = {
        "spec": {
            "instances": 3,
            "affinity": {
                "enablePodAntiAffinity": True,
                "podAntiAffinityType": "required",
            },
            "postgresql": {
                "synchronous": {"method": "any", "number": 1},
            },
        }
    }
    job = {
        "cluster_id": UUID("12345678-9abc-4def-8123-456789abcdef"),
        "tenant_id": UUID("abcdefab-1234-4def-8123-456789abcdef"),
        "namespace": "tenant-abcdefab1234",
        "stateful_set_name": "pg-123456789abc",
        "service_name": "pg-123456789abc-rw",
        "secret_name": "pg-123456789abc-credentials",
        "database_name": "app_db",
        "engine_version": "16",
        "node_size": "small",
        "provisioner_type": "cloudnativepg",
        "availability_mode": "SINGLE",
    }

    provisioner.provision(job)

    patch = provisioner.custom.patch_namespaced_custom_object.call_args
    assert patch.args[5]["spec"]["instances"] == 1
    assert patch.args[5]["spec"]["affinity"]["enablePodAntiAffinity"] is False
    assert patch.args[5]["spec"]["postgresql"]["synchronous"] is None


def test_single_mode_is_ready_with_one_ready_instance():
    settings = Settings(
        database_url="unused",
        kubernetes_namespace="db-as-saas",
        postgres_default_version="16",
        postgres_supported_versions=frozenset({"16", "17"}),
        postgres_storage_size="1Gi",
        worker_interval_seconds=0.01,
        provisioning_timeout_seconds=1,
        postgres_image_map={
            "16": f"registry.invalid/postgres:16@sha256:{'b' * 64}"
        },
    )
    provisioner = KubernetesProvisioner(settings)
    provisioner._configured = True
    provisioner.custom = Mock()
    provisioner.custom.get_namespaced_custom_object.return_value = {
        "status": {"readyInstances": 1}
    }
    job = {
        "namespace": "tenant-abcdefab1234",
        "stateful_set_name": "pg-123456789abc",
        "provisioner_type": "cloudnativepg",
        "availability_mode": "SINGLE",
    }

    assert provisioner.is_ready(job)


def test_read_replica_cpu_metrics_and_scale_cluster():
    settings = Settings(
        database_url="unused",
        kubernetes_namespace="db-as-saas",
        postgres_default_version="16",
        postgres_supported_versions=frozenset({"16", "17"}),
        postgres_storage_size="1Gi",
        worker_interval_seconds=0.01,
        provisioning_timeout_seconds=1,
        postgres_image_map={
            "16": f"registry.invalid/postgres:16@sha256:{'c' * 64}"
        },
    )
    provisioner = KubernetesProvisioner(settings)
    provisioner._configured = True
    provisioner.custom = Mock()
    provisioner.core = Mock()
    provisioner.custom.get_namespaced_custom_object.return_value = {
        "spec": {"instances": 3},
        "status": {"readyInstances": 3, "currentPrimary": "pg-example-1"},
    }
    ready_container = SimpleNamespace(ready=True)
    provisioner.core.list_namespaced_pod.return_value.items = [
        SimpleNamespace(
            metadata=SimpleNamespace(name="pg-example-1"),
            status=SimpleNamespace(
                phase="Running", container_statuses=[ready_container]
            ),
        ),
        SimpleNamespace(
            metadata=SimpleNamespace(name="pg-example-2"),
            spec=SimpleNamespace(
                containers=[
                    SimpleNamespace(
                        name="postgres",
                        resources=SimpleNamespace(
                            requests={"cpu": "250m"}
                        ),
                    )
                ]
            ),
            status=SimpleNamespace(
                phase="Running", container_statuses=[ready_container]
            ),
        ),
    ]
    provisioner.custom.list_namespaced_custom_object.return_value = {
        "items": [
            {
                "metadata": {"name": "pg-example-2"},
                "containers": [
                    {"name": "postgres", "usage": {"cpu": "200m"}}
                ],
            }
        ]
    }
    job = {
        "namespace": "tenant-abcdefab1234",
        "stateful_set_name": "pg-example",
        "node_size": "small",
    }

    sample = provisioner.read_replica_cpu_percent(job)
    provisioner.scale_cluster(job, 4)

    assert sample == (pytest.approx(80), 3)
    provisioner.custom.patch_namespaced_custom_object.assert_called_once_with(
        "postgresql.cnpg.io",
        "v1",
        "tenant-abcdefab1234",
        "clusters",
        "pg-example",
        {"spec": {"instances": 4}},
    )


def test_autoscaling_adds_one_instance_after_store_requests_scale_up():
    settings = Settings(
        database_url="unused",
        kubernetes_namespace="db-as-saas",
        postgres_default_version="16",
        postgres_supported_versions=frozenset({"16", "17"}),
        postgres_storage_size="1Gi",
        worker_interval_seconds=0.01,
        provisioning_timeout_seconds=1,
    )
    cluster_id = UUID("12345678-9abc-4def-8123-456789abcdef")
    job = {"cluster_id": cluster_id, "stateful_set_name": "pg-example"}

    class FakeStore:
        def __init__(self):
            self.actions = []

        @contextmanager
        def autoscaler_lock(self):
            yield True

        def get_autoscaling_jobs(self):
            return [job]

        def record_autoscaling_sample(self, **_):
            return 4

        def mark_autoscaling_action(self, value):
            self.actions.append(value)

    store = FakeStore()
    provisioner = Mock()
    provisioner.read_replica_cpu_percent.return_value = (75, 3)

    process_autoscaling_once(store, provisioner, settings)

    provisioner.scale_cluster.assert_called_once_with(job, 4)
    assert store.actions == [cluster_id]


def test_install_cloudnativepg_applies_bundled_manifest(monkeypatch):
    settings = Settings(
        database_url="unused",
        kubernetes_namespace="db-as-saas",
        postgres_default_version="16",
        postgres_supported_versions=frozenset({"16", "17"}),
        postgres_storage_size="1Gi",
        worker_interval_seconds=0.01,
        provisioning_timeout_seconds=1,
    )
    provisioner = KubernetesProvisioner(settings)
    provisioner._configured = True
    provisioner.core = Mock()
    provisioner.apps = Mock()
    provisioner.api_extensions = Mock()
    provisioner.apps.read_namespaced_deployment.side_effect = [
        ApiException(status=404),
        ApiException(status=404),
        SimpleNamespace(
            spec=SimpleNamespace(
                template=SimpleNamespace(
                    spec=SimpleNamespace(
                        containers=[SimpleNamespace(image=CNPG_OPERATOR_IMAGE)]
                    )
                )
            ),
            status=None,
        ),
    ]
    provisioner.api_extensions.read_custom_resource_definition.side_effect = [
        ApiException(status=404),
        SimpleNamespace(
            status=SimpleNamespace(
                conditions=[SimpleNamespace(type="Established", status="True")]
            )
        ),
    ]
    applied = []

    def fake_apply(api_client, yaml_objects, apply, namespace):
        applied.append((api_client, yaml_objects, apply, namespace))

    monkeypatch.setattr("db_as_saas.provisioner.create_from_yaml", fake_apply)

    result = provisioner.install_cloudnativepg()

    assert result["status"] == "INSTALLING"
    assert result["crdReady"] is True
    assert result["installedImage"] == CNPG_OPERATOR_IMAGE
    assert len(applied[0][1]) == 35
    assert applied[0][2] is True
    assert applied[0][3] is None
    controller = next(
        resource
        for resource in applied[0][1]
        if resource.get("kind") == "Deployment"
    )
    assert controller["metadata"]["name"] == "cnpg-controller-manager"
    assert controller["spec"]["template"]["spec"]["containers"][0]["image"] == CNPG_OPERATOR_IMAGE


def test_ensure_cloudnativepg_installs_and_waits_until_ready(monkeypatch):
    settings = Settings(
        database_url="unused",
        kubernetes_namespace="db-as-saas",
        postgres_default_version="16",
        postgres_supported_versions=frozenset({"16", "17"}),
        postgres_storage_size="1Gi",
        worker_interval_seconds=0.01,
        provisioning_timeout_seconds=1,
    )
    provisioner = KubernetesProvisioner(settings)
    provisioner.cloudnativepg_status = Mock(
        side_effect=[
            {
                "status": "NOT_INSTALLED",
                "version": CNPG_OPERATOR_VERSION,
                "crdReady": False,
                "readyReplicas": 0,
            },
            {
                "status": "INSTALLING",
                "version": CNPG_OPERATOR_VERSION,
                "crdReady": True,
                "readyReplicas": 0,
            },
            {
                "status": "READY",
                "version": CNPG_OPERATOR_VERSION,
                "crdReady": True,
                "readyReplicas": 1,
            },
        ]
    )
    provisioner.install_cloudnativepg = Mock()
    monkeypatch.setattr("db_as_saas.provisioner.time.sleep", lambda _: None)

    provisioner.ensure_cloudnativepg_ready()

    provisioner.install_cloudnativepg.assert_called_once_with(None)
    assert provisioner.cloudnativepg_status.call_count == 3


def test_process_next_operation_logs_correlated_success(caplog):
    settings = Settings(
        database_url="unused",
        kubernetes_namespace="db-as-saas",
        postgres_default_version="16",
        postgres_supported_versions=frozenset({"16", "17"}),
        postgres_storage_size="1Gi",
        worker_interval_seconds=0.01,
        provisioning_timeout_seconds=1,
    )
    operation_id = UUID("d0a80123-4567-4890-8123-456789abcdef")
    cluster_id = UUID("c0a80123-4567-4890-8123-456789abcdef")
    job = {
        "operation_id": operation_id,
        "cluster_id": cluster_id,
        "tenant_id": UUID("12345678-9abc-4def-8123-456789abcdef"),
        "identifier": "production",
        "engine_version": "16",
        "node_size": "small",
    }
    store = Mock()
    store.claim_next_operation.return_value = job
    provisioner = Mock()
    provisioner.is_ready.return_value = True

    with caplog.at_level(logging.INFO, logger="db_as_saas.provisioner"):
        process_next_operation(store, provisioner, settings)

    messages = [record.getMessage() for record in caplog.records]
    assert any(
        "provisioning_operation_started" in message
        and str(operation_id) in message
        for message in messages
    )
    assert any(
        "provisioning_operation_succeeded" in message
        and str(operation_id) in message
        for message in messages
    )
    store.mark_available.assert_called_once_with(operation_id, cluster_id)


def test_ensure_cloudnativepg_does_not_reinstall_when_ready():
    settings = Settings(
        database_url="unused",
        kubernetes_namespace="db-as-saas",
        postgres_default_version="16",
        postgres_supported_versions=frozenset({"16", "17"}),
        postgres_storage_size="1Gi",
        worker_interval_seconds=0.01,
        provisioning_timeout_seconds=1,
    )
    provisioner = KubernetesProvisioner(settings)
    provisioner.cloudnativepg_status = Mock(
        return_value={
            "status": "READY",
            "version": CNPG_OPERATOR_VERSION,
            "crdReady": True,
            "readyReplicas": 1,
        }
    )
    provisioner.install_cloudnativepg = Mock()

    provisioner.ensure_cloudnativepg_ready()

    provisioner.install_cloudnativepg.assert_not_called()


def test_install_cloudnativepg_does_not_upgrade_existing_operator():
    settings = Settings(
        database_url="unused",
        kubernetes_namespace="db-as-saas",
        postgres_default_version="16",
        postgres_supported_versions=frozenset({"16", "17"}),
        postgres_storage_size="1Gi",
        worker_interval_seconds=0.01,
        provisioning_timeout_seconds=1,
    )
    provisioner = KubernetesProvisioner(settings)
    provisioner._configured = True
    provisioner.api_extensions = Mock()
    provisioner.api_extensions.read_custom_resource_definition.return_value = (
        SimpleNamespace(
            status=SimpleNamespace(
                conditions=[SimpleNamespace(type="Established", status="True")]
            )
        )
    )
    provisioner.apps = Mock()
    provisioner.apps.read_namespaced_deployment.return_value = SimpleNamespace(
        spec=SimpleNamespace(
            template=SimpleNamespace(
                spec=SimpleNamespace(
                    containers=[
                        SimpleNamespace(
                            image="ghcr.io/cloudnative-pg/cloudnative-pg:1.30.0"
                        )
                    ]
                )
            )
        ),
        status=SimpleNamespace(available_replicas=1, conditions=[]),
    )

    with pytest.raises(KubernetesOperatorVersionConflict):
        provisioner.install_cloudnativepg()

    assert CNPG_OPERATOR_VERSION == "1.31.0"
