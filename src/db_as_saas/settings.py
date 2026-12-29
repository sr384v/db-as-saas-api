import json
import os
import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

from dotenv import dotenv_values, load_dotenv

NAMESPACE_PATTERN = re.compile(r"[a-z0-9](?:[-a-z0-9]{0,61}[a-z0-9])?\Z")
STORAGE_SIZE_PATTERN = re.compile(r"[1-9][0-9]*(?:Mi|Gi|Ti)\Z")
DEFAULT_POSTGRES_IMAGE_MAP = {
    "16": (
        "ghcr.io/cloudnative-pg/postgresql:16.16-202612210809-system-bookworm"
        "@sha256:742ef4be065a668cf7a4d366de59c63880b4ee56d7ebbc6551d4796b2a891561"
    ),
    "17": (
        "ghcr.io/cloudnative-pg/postgresql:17.12-202612210809-system-bookworm"
        "@sha256:dec0122a759c4b9d3d11d96e8ad6cb11f17e8d81ae2f303d82d4badd23c4277e"
    ),
}


@dataclass(frozen=True)
class Settings:
    database_url: str
    kubernetes_namespace: str
    postgres_default_version: str
    postgres_supported_versions: frozenset[str]
    postgres_storage_size: str
    worker_interval_seconds: float
    provisioning_timeout_seconds: int
    admin_api_key: str = ""
    postgres_image_map: dict[str, str] = field(default_factory=dict)
    autoscaling_enabled: bool = True
    autoscaling_min_instances: int = 3
    autoscaling_max_instances: int = 5
    autoscaling_high_cpu_percent: float = 70
    autoscaling_low_cpu_percent: float = 30
    autoscaling_high_samples: int = 3
    autoscaling_low_samples: int = 10
    autoscaling_cooldown_seconds: int = 300
    autoscaling_interval_seconds: int = 30
    keycloak_issuer_url: str = ""
    keycloak_audience: str = "db-as-saas-api"
    keycloak_admin_username: str = ""
    keycloak_admin_password: str = ""
    keycloak_admin_realm: str = "master"
    keycloak_admin_client_id: str = "admin-cli"
    cors_allowed_origins: tuple[str, ...] = ("http://localhost:5173",)

    def __post_init__(self) -> None:
        if not NAMESPACE_PATTERN.fullmatch(self.kubernetes_namespace):
            raise ValueError("KUBERNETES_NAMESPACE must be a DNS label.")
        if not STORAGE_SIZE_PATTERN.fullmatch(self.postgres_storage_size):
            raise ValueError("POSTGRES_STORAGE_SIZE must use Mi, Gi, or Ti units.")
        if not self.postgres_supported_versions or any(
            not version.isdigit() for version in self.postgres_supported_versions
        ):
            raise ValueError("POSTGRES_SUPPORTED_VERSIONS must contain major versions.")
        if self.postgres_default_version not in self.postgres_supported_versions:
            raise ValueError("POSTGRES_DEFAULT_VERSION must be supported.")
        if self.worker_interval_seconds <= 0 or self.provisioning_timeout_seconds <= 0:
            raise ValueError("Worker interval and provisioning timeout must be positive.")
        if self.autoscaling_min_instances < 3:
            raise ValueError("AUTOSCALING_MIN_INSTANCES must be at least 3.")
        if self.autoscaling_max_instances < self.autoscaling_min_instances:
            raise ValueError(
                "AUTOSCALING_MAX_INSTANCES must be at least AUTOSCALING_MIN_INSTANCES."
            )
        if not (
            0 <= self.autoscaling_low_cpu_percent
            < self.autoscaling_high_cpu_percent
            <= 100
        ):
            raise ValueError(
                "Autoscaling CPU thresholds must satisfy 0 <= low < high <= 100."
            )
        if (
            self.autoscaling_high_samples <= 0
            or self.autoscaling_low_samples <= 0
            or self.autoscaling_cooldown_seconds <= 0
            or self.autoscaling_interval_seconds <= 0
        ):
            raise ValueError("Autoscaling samples, cooldown, and interval must be positive.")
        if not set(self.postgres_image_map).issubset(self.postgres_supported_versions):
            raise ValueError("POSTGRES_IMAGE_MAP contains an unsupported engine version.")
        for image in self.postgres_image_map.values():
            if not re.fullmatch(r".+@sha256:[0-9a-fA-F]{64}", image):
                raise ValueError(
                    "POSTGRES_IMAGE_MAP images must be pinned by a SHA-256 digest."
                )
        if self.keycloak_issuer_url:
            issuer = urlparse(self.keycloak_issuer_url)
            if issuer.scheme not in {"http", "https"} or not issuer.netloc:
                raise ValueError("KEYCLOAK_ISSUER_URL must be an absolute HTTP(S) URL.")
            if issuer.scheme == "http" and issuer.hostname not in {
                "localhost",
                "127.0.0.1",
                "::1",
            }:
                raise ValueError(
                    "KEYCLOAK_ISSUER_URL must use HTTPS except for local development."
                )
        if not self.keycloak_audience.strip():
            raise ValueError("KEYCLOAK_AUDIENCE must not be empty.")
        parsed_origins = [urlparse(origin) for origin in self.cors_allowed_origins]
        if not self.cors_allowed_origins or any(
            origin.scheme not in {"http", "https"}
            or not origin.netloc
            or origin.path
            or origin.query
            or origin.fragment
            for origin in parsed_origins
        ):
            raise ValueError("CORS_ALLOWED_ORIGINS must contain HTTP(S) origins.")

    def postgres_image(self, version: str) -> str:
        image = self.postgres_image_map.get(version)
        if image is None:
            raise ValueError(
                f"POSTGRES_IMAGE_MAP must provide a digest-pinned PostgreSQL {version} image."
            )
        return image

    @classmethod
    def from_env(cls) -> "Settings":
        project_env = Path(__file__).resolve().parents[2] / ".env"
        load_dotenv(project_env, override=False)
        keycloak_issuer_url = os.getenv("KEYCLOAK_ISSUER_URL", "").strip()
        if not keycloak_issuer_url:
            keycloak_issuer_url = str(
                dotenv_values(project_env).get("KEYCLOAK_ISSUER_URL", "")
            ).strip()
        namespace = os.getenv("KUBERNETES_NAMESPACE", "db-as-saas")
        supported_versions = frozenset(
            item.strip()
            for item in os.getenv("POSTGRES_SUPPORTED_VERSIONS", "16,17").split(",")
            if item.strip()
        )
        try:
            image_map: Any = json.loads(
                os.getenv(
                    "POSTGRES_IMAGE_MAP",
                    json.dumps(DEFAULT_POSTGRES_IMAGE_MAP),
                )
            )
        except json.JSONDecodeError as exc:
            raise ValueError("POSTGRES_IMAGE_MAP must be a JSON object.") from exc
        if not isinstance(image_map, dict) or any(
            not isinstance(version, str) or not isinstance(image, str)
            for version, image in image_map.items()
        ):
            raise ValueError("POSTGRES_IMAGE_MAP must map version strings to image strings.")
        autoscaling_value = os.getenv("AUTOSCALING_ENABLED", "true").strip().lower()
        if autoscaling_value not in {"true", "false"}:
            raise ValueError("AUTOSCALING_ENABLED must be 'true' or 'false'.")
        return cls(
            database_url=os.getenv(
                "DATABASE_URL",
                "postgresql://postgres:@localhost:5432/postgres",
            ),
            kubernetes_namespace=namespace,
            postgres_default_version=os.getenv("POSTGRES_DEFAULT_VERSION", "16"),
            postgres_supported_versions=supported_versions,
            postgres_storage_size=os.getenv("POSTGRES_STORAGE_SIZE", "1Gi"),
            worker_interval_seconds=float(os.getenv("WORKER_INTERVAL_SECONDS", "2")),
            provisioning_timeout_seconds=int(os.getenv("PROVISIONING_TIMEOUT_SECONDS", "600")),
            admin_api_key=os.getenv("ADMIN_API_KEY", ""),
            postgres_image_map=image_map,
            autoscaling_enabled=autoscaling_value == "true",
            autoscaling_min_instances=int(os.getenv("AUTOSCALING_MIN_INSTANCES", "3")),
            autoscaling_max_instances=int(os.getenv("AUTOSCALING_MAX_INSTANCES", "5")),
            autoscaling_high_cpu_percent=float(
                os.getenv("AUTOSCALING_HIGH_CPU_PERCENT", "70")
            ),
            autoscaling_low_cpu_percent=float(
                os.getenv("AUTOSCALING_LOW_CPU_PERCENT", "30")
            ),
            autoscaling_high_samples=int(os.getenv("AUTOSCALING_HIGH_SAMPLES", "3")),
            autoscaling_low_samples=int(os.getenv("AUTOSCALING_LOW_SAMPLES", "10")),
            autoscaling_cooldown_seconds=int(
                os.getenv("AUTOSCALING_COOLDOWN_SECONDS", "300")
            ),
            autoscaling_interval_seconds=int(
                os.getenv("AUTOSCALING_INTERVAL_SECONDS", "30")
            ),
            keycloak_issuer_url=keycloak_issuer_url.rstrip("/"),
            keycloak_audience=os.getenv(
                "KEYCLOAK_AUDIENCE", "db-as-saas-api"
            ).strip(),
            keycloak_admin_username=os.getenv(
                "KEYCLOAK_ADMIN_USERNAME", ""
            ).strip(),
            keycloak_admin_password=os.getenv("KEYCLOAK_ADMIN_PASSWORD", ""),
            keycloak_admin_realm=os.getenv(
                "KEYCLOAK_ADMIN_REALM", "master"
            ).strip(),
            keycloak_admin_client_id=os.getenv(
                "KEYCLOAK_ADMIN_CLIENT_ID", "admin-cli"
            ).strip(),
            cors_allowed_origins=tuple(
                origin.strip()
                for origin in os.getenv(
                    "CORS_ALLOWED_ORIGINS", "http://localhost:5173"
                ).split(",")
                if origin.strip()
            ),
        )
