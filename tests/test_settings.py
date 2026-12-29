import pytest

from db_as_saas.settings import DEFAULT_POSTGRES_IMAGE_MAP, Settings


def test_default_image_catalog_contains_pinned_cloudnativepg_images(monkeypatch):
    monkeypatch.setattr("db_as_saas.settings.load_dotenv", lambda *args, **kwargs: None)
    monkeypatch.setenv("POSTGRES_SUPPORTED_VERSIONS", "16,17")
    monkeypatch.setenv("POSTGRES_DEFAULT_VERSION", "16")
    monkeypatch.delenv("POSTGRES_IMAGE_MAP", raising=False)

    settings = Settings.from_env()

    assert settings.postgres_image_map == DEFAULT_POSTGRES_IMAGE_MAP
    assert set(settings.postgres_image_map) == {"16", "17"}
    assert all("@sha256:" in image for image in settings.postgres_image_map.values())


def test_keycloak_issuer_requires_https_outside_local_development():
    with pytest.raises(ValueError, match="must use HTTPS"):
        Settings(
            database_url="unused",
            kubernetes_namespace="db-as-saas",
            postgres_default_version="16",
            postgres_supported_versions=frozenset({"16"}),
            postgres_storage_size="1Gi",
            worker_interval_seconds=2,
            provisioning_timeout_seconds=600,
            keycloak_issuer_url="http://keycloak.example/realms/db-saas",
        )


def test_blank_keycloak_issuer_falls_back_to_project_env(monkeypatch):
    monkeypatch.setattr("db_as_saas.settings.load_dotenv", lambda *args, **kwargs: None)
    monkeypatch.setattr(
        "db_as_saas.settings.dotenv_values",
        lambda _path: {"KEYCLOAK_ISSUER_URL": "http://localhost:8081/realms/db-saas"},
    )
    monkeypatch.setenv("KEYCLOAK_ISSUER_URL", "")
    monkeypatch.setenv("POSTGRES_SUPPORTED_VERSIONS", "16,17")
    monkeypatch.setenv("POSTGRES_DEFAULT_VERSION", "16")

    settings = Settings.from_env()

    assert settings.keycloak_issuer_url == "http://localhost:8081/realms/db-saas"
