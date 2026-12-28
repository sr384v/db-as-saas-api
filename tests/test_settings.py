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
