import json
from typing import Any
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import Request, urlopen


class KeycloakAdminError(Exception):
    pass


class KeycloakAdminClient:
    def __init__(
        self,
        issuer_url: str,
        admin_username: str,
        admin_password: str,
        admin_realm: str = "master",
        admin_client_id: str = "admin-cli",
    ):
        self.base_url = issuer_url.rstrip("/").rsplit("/realms/", 1)[0]
        self.realm = issuer_url.rstrip("/").rsplit("/realms/", 1)[1]
        self.admin_username = admin_username
        self.admin_password = admin_password
        self.admin_realm = admin_realm
        self.admin_client_id = admin_client_id

    def _request(
        self,
        method: str,
        url: str,
        payload: dict[str, Any] | None = None,
        token: str | None = None,
    ) -> tuple[int, bytes, dict[str, str]]:
        data = None
        headers = {}
        if payload is not None:
            data = json.dumps(payload).encode("utf-8")
            headers["Content-Type"] = "application/json"
        if token:
            headers["Authorization"] = f"Bearer {token}"
        request = Request(url, data=data, headers=headers, method=method)
        try:
            with urlopen(request, timeout=15) as response:
                return response.status, response.read(), dict(response.headers.items())
        except HTTPError as exc:
            body = exc.read()
            raise KeycloakAdminError(
                f"Keycloak Admin API returned {exc.code}: "
                f"{body.decode('utf-8', errors='replace')}"
            ) from exc

    def _admin_token(self) -> str:
        token_url = (
            f"{self.base_url}/realms/{self.admin_realm}"
            "/protocol/openid-connect/token"
        )
        data = urlencode(
            {
                "grant_type": "password",
                "client_id": self.admin_client_id,
                "username": self.admin_username,
                "password": self.admin_password,
            }
        ).encode("utf-8")
        request = Request(
            token_url,
            data=data,
            headers={"Content-Type": "application/x-www-form-urlencoded"},
            method="POST",
        )
        try:
            with urlopen(request, timeout=15) as response:
                result = json.loads(response.read())
        except HTTPError as exc:
            body = exc.read()
            raise KeycloakAdminError(
                f"Keycloak admin login returned {exc.code}: "
                f"{body.decode('utf-8', errors='replace')}"
            ) from exc
        token = result.get("access_token")
        if not isinstance(token, str) or not token:
            raise KeycloakAdminError("Keycloak admin login did not return an access token.")
        return token

    def create_tenant_admin(
        self, username: str, temporary_password: str
    ) -> str:
        return self.create_realm_user(
            username, temporary_password, "tenant-admin"
        )

    def create_realm_user(
        self, username: str, temporary_password: str, role_name: str
    ) -> str:
        token = self._admin_token()
        user_payload = {
            "username": username,
            "enabled": True,
            "credentials": [
                {
                    "type": "password",
                    "value": temporary_password,
                    "temporary": True,
                }
            ],
            "requiredActions": ["UPDATE_PASSWORD"],
        }
        status, _, headers = self._request(
            "POST",
            f"{self.base_url}/admin/realms/{self.realm}/users",
            user_payload,
            token,
        )
        if status != 201:
            raise KeycloakAdminError(
                f"Keycloak user creation returned unexpected status {status}."
            )
        location = headers.get("Location") or headers.get("location")
        if not location:
            raise KeycloakAdminError("Keycloak user creation did not return a user ID.")
        subject = location.rstrip("/").rsplit("/", 1)[1]
        self._ensure_realm_role(token, role_name)
        role = self._get_realm_role(token, role_name)
        self._request(
            "POST",
            f"{self.base_url}/admin/realms/{self.realm}/users/{subject}"
            "/role-mappings/realm",
            [role],
            token,
        )
        return subject

    def _get_realm_role(self, token: str, role_name: str) -> dict[str, Any]:
        status, body, _ = self._request(
            "GET",
            f"{self.base_url}/admin/realms/{self.realm}/roles/{role_name}",
            token=token,
        )
        if status != 200:
            raise KeycloakAdminError(
                f"Keycloak realm role '{role_name}' could not be read."
            )
        return json.loads(body)

    def _ensure_realm_role(self, token: str, role_name: str) -> None:
        try:
            self._get_realm_role(token, role_name)
        except KeycloakAdminError:
            status, _, _ = self._request(
                "POST",
                f"{self.base_url}/admin/realms/{self.realm}/roles",
                {"name": role_name, "description": "Tenant administrator"},
                token,
            )
            if status not in {201, 409}:
                raise KeycloakAdminError(
                    f"Keycloak realm role '{role_name}' could not be created."
                )

    def delete_user(self, subject: str) -> None:
        token = self._admin_token()
        self._request(
            "DELETE",
            f"{self.base_url}/admin/realms/{self.realm}/users/{subject}",
            token=token,
        )
