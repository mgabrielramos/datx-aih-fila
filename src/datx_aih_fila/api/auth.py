"""Autenticação leve por variável de ambiente (cookie assinado HMAC-SHA256 + HTTP Basic).

Projetada para implantação gratuita sem banco de dados externo (ex.: Render Free):
- Falha fechada (fail-closed): se `DATX_AUTH_ENABLED=true` e `DATX_AUTH_PASSWORD` estiver
  vazia, nenhum acesso é liberado.
- Sessão stateless assinada via HMAC-SHA256 em cookie `HttpOnly` + `SameSite=Lax`.
- Também aceita cabeçalho `Authorization: Basic ...` para chamadas programáticas (`curl`/n8n).
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import secrets
import time

from fastapi import Request

from datx_aih_fila.config import Settings

SESSION_COOKIE_NAME = "datx_session"

PUBLIC_EXACT_PATHS: frozenset[str] = frozenset(
    {
        "/health",
        "/login",
        "/manifest.webmanifest",
        "/sw.js",
        "/api/v1/auth/login",
        "/api/v1/auth/logout",
        "/api/v1/auth/me",
    }
)


class AuthManager:
    """Gerencia verificação de credenciais e tokens de sessão assinados."""

    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self._ephemeral_secret = secrets.token_hex(32)

    @property
    def enabled(self) -> bool:
        return bool(self.settings.auth_enabled)

    @property
    def configured(self) -> bool:
        return bool(self.settings.auth_username.strip() and self.settings.auth_password)

    def _signing_key(self) -> bytes:
        raw = self.settings.auth_secret_key.strip() or self._ephemeral_secret
        return raw.encode("utf-8")

    def verify_credentials(self, username: str, password: str) -> bool:
        if not self.configured:
            return False
        user_ok = hmac.compare_digest(username.strip(), self.settings.auth_username.strip())
        pass_ok = hmac.compare_digest(password, self.settings.auth_password)
        return user_ok and pass_ok

    def create_session_token(self, username: str, *, now: int | None = None) -> str:
        issued = int(now if now is not None else time.time())
        exp = issued + int(self.settings.auth_session_hours) * 3600
        payload = f"{username}|{exp}".encode()
        payload_b64 = base64.urlsafe_b64encode(payload).decode("ascii")
        sig = hmac.new(self._signing_key(), payload_b64.encode("ascii"), hashlib.sha256).hexdigest()
        return f"{payload_b64}.{sig}"

    def verify_session_token(self, token: str | None, *, now: int | None = None) -> str | None:
        if not token or "." not in token:
            return None
        try:
            payload_b64, sig = token.split(".", 1)
            expected_sig = hmac.new(
                self._signing_key(), payload_b64.encode("ascii"), hashlib.sha256
            ).hexdigest()
            if not hmac.compare_digest(sig, expected_sig):
                return None
            decoded = base64.urlsafe_b64decode(payload_b64.encode("ascii")).decode("utf-8")
            username, exp_str = decoded.rsplit("|", 1)
            exp = int(exp_str)
        except Exception:
            return None

        current = int(now if now is not None else time.time())
        if current > exp:
            return None
        if not hmac.compare_digest(username, self.settings.auth_username.strip()):
            return None
        return username

    def _verify_basic_header(self, auth_header: str | None) -> str | None:
        if not auth_header or not auth_header.startswith("Basic "):
            return None
        try:
            raw = base64.b64decode(auth_header[6:].strip()).decode("utf-8")
            username, password = raw.split(":", 1)
        except Exception:
            return None
        return username.strip() if self.verify_credentials(username, password) else None

    def get_authenticated_user(self, request: Request) -> str | None:
        if not self.enabled:
            return "local"
        if not self.configured:
            return None
        cookie_user = self.verify_session_token(request.cookies.get(SESSION_COOKIE_NAME))
        if cookie_user:
            return cookie_user
        return self._verify_basic_header(request.headers.get("authorization"))

    @staticmethod
    def is_public_path(path: str) -> bool:
        if path in PUBLIC_EXACT_PATHS:
            return True
        return path.startswith("/static/")

    @staticmethod
    def is_secure_request(request: Request) -> bool:
        forwarded_proto = request.headers.get("x-forwarded-proto", "").lower()
        return request.url.scheme == "https" or forwarded_proto == "https"
