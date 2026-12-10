"""数据源密码的加解密。

配置了 ``COLLECTOR_SECRET_KEY``（Fernet key）时使用对称加密；
未配置时退化为 base64 编码并带 ``plain:`` 前缀，便于本地开发，但**不建议用于生产**。
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import secrets
import time

from .config import settings

PLAIN_PREFIX = "plain:"
FERNET_PREFIX = "fernet:"


def encrypt_secret(value: str | None) -> str | None:
    if not value:
        return None
    if settings.secret_key:
        from cryptography.fernet import Fernet

        token = Fernet(settings.secret_key.encode()).encrypt(value.encode("utf-8"))
        return FERNET_PREFIX + token.decode("ascii")
    return PLAIN_PREFIX + base64.b64encode(value.encode("utf-8")).decode("ascii")


def decrypt_secret(token: str | None) -> str | None:
    if not token:
        return None
    if token.startswith(PLAIN_PREFIX):
        return base64.b64decode(token[len(PLAIN_PREFIX):]).decode("utf-8")
    if token.startswith(FERNET_PREFIX):
        if not settings.secret_key:
            raise RuntimeError("服务端未配置 COLLECTOR_SECRET_KEY，无法解密数据源密码")
        from cryptography.fernet import Fernet

        return Fernet(settings.secret_key.encode()).decrypt(token[len(FERNET_PREFIX):].encode()).decode("utf-8")
    return token


# --------------------------------------------------------------------------- 用户密码与令牌


def _token_secret() -> bytes:
    return (settings.secret_key or settings.auth_token or "collector-dev-secret").encode("utf-8")


def hash_password(password: str, *, iterations: int = 120000) -> str:
    salt = secrets.token_bytes(16)
    digest = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), salt, iterations)
    return "pbkdf2${}${}${}".format(
        iterations,
        base64.b64encode(salt).decode("ascii"),
        base64.b64encode(digest).decode("ascii"),
    )


def verify_password(password: str, stored: str) -> bool:
    try:
        scheme, iterations, salt_b64, digest_b64 = stored.split("$", 3)
        if scheme != "pbkdf2":
            return False
        salt = base64.b64decode(salt_b64)
        expected = base64.b64decode(digest_b64)
        actual = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), salt, int(iterations))
        return hmac.compare_digest(actual, expected)
    except (ValueError, TypeError):
        return False


def create_user_token(username: str, role: str, user_id: int) -> tuple[str, int]:
    expires_at = int(time.time()) + max(1, settings.token_ttl_hours) * 3600
    payload = {"uid": user_id, "username": username, "role": role, "exp": expires_at}
    body = base64.urlsafe_b64encode(
        json.dumps(payload, separators=(",", ":")).encode("utf-8")
    ).decode("ascii").rstrip("=")
    signature = hmac.new(_token_secret(), body.encode("ascii"), hashlib.sha256).hexdigest()
    return f"{body}.{signature}", expires_at


def decode_user_token(token: str) -> dict | None:
    try:
        body, signature = token.split(".", 1)
        expected = hmac.new(_token_secret(), body.encode("ascii"), hashlib.sha256).hexdigest()
        if not hmac.compare_digest(signature, expected):
            return None
        padded = body + "=" * (-len(body) % 4)
        payload = json.loads(base64.urlsafe_b64decode(padded.encode("ascii")))
        if int(payload.get("exp", 0)) < int(time.time()):
            return None
        return payload
    except (ValueError, TypeError, json.JSONDecodeError):
        return None


def sign_checksum(checksum: str) -> str:
    return hmac.new(_token_secret(), checksum.encode("utf-8"), hashlib.sha256).hexdigest()