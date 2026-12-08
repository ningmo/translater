"""数据源密码的加解密。

配置了 ``COLLECTOR_SECRET_KEY``（Fernet key）时使用对称加密；
未配置时退化为 base64 编码并带 ``plain:`` 前缀，便于本地开发，但**不建议用于生产**。
"""

from __future__ import annotations

import base64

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