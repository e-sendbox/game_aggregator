from __future__ import annotations

import argparse
import base64
import binascii
import getpass
import hashlib
import hmac
import json
import logging
import secrets
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Callable, Any
from urllib.parse import urlsplit

import yaml
from starlette.datastructures import Headers
from starlette.types import ASGIApp, Receive, Scope, Send

logger = logging.getLogger(__name__)

_PASSWORD_SCHEME = "scrypt"
_DEFAULT_SCRYPT_N = 16384
_DEFAULT_SCRYPT_R = 8
_DEFAULT_SCRYPT_P = 1
_SALT_BYTES = 16
_HASH_BYTES = 32
_MIN_CSRF_SECRET_LEN = 32
_CSRF_METHODS = frozenset({"POST", "PUT", "PATCH", "DELETE"})
_PUBLIC_DOCS_METHODS = frozenset({"GET", "HEAD", "OPTIONS"})
_PUBLIC_DOCS_PATHS = frozenset(
    {"/docs", "/docs/oauth2-redirect", "/redoc", "/openapi.json"}
)


class AuthConfigError(ValueError):
    """Ошибка конфигурации web.auth: приложение не должно работать без валидного auth."""


@dataclass(frozen=True)
class AuthSettings:
    username: str
    password_hash: str
    realm: str
    csrf_secret: str


def _validate_scrypt_params(n: int, r: int, p: int) -> None:
    if n < 2 or n > (1 << 20) or (n & (n - 1)) != 0:
        raise ValueError("n должно быть степенью двойки в диапазоне 2..1048576")
    if r < 1 or r > 32:
        raise ValueError("r должно быть в диапазоне 1..32")
    if p < 1 or p > 16:
        raise ValueError("p должно быть в диапазоне 1..16")


def _scrypt_maxmem(n: int, r: int) -> int:
    # запас сверх 128*n*r байт, которые OpenSSL резервирует под scrypt
    return max(32 * 1024 * 1024, 128 * n * r + 1024 * 1024)


def _parse_password_hash(encoded: str) -> tuple[int, int, int, bytes, bytes]:
    if not isinstance(encoded, str):
        raise ValueError("password_hash должен быть строкой")
    parts = encoded.split("$")
    if len(parts) != 6 or parts[0] != _PASSWORD_SCHEME:
        raise ValueError("формат password_hash: scrypt$n$r$p$salt_hex$hash_hex")
    try:
        n = int(parts[1])
        r = int(parts[2])
        p = int(parts[3])
        salt = bytes.fromhex(parts[4])
        digest = bytes.fromhex(parts[5])
    except ValueError as exc:
        raise ValueError("некорректные параметры или hex в password_hash") from exc
    _validate_scrypt_params(n, r, p)
    if len(salt) < 8:
        raise ValueError("слишком короткая соль в password_hash")
    if len(digest) < 16 or len(digest) > 128:
        raise ValueError("некорректная длина хеша в password_hash")
    return n, r, p, salt, digest


def hash_password(
    password: str,
    *,
    n: int = _DEFAULT_SCRYPT_N,
    r: int = _DEFAULT_SCRYPT_R,
    p: int = _DEFAULT_SCRYPT_P,
) -> str:
    """Возвращает scrypt-хеш пароля в формате scrypt$n$r$p$salt_hex$hash_hex."""
    if not isinstance(password, str) or not password:
        raise ValueError("пароль не может быть пустым")
    _validate_scrypt_params(n, r, p)
    salt = secrets.token_bytes(_SALT_BYTES)
    digest = hashlib.scrypt(
        password.encode("utf-8"),
        salt=salt,
        n=n,
        r=r,
        p=p,
        dklen=_HASH_BYTES,
        maxmem=_scrypt_maxmem(n, r),
    )
    return f"{_PASSWORD_SCHEME}${n}${r}${p}${salt.hex()}${digest.hex()}"


def verify_password(password: str, password_hash: str) -> bool:
    if not isinstance(password, str) or not isinstance(password_hash, str):
        return False
    try:
        n, r, p, salt, expected = _parse_password_hash(password_hash)
        actual = hashlib.scrypt(
            password.encode("utf-8"),
            salt=salt,
            n=n,
            r=r,
            p=p,
            dklen=len(expected),
            maxmem=_scrypt_maxmem(n, r),
        )
    except (ValueError, TypeError, MemoryError):
        return False
    return hmac.compare_digest(actual, expected)


def parse_basic_header(header: str | None) -> tuple[str, str] | None:
    """Разбирает Authorization: Basic base64(username:password)."""
    if not isinstance(header, str) or not header.strip():
        return None
    parts = header.strip().split(" ", 1)
    if len(parts) != 2 or parts[0].lower() != "basic":
        return None
    raw = parts[1].strip()
    if not raw:
        return None
    try:
        decoded = base64.b64decode(raw, validate=True).decode("utf-8")
    except (binascii.Error, ValueError, UnicodeDecodeError):
        return None
    username, sep, password = decoded.partition(":")
    if not sep:
        return None
    return username, password


def build_basic_auth_header(username: str, password: str) -> str:
    token = base64.b64encode(f"{username}:{password}".encode("utf-8")).decode("ascii")
    return f"Basic {token}"


def validate_auth_config(config: Any) -> AuthSettings:
    if not isinstance(config, dict):
        raise AuthConfigError("конфигурация пуста или имеет неверный формат")
    web = config.get("web")
    if not isinstance(web, dict):
        raise AuthConfigError("отсутствует секция web")
    auth = web.get("auth")
    if not isinstance(auth, dict):
        raise AuthConfigError("отсутствует секция web.auth")

    username = auth.get("username")
    if not isinstance(username, str) or not username:
        raise AuthConfigError("web.auth.username должен быть непустой строкой")
    if ":" in username or any(ord(ch) < 32 or ord(ch) == 127 for ch in username):
        raise AuthConfigError("web.auth.username не должен содержать ':' и управляющие символы")

    realm = auth.get("realm")
    if not isinstance(realm, str) or not realm:
        raise AuthConfigError("web.auth.realm должен быть непустой строкой")
    if not realm.isascii() or any(ord(ch) < 32 or ord(ch) == 127 for ch in realm):
        raise AuthConfigError("web.auth.realm должен состоять из печатных ASCII-символов")

    password_hash = auth.get("password_hash")
    if not isinstance(password_hash, str) or not password_hash:
        raise AuthConfigError(
            "web.auth.password_hash должен быть строкой "
            "(сгенерируйте: python -m web.auth hash)"
        )
    try:
        _parse_password_hash(password_hash)
    except ValueError as exc:
        raise AuthConfigError(f"web.auth.password_hash: {exc}") from exc

    csrf_secret = auth.get("csrf_secret")
    if not isinstance(csrf_secret, str) or len(csrf_secret) < _MIN_CSRF_SECRET_LEN:
        raise AuthConfigError(
            f"web.auth.csrf_secret должен быть строкой длиной не менее {_MIN_CSRF_SECRET_LEN} символов "
            "(сгенерируйте: python -m web.auth secret)"
        )
    if csrf_secret.strip() != csrf_secret or any(ord(ch) < 32 or ord(ch) == 127 for ch in csrf_secret):
        raise AuthConfigError("web.auth.csrf_secret не должен содержать пробелы по краям и управляющие символы")

    return AuthSettings(
        username=username,
        password_hash=password_hash,
        realm=realm,
        csrf_secret=csrf_secret,
    )


class AuthConfigProvider:
    """Читает web.auth из актуального CONFIG_PATH с кешем по (path, mtime_ns, size)."""

    def __init__(self, config_path_getter: Callable[[], str | Path]) -> None:
        self._config_path_getter = config_path_getter
        self._cache_key: tuple[str, int, int] | None = None
        self._cached: AuthSettings | None = None

    def get_settings(self) -> AuthSettings:
        raw_path = self._config_path_getter()
        if not raw_path:
            raise AuthConfigError("не задан путь к конфигу")
        path = Path(raw_path)
        try:
            stat = path.stat()
        except OSError as exc:
            raise AuthConfigError(f"не удалось прочитать конфиг {path}: {exc}") from exc
        cache_key = (str(path.resolve()), stat.st_mtime_ns, stat.st_size)
        if self._cache_key == cache_key and self._cached is not None:
            return self._cached
        try:
            with path.open(encoding="utf-8") as fh:
                config = yaml.safe_load(fh)
        except (OSError, yaml.YAMLError) as exc:
            raise AuthConfigError(f"не удалось загрузить конфиг {path}: {exc}") from exc
        settings = validate_auth_config(config)
        self._cache_key = cache_key
        self._cached = settings
        return settings


def _coerce_settings(settings_or_config: AuthSettings | dict) -> AuthSettings:
    if isinstance(settings_or_config, AuthSettings):
        return settings_or_config
    return validate_auth_config(settings_or_config)


def csrf_token(settings_or_config: AuthSettings | dict) -> str:
    settings = _coerce_settings(settings_or_config)
    message = f"v1:{settings.username}:{settings.realm}".encode("utf-8")
    return hmac.new(settings.csrf_secret.encode("utf-8"), message, hashlib.sha256).hexdigest()


def verify_csrf_token(settings_or_config: AuthSettings | dict, token: str | None) -> bool:
    if not isinstance(token, str) or not token:
        return False
    try:
        expected = csrf_token(settings_or_config)
    except AuthConfigError:
        return False
    return hmac.compare_digest(token, expected)


def _www_authenticate_value(realm: str) -> bytes:
    escaped = realm.replace("\\", "\\\\").replace('"', '\\"')
    return f'Basic realm="{escaped}", charset="UTF-8"'.encode("latin-1")


def _matches_host(url: str, host: str | None) -> bool:
    if not url or not host:
        return False
    try:
        parsed = urlsplit(url)
    except ValueError:
        return False
    if parsed.scheme not in ("http", "https") or not parsed.netloc:
        return False
    return parsed.netloc.lower() == host.strip().lower()


def _origin_allowed(headers: Headers) -> bool:
    host = headers.get("host")
    origin = headers.get("origin")
    if origin is not None:
        return _matches_host(origin, host)
    referer = headers.get("referer")
    if referer is not None:
        return _matches_host(referer, host)
    return True


def _is_public_docs_request(method: str, path: str) -> bool:
    if method not in _PUBLIC_DOCS_METHODS:
        return False
    return path.rstrip("/") in _PUBLIC_DOCS_PATHS


async def _send_json(
    send: Send,
    status_code: int,
    payload: dict,
    *,
    extra_headers: list[tuple[bytes, bytes]] | None = None,
) -> None:
    body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    headers: list[tuple[bytes, bytes]] = [
        (b"content-type", b"application/json; charset=utf-8"),
        (b"content-length", str(len(body)).encode("ascii")),
        (b"cache-control", b"no-store"),
    ]
    if extra_headers:
        headers.extend(extra_headers)
    await send({"type": "http.response.start", "status": status_code, "headers": headers})
    await send({"type": "http.response.body", "body": body})


class BasicAuthCsrfMiddleware:
    """Чистый ASGI-middleware: Basic Auth на все HTTP-запросы + CSRF для изменяющих методов."""

    def __init__(self, app: ASGIApp, *, settings_provider: AuthConfigProvider) -> None:
        self.app = app
        self.settings_provider = settings_provider

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope.get("type") != "http":
            await self.app(scope, receive, send)
            return

        try:
            settings = self.settings_provider.get_settings()
        except AuthConfigError as exc:
            logger.error("web auth configuration error: %s", exc)
            await _send_json(send, 503, {"detail": "Authentication configuration error"})
            return
        except Exception:
            logger.exception("web auth configuration provider failed")
            await _send_json(send, 503, {"detail": "Authentication configuration error"})
            return

        method = str(scope.get("method", "")).upper()
        path = str(scope.get("path", ""))
        if _is_public_docs_request(method, path):
            await self.app(scope, receive, send)
            return

        headers = Headers(scope=scope)
        credentials = parse_basic_header(headers.get("authorization"))
        authenticated = False
        if credentials is not None:
            username, password = credentials
            username_ok = hmac.compare_digest(
                username.encode("utf-8"), settings.username.encode("utf-8")
            )
            password_ok = verify_password(password, settings.password_hash)
            authenticated = username_ok and password_ok

        if not authenticated:
            await _send_json(
                send,
                401,
                {"detail": "Unauthorized"},
                extra_headers=[(b"www-authenticate", _www_authenticate_value(settings.realm))],
            )
            return

        if method in _CSRF_METHODS:
            if not verify_csrf_token(settings, headers.get("x-csrf-token")):
                await _send_json(send, 403, {"detail": "Invalid CSRF token"})
                return
            if not _origin_allowed(headers):
                await _send_json(send, 403, {"detail": "Origin not allowed"})
                return

        await self.app(scope, receive, send)


def _cli(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="python -m web.auth",
        description="Генерация значений для секции web.auth в config.yaml",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)
    subparsers.add_parser("hash", help="запросить пароль и напечатать scrypt-хеш")
    subparsers.add_parser("secret", help="напечатать случайный csrf_secret")
    args = parser.parse_args(argv)

    if args.command == "secret":
        print(secrets.token_urlsafe(32))
        return 0
    if args.command == "hash":
        password = getpass.getpass("Пароль: ")
        if not password:
            print("Пароль не может быть пустым", file=sys.stderr)
            return 1
        confirm = getpass.getpass("Повторите пароль: ")
        if not hmac.compare_digest(password, confirm):
            print("Пароли не совпадают", file=sys.stderr)
            return 1
        print(hash_password(password))
        return 0
    return 1


if __name__ == "__main__":
    raise SystemExit(_cli())
