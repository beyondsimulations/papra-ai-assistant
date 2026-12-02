import json
import logging
import sys
import threading
from collections.abc import Iterable
from datetime import UTC, datetime

REDACTED = "[REDACTED]"


class SecretRegistry:
    """Single shared registry of secret values; one filter consults it."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._secrets: set[str] = set()

    def add(self, value: str | None) -> None:
        if value:
            with self._lock:
                self._secrets.add(value)

    def snapshot(self) -> tuple[str, ...]:
        with self._lock:
            return tuple(self._secrets)

    def clear(self) -> None:
        with self._lock:
            self._secrets.clear()

    def replace_all(self, values: Iterable[str]) -> None:
        with self._lock:
            self._secrets.clear()
            self._secrets.update(v for v in values if v)

    def redact(self, text: str) -> str:
        # Longest-first: a secret that is a strict prefix of another must not
        # be replaced first, or the longer secret's suffix leaks
        # ({"abc123", "abc123xyz"} on "abc123xyz" -> "[REDACTED]xyz").
        for secret in sorted(self.snapshot(), key=len, reverse=True):
            if secret in text:
                text = text.replace(secret, REDACTED)
        return text


SECRET_REGISTRY = SecretRegistry()


def register_config_secrets(config) -> None:
    """Register all env-carried secrets so the shared filter can redact them."""
    SECRET_REGISTRY.add(config.papra_api_key)
    SECRET_REGISTRY.add(config.llm_api_key)
    SECRET_REGISTRY.add(config.admin_password)


class RedactingFilter(logging.Filter):
    def filter(self, record: logging.LogRecord) -> bool:
        message = record.getMessage()
        record.msg = SECRET_REGISTRY.redact(message)
        record.args = None
        if record.exc_info:
            record.exc_text = SECRET_REGISTRY.redact(
                logging.Formatter().formatException(record.exc_info)
            )
        return True


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        payload = {
            "ts": datetime.now(UTC).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        if record.exc_info:
            payload["exc_info"] = record.exc_text or self.formatException(record.exc_info)
        return json.dumps(payload, ensure_ascii=False)


def setup_logging(store=None) -> None:
    """Install redacted JSON-line logging on stdout.

    ``store`` is accepted for caller compatibility and ignored: logs are emitted
    exclusively to stdout and never written to SQLite.
    """
    del store
    root = logging.getLogger()
    root.handlers.clear()
    root.setLevel(logging.INFO)

    stream = logging.StreamHandler(sys.stdout)
    stream.setFormatter(JsonFormatter())
    stream.addFilter(RedactingFilter())
    root.addHandler(stream)
