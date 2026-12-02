import json
import logging
import sys

import pytest

from papra_suite import logging_setup
from papra_suite.logging_setup import (
    SECRET_REGISTRY,
    JsonFormatter,
    RedactingFilter,
    setup_logging,
)
from papra_suite.store import Store


@pytest.fixture(autouse=True)
def _isolate_root_logger():
    """Snapshot the root logger's handlers before each test and restore them
    after, so setup_logging's handlers cannot leak into later tests.
    Secret-registry isolation is hoisted to the root conftest.py (one
    mechanism, one place)."""
    root = logging.getLogger()
    saved_handlers = list(root.handlers)
    yield
    root.handlers[:] = saved_handlers


@pytest.fixture
def store(tmp_path):
    store = Store(tmp_path / "state.db")
    store.migrate()
    yield store
    store.close()


def test_ring_buffer_handler_is_not_exported():
    assert not hasattr(logging_setup, "RingBufferHandler")


def test_setup_logging_installs_only_redacted_stdout_json_handler(store, capsys):
    setup_logging(store)
    root = logging.getLogger()
    assert len(root.handlers) == 1
    handler = root.handlers[0]
    assert isinstance(handler, logging.StreamHandler)
    assert handler.stream is sys.stdout
    assert isinstance(handler.formatter, JsonFormatter)
    assert any(isinstance(f, RedactingFilter) for f in handler.filters)

    logging.getLogger("test").warning("watch out")
    assert store.recent_log_lines(limit=10) == []
    line = capsys.readouterr().out.strip().splitlines()[-1]
    payload = json.loads(line)
    assert payload["level"] == "WARNING"
    assert payload["message"] == "watch out"


def test_output_is_json_lines_with_expected_keys(store, capsys):
    setup_logging(store)
    logging.getLogger("test").info("hello %s", "world")
    line = capsys.readouterr().out.strip().splitlines()[-1]
    payload = json.loads(line)
    assert payload["level"] == "INFO"
    assert payload["logger"] == "test"
    assert payload["message"] == "hello world"
    assert "ts" in payload
    # Pin tz-awareness: a naive datetime.now() would emit a local-time ts
    # without a UTC offset.
    assert payload["ts"].endswith("+00:00")


def test_secrets_are_redacted_everywhere(store, capsys):
    SECRET_REGISTRY.add("s3cret-password")
    setup_logging(store)
    logging.getLogger("test").info("login failed for s3cret-password at imap.example.com")
    line = capsys.readouterr().out.strip().splitlines()[-1]
    assert "s3cret-password" not in line
    assert "[REDACTED]" in json.loads(line)["message"]


def test_short_secrets_are_redacted(store, capsys):
    SECRET_REGISTRY.add("abc")
    setup_logging(store)
    logging.getLogger("test").info("login with password=abc failed")
    raw = capsys.readouterr().out
    line = raw.strip().splitlines()[-1]
    assert "abc" not in raw
    assert "[REDACTED]" in json.loads(line)["message"]


def test_json_output_keeps_unicode_readable(store, capsys):
    """ensure_ascii=False must be kept: non-ASCII characters (e.g. an en
    dash) must appear literally in the raw stdout JSON, not as a \u2013
    escape sequence."""
    setup_logging(store)
    logging.getLogger("test").info("Rechnung 42 \u2013 Titel")
    raw = capsys.readouterr().out
    line = raw.strip().splitlines()[-1]
    assert "\u2013" in line  # the literal en dash character
    assert "\\u2013" not in line  # ...not the escaped form


def test_logging_never_writes_to_sqlite_or_depends_on_open_store(store, capsys):
    """Even when passed a store for compatibility, setup_logging writes zero
    rows to SQLite and keeps emitting cleanly after the store is closed."""
    setup_logging(store)
    logging.getLogger("test").info("before close")
    assert store.recent_log_lines(limit=10) == []
    store.close()

    logging.getLogger("test").info("after close")  # must not raise

    out = capsys.readouterr().out
    assert "before close" in out
    assert "after close" in out


def test_exception_text_is_redacted_in_stdout(store, capsys):
    SECRET_REGISTRY.add("sup3r-secret-token")
    setup_logging(store)
    try:
        raise ValueError("connection failed with sup3r-secret-token")
    except ValueError:
        logging.getLogger("test").error("boom", exc_info=True)

    stdout_line = capsys.readouterr().out.strip().splitlines()[-1]
    assert "sup3r-secret-token" not in stdout_line
    payload = json.loads(stdout_line)
    assert "sup3r-secret-token" not in payload["exc_info"]
    assert "[REDACTED]" in payload["exc_info"]
    assert store.recent_log_lines(limit=10) == []


def test_setup_logging_is_idempotent(store, capsys):
    """Pins root.handlers.clear(): without it a second setup_logging call
    duplicates the handler, so each logged line is emitted once per setup call."""
    setup_logging(store)
    setup_logging(store)
    assert len(logging.getLogger().handlers) == 1
    logging.getLogger("test").info("idempotency sentinel line")
    raw = capsys.readouterr().out
    assert raw.count("idempotency sentinel line") == 1
    assert store.recent_log_lines(limit=10) == []


def test_register_config_secrets_adds_all_env_secrets(store, capsys):
    from papra_suite.config import load_config
    from papra_suite.logging_setup import register_config_secrets

    env = {
        "PAPRA_BASE_URL": "http://papra:1221", "PAPRA_API_KEY": "ppapi_env_key_1",
        "LLM_BASE_URL": "https://model.example.test", "LLM_API_KEY": "llm_env_key_2",
        "TITLE_MODEL": "t", "OCR_MODEL": "o", "ADMIN_PASSWORD": "admin_env_pw_3",
    }
    config = load_config(env)
    register_config_secrets(config)
    setup_logging(store)
    logging.getLogger("test").info("keys: ppapi_env_key_1 llm_env_key_2 admin_env_pw_3")
    line = capsys.readouterr().out.strip().splitlines()[-1]
    assert "ppapi_env_key_1" not in line
    assert "llm_env_key_2" not in line
    assert "admin_env_pw_3" not in line
    assert line.count("[REDACTED]") == 3


def test_prefix_secrets_redact_longest_first(store, capsys):
    """Pins the longest-first iteration in SecretRegistry.redact: replacing a
    secret that is a strict prefix of another first leaks the longer secret's
    suffix ({"abc123", "abc123xyz"} on "abc123xyz" -> "[REDACTED]xyz")."""
    SECRET_REGISTRY.add("abc123")
    SECRET_REGISTRY.add("abc123xyz")
    redacted = SECRET_REGISTRY.redact("failed for abc123xyz")
    assert "[REDACTED]" in redacted
    assert "xyz" not in redacted
    assert "abc123" not in redacted
    assert redacted == "failed for [REDACTED]"


def test_secret_registry_snapshot_and_thread_safety():
    import threading

    from papra_suite.logging_setup import SecretRegistry

    registry = SecretRegistry()
    registry.add("alpha-secret")
    registry.add("beta-secret")
    snap = registry.snapshot()
    assert isinstance(snap, tuple)
    assert set(snap) == {"alpha-secret", "beta-secret"}

    # Mutating after snapshot does not affect earlier snapshot
    registry.add("gamma-secret")
    assert "gamma-secret" not in snap
    assert "gamma-secret" in registry.snapshot()

    # Concurrent add(), redact(), and snapshot() across threads must never raise
    errors: list[BaseException] = []
    barrier = threading.Barrier(4)

    def writer(prefix: str) -> None:
        try:
            barrier.wait()
            for idx in range(300):
                registry.add(f"{prefix}-{idx:04d}")
        except BaseException as exc:  # noqa: BLE001
            errors.append(exc)

    def reader() -> None:
        try:
            barrier.wait()
            for idx in range(300):
                _ = registry.snapshot()
                _ = registry.redact(f"payload with w1-{idx:04d} and alpha-secret")
        except BaseException as exc:  # noqa: BLE001
            errors.append(exc)

    threads = [
        threading.Thread(target=writer, args=("w1",)),
        threading.Thread(target=writer, args=("w2",)),
        threading.Thread(target=reader),
        threading.Thread(target=reader),
    ]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=10)
        assert not t.is_alive()

    assert errors == [], f"concurrent SecretRegistry raised: {errors}"

