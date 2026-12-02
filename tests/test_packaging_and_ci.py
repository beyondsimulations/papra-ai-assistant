"""Contract tests for production packaging, graceful shutdown lock release,
Bifrost-ready Compose/env templates, Atlas deployment runbook, and GitHub Actions CI.
"""

from __future__ import annotations

import asyncio
import contextlib
import os
import re
import signal
import tomllib
from pathlib import Path

import pytest

from papra_suite.__main__ import STOP_SIGNALS, run_serve
from papra_suite.config import load_config
from papra_suite.dashboard import run_dashboard_listener
from papra_suite.instance_lock import InstanceLockError, instance_lock
from papra_suite.store import Store
from tests.test_config import BASE_ENV

REPO_ROOT = Path(__file__).resolve().parent.parent

FORBIDDEN_PERSONAL_OR_SECRET_PATTERNS = (
    re.compile(r"(?<!\.example)\.ts\.net\b", re.IGNORECASE),
    re.compile(r"beyondsimulations", re.IGNORECASE),
    re.compile(r"\bsk-[A-Za-z0-9]{16,}"),
    re.compile(r"\bghp_[A-Za-z0-9]{16,}"),
    re.compile(r"\bpapra_[A-Za-z0-9]{24,}"),
)


def _extract_yaml_block(text: str, section_header: str, *, indent: int = 0) -> str:
    """Extract a YAML mapping block starting at `<indent><section_header>:` until next sibling."""
    prefix = " " * indent
    lines = text.splitlines()
    start = None
    for idx, line in enumerate(lines):
        if line == f"{prefix}{section_header}:" or line.startswith(f"{prefix}{section_header}: "):
            start = idx + 1
            break
    assert start is not None, f"missing YAML block {section_header!r} at indent {indent}"
    collected: list[str] = []
    for line in lines[start:]:
        stripped = line.lstrip(" ")
        if not stripped or stripped.startswith("#"):
            collected.append(line)
            continue
        line_indent = len(line) - len(stripped)
        if line_indent <= indent:
            break
        collected.append(line)
    return "\n".join(collected)


def _extract_yaml_env_map(service_block: str) -> dict[str, str]:
    """Parse `environment:` mapping or list entries from a Compose service block."""
    env_block = _extract_yaml_block(service_block, "environment", indent=4)
    result: dict[str, str] = {}
    for line in env_block.splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        if stripped.startswith("- "):
            item = stripped[2:].strip().strip("'\"")
            key, _, val = item.partition("=")
            result[key.strip()] = val.strip()
        elif ":" in stripped:
            key, _, val = stripped.partition(":")
            result[key.strip()] = val.strip().strip("'\"")
    return result


def _extract_yaml_list(block: str, key: str, *, indent: int = 4) -> list[str]:
    """Extract inline `[a, b]` or block `- item` YAML list under `key:`."""
    prefix = " " * indent
    lines = block.splitlines()
    for idx, line in enumerate(lines):
        if line.startswith(f"{prefix}{key}:"):
            rest = line.split(":", 1)[1].strip()
            if rest.startswith("[") and rest.endswith("]"):
                inner = rest[1:-1].strip()
                if not inner:
                    return []
                return [part.strip().strip("'\"") for part in inner.split(",")]
            items: list[str] = []
            for sub in lines[idx + 1 :]:
                stripped = sub.strip()
                if not stripped or stripped.startswith("#"):
                    continue
                sub_indent = len(sub) - len(sub.lstrip(" "))
                if sub_indent <= indent:
                    break
                if stripped.startswith("- "):
                    items.append(stripped[2:].strip().strip("'\""))
            return items
    raise AssertionError(f"missing YAML list {key!r} at indent {indent}")


def _parse_env_file(text: str) -> dict[str, str]:
    """Parse KEY=VALUE lines from an env file, ignoring comments and blank lines."""
    env: dict[str, str] = {}
    for line in text.splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        key, sep, value = stripped.partition("=")
        assert sep == "=", f"malformed env line: {line!r}"
        env[key.strip()] = value.strip().strip("'\"")
    return env


def _resolve_compose_value(raw: str, env_values: dict[str, str]) -> str:
    """Resolve Docker Compose `${VAR:?msg}` and `${VAR:-default}` expressions."""

    def _replace(match: re.Match[str]) -> str:
        name = match.group("name")
        op = match.group("op")
        arg = match.group("arg") or ""
        val = env_values.get(name, "")
        if op == ":?":
            assert val, f"required Compose variable {name} is unset/empty ({arg})"
            return val
        if op == ":-":
            return val if val else arg
        return val

    return re.sub(
        r"\$\{(?P<name>[A-Z][A-Z0-9_]*)(?:(?P<op>:\?|:-)(?P<arg>[^}]*))?\}",
        _replace,
        raw,
    )


def _test_compose_kreuzakt_image() -> str:
    text = (REPO_ROOT / "docker-compose.test.yml").read_text(encoding="utf-8")
    match = re.search(
        r"^\s+image:\s+(ghcr\.io/anaisbetts/kreuzakt@sha256:[0-9a-f]+)\s*$", text, re.M
    )
    assert match is not None, "could not find pinned kreuzakt digest in docker-compose.test.yml"
    return match.group(1)


def _dockerfile_logical_instructions(dockerfile: str) -> list[str]:
    """Return non-comment Dockerfile instructions with backslash continuations joined."""
    instructions: list[str] = []
    pending = ""
    for line in dockerfile.splitlines():
        stripped = line.strip()
        if not pending and (not stripped or stripped.startswith("#")):
            continue
        if stripped.startswith("#"):
            continue
        if stripped.endswith("\\"):
            pending = f"{pending} {stripped[:-1].strip()}".strip()
        else:
            full = f"{pending} {stripped}".strip()
            instructions.append(full)
            pending = ""
    if pending:
        instructions.append(pending)
    return instructions


def test_pyproject_installable_cli_and_dependencies():
    pyproject = tomllib.loads((REPO_ROOT / "pyproject.toml").read_text(encoding="utf-8"))

    assert pyproject["build-system"]["requires"] == ["setuptools>=68"]
    assert pyproject["build-system"]["build-backend"] == "setuptools.build_meta"
    assert pyproject["project"]["scripts"]["papra-suite"] == "papra_suite.__main__:main"

    req_lines = [
        line.strip()
        for line in (REPO_ROOT / "requirements.txt").read_text(encoding="utf-8").splitlines()
        if line.strip() and not line.strip().startswith("#")
    ]
    assert pyproject["project"]["dependencies"] == req_lines
    assert pyproject["tool"]["setuptools"]["packages"]["find"]["include"] == ["papra_suite*"]


def test_dockerfile_non_root_locked_and_healthcheck_in_order():
    dockerfile = (REPO_ROOT / "Dockerfile").read_text(encoding="utf-8")
    instructions = _dockerfile_logical_instructions(dockerfile)

    def _find_index(predicate, label: str) -> int:
        matches = [i for i, inst in enumerate(instructions) if predicate(inst)]
        assert matches, f"missing Dockerfile instruction: {label}"
        return matches[0]

    idx_from = _find_index(lambda s: s == "FROM python:3.12-slim", "FROM python:3.12-slim")
    idx_sqlite = _find_index(
        lambda s: "apt-get install -y --no-install-recommends sqlite3" in s
        and "rm -rf /var/lib/apt/lists/*" in s,
        "apt-get install sqlite3",
    )
    idx_lock = _find_index(
        lambda s: "pip install --no-cache-dir --require-hashes -r requirements-prod.lock.txt" in s,
        "pip install --require-hashes",
    )
    idx_pkg = _find_index(
        lambda s: "pip install --no-cache-dir --no-deps ." in s,
        "pip install --no-deps .",
    )
    idx_user = _find_index(lambda s: s == "USER 1000:1000", "USER 1000:1000")
    idx_health = _find_index(
        lambda s: s.startswith("HEALTHCHECK ")
        and "http://127.0.0.1:8080/healthz" in s
        and "urllib.request.urlopen" in s,
        "HEALTHCHECK /healthz",
    )
    idx_cmd = _find_index(
        lambda s: s == 'CMD ["papra-suite", "serve"]',
        'CMD ["papra-suite", "serve"]',
    )

    assert idx_from == 0
    assert idx_from < idx_sqlite < idx_lock < idx_pkg < idx_user < idx_health < idx_cmd

    user_lines = [inst for inst in instructions if inst.startswith("USER ")]
    assert user_lines == ["USER 1000:1000"], (
        f"expected single non-root USER 1000:1000, got {user_lines}"
    )
    assert 'VOLUME ["/app/data"]' in instructions
    assert "/app/data" in dockerfile
    assert "curl" not in dockerfile.lower()


def test_dockerignore_excludes_secrets_and_dev_artifacts():
    dockerignore = (REPO_ROOT / ".dockerignore").read_text(encoding="utf-8")
    entries = {
        line.strip()
        for line in dockerignore.splitlines()
        if line.strip() and not line.strip().startswith("#")
    }
    expected = {
        ".git",
        ".venv",
        ".worktrees",
        "tests",
        "docs",
        "tasks",
        "**/__pycache__",
        "**/*.py[cod]",
        ".pytest_cache",
        ".ruff_cache",
        ".env*",
        "**/*.db*",
        "**/*.egg-info",
    }
    missing = expected - entries
    assert not missing, f".dockerignore missing entries: {sorted(missing)}"


def test_compose_production_contract_and_isolation():
    compose_path = REPO_ROOT / "compose.production.yml"
    compose = compose_path.read_text(encoding="utf-8")

    assert "container_name:" not in compose
    assert "DOCUMENTS_CONTENT_EXTRACTION_ENABLED=false" in compose

    services_block = _extract_yaml_block(compose, "services", indent=0)
    suite_block = _extract_yaml_block(services_block, "papra-suite", indent=2)
    kreuzakt_block = _extract_yaml_block(services_block, "kreuzakt", indent=2)

    # papra-suite service: 0.0.0.0 inside bridge container, loopback-only on Atlas host
    assert re.search(r"^    build:\s+\.\s*$", suite_block, re.M)
    assert re.search(r'^    user:\s+["\']?1000:1000["\']?\s*$', suite_block, re.M)
    assert re.search(r"^    restart:\s+unless-stopped\s*$", suite_block, re.M)
    assert re.search(r"^    stop_grace_period:\s+30s\s*$", suite_block, re.M)

    suite_env = _extract_yaml_env_map(suite_block)
    assert suite_env["DATA_DIR"] == "/app/data"
    assert suite_env["PAPRA_LEGACY_WORKERS"] == "false"
    assert suite_env["PAPRA_DASHBOARD_ENABLED"] == "true"
    assert suite_env["DASHBOARD_COOKIE_SECURE"] == "true"
    assert suite_env["DASHBOARD_BIND"] == "0.0.0.0:8080"
    assert suite_env["PAPRA_MCP_HOST"] == "0.0.0.0"
    assert suite_env["PAPRA_MCP_PORT"] == "8765"
    assert suite_env["PAPRA_KREUZAKT_URL"] == "http://kreuzakt:3000"
    assert "${PAPRA_APPROVED_MODEL_ORIGIN:?" in suite_env["PAPRA_APPROVED_MODEL_ORIGIN"]
    assert "${PAPRA_BASE_URL:?" in suite_env["PAPRA_BASE_URL"]
    assert "${PAPRA_API_KEY:?" in suite_env["PAPRA_API_KEY"]
    assert "${ADMIN_PASSWORD:?" in suite_env["ADMIN_PASSWORD"]
    for key in (
        "PAPRA_ALLOWED_SENDERS",
        "PAPRA_MCP_URL",
        "PAPRA_PUBLIC_URL",
        "PAPRA_INDEX_CONTENT_DELIVERY",
        "PAPRA_INDEX_METADATA_DELIVERY",
    ):
        assert key in suite_env, f"papra-suite missing env var {key}"
    assert suite_env["PAPRA_PUBLIC_URL"] == "${PAPRA_PUBLIC_URL:-}"
    assert suite_env["SWEEP_INTERVAL_S"] == "${SWEEP_INTERVAL_S:-0}"

    suite_ports = _extract_yaml_list(suite_block, "ports", indent=4)
    assert suite_ports == [
        "127.0.0.1:${DASHBOARD_HOST_PORT:-8080}:8080",
        "127.0.0.1:${MCP_HOST_PORT:-8765}:8765",
    ]
    assert all(p.startswith("127.0.0.1:") for p in suite_ports)

    suite_volumes = _extract_yaml_list(suite_block, "volumes", indent=4)
    assert "suite-data:/app/data" in suite_volumes
    suite_networks = _extract_yaml_list(suite_block, "networks", indent=4)
    assert set(suite_networks) == {"indexnet", "papra"}

    # kreuzakt service: pinned digest, amd64, unpublished, indexnet-only, Bifrost required
    expected_image = _test_compose_kreuzakt_image()
    assert re.search(rf"^    image:\s+{re.escape(expected_image)}\s*$", kreuzakt_block, re.M)
    assert re.search(r"^    platform:\s+linux/amd64\s*$", kreuzakt_block, re.M)
    assert re.search(r"^    restart:\s+unless-stopped\s*$", kreuzakt_block, re.M)
    assert not re.search(r"^\s+ports:", kreuzakt_block, re.M), "kreuzakt must NEVER publish ports"
    assert _extract_yaml_list(kreuzakt_block, "networks", indent=4) == ["indexnet"]
    assert "kreuzakt-data:/data" in _extract_yaml_list(kreuzakt_block, "volumes", indent=4)

    kz_env = _extract_yaml_env_map(kreuzakt_block)
    assert kz_env["DATA_DIR"] == "/data"
    assert "${BIFROST_BASE_URL:?" in kz_env["OCR_VLM_BASE_URL"]
    assert "${BIFROST_BASE_URL:?" in kz_env["OPENAI_BASE_URL"]
    assert "${BIFROST_API_KEY" in kz_env["OCR_VLM_API_KEY"]
    assert "${BIFROST_API_KEY" in kz_env["OPENAI_API_KEY"]
    assert "${BIFROST_OCR_MODEL" in kz_env["OCR_VLM_MODEL"]
    assert "${BIFROST_TEXT_MODEL" in kz_env["METADATA_LLM_MODEL"]

    # Top-level volumes and networks
    volumes_block = _extract_yaml_block(compose, "volumes", indent=0)
    assert re.search(r"^  suite-data:", volumes_block, re.M)
    assert re.search(r"^  kreuzakt-data:", volumes_block, re.M)

    networks_block = _extract_yaml_block(compose, "networks", indent=0)
    assert re.search(r"^  indexnet:", networks_block, re.M)
    papra_net = _extract_yaml_block(networks_block, "papra", indent=2)
    assert re.search(r"^    external:\s+true\s*$", papra_net, re.M)
    assert "${PAPRA_NETWORK:?" in papra_net


def test_env_production_example_and_compose_load_cleanly_through_load_config():
    compose = (REPO_ROOT / "compose.production.yml").read_text(encoding="utf-8")
    env_example = (REPO_ROOT / ".env.production.example").read_text(encoding="utf-8")

    referenced_vars = set(re.findall(r"\$\{([A-Z][A-Z0-9_]*)", compose))
    env_values = _parse_env_file(env_example)

    missing = referenced_vars - set(env_values)
    assert not missing, f".env.production.example missing variables from compose: {sorted(missing)}"
    assert "DOCUMENTS_CONTENT_EXTRACTION_ENABLED=false" in env_example
    assert env_values["PAPRA_MCP_URL"] == "https://atlas.example.ts.net:8765"
    assert env_values["DASHBOARD_HOST_PORT"] == "8080"
    assert env_values["MCP_HOST_PORT"] == "8765"
    assert "PAPRA_PUBLIC_URL" in env_values
    assert env_values["SWEEP_INTERVAL_S"] == "0"
    assert "421" in env_example

    services_block = _extract_yaml_block(compose, "services", indent=0)
    suite_block = _extract_yaml_block(services_block, "papra-suite", indent=2)
    suite_env_raw = _extract_yaml_env_map(suite_block)
    resolved_env = {
        key: _resolve_compose_value(val, env_values) for key, val in suite_env_raw.items()
    }

    config = load_config(resolved_env)
    assert config.data_dir == Path("/app/data")
    assert config.legacy_workers is False
    assert config.dashboard_enabled is True
    assert config.dashboard_cookie_secure is True
    assert config.dashboard_host == "0.0.0.0"
    assert config.dashboard_port == 8080
    assert config.mcp_host == "0.0.0.0"
    assert config.mcp_port == 8765
    assert config.mcp_url == "https://atlas.example.ts.net:8765"
    assert config.papra_public_url == ""
    assert config.sweep_interval_s == 0
    assert config.approved_model_origin == "https://bifrost.example.ts.net"
    assert config.kreuzakt_base_url == "http://kreuzakt:3000"


def test_deployment_runbook_covers_operations_without_raw_sql_queries():
    runbook = (REPO_ROOT / "docs" / "deployment.md").read_text(encoding="utf-8")

    for required in (
        "chown -R 1000:1000",
        "/app/data",
        "DOCUMENTS_CONTENT_EXTRACTION_ENABLED=false",
        "tailscale serve",
        "127.0.0.1:8080",
        "127.0.0.1:8765",
        "papra-suite mcp --enable --allow-nonloopback --yes-i-mean-it",
        "Funnel",
        "Bifrost",
        "papra-suite model-preflight",
        "rm -f /app/data/state-backup.db",
        "-cmd '.timeout 5000'",
        "VACUUM INTO",
        "chown -R 1000:1000 /tmp/papra-restore-check",
        "papra-suite check",
        "papra-suite ledger --status",
        "Uptime Kuma",
        ":8443/healthz",
        ":8443/readyz",
        "Mattermost",
        "papra-suite orgs add --papra-org-id",
        "backfill",
        "SWEEP_INTERVAL_S=0",
        "SWEEP_INTERVAL_S=300",
    ):
        assert required in runbook, (
            f"docs/deployment.md missing required operational detail: {required!r}"
        )

    # Step 1.1 must list PAPRA_MCP_URL and BIFROST_API_KEY alongside the other placeholders.
    step1_match = re.search(r"## 1\. First-Time Deploy.*?(?=\n## 2\.)", runbook, re.S)
    assert step1_match is not None, "missing Section 1"
    step1 = step1_match.group(0)
    assert "PAPRA_MCP_URL" in step1
    assert "BIFROST_API_KEY" in step1

    # Section 3 (Tailscale & MCP) must use `up -d --force-recreate papra-suite` so `.env` reloads
    # AND `serve` restarts to pick up `mcp --enable` even when `.env` has not changed since Step 1.
    sec3_match = re.search(r"## 3\. Tailscale Exposure.*?(?=\n## 4\.)", runbook, re.S)
    assert sec3_match is not None, "missing Section 3"
    sec3 = sec3_match.group(0)
    assert "docker compose -f compose.production.yml up -d --force-recreate papra-suite" in sec3
    assert "docker compose -f compose.production.yml restart papra-suite" not in sec3
    assert "PAPRA_MCP_URL" in sec3

    # Ordering checks for critical runbook steps.
    assert runbook.index("papra-suite orgs add --papra-org-id") < runbook.index(
        "papra-suite backfill --limit 10"
    )
    assert runbook.index("SWEEP_INTERVAL_S=0") < runbook.index("SWEEP_INTERVAL_S=300")
    assert runbook.index("papra-suite backfill --limit 10") < runbook.index("SWEEP_INTERVAL_S=300")
    assert runbook.index("chown -R 1000:1000 /tmp/papra-restore-check") < runbook.index(
        "papra-suite check && papra-suite ledger --status"
    )
    assert runbook.index("rm -f /app/data/state-backup.db") < runbook.index(
        "VACUUM INTO '/app/data/state-backup.db'"
    )

    # Pre-Launch Archive Checklist step 6 must instruct `up -d` (not `restart`) for .env changes
    # and raise SWEEP_INTERVAL_S=300 after backfill completes.
    step6_match = re.search(
        r"6\.\s+\*\*Reconcile & enable delivery\*\*:(.*?)(?=\n7\.\s|\Z)", runbook, re.S
    )
    assert step6_match is not None, "missing Pre-Launch Archive Checklist step 6"
    step6 = step6_match.group(1)
    assert "PAPRA_INDEX_CONTENT_DELIVERY=true" in step6
    assert "PAPRA_INDEX_METADATA_DELIVERY=true" in step6
    assert "SWEEP_INTERVAL_S=300" in step6
    assert "docker compose -f compose.production.yml up -d" in step6
    assert "does not reload `.env`" in step6
    assert "restart," not in step6
    assert "docker compose -f compose.production.yml restart" not in step6

    # Pre-Launch Archive Checklist step 7 must activate mailboxes via Dashboard while serve holds
    # instance_lock, warn that CLI activate is offline-only (`serve_running`), and note `up -d`
    # for PAPRA_ALLOWED_SENDERS changes.
    step7_match = re.search(r"7\.\s+\*\*Activate mail.*?\*\*:(.*)\Z", runbook, re.S)
    assert step7_match is not None, "missing Pre-Launch Archive Checklist step 7"
    step7 = step7_match.group(1)
    assert "/mailboxes" in step7
    assert "Activate" in step7
    assert "papra-suite mailboxes activate" in step7
    assert "serve_running" in step7
    assert "instance_lock" in step7
    assert "PAPRA_ALLOWED_SENDERS" in step7
    assert "docker compose -f compose.production.yml up -d" in step7

    # No raw SELECT/INSERT/UPDATE/DELETE SQL queries handed to operators.
    assert not re.search(r"sqlite3\b[^\n]*\b(?:SELECT|INSERT|UPDATE|DELETE)\b", runbook, re.I)


def test_no_personal_hostnames_or_real_secrets_in_shipped_ops_files():
    paths = (
        REPO_ROOT / "compose.production.yml",
        REPO_ROOT / ".env.production.example",
        REPO_ROOT / "docs" / "deployment.md",
        REPO_ROOT / ".github" / "workflows" / "ci.yml",
        REPO_ROOT / "Dockerfile",
    )
    for path in paths:
        text = path.read_text(encoding="utf-8")
        for pattern in FORBIDDEN_PERSONAL_OR_SECRET_PATTERNS:
            assert not pattern.search(text), (
                f"forbidden pattern {pattern.pattern!r} matched in {path.name}"
            )


def test_github_actions_ci_workflow_contract():
    ci_path = REPO_ROOT / ".github" / "workflows" / "ci.yml"
    ci_raw = ci_path.read_text(encoding="utf-8")
    ci = "\n".join(
        line
        for line in ci_raw.splitlines()
        if line.strip() and not line.lstrip().startswith("#")
    )

    assert re.search(r"^on:\s*$", ci, re.M) or re.search(r"^on:\s*\[", ci, re.M)
    assert "push" in ci
    assert "pull_request" in ci
    permissions_block = _extract_yaml_block(ci, "permissions", indent=0)
    assert re.search(r"^  contents:\s+read\s*$", permissions_block, re.M)
    assert "actions/setup-python@v5" in ci
    assert "3.12" in ci
    assert "--require-hashes -r requirements-prod.lock.txt" in ci
    assert "-r requirements-dev.txt" in ci
    assert "pip install --no-deps ." in ci
    assert "ruff check ." in ci
    assert "papra-suite --help" in ci
    assert 'pytest -m "not integration"' in ci


@pytest.mark.parametrize("sig", STOP_SIGNALS)
async def test_run_serve_graceful_signal_shutdown_releases_instance_lock(
    tmp_path, monkeypatch, sig
):
    """SIGTERM and SIGINT trigger stop.set(), restore signal handler, and release instance_lock."""
    config = load_config({**BASE_ENV, "DATA_DIR": str(tmp_path)})
    store = Store(tmp_path / "state.db")
    store.migrate()

    started = asyncio.Event()
    observed_stop: dict[str, asyncio.Event] = {}

    async def fake_serve(_cfg, *, stop=None, **_kwargs):
        assert stop is not None
        observed_stop["event"] = stop
        # Lock must be held while serve is active.
        with pytest.raises(InstanceLockError, match="already serving"):
            with instance_lock(tmp_path):
                pytest.fail("instance_lock was not held during serve")
        started.set()
        await stop.wait()

    monkeypatch.setattr("papra_suite.pipeline.serve", fake_serve)

    def sentinel(_signum, _frame):
        pass

    previous_handler = signal.signal(sig, sentinel)
    task = asyncio.create_task(run_serve(config, store=store))
    try:
        await asyncio.wait_for(started.wait(), timeout=5.0)
        os.kill(os.getpid(), sig)
        await asyncio.wait_for(task, timeout=5.0)
        assert observed_stop["event"].is_set(), f"{sig.name} did not trigger stop.set()"
        assert signal.getsignal(sig) is sentinel, (
            f"run_serve did not restore previous {sig.name} handler"
        )
        # Subsequent start must immediately acquire the lock.
        with instance_lock(tmp_path):
            pass
    finally:
        if not task.done():
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        signal.signal(sig, previous_handler)
        store.close()


async def test_dashboard_listener_disables_uvicorn_signal_capture(tmp_path, monkeypatch):
    """run_dashboard_listener must disable uvicorn's signal capture before server.serve()
    so run_serve's SIGTERM/SIGINT handlers drive clean stop.set() shutdown.
    """
    import uvicorn

    config = load_config(
        {**BASE_ENV, "DATA_DIR": str(tmp_path), "PAPRA_DASHBOARD_ENABLED": "true"}
    )
    store = Store(tmp_path / "state.db")
    store.migrate()

    started = asyncio.Event()
    observed_capture: list[object] = []
    uvicorn_hijacked_sigterm: list[bool] = []
    stop_seen_before_exit: list[bool] = []

    async def fake_internal_serve(self, sockets=None):
        observed_capture.append(self.capture_signals)
        uvicorn_hijacked_sigterm.append(signal.getsignal(signal.SIGTERM) == self.handle_exit)
        started.set()
        while not self.should_exit:
            await asyncio.sleep(0.01)
        stop_seen_before_exit.append(stop.is_set())

    monkeypatch.setattr(uvicorn.Server, "_serve", fake_internal_serve)

    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    previous_handler = signal.getsignal(signal.SIGTERM)
    loop.add_signal_handler(signal.SIGTERM, stop.set)

    task = asyncio.create_task(run_dashboard_listener(config, store, stop=stop))
    try:
        await asyncio.wait_for(started.wait(), timeout=5.0)
        os.kill(os.getpid(), signal.SIGTERM)
        # If uvicorn captured SIGTERM instead of our loop handler, server.should_exit
        # would flip while stop is still unset (and uvicorn would exit early).
        await asyncio.wait_for(task, timeout=5.0)
        assert stop.is_set()
        assert uvicorn_hijacked_sigterm == [False]
        assert stop_seen_before_exit == [True]
        assert observed_capture == [contextlib.nullcontext]
    finally:
        loop.remove_signal_handler(signal.SIGTERM)
        signal.signal(signal.SIGTERM, previous_handler)
        if not task.done():
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        store.close()


async def test_mcp_listener_disables_uvicorn_signal_capture(tmp_path, monkeypatch):
    """run_mcp_listener must disable uvicorn's signal capture before server.serve()
    so run_serve's SIGTERM/SIGINT handlers drive clean stop.set() shutdown.
    """
    import uvicorn

    from papra_suite.mcp_server import run_mcp_listener
    from tests.test_mcp_server_auth import OkKreuzakt, OkPapra

    config = load_config(
        {
            **BASE_ENV,
            "DATA_DIR": str(tmp_path),
            "PAPRA_MCP_URL": "https://papra-mcp.example.ts.net",
        }
    )
    store = Store(tmp_path / "state.db")
    store.migrate()

    started = asyncio.Event()
    observed_capture: list[object] = []
    uvicorn_hijacked_sigterm: list[bool] = []
    stop_seen_before_exit: list[bool] = []

    async def fake_internal_serve(self, sockets=None):
        observed_capture.append(self.capture_signals)
        uvicorn_hijacked_sigterm.append(signal.getsignal(signal.SIGTERM) == self.handle_exit)
        started.set()
        while not self.should_exit:
            await asyncio.sleep(0.01)
        stop_seen_before_exit.append(stop.is_set())

    monkeypatch.setattr(uvicorn.Server, "_serve", fake_internal_serve)

    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    previous_handler = signal.getsignal(signal.SIGTERM)
    loop.add_signal_handler(signal.SIGTERM, stop.set)

    task = asyncio.create_task(
        run_mcp_listener(
            config,
            store,
            papra=OkPapra(),
            kreuzakt=OkKreuzakt(),
            stop=stop,
        )
    )
    try:
        await asyncio.wait_for(started.wait(), timeout=5.0)
        os.kill(os.getpid(), signal.SIGTERM)
        # If uvicorn captured SIGTERM instead of our loop handler, server.should_exit
        # would flip while stop is still unset, raising McpListenerDied.
        await asyncio.wait_for(task, timeout=5.0)
        assert stop.is_set()
        assert uvicorn_hijacked_sigterm == [False]
        assert stop_seen_before_exit == [True]
        assert observed_capture == [contextlib.nullcontext]
    finally:
        loop.remove_signal_handler(signal.SIGTERM)
        signal.signal(signal.SIGTERM, previous_handler)
        if not task.done():
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        store.close()
