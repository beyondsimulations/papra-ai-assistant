# Extraction ownership: host-side verification

Papra owns original files, documents, organisations, tags and human editing.
Kreuzakt is the intended sole extractor and search index. There are **three
potential writers** of Papra content: Papra's extraction, the suite's legacy OCR
worker, and the Kreuzakt bridge. Disabling legacy workers alone does not disable
Papra. Bridge content writeback may be off without violating sole extraction;
this preflight is not a bridge delivery or metadata-automation gate.

## Run on the Docker host (not inside the companion)

Use the normal suite invocation configuration, with `PAPRA_LEGACY_WORKERS=false`,
and explicitly identify the Papra container and its direct published origin:

```sh
papra-suite preflight --papra-container papra-ai-assistant-papra-1 \
  --papra-url http://127.0.0.1:12210 --json
```

The container name is an example, never an implicit default. `--papra-url` can be
omitted only when `PAPRA_BASE_URL` is already the direct literal-loopback HTTP
origin. The regular configuration loader still requires its normal settings;
none of its API keys or admin secrets are sent by this probe. No SQLite access,
IMAP, model call, Kreuzakt call, migration, upload or content write is performed.
Existing `check` and `check --json` remain network-free and unchanged. This is a
separate command, **not** a startup gate or whole-deployment-readiness check.

Host prerequisites: Docker CLI, an accessible local Unix-socket Docker context,
and a loopback-only published Papra `1221/tcp` binding. No dependency is added to
the companion, and **no Docker socket should be exposed to it**. This Unix-host
implementation refuses unsupported/unverifiable contexts (including npipe),
SSH/TCP contexts and any `DOCKER_HOST` override. No trust override is provided.
Use the local Docker context rather than an SSH-forwarded Docker endpoint.

Only literal `127.0.0.1` or `[::1]`, an explicit port and HTTP are accepted.
DNS names, tailnet/reverse-proxy/compose-network URLs, userinfo, path prefixes,
queries, fragments, redirects, wildcard or ambiguous port bindings cannot prove
container-to-origin correspondence and fail closed. A host-direct loopback
binding is needed for positive proof; a matching public version alone cannot
identify a container. Do not republish production services without operator approval.

## What PASS proves

All are required in a single invocation:

1. Read-only `docker context inspect` identifies a local Unix socket. Subsequent
   commands pin that verified endpoint with `--host unix:///…`, not the mutable
   context name. Selector/TLS environment is removed from those daemon reads.
   Initial `DOCKER_HOST` overrides are refused. The normal Docker operator/host
   trust model applies; this is not cryptographic attestation or malicious-root
   defense.
2. `docker container inspect` identifies an actually running, nonrestarting
   container. `docker image inspect` must have an `Id` matching the container's
   actual `Image`, and `RepoDigests` must contain the exact measured repository
   digest below. The tag/declaration in `Config.Image` is not proof.
3. Actual published container port metadata matches the requested direct loopback
   origin on backend `1221/tcp`, without competing bindings at the requested port.
4. Credential-free `GET /api/config` returns strict, bounded JSON with the measured
   version and git commit. The client disables environment proxies and redirects,
   requests identity encoding, rejects compressed/non-JSON responses, and applies
   a hard overall deadline covering connect, response headers (including 1xx)
   and body, plus bounded raw (not decompressed) body reads. Timeout cancellation
   closes the async response/client; there is no background worker left running.
   No default authenticated Papra client is used.
5. Container `Config.Entrypoint` and `Config.Cmd` exactly match the pinned image
   inspection defaults, including valid types and explicitly present keys. Working
   directory and user must also match. Custom wrappers/commands, startup search
   paths and runtime injection environment (Node, pnpm/corepack, loader and shell
   hooks) cannot establish measured semantics: those environment values must
   exactly match the trusted image baseline. Missing metadata is not guessed.
   Only image-declared volume destinations may be mounted, with bind/volume
   types; unknown, code/config/entrypoint or other unmeasured mounts are refused
   before HTTP as `container_launch_unknown`. The actual pinned image declares
   **no volumes**, so **all mounts on this pin are unsupported**, even apparently
   ordinary data mounts. We do not guess a safe directory allowlist.
6. Under those checked default-launch preconditions, running `Config.Env` has **exactly one**
   `DOCUMENTS_CONTENT_EXTRACTION_ENABLED=false`. Absent means **enabled** on the
   measured release; exactly `true` also means enabled; duplicates, invalid or
   differently cased values mean unknown. No file/example/declaration or similarly
   named variable is substituted as evidence.
7. A second container inspection after HTTP has identical identity, image, state
   (including `StartedAt`), configuration/environment, mounts and network bindings.
8. `PAPRA_LEGACY_WORKERS=false` in **this invocation's configuration**. The default
   remains true and intentionally fails. This is not proof of an already-running
   suite daemon's configuration; operators must separately establish that.

JSON has exactly `result`, `papra_extraction`, `reason`, `legacy_workers`, `scope`.
Only complete disabled proof with legacy workers off yields `PASS`/exit 0. All
other outcomes yield `FAIL`/exit 2, with extraction `enabled`, `unknown` or
`unavailable` as supported by the evidence. Reasons are fixed bounded codes;
raw Docker metadata, process stderr, API payloads and config values are never
printed. Docker stdout is bounded while reading and subprocesses are timed out,
killed/reaped on refusal. A refusal does not change anything to fix the condition.

This is a **point-in-time configuration snapshot**. It does not prevent changes
immediately afterwards, atomically attest application memory or the running process, drain in-flight
jobs, demonstrate future queue progress or approve deployment. The positive
configuration inference relies on measured image/default-launch semantics and
the checked launch restrictions, not an app.env declaration or a read of process
environment. Docker exec, process-environment reads and extra Docker permissions
are not used. Operator changes to container files outside inspect metadata are
outside the Docker operator/host trust boundary. No service is
restarted or disabled by this command. Real disable/recreate operations require
operator approval; do not change shared scratch Compose merely to obtain PASS.

## Measured semantics and API limits

The supported build is the image pinned in `docker-compose.test.yml`:

- `ghcr.io/papra-hq/papra@sha256:d1f596a35332ad04d8a69d88a5e19bc82acd47f2bc2fe687dd2145b1ef5a8b19`
- public `config.version`: `26.7.1`
- public `config.gitCommitSha`: `3078ac59e953ee9a96e8f5ad7a967ae39e594037`

Historical behavioral evidence is
[`docs/superpowers/probes/2026-11-16-custom-http/README.md`](superpowers/probes/2026-11-16-custom-http/README.md),
its corrections and §2, and `probe_c2_exact.py` in that directory. The real
variable is `DOCUMENTS_CONTENT_EXTRACTION_ENABLED`, **not**
`CONTENT_EXTRACTION_ENABLED` (a historical tail-grep false positive). The probe
records patched text surviving the disabled arm's 90-second observation, versus
the enabled control overwriting it at +2 seconds. Those are historical probe
results, not tests performed by preflight. No probe scripts were rerun here.

`/api/config` exposes build identity, **not an extraction setting** on this pin.
`/openapi.json` and `/docs` were observed during reconnaissance to return SPA HTML
200, not a schema. No verified extraction-setting HTTP endpoint exists in our
measured evidence; preflight does not invent one. A different/unknown image or
public build cannot establish these environment semantics and is refused.

Disabling Papra can mean **no text**, rather than wrong text, if downstream OCR
fails; historical probes establish that distinction, not queue progress. Read
existing `papra-suite check` index/job diagnostics (including extraction-empty
and delivery-blocked) for existing state; this command invents no failure counts
and does not inspect the state database. It does not prove that every document
has text, or that discovery, retries, backups or human-edit protection are ready.

See [slice10 evidence](../tasks/extraction-ownership-evidence.md). Production is
still blocked; review and later operational verification are required.
