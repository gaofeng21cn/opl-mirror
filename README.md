<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/branding/opl-mirror-logo-dark.webp" />
    <source media="(prefers-color-scheme: light)" srcset="assets/branding/opl-mirror-logo.webp" />
    <img src="assets/branding/opl-mirror-logo.webp" alt="OPL Mirror logo" width="132" decoding="async" />
  </picture>
</p>

<p align="center"><strong>English</strong> | <a href="./README.zh-CN.md">简体中文</a></p>

<h1 align="center">OPL Mirror</h1>

<p align="center"><strong>Release-aware, zero-dependency software distribution and artifact caching edge gateway in pure Go.</strong></p>

OPL Mirror (`opl-mirror`) is a single-binary (~7.5 MiB), zero-external-dependency edge distribution gateway built in pure Go (`~10–18 MiB` runtime RSS). Driven by one declarative JSON configuration (`opl_mirror_routes.v2`), it turns a modest edge VPS (`1–2 GiB RAM`, `20–40 GiB SSD`) into a self-pruning, proactively warmed mirror for **GitHub Releases, macOS Sparkle `appcast.xml` feeds, Electron/Tauri installers, mobile runtime archives, raw Git catalogs, and public GHCR/OCI container layers**.

Built as the edge distribution pillar of the **One Person Lab** delivery architecture (`opl-release` &rarr; `opl-catalog` &rarr; **`opl-mirror`** &rarr; `opl-status`), `opl-mirror` contains **zero framework lock-in** and deploys out of the box for any open-source or commercial software team.

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/branding/opl-mirror-overview-dark.webp" />
    <source media="(prefers-color-scheme: light)" srcset="assets/branding/opl-mirror-overview.webp" />
    <img src="assets/branding/opl-mirror-overview.webp" alt="OPL Mirror Release-Aware Edge Distribution Gateway Overview" width="100%" decoding="async" loading="lazy" />
  </picture>
</p>

## Why OPL Mirror?

Shipping cross-platform software from GitHub Releases and GHCR across global networks exposes a sharp operational gap:

- **Generic reverse proxies (`Nginx` / `Caddy`)** do not understand SemVer or CalVer release retention (`Keep-Latest-N`), cannot rewrite Sparkle `appcast.xml` enclosure URLs without breaking Ed25519 signatures, do not deduplicate `/releases/latest/download/App-1.2.0.dmg` against `/releases/v1.2.0/App-1.2.0.dmg`, cannot exchange short-lived GHCR anonymous OCI pull tokens, and cannot proactively warm release trees from GitHub Release webhooks.
- **Enterprise artifact managers (`Nexus` / `Artifactory` / `Harbor`)** demand gigabytes of JVM, PostgreSQL, and Redis memory—far too heavy for lightweight edge nodes—and do not natively proxy desktop auto-update feeds or bootstrap scripts.

`opl-mirror` bridges that gap with zero runtime dependencies and deterministic disk and bandwidth guardrails.

## Key Capabilities

- **Two-Tier Self-Pruning Disk Store (`Hot` + `Heavy`)**: Isolates high-frequency mutable manifests and install scripts (`Hot`, default `2 GiB`) from multi-hundred-megabyte installers, runtime `.tar.zst` bundles, and OCI blobs (`Heavy`, default `6 GiB`). Automatically prunes superseded releases via `Keep-Latest-N` (supporting seamless CalVer-to-SemVer epoch transitions via `calver_migration_max_major`) and pauses disk writes (`BYPASS-LOW-DISK`) before host free space drops below `-min-free-bytes`.
- **Zero-Disk-Read RAM Index &amp; Kernel `sendfile(2)`**: Serves cache hits (including client `512 KiB` HTTP `Range` speed probes and resumable downloads) directly from an in-memory metadata index (`0` `.meta.json` disk reads per `HIT`), preserves `io.ReaderFrom` for kernel `sendfile(2)` zero-copy transfers, and supports optional Nginx `X-Accel-Redirect` offload.
- **Declarative Multi-Protocol Routing (`opl_mirror_routes.v2`)**:
  - `github_release`: Rewrites Sparkle `appcast.xml` `<enclosure url="...">` prefixes to the mirror origin without altering `sparkle:edSignature`, deduplicates versioned `/latest/download/` assets, and streams `nightly` builds without polluting disk (`BYPASS-NIGHTLY`).
  - `oci_public`: Transparent anonymous token exchange and `sha256` digest-verified caching for public GHCR / OCI `v2` manifests and layer blobs.
  - `raw_tree` &amp; `channels`: Allowlisted raw Git trees and air-gapped or remote release channel manifests (`stable`, `canary`, immutable `snapshots`).
  - `template`: Anchored regex capture routes with fixed-authority SSRF protection and `${PUBLIC_ORIGIN}` script URL rewriting.
  - `direct_downloads`: Smart `/download/<id>` `302` endpoints resolving the latest matching platform asset via GitHub REST API or Atom feed.
  - `runtime_deps`: Optional pluggable `providers.Provider` locking cross-platform CLI dependencies (npm, Homebrew Cask, GitHub Releases) with SHA-256 verification.
- **Two-Wave Concurrent Prewarm &amp; Release Webhooks**: Bounded worker pool (`workers=4`), automatic structured channel pointer discovery (`mirror_base_path` + `*_asset`), lightweight `HEAD` / 1-byte `Range: bytes=0-0` pre-expiry renewal for immutable binaries, debounced `POST /_/prewarm` Bearer webhook with mid-flight rerun guarantee, and optional read-only GitHub API token (`5,000 req/hr`) with automatic `401` fail-open anonymous fallback.
- **Edge Guardrails &amp; Observability**: Global token-bucket egress limiter (`-egress-limit-mbps=140`), per-IP concurrent download guard (`-max-conns-per-ip=8` &rarr; `429`), zero-downtime `SIGHUP` route reload, `/healthz` JSON telemetry, and `/metrics` Prometheus/OpenMetrics exporter.

## Quick Start

```bash
# 1. Build static binary (zero external Go dependencies)
CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o opl-mirror ./cmd/opl-mirror

# 2. Validate a declarative routes file offline
./opl-mirror -routes-file configs/examples/desktop-sparkle-electron.json -validate-routes

# 3. Start OPL Mirror
./opl-mirror \
  -listen 127.0.0.1:18080 \
  -cache-dir ./var/opl-mirror \
  -routes-file configs/examples/desktop-sparkle-electron.json \
  -prewarm-token "replace-with-random-secret"
```

Trigger an asynchronous debounced prewarm sweep from GitHub Actions right after publishing a release:

```bash
curl -fsS -X POST http://127.0.0.1:18080/_/prewarm \
  -H "Authorization: Bearer replace-with-random-secret" \
  -H "Content-Type: application/json" \
  -d '{"repo":"acme-labs/acme-desktop","source":"release:v1.2.0"}'
```

Hot-reload `routes.json` with zero dropped connections:

```bash
kill -HUP $(pidof opl-mirror)
```

## Repository Layout

```text
opl-mirror/
├── cmd/opl-mirror/               # CLI entrypoint, SIGHUP hot-reload, disk reconciliation loop
├── internal/
│   ├── config/                   # opl_mirror_routes.v2 compiler & fixed-authority SSRF validator
│   ├── cache/                    # Hot/Heavy store, RAM index, sendfile/X-Accel-Redirect, Keep-Latest-N pruning
│   ├── router/                   # Multi-protocol router, Sparkle appcast rewrite, /download/<id> redirects
│   ├── prewarm/                  # 2-wave concurrent worker pool, channel pointer discovery, debounced webhook
│   ├── guardrails/               # Global token-bucket egress limiter & per-IP concurrency guard
│   ├── telemetry/                # /healthz JSON snapshot & /metrics Prometheus/OpenMetrics exporter
│   ├── providers/                # Pluggable Provider interface & optional runtimedeps digest-locked plugin
│   └── server/                   # Unified HTTP handler & atomic route reload
├── configs/
│   ├── schema/                   # JSON Schema (opl_mirror_routes.v2.schema.json)
│   └── examples/                 # Minimal CLI, Desktop Sparkle/Electron, and Full Multi-Product configs
└── deploy/                       # systemd, Caddy, Nginx X-Accel-Redirect, and GitHub Actions templates
```

## License

Licensed under the [Apache License, Version 2.0](./LICENSE). See [NOTICE](./NOTICE) for attribution.
