# AGENTS.md — OPL Mirror (`opl-mirror`)

## Purpose & Boundaries

`opl-mirror` is a standalone, zero-dependency release-aware software distribution and artifact caching edge gateway written in pure Go 1.23+. It powers edge distribution in the One Person Lab delivery architecture while remaining 100% vendor-neutral and deployable by any external project via declarative `opl_mirror_routes.v2` JSON configuration.

### Package Responsibilities

- `cmd/opl-mirror/`: CLI flag parsing, `OPL_MIRROR_*` / `DL_CACHE_*` / `OPL_DL_*` environment compatibility, `-validate-routes` check, `SIGHUP` zero-downtime hot reload, and 5-minute disk reconciliation ticker.
- `internal/config/`: Declarative route schema compiler (`opl_mirror_routes.v2`, `dl_cache_routes.v2`, `opl_dl_routes.v1`), fixed-authority SSRF validation, and automatic prewarm task synthesis.
- `internal/cache/`: Two-tier (`Hot` / `Heavy`) on-disk store, zero-disk-read RAM `cacheIndex`, `io.ReaderFrom` `sendfile(2)` & `X-Accel-Redirect` zero-copy delivery, `Keep-Latest-N` SemVer/CalVer pruning, and optional GitHub API read-only token `401` fail-open retry.
- `internal/router/`: Multi-protocol routing (`github_release` with Ed25519-preserving Sparkle `appcast.xml` rewrite, `oci_public`, `raw_tree`, `channels`, `template`, and `/download/<id>` platform resolvers).
- `internal/prewarm/`: Two-wave bounded worker pool (`workers=4`), structured `channel_manifest` (`mirror_base_path` + `*_asset`) pointer discovery, 1-byte `Range: bytes=0-0` immutable renewal, and debounced `POST /_/prewarm` webhook queue.
- `internal/guardrails/`: Global token-bucket egress rate limiter and per-IP concurrent connection guard.
- `internal/telemetry/`: `/healthz` JSON snapshot and `/metrics` Prometheus/OpenMetrics exporter.
- `internal/providers/`: Pluggable `Provider` / `Backend` interfaces and optional `runtimedeps` SHA-256 digest-locked provider.

## Mandatory Engineering Red Lines

1. **Zero External Dependencies**: Do not add third-party modules to `go.mod`. Keep the entire binary strictly on the Go standard library.
2. **Zero Tenant or Private Disclosure**: Never hardcode private domains, server IPs, account identifiers, local `/Users/...` paths, or secrets in Go code, tests, or documentation. Always use RFC 2606 (`*.example.com`) and RFC 5737 (`192.0.2.0/24`, `198.51.100.0/24`, `203.0.113.0/24`) placeholders.
3. **SSRF & Digest Invariants**: Every upstream template must enforce a fixed literal HTTPS authority (plain HTTP allowed strictly for loopback tests). Never weaken `IsAllowedUpstreamTemplateURL` or SHA-256 verification before atomic file rename.

## Local Verification Commands

```bash
gofmt -w .
go vet ./...
go test -race -v -count=1 ./...
CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /tmp/opl-mirror ./cmd/opl-mirror
/tmp/opl-mirror -routes-file configs/examples/full-multi-product.json -validate-routes
```
