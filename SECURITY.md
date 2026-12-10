# Security Policy

## Supported Versions

Security fixes are applied to the latest release on the `main` branch.

| Version | Supported |
| :--- | :--- |
| `main` / `0.1.x` | Yes |

## Security Boundaries & Design Guarantees

1. **Fixed-Authority SSRF Prevention**: All declarative route upstreams (`upstream_base` and `template.upstream`) are validated at compile time to enforce fixed literal `https` authorities without variable placeholders in the host or credentials.
2. **Digest & Signature Integrity**:
   - Sparkle `appcast.xml` enclosure URL rewriting modifies only the mirror URL prefix while leaving `sparkle:edSignature` and payload byte lengths untouched.
   - OCI `v2` manifests/blobs and `runtime_deps` artifacts verify `sha256` digests before atomic commit to disk.
3. **Credential Isolation**:
   - Optional read-only GitHub API tokens (`-github-token-file`) are sent strictly to trusted GitHub REST API origins, automatically stripped across cross-host redirects, and fail open to anonymous requests on `HTTP 401`.
   - Remote `POST /_/prewarm` triggers require constant-time Bearer token authentication (or loopback origin when unconfigured).
   - Never commit `.token` files, API keys, or private endpoint configurations to version control.

## Reporting a Vulnerability

Please **do not** open public GitHub issues for suspected security vulnerabilities (such as SSRF bypasses, path traversal, cache poisoning, or credential leakage).

Report vulnerabilities privately via **GitHub Security Advisories** (`Security` tab -> `Report a vulnerability`) on this repository so we can coordinate a fix and disclosure timeline.
