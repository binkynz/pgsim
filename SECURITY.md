# Security Policy

- **Supported versions:** `pgsim` is currently in pre-release development (`main` / `0.1.0-dev`) with no formal supported release line yet.
- **Reporting vulnerabilities:** Report issues privately via [GitHub Security Advisories](https://github.com/binkynz/pgsim/security/advisories/new). Do not open public issues for security-sensitive reports.
- **Trace safety:** `.trace` v1 files omit raw SQL, auth payloads, and parameter values. Attach only redacted traces and review any custom harness output before sharing.
