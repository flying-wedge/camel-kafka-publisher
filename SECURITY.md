# Security policy

## Reporting a vulnerability

> **⚠️ CONFIGURATION REQUIRED BEFORE USE — THIS REPOSITORY IS NOT
> RELEASE-READY AS SHIPPED.** The address below is a deliberately non-working
> placeholder on the reserved `.invalid` domain. Replace
> `security-contact@your-domain.invalid` with a monitored security mailbox
> before publishing, deploying or announcing this project. The release gate
> (`./scripts/lint-infra.sh --release-check`, run by `.github/workflows/release.yml`)
> fails while this placeholder remains, so no release can be published with a
> broken reporting address.

Do not open a public issue for a suspected vulnerability. Email the
maintainers at **security-contact@your-domain.invalid** (PLACEHOLDER — replace
before use) with:

- affected version or commit,
- a minimal reproduction,
- impact assessment, and
- any suggested fix.

You will receive an acknowledgement within three business days. Please allow
time for a coordinated disclosure before publishing details.

## Supported versions

Only the latest minor release line receives security fixes. Older lines are
upgraded by moving to the latest Spring Boot/Apache Camel patch releases.

## Security posture

- The public application port serves only the event API and the admin UI.
- Actuator and Prometheus run on a dedicated management port (8081) that must
  not be routed by a public ingress. Kubernetes uses a NetworkPolicy and a
  restricted Pod Security Standard.
- Machine API clients use stateless HTTP Basic or optional OIDC bearer tokens.
  The dashboard uses a session cookie and CSRF tokens.
- Default local credentials exist only in the `local` profile. Startup fails
  outside local/dev profiles for blank, default or short passwords.
- Uploaded/validated fields are bounded; correlation IDs must match
  `^[A-Za-z0-9._:-]{1,128}$`; dashboard data is rendered with DOM text nodes,
  not `innerHTML`.
- Dependency, SBOM, static-analysis, IaC and container scans run in CI.

## Residual risks

See the "Residual risk" section of `README.md`. In summary: the default
idempotency store is process-local, the DLQ fallback is a local file store,
rate limiting and login lockout are per instance, and Schema Registry support is
not implemented.
