# Security policy

## Reporting a vulnerability

Do not open a public issue for a suspected vulnerability.

Report it privately through GitHub's private vulnerability reporting on this
repository:

1. Open the repository's **Security** tab.
2. Select **Report a vulnerability** (GitHub Security Advisories), or open
   <https://github.com/flying-wedge/camel-kafka-publisher/security/advisories/new>.

This opens a private advisory visible only to you and the repository
maintainers. Include:

- affected version or commit,
- a minimal reproduction,
- impact assessment, and
- any suggested fix.

If GitHub private vulnerability reporting is unavailable to you, open a minimal
public issue asking the maintainers for a private contact channel; do not
include vulnerability details or exploit steps in a public issue. If the
maintainers later publish a monitored security mailbox, it will be listed here.
Do not send sensitive details to an unverified address.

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
- Vulnerabilities are reported privately through GitHub Security Advisories;
  do not disclose them in public issues.
- OIDC protects the machine API; the browser dashboard still uses the local
  user store. Put the dashboard behind ingress SSO/VPN or add an OAuth2 client
  login flow when browser SSO is required.
- Dependency, SBOM, static-analysis, IaC, DAST and container scans run in CI.

## Residual risks

See the "Residual risk" section of `README.md`. In summary: the default
idempotency store is process-local, the DLQ fallback is a local file store,
rate limiting and login lockout are per instance, HTTP sessions are per pod
(sticky ingress affinity only reduces cross-replica routing), and Schema
Registry support is not implemented.
