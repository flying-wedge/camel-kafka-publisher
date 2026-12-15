#!/usr/bin/env bash
#
# Infrastructure and shell linting gate.
#
# Requires the following tools on PATH (CI installs pinned releases):
#   - shellcheck, hadolint, kubeconform, kube-linter
#
# Prometheus Operator CRs (ServiceMonitor/PodMonitor) are validated against
# the Datree CRDs-catalog registry instead of being skipped as "unknown kinds".
# The ingress is an envsubst template, not a concrete host, and is checked for
# its per-file template marker below.
#
# `--release-check` is a lightweight, tool-free mode used by the release
# workflow: it refuses to publish unless SECURITY.md documents GitHub private
# vulnerability reporting and the ingress has no literal example-domain host.
#
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "${root}"

if [[ "${1:-}" == "--release-check" ]]; then
    echo "[lint] release readiness: vulnerability reporting"
    if ! grep -qiE 'security/advisories|Report a vulnerability' SECURITY.md; then
        echo "SECURITY.md does not document GitHub private vulnerability reporting." >&2
        echo "Document the repository's Security Advisories 'Report a vulnerability' flow before releasing." >&2
        exit 1
    fi
    echo "[lint] release readiness: ingress host"
    ingress="deploy/kubernetes/ingress.yaml"
    if grep -qiE 'example\.(com|org|net)' "${ingress}"; then
        echo "${ingress} still uses a literal example-domain host." >&2
        echo "Use the \${INGRESS_HOST} template variable and supply the public hostname at deploy time." >&2
        exit 1
    fi
    if grep -qE '\$\{[A-Z_]+\}' "${ingress}" \
        && ! grep -qF '# templated-with: envsubst' "${ingress}"; then
        echo "${ingress} uses template variables without '# templated-with: envsubst'." >&2
        exit 1
    fi
    echo "[lint] release readiness check passed"
    exit 0
fi

required=(shellcheck hadolint kubeconform kube-linter)
missing=()
for tool in "${required[@]}"; do
    if ! command -v "${tool}" >/dev/null 2>&1; then
        missing+=("${tool}")
    fi
done
if (( ${#missing[@]} > 0 )); then
    echo "Missing lint tools: ${missing[*]}" >&2
    exit 2
fi

echo "[lint] shellcheck"
shellcheck scripts/*.sh

echo "[lint] hadolint"
hadolint Dockerfile

echo "[lint] kubeconform (built-in schemas + Prometheus Operator CRDs)"
kubeconform -strict -summary \
    -schema-location default \
    -schema-location 'https://raw.githubusercontent.com/datreeio/CRDs-catalog/main/{{ .Group }}/{{ .ResourceKind }}_{{ .ResourceAPIVersion }}.json' \
    deploy/kubernetes/*.yaml

echo "[lint] kube-linter (schemas and deployment policy)"
# Kustomize supplies the real image digest at deploy time. The ingress is an
# envsubst template with its own marker, so lint the template source rather
# than requiring a rendered copy in the tree.
kube-linter lint deploy/kubernetes --config deploy/.kube-linter.yaml

echo "[lint] deployment placeholders"
# Literal placeholders that make a manifest silently undeployable are always
# rejected. `*.example.yaml` files are documentation and are explicitly exempt.
# Any other file using ${...} must carry its own `# templated-with: envsubst`
# marker — a marker in a different file must not authorize its tokens.
if [[ "${ALLOW_DEPLOY_PLACEHOLDERS:-0}" == "1" ]]; then
    echo "[lint] placeholder check skipped (ALLOW_DEPLOY_PLACEHOLDERS=1; template sources only)"
else
    placeholder_hits=""
    marker_hits=""
    while IFS= read -r file; do
        case "${file}" in
            *.example.yaml) continue ;;
        esac
        matches="$(grep -nEi 'replace-with-|sha256:0{64}|your-org/|example\.(com|org|net)' "${file}" || true)"
        if [[ -n "${matches}" ]]; then
            placeholder_hits+="${file}:${matches}"$'\n'
        fi
        if grep -qE '\$\{[A-Z_]+\}' "${file}" \
            && ! grep -qF '# templated-with: envsubst' "${file}"; then
            marker_hits+="${file}"$'\n'
        fi
    done < <(find deploy/kubernetes deploy/prometheus -type f \
        \( -name '*.yaml' -o -name '*.yml' -o -name '*.properties' \) | sort)

    if [[ -n "${placeholder_hits}" ]]; then
        echo "Unresolved deployment placeholders:" >&2
        echo "${placeholder_hits}" >&2
        echo "Substitute the template variables and credentials before deploying (see deploy/README.md)." >&2
        exit 1
    fi
    if [[ -n "${marker_hits}" ]]; then
        echo "Unmarked template variables (each template file needs its own marker):" >&2
        echo "${marker_hits}" >&2
        echo "Add '# templated-with: envsubst' to the template source." >&2
        exit 1
    fi
fi

echo "[lint] all infrastructure checks passed"
