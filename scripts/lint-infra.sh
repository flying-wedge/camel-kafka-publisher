#!/usr/bin/env bash
#
# Infrastructure and shell linting gate.
#
# Requires the following tools on PATH (CI installs pinned releases):
#   - shellcheck, hadolint, kubeconform, kube-linter
#
# Prometheus Operator CRs (ServiceMonitor/PodMonitor) are validated against
# the Datree CRDs-catalog registry instead of being skipped as "unknown kinds".
#
# `--release-check` is a lightweight, tool-free mode used by the release
# workflow: it refuses to publish while SECURITY.md still has the placeholder
# reporting address.
#
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "${root}"

if [[ "${1:-}" == "--release-check" ]]; then
    echo "[lint] release readiness: security contact"
    if grep -qF 'security-contact@your-domain.invalid' SECURITY.md; then
        echo "SECURITY.md still contains the placeholder reporting address." >&2
        echo "Replace security-contact@your-domain.invalid with a monitored mailbox before releasing." >&2
        exit 1
    fi
    echo "[lint] release readiness: ingress host"
    if grep -qF 'example.com' deploy/kubernetes/ingress.yaml; then
        echo "deploy/kubernetes/ingress.yaml still uses an example.com host." >&2
        echo "Set the public hostname before releasing." >&2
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

echo "[lint] kube-linter (concrete manifests)"
# The Kustomize `images` transformer supplies the real digest at deploy time;
# the committed manifests are concrete and need no substitution before linting.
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
        matches="$(grep -nE 'replace-with-|sha256:0{64}|your-org/' "${file}" || true)"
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
        echo "Substitute the image digest and credentials before deploying (see deploy/README.md)." >&2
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
