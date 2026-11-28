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
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "${root}"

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

echo "[lint] kube-linter (rendered template with a dummy digest)"
# kube-linter's default checks flag unresolved template tokens as `latest-tag`.
# Lint a concrete render instead, using the same values CI substitutes.
rendered="$(mktemp -d)"
trap 'rm -rf "${rendered}"' EXIT
dummy_digest="$(printf 'a%.0s' {1..64})"
dummy_hash="$(printf 'b%.0s' {1..64})"
cp deploy/kubernetes/*.yaml "${rendered}/"
sed -e "s|\${IMAGE_REF}|registry.example.com/camel-kafka-publisher@sha256:${dummy_digest}|" \
    -e "s|\${CONFIG_HASH}|${dummy_hash}|" \
    deploy/kubernetes/deployment.yaml > "${rendered}/deployment.yaml"
kube-linter lint "${rendered}" --config deploy/.kube-linter.yaml

echo "[lint] deployment placeholders"
# Literal placeholders that make a manifest silently undeployable are always
# rejected. The committed deployment.yaml is an explicit envsubst template
# (marked with `# templated-with: envsubst`); any other file using ${...}
# tokens must be substituted before it is linted as a concrete manifest.
if [[ "${ALLOW_DEPLOY_PLACEHOLDERS:-0}" == "1" ]]; then
    echo "[lint] placeholder check skipped (ALLOW_DEPLOY_PLACEHOLDERS=1; template sources only)"
else
    placeholders=$(grep -rnE 'replace-with-config-hash|sha256:0{64}|your-org/' \
        deploy/kubernetes deploy/prometheus --include='*.yaml' --include='*.yml' || true)
    if [[ -n "${placeholders}" ]]; then
        echo "Unresolved deployment placeholders:" >&2
        echo "${placeholders}" >&2
        echo "Substitute the ConfigMap hash and image digest before deploying (see deploy/README.md)." >&2
        exit 1
    fi
    tokens=$(grep -nE '\$\{[A-Z_]+\}' deploy/kubernetes/*.yaml || true)
    if [[ -n "${tokens}" ]] && ! grep -qF '# templated-with: envsubst' deploy/kubernetes/deployment.yaml; then
        echo "Unmarked template variables in deploy/kubernetes:" >&2
        echo "${tokens}" >&2
        echo "Add '# templated-with: envsubst' to the template source." >&2
        exit 1
    fi
fi

echo "[lint] all infrastructure checks passed"
