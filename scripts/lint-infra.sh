#!/usr/bin/env bash
#
# Infrastructure and shell linting gate.
#
# Requires the following tools on PATH (CI installs pinned releases):
#   shellcheck, hadolint, kubeconform, kube-linter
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

echo "[lint] kubeconform"
kubeconform -strict -ignore-missing-schemas -summary \
    deploy/kubernetes/*.yaml

echo "[lint] kube-linter"
kube-linter lint deploy/kubernetes --config deploy/.kube-linter.yaml

echo "[lint] all infrastructure checks passed"
