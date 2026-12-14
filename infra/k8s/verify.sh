#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT
helm lint --strict .
helm template proof . --kube-version 1.32.0 > "$tmp/default.yaml"
# Exercise the optional Secret and external-metric branches with disposable strings.
helm template proof . --kube-version 1.32.0 --set autoscaling.lag.enabled=true \
  --set secret.create=true --set-string secret.data.DATABASE_URL=disposable \
  --set-string secret.data.REDIS_URL=disposable --set-string secret.data.LLM_KEY=disposable \
  --set-string secret.data.ADMIN_TOKEN=disposable --set-string secret.data.WEBHOOK_SECRET=disposable \
  > "$tmp/lag.yaml"
for manifest in "$tmp/default.yaml" "$tmp/lag.yaml"; do
  test "$(grep -c '^kind: Deployment$' "$manifest")" -eq 4
  test "$(grep -c '^kind: Service$' "$manifest")" -eq 4
  grep -Fq 'command: ["node", "apps/worker/dist/main.js"]' "$manifest"
  kubeconform -kubernetes-version 1.32.0 -strict -summary -exit-on-error "$manifest"
done
if helm template proof . --set autoscaling.max=17 >/dev/null 2>&1; then
  echo 'unbounded scaling accepted' >&2
  exit 1
fi
if helm template proof . --set secret.create=true >/dev/null 2>&1; then
  echo 'unpopulated secret accepted' >&2
  exit 1
fi
mkdir -p ../../reports/local
cp "$tmp/default.yaml" ../../reports/local/manifests.yaml

