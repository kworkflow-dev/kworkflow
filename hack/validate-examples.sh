#!/usr/bin/env bash
# Validates every document under examples/ against the kworkflow.dev CRDs in deploy/crds
# and the kagent v1.1.0 CRDs, with kubeconform. Needs kubeconform, helm, and python3
# with pyyaml on PATH. The schema files are generated into a temporary directory by
# kubeconform's openapi2jsonschema script, pinned to the same kubeconform release.
set -euo pipefail

cd "$(dirname "$0")/.."
repo=$PWD
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

curl -sSfL -o "$work/openapi2jsonschema.py" --retry 5 --retry-all-errors --connect-timeout 20 --speed-limit 10000 --speed-time 60 \
  https://raw.githubusercontent.com/yannh/kubeconform/v0.8.0/scripts/openapi2jsonschema.py
helm template kagent-crds oci://ghcr.io/kagent-dev/kagent/helm/kagent-crds --version 1.1.0 \
  > "$work/kagent-crds.yaml"

# The script writes one schema file per CRD version into the current directory.
mkdir "$work/schemas" "$work/cache"
(cd "$work/schemas" && FILENAME_FORMAT='{kind}_{fullgroup}_{version}' \
  python3 "$work/openapi2jsonschema.py" "$repo"/deploy/crds/*.yaml "$work/kagent-crds.yaml")

# The Helm values file for the grafana-mcp chart and the Home Assistant package are not
# Kubernetes objects. The default location is on GitHub and has no schema for a custom
# resource, so the local schemas come first.
hack/retry.sh kubeconform -cache "$work/cache" -strict -summary \
  -ignore-filename-pattern '.*-values\.yaml' \
  -ignore-filename-pattern '.*/home-assistant-approvals/.*\.yaml' \
  -schema-location "$work/schemas/{{.ResourceKind}}_{{.Group}}_{{.ResourceAPIVersion}}.json" \
  -schema-location default \
  examples/*/*.yaml

# docs/operations.md shows this example in full.
python3 -c 'import sys; sys.exit(open(sys.argv[1]).read() not in open(sys.argv[2]).read())' \
  examples/temporal-network-policy/network-policy.yaml docs/operations.md ||
  { echo "docs/operations.md doesn't match examples/temporal-network-policy/network-policy.yaml" >&2; exit 1; }
