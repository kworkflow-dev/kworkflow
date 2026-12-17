#!/usr/bin/env bash
# Regenerates internal/kagent/apiv1 from kagent's AgentIdentityService proto at the tagged
# release. Needs protoc on PATH; protoc-gen-go is built from go.mod's protobuf version.
set -euo pipefail

tag=v1.0.0
cd "$(dirname "$0")/.."
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

mkdir -p "$work/bin" "$work/kagent/api/v1"
go build -o "$work/bin/protoc-gen-go" google.golang.org/protobuf/cmd/protoc-gen-go
curl -sSfL -o "$work/kagent/api/v1/agent_identity.proto" \
  "https://raw.githubusercontent.com/kagent-dev/kagent/$tag/proto/kagent/api/v1/agent_identity.proto"

PATH="$work/bin:$PATH" protoc -I "$work" \
  --go_out=. --go_opt=module=github.com/jayaras/kagent-workflows \
  --go_opt=Mkagent/api/v1/agent_identity.proto=github.com/jayaras/kagent-workflows/internal/kagent/apiv1 \
  kagent/api/v1/agent_identity.proto
