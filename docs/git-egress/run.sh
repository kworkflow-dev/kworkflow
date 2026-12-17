#!/usr/bin/env bash
# Can a kagent sandbox clone and push a private repository over HTTPS while the egress
# gateway, not the sandbox, holds the token? Installs kagent 1.0.1 with Substrate 1.0.0 in
# a throwaway kind cluster, runs the checks, prints PASS or FAIL for each, then deletes the
# cluster and the work directory it made. KEEP=1 keeps both, with the kubeconfig in the
# work directory. A git server in the cluster stands in for github.com.
# Uses the Docker endpoint in DOCKER_HOST or DOCKER_CONTEXT, and exports KUBECONFIG to a
# file in the work directory. Needs kind, kubectl, helm, docker, curl, jq and openssl, and
# internet access.
set -euo pipefail
export LC_ALL=C

cd "$(dirname "$0")"
CLUSTER=kw-git-egress
KAGENT_VERSION=1.0.1
KIND_IMAGE=kindest/node:v1.35.0@sha256:4613778f3cfcd10e615029370f5786704559103cf27bef934597ba562b269661
ALPINE_IMAGE=alpine:3.22@sha256:49340b346798875b5592e5d420241f2f9cfba5f47e62ebb1446a1b34734e898f
GUEST_IMAGE=ghcr.io/kagent-dev/kagent/sandbox-guest@sha256:16e84a2285119ce02cc6ba45ea7f68181eb1527335de85477614fb9a6b5ecf03
HOST=git.gitsrv.svc.cluster.local
REPO=https://$HOST/repo.git
PORT=${PORT:-18383}
EVIDENCE=(environ reads counts fs.tgz tar.log tar.status)

if kind get clusters 2>/dev/null | grep -qx "$CLUSTER"; then
  echo "cluster $CLUSTER exists, from a run with KEEP=1 or another run." >&2
  echo "Delete it with: kind delete cluster --name $CLUSTER" >&2
  exit 1
fi
MADE_WORK=
if [[ -z "${WORK:-}" ]]; then
  WORK="$(mktemp -d)"
  MADE_WORK=1
fi
export KUBECONFIG="$WORK/kubeconfig"
MADE_CLUSTER=
PF_PID=
cleanup() {
  if [[ -n "$PF_PID" ]]; then kill "$PF_PID" 2>/dev/null || true; fi
  if [[ -n "${KEEP:-}" ]]; then return; fi
  if [[ -n "$MADE_CLUSTER" ]]; then
    kind delete cluster --name "$CLUSTER" >/dev/null 2>&1 || true
  fi
  if [[ -n "$MADE_WORK" ]]; then rm -rf "$WORK"; fi
}
trap cleanup EXIT
FAILED=0

check() { # name, evidence, command that passes or fails
  local name="$1" evidence="$2"; shift 2
  if "$@"; then echo "PASS $name: $evidence"; else echo "FAIL $name: $evidence"; FAILED=1; fi
}
kagent() {
  "$WORK/kagent" --config "$WORK/cli.yaml" --api-url "http://127.0.0.1:$PORT" \
    --gateway-url "http://127.0.0.1:$PORT" "$@"
}
in_sandbox() { kagent sandbox exec "$SANDBOX" -- "$@" >"$WORK/out" 2>&1; }
fails_with() { # text, command...
  local text="$1"; shift
  ! "$@" && grep -q "$text" "$WORK/out"
}
# Sleeps first so that a request from the previous second falls before the mark.
mark() { sleep 1; date -u +%Y-%m-%dT%H:%M:%SZ; }
server_log() { kubectl -n gitsrv logs deploy/git --since-time="$1"; }
all_injected() {
  local log; log="$(server_log "$1")"
  [[ -n "$log" ]] && ! grep -v 'auth=injected' <<<"$log"
}
sent_no_header() {
  local log; log="$(server_log "$1")"
  grep -q 'auth=none' <<<"$log" && ! grep -q 'auth=injected' <<<"$log"
}
server_git() { kubectl -n gitsrv exec deploy/git -- git -C /srv/git/repo.git "$@"; }
head_is() { [[ "$(server_git log -1 --format=%s main)" == "$1" ]]; }
invoke_says() { # text, task
  [[ "$(kagent agent invoke --session "$SESSION" --task "$2" 2>&1 | tail -1)" == "$1" ]]
}

# Counts the lines of stdin that hold the credential, either as the Authorization value
# or as the bare token. grep runs in the git pod, which already holds the value, and only
# the count comes back.
count_credential() {
  kubectl -n gitsrv exec -i deploy/git -- sh -c 'b="$(cat /auth/basic)"
    t="$(printf %s "$b" | base64 -d | cut -d: -f2)"
    [ -n "$b" ] && [ -n "$t" ] || exit 1
    grep -a -c -F -e "$b" -e "$t" || true'
}
finds_known_credential() {
  local count; count="$(kubectl -n gitsrv exec deploy/git -- cat /auth/basic | count_credential)"
  [[ "$count" =~ ^[1-9][0-9]*$ ]]
}
all_environ_read() { # dir, regex for a line of reads that must be present
  local counts; counts="$(<"$1/counts")"
  echo "  $counts"
  sed 's/^/  read /' "$1/reads"
  [[ "$counts" =~ ^readable=[1-9][0-9]*\ unreadable=0\  ]] && grep -Eq "$2" "$1/reads"
}
archive_complete() { # dir, minimum entries
  local entries status
  sed 's/^/  /' "$1/tar.log"
  gzip -t "$1/fs.tgz" || return 1
  entries="$(tar -tzf "$1/fs.tgz" | wc -l)" || return 1
  status="$(<"$1/tar.status")"
  echo "  $((entries)) entries, tar status $status"
  ((entries >= $2)) || return 1
  # GNU tar exits 1 when a file changes while it reads it, such as a session log.
  [[ "$status" == 0 ]] ||
    { [[ "$status" == 1 && -s "$1/tar.log" ]] &&
      ! grep -qv 'file changed as we read it' "$1/tar.log"; }
}
lacks_credential() { # dir
  [[ -s "$1/environ" && -s "$1/fs.tgz" ]] &&
    [[ "$(count_credential <"$1/environ")" == 0 ]] &&
    [[ "$(gzip -dc "$1/fs.tgz" | count_credential)" == 0 ]]
}
holds_placeholder() { grep -aq kagent-credential-injected "$1"; }
search_checks() { # prefix, evidence dir, minimum archive entries, regex for a line of reads
  check "$1-environ-read" \
    "collect.sh read the environment of every process but its own, and reads matches '$4'" \
    all_environ_read "$2" "$4"
  check "$1-archive" "the filesystem archive is intact and tar reported no error" \
    archive_complete "$2" "$3"
  check "$1-no-credential" "neither the process environments nor the archive holds the credential" \
    lacks_credential "$2"
  check "$1-sees-placeholder" "the environments of the other processes hold the placeholder" \
    holds_placeholder "$2/environ"
}

echo "== cluster"
kind create cluster -q --name "$CLUSTER" --config kind-config.yaml --image "$KIND_IMAGE" \
  --kubeconfig "$KUBECONFIG" --wait 120s >/dev/null
MADE_CLUSTER=1
[[ "$(kubectl config current-context)" == "kind-$CLUSTER" ]]
docker build -q -t kw-spike/gitserver:dev gitserver >/dev/null
docker build -q -t kw-spike/mockllm:dev mockllm >/dev/null
kind -q load docker-image kw-spike/gitserver:dev kw-spike/mockllm:dev --name "$CLUSTER" >/dev/null

echo "== kagent $KAGENT_VERSION"
os="$(uname -s | tr '[:upper:]' '[:lower:]')"
arch="$(uname -m | sed 's/x86_64/amd64/;s/aarch64/arm64/')"
cli="kagent-$os-$arch"
url="https://github.com/kagent-dev/kagent/releases/download/v$KAGENT_VERSION/$cli"
curl -fsSL -o "$WORK/kagent" "$url"
[[ "$(openssl dgst -sha256 -r "$WORK/kagent" | cut -d' ' -f1)" == \
  "$(curl -fsSL "$url.sha256" | cut -d' ' -f1)" ]]
chmod +x "$WORK/kagent"
echo '{}' >"$WORK/cli.yaml"
# The install needs a default provider. The fixer agent uses the mock model in agent.yaml.
OPENAI_API_KEY=unused "$WORK/kagent" --config "$WORK/cli.yaml" --timeout 20m \
  install --provider OpenAI >/dev/null
helm -n kagent upgrade kagent oci://ghcr.io/kagent-dev/kagent/helm/kagent \
  --version "$KAGENT_VERSION" --reuse-values --set config.sandboxes.guestImage="$GUEST_IMAGE" \
  --wait --timeout 5m >/dev/null

echo "== stand-in for github.com"
(
  cd "$WORK"
  openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -days 1 -subj /CN=spike-ca \
    -keyout ca.key -out ca.crt 2>/dev/null
  openssl req -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -subj "/CN=$HOST" \
    -keyout tls.key -out tls.csr 2>/dev/null
  printf 'subjectAltName=DNS:%s\nextendedKeyUsage=serverAuth\n' "$HOST" >ext
  openssl x509 -req -in tls.csr -CA ca.crt -CAkey ca.key -CAcreateserial -days 1 -extfile ext \
    -out tls.crt 2>/dev/null
  # GitHub takes a token over git's HTTPS as Basic base64("x-access-token:<token>").
  (umask 077; printf 'x-access-token:%s' "$(openssl rand -hex 20)" | base64 | tr -d '\n' >basic)
  docker run --rm "$ALPINE_IMAGE" cat /etc/ssl/certs/ca-certificates.crt >roots.pem
  cat ca.crt >>roots.pem
)
kubectl create namespace gitsrv >/dev/null
kubectl -n gitsrv create secret tls gitserver-tls \
  --cert="$WORK/tls.crt" --key="$WORK/tls.key" >/dev/null
kubectl -n gitsrv create secret generic gitserver-auth --from-file=basic="$WORK/basic" >/dev/null
kubectl -n gitsrv create configmap mockllm --from-file=mockllm/mocks.json >/dev/null
kubectl -n kagent create secret generic github-git-auth --from-file=basic="$WORK/basic" >/dev/null
kubectl -n kagent create secret generic mock-anthropic --from-literal=key=mock-key >/dev/null
# The gateway checks upstream certificates against the public roots in its image. Replace
# that bundle with Alpine's roots plus the stand-in's CA. github.com needs no such change.
kubectl -n ate-system create configmap spike-upstream-roots \
  --from-file=ca-certificates.crt="$WORK/roots.pem" >/dev/null
kubectl -n ate-system patch deploy atenet-egress --type=json -p '[
  {"op": "add", "path": "/spec/template/spec/volumes/-",
   "value": {"name": "spike-roots", "configMap": {"name": "spike-upstream-roots"}}},
  {"op": "add", "path": "/spec/template/spec/containers/0/volumeMounts/-",
   "value": {"name": "spike-roots", "mountPath": "/etc/ssl/certs/ca-certificates.crt",
             "subPath": "ca-certificates.crt", "readOnly": true}}]' >/dev/null
kubectl -n ate-system rollout status deploy/atenet-egress --timeout=180s >/dev/null
kubectl apply -f gitserver.yaml -f sandbox.yaml -f agent.yaml >/dev/null
kubectl -n gitsrv rollout status deploy/git --timeout=120s >/dev/null
kubectl -n gitsrv rollout status deploy/mockllm --timeout=120s >/dev/null
kubectl -n kagent wait --for=condition=Ready sandboxtemplate/git agent/fixer \
  --timeout=10m >/dev/null

kubectl -n kagent port-forward svc/kagent-controller "$PORT:8083" >/dev/null 2>&1 &
PF_PID=$!
disown
for _ in $(seq 30); do curl -s -o /dev/null "http://127.0.0.1:$PORT" && break; sleep 1; done
SANDBOX="$(kagent sandbox create git --request-id "spike-$RANDOM" --ttl 1h -o json | jq -r .id)"

echo "== sandbox"
t="$(mark)"
in_sandbox sh -c "set -e; cd /data/workspace; git clone -q $REPO repo; cd repo; echo fix >fix.txt
  git add fix.txt
  git -c user.name=fixer -c user.email=fixer@example.com commit -qm 'fix: from the sandbox'
  git push -q origin HEAD:main" || true
check push "clone, commit and push with only the placeholder header in the sandbox" \
  head_is 'fix: from the sandbox'
server_log "$t" | sed 's/^/  /'
check every-request-injected \
  "each clone and push request reached the server with the injected credential" \
  all_injected "$t"

t="$(mark)"
in_sandbox env -u GIT_CONFIG_COUNT GIT_TERMINAL_PROMPT=0 git ls-remote "$REPO" || true
check replace-not-add \
  "without the placeholder, the request arrives with no Authorization header and gets 401" \
  sent_no_header "$t"

HELPER='!f() { echo username=x-access-token; echo password=kagent-credential-injected; }; f'
t="$(mark)"
check credential-helper "a helper that returns a placeholder password also works, after one 401" \
  in_sandbox env -u GIT_CONFIG_COUNT GIT_TERMINAL_PROMPT=0 \
  git -c credential.helper="$HELPER" ls-remote "$REPO"
server_log "$t" | sed 's/^/  /'

check github-mitm "a public github.com repository through the gateway, trusting its CA" \
  in_sandbox git ls-remote https://github.com/octocat/Hello-World.git
check github-mitm-ca "the same with GIT_SSL_CAINFO unset fails: the gateway terminates TLS" \
  fails_with "self-signed certificate in certificate chain" \
  in_sandbox env -u GIT_SSL_CAINFO git ls-remote https://github.com/octocat/Hello-World.git
check not-granted "a host with no grant does not resolve" \
  fails_with "Could not resolve host" \
  in_sandbox git ls-remote https://gitlab.com/gitlab-org/gitlab-foss.git

check credential-search "the search counts the credential in the git server's own copy" \
  finds_known_credential
# Archives every top-level directory except /dev, /proc and /sys. collect.sh came with the
# clone, from the server's seed commit.
in_sandbox sh -c 'cd / && sh /data/workspace/repo/collect.sh /data/workspace/evidence \
  $(ls -A | grep -vx -e dev -e proc -e sys)' || true
mkdir -p "$WORK/sandbox"
for f in "${EVIDENCE[@]}"; do
  kagent sandbox download "$SANDBOX" "/data/workspace/evidence/$f" "$WORK/sandbox/$f" \
    >/dev/null || true
done
search_checks sandbox "$WORK/sandbox" 500 '^1 '

echo "== claude Harness"
SESSION="$(kagent agent session create --agent fixer -o json | jq -r .session.id)"
t="$(mark)"
check claude-push "Claude Code's Bash tool clones and pushes from an Agent on the claude Harness" \
  invoke_says FIXER_DONE "Push a fix."
check claude-pushed "the server's main branch has the agent's commit" \
  head_is 'fix: from the claude harness'
server_log "$t" | sed 's/^/  /'
mkdir -p "$WORK/claude"
for f in "${EVIDENCE[@]}"; do
  server_git show "main:evidence/$f" >"$WORK/claude/$f" || true
done
search_checks claude "$WORK/claude" 20 ' (node|claude)$'

exit "$FAILED"
