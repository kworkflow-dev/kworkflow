#!/usr/bin/env bash
# Runs the checks from AGENTS.md "Check before you commit" against the commits you would push: every
# commit since the merge base with origin/main. It refuses to run on a tree with uncommitted changes.
#   hack/check.sh [--allow-missing]   run the checks
#   hack/check.sh --plan [FILE...]    print the steps and run nothing; FILE... replaces the changed files
# --allow-missing skips the checks that need lychee, actionlint or temporal when the tool isn't installed.
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"

plan=false allow_missing=false files=()
while [ $# -gt 0 ]; do
  case $1 in
  --plan) plan=true ;;
  --allow-missing) allow_missing=true ;;
  -*) echo "usage: hack/check.sh [--allow-missing] | --plan [FILE...]" >&2; exit 2 ;;
  *) files+=("$1") ;;
  esac
  shift
done

tmp=$(mktemp -d) skipped=()
current='' started=$SECONDS ran=0 temporal_pid=''
finish() {
  local status=$?
  [ -z "$temporal_pid" ] || kill "$temporal_pid" 2>/dev/null || true
  rm -rf "$tmp"
  local s
  for s in ${skipped[@]+"${skipped[@]}"}; do echo "SKIPPED: $s"; done
  $plan && return 0
  if [ "$status" -eq 0 ]; then
    echo "OK: $ran steps passed in $((SECONDS - started))s"
  else
    echo "FAIL: ${current:-setting up}, after $ran steps passed in $((SECONDS - started))s"
  fi
}
trap finish EXIT
trap 'exit 129' HUP
trap 'exit 130' INT
trap 'exit 143' TERM

if [ ${#files[@]} -eq 0 ]; then
  if [ -n "$(git status --porcelain)" ]; then
    echo "hack/check.sh checks the commits you push, not the working tree. Commit these changes first:" >&2
    git status --short >&2
    exit 1
  fi
  if ! base=$(git merge-base HEAD origin/main); then
    echo "hack/check.sh can't find the merge base of HEAD and origin/main. Fetch it with: git fetch origin main" >&2
    exit 1
  fi
  git -c core.quotePath=false diff --no-renames --name-only -z "$base" HEAD >"$tmp/changed"
  while IFS= read -r -d '' f; do files+=("$f"); done <"$tmp/changed"
fi
changed=$(printf '%s\n' ${files[@]+"${files[@]}"})
touched() { grep -qE "$1" <<<"$changed"; }

# The packages whose Go files name a changed file, or a directory or prefix of it, in a "../" path.
# filepath.Join("..", "a") counts as "../a". A path to the whole repository selects nothing.
readers() {
  python3 -c '
import posixpath, re, subprocess, sys
changed = sys.stdin.read().splitlines()
found = subprocess.run(["git", "-c", "core.quotePath=false", "grep", "-E", r"\"\.\.[\"/]", "--", "*.go"], stdout=subprocess.PIPE, text=True)
if found.returncode > 1:
    sys.exit("git grep failed")
for line in found.stdout.splitlines():
    file, code = line.split(":", 1)
    package = posixpath.dirname(file)
    code = re.sub(r"\"[./]*\.\.\"(, *\"[^\"]*\")+", lambda join: re.sub(r"\", *\"", "/", join[0]), code)
    for path in re.findall(r"\"(\.\./[^\"*?\[]*)", code):
        path = posixpath.normpath(posixpath.join(package, path))
        if path != "." and any(f.startswith(path) for f in changed):
            print(package)
' <<<"$changed"
}

if touched '^go\.(mod|sum)$'; then
  pkgs=(./...)
else
  # These read the source or docs of the whole repository, so no import graph selects them.
  pkgs=(./test/docnames ./internal/compiler ./internal/metrics ./internal/expr)
  module=$(go list -m)
  dirs=$(go list -e -f '{{.ImportPath}}' ./... | sed "s|^$module/||")
  # Each changed file's package: the nearest directory up from it that holds one, and for a Go file
  # its own directory, which no longer holds a package when the change deletes it.
  while IFS= read -r f; do
    d=$(dirname "$f")
    case $f in *.go) echo "$module/$d" ;; esac
    while [ "$d" != . ] && ! grep -qxF "$d" <<<"$dirs"; do d=$(dirname "$d"); done
    [ "$d" = . ] || echo "$module/$d"
  done <<<"$changed" | sort -u >"$tmp/pkgs"
  # Every package whose code or tests import a changed package, and the changed packages themselves.
  deps=$(go list -e -test -f '{{.ImportPath}} {{join .Deps " "}}' ./...)
  affected=$(awk -v want="$tmp/pkgs" '
      BEGIN { while ((getline p < want) > 0) changed[p] = 1 }
      { p = $1; sub(/\.test$/, "", p); sub(/_test$/, "", p)
        for (i = 1; i <= NF; i++) if ($i in changed) { print p; next } }' <<<"$deps" |
    sort -u)
  read_by=$(readers)
  while IFS= read -r p; do
    p=${p#"$module"/}
    case $p in '' | test/e2e | test/load) ;; *) pkgs+=("./$p") ;; esac
  done <<<"$affected"$'\n'"$read_by"
  read -ra pkgs <<<"$(printf '%s\n' "${pkgs[@]}" | sort -u | tr '\n' ' ')"
fi
workflows=()
for f in ${files[@]+"${files[@]}"}; do
  case $f in .github/workflows/*.yaml | .github/workflows/*.yml) [ ! -e "$f" ] || workflows+=("$f") ;; esac
done

have() {
  $plan || command -v "$1" >/dev/null && return 0
  $allow_missing || { echo "$1 isn't installed. Install it, or pass --allow-missing to skip $2." >&2; exit 1; }
  skipped+=("$2, because $1 isn't installed")
  return 1
}
lychee=false actionlint=false temporal=false
have lychee "the Markdown link check" && lychee=true
[ ${#workflows[@]} -eq 0 ] || ! have actionlint "the workflow lint" || actionlint=true
[ -n "${TEMPORAL_ADDRESS:-}" ] || ! have temporal "the tests that need a Temporal server" || temporal=true

step() {
  current=$1
  shift
  if $plan; then echo "$current"; return; fi
  echo "==> $current"
  local t=$SECONDS
  "$@"
  echo "    $((SECONDS - t))s"
  ran=$((ran + 1))
  current=''
}
no_output() {
  local out
  out=$("$@")
  [ -z "$out" ] || { echo "$out"; return 1; }
}
gofmt_files() { git ls-files -z '*.go' | xargs -0 gofmt -l; }
committed() {
  local out
  out=$(git status --porcelain)
  [ -z "$out" ] || { echo "These files changed. Review and commit them:"; echo "$out"; return 1; }
}

printf '#!/bin/sh\necho "$0: hack/check.sh blocks real clusters" >&2\nexit 1\n' >"$tmp/kubectl"
cp "$tmp/kubectl" "$tmp/kagent"
chmod +x "$tmp/kubectl" "$tmp/kagent"
export PATH="$tmp:$PATH" KUBECONFIG=/nonexistent
unset USE_EXISTING_CLUSTER KUBERNETES_SERVICE_HOST KUBERNETES_SERVICE_PORT

step "gofmt" no_output gofmt_files
step "go vet" go vet ./...
step "go vet -tags e2e" go vet -tags e2e ./test/e2e
step "go vet -tags load" go vet -tags load ./test/load
step "go fix -diff" go fix -diff ./...
step "go fix -diff -tags e2e" go fix -diff -tags e2e ./test/e2e
step "go fix -diff -tags load" go fix -diff -tags load ./test/load
[ bin/golangci-lint-custom -nt .custom-gcl.yml ] ||
  step "build golangci-lint-custom" go run github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.15.0 custom
step "golangci-lint" ./bin/golangci-lint-custom run --build-tags e2e,load ./...
step "deadcode" no_output go run golang.org/x/tools/cmd/deadcode@v0.51.0 -test -tags e2e,load ./...

step "go mod tidy" go mod tidy
step "controller-gen object" go run sigs.k8s.io/controller-tools/cmd/controller-gen@v0.23.0 object paths=./api/...
step "controller-gen crd" go run sigs.k8s.io/controller-tools/cmd/controller-gen@v0.23.0 crd paths=./api/... output:crd:artifacts:config=deploy/crds
step "helm-docs" go run github.com/norwoodj/helm-docs/cmd/helm-docs@v1.16.1 --chart-search-root charts --sort-values-order file
step "crd-ref-docs" go run github.com/elastic/crd-ref-docs@v0.3.0 --source-path api/v1alpha1 --config hack/crd-ref-docs.yaml --renderer markdown --output-path docs/api-reference.md
step "flag table" go test ./cmd/kworkflow -run 'TestFlag|TestEnvironmentVariablesDocumented' -update -count=1
step "generated files are committed" committed

if ! $plan; then
  if $temporal; then
    port=$(python3 -c 'import socket; s = socket.socket(); s.bind(("", 0)); print(s.getsockname()[1])')
    temporal server start-dev --namespace kworkflow --headless --port "$port" >"$tmp/temporal.log" 2>&1 &
    temporal_pid=$!
    timeout 60 bash -c "until (echo > /dev/tcp/localhost/$port) 2>/dev/null; do sleep 1; done"
    export TEMPORAL_ADDRESS=localhost:$port
    echo "Started a Temporal dev server at $TEMPORAL_ADDRESS. It stops when the checks end."
  fi
  if [ -z "${KUBEBUILDER_ASSETS:-}" ]; then
    export KUBEBUILDER_ASSETS
    KUBEBUILDER_ASSETS=$(go run sigs.k8s.io/controller-runtime/tools/setup-envtest@v0.25.3 use 1.37.0 -p path)
  fi
fi
# -short skips the slowest engine tests. CI's scope job passes it to a pull request that doesn't touch these.
short=-short
! touched '^(\.github/(workflows/ci\.yaml|actions/)|test/.*\.go$)|^internal/engine/|^go\.(mod|sum)$' || short=''
# CI runs internal/engine in a job of its own, test-engine. Beside other packages its tests take longer than the 20 minute limit on 4 CPUs.
module=$(go list -m)
if [ "${pkgs[0]}" = ./... ]; then
  all=$(go list ./...)
  pkgs=()
  while IFS= read -r p; do pkgs+=("./${p#"$module"/}"); done <<<"$all"
fi
# The engine's tests take 11 to 17 minutes, so a change outside the engine leaves them to CI.
others=() engine=false
for p in "${pkgs[@]}"; do
  if [ "$p" != ./internal/engine ]; then
    others+=("$p")
  elif touched '^internal/engine/|^go\.(mod|sum)$'; then
    engine=true
  else
    skipped+=("the tests of internal/engine, because the change is outside it. CI runs them")
  fi
done
# The four packages that always run keep others from being empty. The label is the command, so a test sees its flags.
test_step() { step "$*" "$@"; }
test_step go test -race $short -count=1 -timeout 20m "${others[@]}"
! $engine || test_step go test -race $short -parallel 16 -count=1 -timeout 20m ./internal/engine
# -race skips the dispatch test, so CI runs it again without it.
! $engine || [ -n "$short" ] || step "dispatches without -race" go test ./internal/engine -run TestEventDispatchStartsEveryRunOnTheDevServer -count=1 -timeout 10m
# internal/expr skips its size and cost-limit tests under -race.
step "go test ./internal/expr without -race" go test ./internal/expr -count=1
$plan || echo "The test/e2e and test/load tests don't run here. CI runs them, and test/e2e/README.md says how to run them yourself."

step "helm unittest" helm unittest charts/kworkflow
step "hack script tests" python3 -B -m unittest discover -s hack
! touched '^skills/|^hack/build_skill_images\.py$' || step "skill images" env GITHUB_REPOSITORY="${GITHUB_REPOSITORY:-local/kworkflow}" python3 -B hack/build_skill_images.py "$tmp/skills"
# lychee reads every Markdown file, because a renamed heading or a deleted file breaks links in files the change left alone.
! $lychee || step "lychee" lychee --offline --no-progress '**/*.md'
! $actionlint || step "actionlint ${workflows[*]}" actionlint "${workflows[@]}"
