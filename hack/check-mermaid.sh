#!/usr/bin/env bash
# Fails when a mermaid block in the repository's Markdown won't render, since GitHub would show
# it as a syntax error. Puppeteer downloads its own Chrome unless CHROME names an installed one.
#   hack/check-mermaid.sh
#   CHROME="/Applications/Google Chrome.app/Contents/MacOS/Google Chrome" hack/check-mermaid.sh
set -euo pipefail
cd "$(dirname "$0")/.."
out=$(mktemp -d)
trap 'rm -rf "$out"' EXIT

git ls-files -z '*.md' | xargs -0 awk -v out="$out" '
  FNR == 1 { n = 0 }
  /^[ \t]*```mermaid/ { n++; name = FILENAME; gsub("/", "_", name); f = sprintf("%s/%s.%d.mmd", out, name, n); on = 1; next }
  /^[ \t]*```/ { on = 0 }
  on { print > f }'

blocks=("$out"/*.mmd)
[ -e "${blocks[0]}" ] || { echo "no mermaid blocks found" >&2; exit 1; }

if [ -n "${CHROME:-}" ]; then
  export PUPPETEER_SKIP_DOWNLOAD=true
  printf '{"args":["--no-sandbox"],"executablePath":"%s"}' "$CHROME" > "$out/puppeteer.json"
else
  echo '{"args":["--no-sandbox"]}' > "$out/puppeteer.json"
fi

status=0
for f in "${blocks[@]}"; do
  if npm exec --yes --package=@mermaid-js/mermaid-cli@11.17.1 --package=puppeteer@25.16.0 -- \
    mmdc --quiet -p "$out/puppeteer.json" -i "$f" -o "${f%.mmd}.svg" 2> "$out/err"; then
    echo "ok   ${f##*/}"
  else
    echo "FAIL ${f##*/}"
    cat "$out/err"
    status=1
  fi
done
exit "$status"
