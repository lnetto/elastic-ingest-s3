# Shared end-to-end test harness, sourced by e2e/run.sh. The same file is in each plugin repo.
#
# run.sh sets, before sourcing:
#   ZIP_PREFIX   the plugin zip's name before -<version>-es<es>.zip, e.g. esql-datasource-esapi
# and defines:
#   backends_up        start what the plugin talks to (once per run; may be empty)
#   test_version <v>   set up and test the plugin on Elasticsearch <v>, using check/esql/es below
#
# Usage: e2e/run.sh [--local] [--keep] [<es version>...]
#   no versions   every Elasticsearch release from minEsVersion (to maxEsVersion, if set; needs gh)
#   --local       test zips built from this checkout (./build-plugin.sh) instead of the published release
#   --keep        leave the containers of the last version running, for a look around
#   E2E_ZIPS=<dir>  test the zips in <dir> instead (scripts/release.sh sets it before publishing)
set -euo pipefail

E2E_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
REPO_DIR=$(dirname "$E2E_DIR")
REPO_NAME=$(basename "$REPO_DIR")
PROJECT="e2e-${REPO_NAME#elastic-}"
OUT="$E2E_DIR/out"
WORK="$OUT/work"
ES_PASSWORD=e2e-elastic-pw
export ES_PASSWORD

prop() { sed -n "s/^$1=//p" "$REPO_DIR/plugin/gradle.properties"; }
PLUGIN_VERSION=$(prop pluginVersion)
MIN_ES=$(prop minEsVersion)
MAX_ES=$(prop maxEsVersion)   # optional

FROM_LOCAL=false
KEEP=false
VERSIONS=()
for a in "$@"; do
  case "$a" in
    --local) FROM_LOCAL=true ;;
    --keep) KEEP=true ;;
    -h|--help) sed -n '/^# Usage/,/^set -euo/p' "${BASH_SOURCE[0]}" | sed '$d; s/^# \{0,1\}//'; exit 0 ;;
    -*) echo "unknown option $a" >&2; exit 2 ;;
    *) VERSIONS+=("$a") ;;
  esac
done

log() { printf '\033[1m%s\033[0m %s\n' "[$(date +%H:%M:%S)]" "$*"; }

released_versions() {
  gh api --paginate 'repos/elastic/elasticsearch/releases?per_page=100' \
    --jq '.[] | select(.prerelease | not) | .tag_name' \
    | sed -n 's/^v\([0-9]*\.[0-9]*\.[0-9]*\)$/\1/p' \
    | while read -r v; do
        [ "$(printf '%s\n%s\n' "$MIN_ES" "$v" | sort -V | head -1)" = "$MIN_ES" ] || continue
        [ -z "$MAX_ES" ] || [ "$(printf '%s\n%s\n' "$v" "$MAX_ES" | sort -V | tail -1)" = "$MAX_ES" ] || continue
        echo "$v"
      done | sort -V
}

# compose with this repo's project name; ES_IMAGE (and STACK_VERSION) say which version
# ES_IMAGE defaults to a placeholder so compose can parse the file before the first image is built (down, ps)
compose() { ES_IMAGE=${ES_IMAGE:-none} docker compose -p "$PROJECT" -f "$E2E_DIR/compose.yml" "$@"; }

# --- the plugin zip and the image -------------------------------------------------------------

zip_for() {  # zip_for <es version>: prints the zip's path; fails if that exact zip can't be had
  local v=$1 dir
  if $FROM_LOCAL; then
    dir="$WORK/zips-local"; rm -rf "$dir"; mkdir -p "$dir"   # a fresh build every run, never a cached one
    # build-plugin.sh rewrites esVersion in some repos; put it back afterwards
    local props; props=$(cat "$REPO_DIR/plugin/gradle.properties")
    (cd "$REPO_DIR" && ES_VERSION=$v ./build-plugin.sh >"$OUT/build-$v.log" 2>&1) \
      || { printf '%s\n' "$props" >"$REPO_DIR/plugin/gradle.properties"; echo "build for $v failed: $OUT/build-$v.log" >&2; return 1; }
    printf '%s\n' "$props" >"$REPO_DIR/plugin/gradle.properties"
    cp "$REPO_DIR"/dist/"$ZIP_PREFIX"-"$PLUGIN_VERSION"-es"$v".zip "$dir/" \
      || { echo "build for $v made no $ZIP_PREFIX-$PLUGIN_VERSION-es$v.zip" >&2; return 1; }
    # leave dist/ as committed
    git -C "$REPO_DIR" checkout -q -- dist 2>/dev/null || true
    git -C "$REPO_DIR" clean -fq -- dist 2>/dev/null || true
  elif [ -n "${E2E_ZIPS:-}" ]; then
    # zips made elsewhere, e.g. by scripts/release.sh before it publishes them
    dir=$E2E_ZIPS
  else
    # releases only: a local build must never stand in for a release asset
    dir="$WORK/zips-release"; mkdir -p "$dir"
    local name="$ZIP_PREFIX-$PLUGIN_VERSION-es$v.zip"
    [ -f "$dir/$name" ] || gh release download "v$PLUGIN_VERSION" -R "$(gh repo view "$REPO_DIR" --json nameWithOwner -q .nameWithOwner 2>/dev/null || echo "lnetto/$REPO_NAME")" \
      -p "$name" -D "$dir" >/dev/null 2>&1 \
      || { echo "release v$PLUGIN_VERSION has no $name" >&2; return 1; }
  fi
  local zip="$dir/$ZIP_PREFIX-$PLUGIN_VERSION-es$v.zip"
  [ -f "$zip" ] || { echo "no $zip" >&2; return 1; }
  echo "$zip"
}

build_image() {  # build_image <es version>: the repo's docker/Dockerfile with that zip; sets ES_IMAGE
  # every step checked explicitly: main calls this in an if, where set -e is off
  local v=$1 zip ctx="$WORK/ctx-$1"
  zip=$(zip_for "$v") && [ -f "$zip" ] || return 1
  rm -rf "$ctx" && mkdir -p "$ctx/dist" || return 1
  cp -r "$REPO_DIR/docker" "$ctx/" && cp "$zip" "$ctx/dist/" || return 1
  docker image rm -f "$PROJECT:$v" >/dev/null 2>&1 || true   # never test a stale image
  docker build -q -f "$ctx/docker/Dockerfile" --build-arg STACK_VERSION="$v" -t "$PROJECT:$v" "$ctx" >/dev/null || return 1
  ES_IMAGE="$PROJECT:$v"
  export ES_IMAGE STACK_VERSION=$v
  PLUGIN_ZIP=$(basename "$zip")
}

# --- talking to Elasticsearch -----------------------------------------------------------------

es_up() {  # es_up [service...]: start es (and the given services) for $ES_IMAGE, wait for it
  compose up -d --force-recreate es "$@" >/dev/null 2>&1 || compose up -d --force-recreate es "$@"
  ES_URL="http://127.0.0.1:$(compose port es 9200 | cut -d: -f2)"
  local i
  for i in $(seq 1 120); do
    # don't wait out the timeout for a node that has already exited (e.g. a plugin that fails at boot)
    if [ -z "$(compose ps -q --status running es 2>/dev/null)" ] && [ "$i" -gt 3 ]; then
      echo "Elasticsearch exited during startup:" >&2; compose logs --tail 40 es >&2; return 1
    fi
    # an error body has a numeric status too (503 while security starts), so match the colour
    [[ "$(curl -s -u "elastic:$ES_PASSWORD" "$ES_URL/_cluster/health?wait_for_status=yellow&timeout=1s" | jq -r '.status // empty' 2>/dev/null)" =~ ^(green|yellow)$ ]] && return 0
    sleep 2
  done
  echo "Elasticsearch did not come up:" >&2; compose logs --tail 40 es >&2; return 1
}

es() {  # es <method> <path> [json body] [curl args...]: prints the response body
  local m=$1 p=$2; shift 2
  local body=${1:-}; [ $# -gt 0 ] && shift
  if [ -n "$body" ]; then
    curl -s -u "elastic:$ES_PASSWORD" -X "$m" "$ES_URL$p" -H 'Content-Type: application/json' -d "$body" "$@"
  else
    curl -s -u "elastic:$ES_PASSWORD" -X "$m" "$ES_URL$p" "$@"
  fi
}

esql() {  # esql <query> [user:password]: the ES|QL JSON response (columns, values) or an error
  local auth=${2:-elastic:$ES_PASSWORD}
  curl -s -u "$auth" -X POST "$ES_URL/_query?format=json" -H 'Content-Type: application/json' \
    -d "$(jq -nc --arg q "$1" '{query: $q}')"
}
rows() { jq -r 'if .error then "error: \(.error.type): \(.error.reason)" else (.values | length) end'; }
col() { jq -r --arg c "$1" '((.columns // []) | map(.name) | index($c)) as $i | if $i == null then empty else (.values // [])[][$i] end'; }
err() {  # the error and its causes, outermost first
  jq -r '.error | if . then [recurse(.caused_by // empty) | "\(.type): \(.reason)"] | join(" <- ") else empty end'
}

# --- results -----------------------------------------------------------------------------------

RESULTS=()
CUR_VERSION=""
check() {  # check <name> <want> <got>: want is a literal, or ~regex, or >=N
  local name=$1 want=$2 got=$3 ok=false
  case "$want" in
    \~*) [[ "$got" =~ ${want:1} ]] && ok=true ;;
    \>=*) [[ "$got" =~ ^[0-9]+$ ]] && [ "$got" -ge "${want:2}" ] && ok=true ;;
    *) [ "$got" = "$want" ] && ok=true ;;
  esac
  if $ok; then
    printf '  \033[32mok\033[0m    %s\n' "$name"; RESULTS+=("$CUR_VERSION|ok|$name|")
  else
    printf '  \033[31mFAIL\033[0m  %s: want %s, got %s\n' "$name" "$want" "$(head -c 400 <<<"$got")"
    RESULTS+=("$CUR_VERSION|FAIL|$name|want $want, got $(head -c 200 <<<"$got" | tr '\n|' ' /')")
  fi
}

summary() {
  local f="$OUT/summary.md" v
  {
    echo "# $REPO_NAME end-to-end, $(date -u +%Y-%m-%dT%H:%MZ)"
    echo
    echo "Plugin: $($FROM_LOCAL && echo "local build of $(git -C "$REPO_DIR" rev-parse --short HEAD)" || echo "release v$PLUGIN_VERSION")"
    echo
    echo "| Elasticsearch | checks | failed |"
    echo "|---|---|---|"
    for v in "${VERSIONS[@]}"; do
      local n bad
      n=$(printf '%s\n' "${RESULTS[@]}" | grep -c "^$v|" || true)
      bad=$(printf '%s\n' "${RESULTS[@]}" | grep -c "^$v|FAIL|" || true)
      echo "| $v | $n | $bad |"
    done
    if printf '%s\n' "${RESULTS[@]}" | grep '|FAIL|' >/dev/null; then
      echo; echo "## Failures"; echo
      printf '%s\n' "${RESULTS[@]}" | grep '|FAIL|' | awk -F'|' '{printf "- %s %s: %s\n", $1, $3, $4}'
    fi
  } >"$f"
  echo; cat "$f"; echo; echo "(also in $f)"
  ! printf '%s\n' "${RESULTS[@]}" | grep '|FAIL|' >/dev/null
}

cleanup() { $KEEP || compose down -v --remove-orphans >/dev/null 2>&1 || true; }

main() {
  mkdir -p "$WORK"
  [ ${#VERSIONS[@]} -gt 0 ] || mapfile -t VERSIONS < <(released_versions)
  log "$REPO_NAME: Elasticsearch ${VERSIONS[*]} ($($FROM_LOCAL && echo local build || echo "release v$PLUGIN_VERSION"))"
  trap cleanup EXIT
  compose down -v --remove-orphans >/dev/null 2>&1 || true
  backends_up
  local v
  for v in "${VERSIONS[@]}"; do
    CUR_VERSION=$v
    log "Elasticsearch $v"
    if ! build_image "$v"; then check "plugin zip and image" "built" "failed"; continue; fi
    log "  image $ES_IMAGE with $PLUGIN_ZIP"
    if ! test_version "$v"; then check "test run completed" "yes" "aborted (see output above)"; fi
    compose logs es >"$OUT/es-$v.log" 2>&1 || true
  done
  summary
}
