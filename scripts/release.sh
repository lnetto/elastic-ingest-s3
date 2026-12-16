#!/usr/bin/env bash
# Publishes the plugin to the GitHub release v<pluginVersion>, one zip per Elasticsearch version, from this
# machine (there is no CI). Run it after pushing a pluginVersion bump, and now and then to pick up new
# Elasticsearch releases:
#   1. lists the Elasticsearch releases the GitHub release has no zip for yet (scripts/missing-es-versions.sh)
#   2. builds each with ./build-plugin.sh (Docker)
#   3. tests exactly those zips with e2e/run.sh, if the repo has one: nothing is published unless all pass
#   4. creates the release at the pushed HEAD if needed, uploads the zips and refreshes the notes
#
# Usage: scripts/release.sh [--dry-run] [--skip-e2e] [<es version>...]
#   no versions   every missing one;  --dry-run   build and test, publish nothing
# Needs Docker, gh (authenticated), jq, git; a clean checkout of main that matches origin/main.
set -euo pipefail
cd "$(dirname "$0")/.."
DRY=false E2E=true VERSIONS=()
for a in "$@"; do
  case $a in
    --dry-run) DRY=true ;;
    --skip-e2e) E2E=false ;;
    -*) echo "unknown option $a" >&2; exit 2 ;;
    *) VERSIONS+=("$a") ;;
  esac
done
prop() { sed -n "s/^$1=//p" plugin/gradle.properties; }
PLUGIN_VERSION=$(prop pluginVersion)
TAG="v$PLUGIN_VERSION"

# what gets published must be what is on GitHub
git fetch -q origin main
[ -z "$(git status --porcelain -- plugin scripts build-plugin.sh docker)" ] || { echo "uncommitted changes in plugin/, scripts/, docker/ or build-plugin.sh" >&2; exit 1; }
[ "$(git rev-parse HEAD)" = "$(git rev-parse origin/main)" ] || { echo "HEAD is not origin/main: push (or pull) first" >&2; exit 1; }

if [ ${#VERSIONS[@]} -eq 0 ]; then
  mapfile -t VERSIONS < <(scripts/missing-es-versions.sh | jq -r '.[]')
fi
[ ${#VERSIONS[@]} -gt 0 ] || { echo "$TAG has a zip for every Elasticsearch release; nothing to do"; exit 0; }
echo "$TAG: building for Elasticsearch ${VERSIONS[*]}"

STAGE=$(mktemp -d); trap 'rm -rf "$STAGE"' EXIT
props=$(cat plugin/gradle.properties)
restore() { printf '%s\n' "$props" >plugin/gradle.properties; git checkout -q -- dist 2>/dev/null || true; git clean -fq -- dist 2>/dev/null || true; }
for v in "${VERSIONS[@]}"; do
  echo "  build $v"
  if ! ES_VERSION=$v ./build-plugin.sh >"$STAGE/build-$v.log" 2>&1; then
    restore; tail -20 "$STAGE/build-$v.log" >&2; echo "build for $v failed" >&2; exit 1
  fi
  zip=$(ls dist/*-"$PLUGIN_VERSION"-es"$v".zip)
  cp "$zip" "$STAGE/"
  restore
done

if $E2E && [ -x e2e/run.sh ]; then
  echo "  e2e ${VERSIONS[*]}"
  E2E_ZIPS=$STAGE e2e/run.sh "${VERSIONS[@]}" || { echo "e2e failed: nothing published (e2e/out/summary.md)" >&2; exit 1; }
elif $E2E; then
  echo "  no e2e/run.sh in this repo: publishing untested zips" >&2
fi

if $DRY; then
  echo "dry run: would publish"; ls "$STAGE"/*.zip; exit 0
fi
gh release view "$TAG" >/dev/null 2>&1 || gh release create "$TAG" --target "$(git rev-parse HEAD)" --title "$TAG" --notes ""
gh release upload "$TAG" "$STAGE"/*.zip --clobber
gh release edit "$TAG" --notes "$(scripts/release-notes.sh "$TAG")" >/dev/null
echo "published: $(gh release view "$TAG" --json url -q .url)"
