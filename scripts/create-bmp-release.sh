#!/usr/bin/env bash
#
# Cut a release containing only the print-bmp* binaries built by the latest
# successful "BMP examples" workflow run.
#
# The release is a prerelease, which makes Release skip both crates.io
# publishing and its own artifact upload — the binaries attached here are the
# only assets on the release.
#
# Usage:
#   scripts/create-bmp-release.sh v0.15.0 [--run-id ID] [--branch main]
#                                     [--target main] [--stable] [--dry-run]
#
#   --run-id   use this workflow run instead of the latest successful one
#   --branch   branch to search for a run (default: main)
#   --target   git ref the release tag points at (default: --branch)
#   --stable   cut a normal release, not a prerelease
#   --dry-run  resolve and download only; change nothing on GitHub
set -euo pipefail

TAG="" RUN_ID="" BRANCH="main" TARGET="" STABLE=0 DRY_RUN=0
while [[ $# -gt 0 ]]; do
  case "$1" in
    --run-id) RUN_ID="$2"; shift 2 ;;
    --branch) BRANCH="$2"; shift 2 ;;
    --target) TARGET="$2"; shift 2 ;;
    --stable) STABLE=1; shift ;;
    --dry-run) DRY_RUN=1; shift ;;
    -h | --help) sed -n '2,17p' "$0"; exit 0 ;;
    *)
      if [[ -z "$TAG" ]]; then TAG="$1"; shift
      else
        echo "unexpected argument: $1" >&2
        exit 2
      fi
      ;;
  esac
done

[[ -n "$TAG" ]] || {
  echo "usage: $(basename "$0") <tag> [--run-id ID] [--branch main] [--target ref] [--stable] [--dry-run]" >&2
  exit 2
}
TARGET="${TARGET:-$BRANCH}"

command -v gh >/dev/null || {
  echo "gh is required" >&2
  exit 1
}
REPO="$(gh repo view --json nameWithOwner -q .nameWithOwner)"
WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"' EXIT

# Pick the run whose artifacts we ship.
if [[ -z "$RUN_ID" ]]; then
  RUN_ID="$(gh run list -R "$REPO" --workflow bmp-examples.yml --branch "$BRANCH" \
    --status success --limit 1 --json databaseId -q '.[0].databaseId')"
fi
[[ -n "$RUN_ID" ]] || {
  echo "no successful bmp-examples run found on '$BRANCH'" >&2
  exit 1
}
echo "==> run ${RUN_ID} (${REPO})"
gh run view "$RUN_ID" -R "$REPO" --json displayTitle,headSha -q '"    \(.displayTitle) @ \(.headSha[0:12])"'

gh run download "$RUN_ID" -R "$REPO" -D "$WORK"
FILES=("$WORK"/*/netgauze-print-bmp*)
[[ -e "${FILES[0]}" ]] || {
  echo "run ${RUN_ID} produced no print-bmp binaries" >&2
  exit 1
}
echo "==> assets"
printf '    %s\n' "${FILES[@]##*/}"

# The binaries embed the commit they were built from; a mismatch means the
# release would ship code that is not the tagged code.
SHA="$(printf '%s' "${FILES[0]}" | sed -n 's/.*-g\([0-9a-f]\{7,40\}\)-.*/\1/p')"
if [[ -n "$SHA" ]] && git rev-parse --verify --quiet "${TAG}^{commit}" >/dev/null; then
  TAG_SHA="$(git rev-parse --short=12 "${TAG}^{commit}")"
  [[ "$TAG_SHA" == "$SHA"* ]] ||
    echo "WARNING: binaries built from ${SHA:0:12}, tag ${TAG} points at ${TAG_SHA}" >&2
fi

if ((DRY_RUN)); then
  echo "==> dry run, nothing published"
  exit 0
fi

ARGS=(release create "$TAG" "${FILES[@]}" -R "$REPO" --target "$TARGET"
      --title "$TAG" --generate-notes)
((STABLE)) || ARGS+=(--prerelease)
echo "==> ${ARGS[*]}"
gh "${ARGS[@]}"