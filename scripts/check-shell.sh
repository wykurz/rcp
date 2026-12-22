#!/usr/bin/env bash
# runs warning-level ShellCheck across active repository shell scripts (or explicit file paths).

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd -P)"
SHELLCHECK_BIN="${SHELLCHECK:-shellcheck}"

if [ "${1:-}" = "--root" ]; then
    if [ "$#" -lt 2 ]; then
        printf 'usage: %s [--root REPOSITORY] [SCRIPT ...]\n' "$0" >&2
        exit 2
    fi
    REPO_ROOT="$2"
    shift 2
fi

if [ "$#" -gt 0 ]; then
    exec "$SHELLCHECK_BIN" -S warning -- "$@"
fi

if ! REPO_ROOT="$(cd "$REPO_ROOT" 2>/dev/null && pwd -P)"; then
    printf 'repository root does not exist\n' >&2
    exit 2
fi

# collect tracked and untracked non-ignored shell scripts while skipping preserved raw provenance
files=()
while IFS= read -r -d '' file; do
    if [ -f "$REPO_ROOT/$file" ]; then
        files+=("$file")
    fi
done < <(
    git -C "$REPO_ROOT" ls-files -z --cached --others --exclude-standard -- \
        '*.sh' ':!analysis/2026-10-11/raw/provenance/**' | LC_ALL=C sort -z
)

if [ "${#files[@]}" -eq 0 ]; then
    printf 'ERROR: no shell scripts found under %s\n' "$REPO_ROOT" >&2
    exit 1
fi

cd "$REPO_ROOT"
exec "$SHELLCHECK_BIN" -S warning -- "${files[@]}"
