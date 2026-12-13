#!/bin/bash
# builds the release binaries that the AWS benchmark measures and traces.
#
# usage: build-benchmark-binaries.sh OUTPUT_DIRECTORY
#
# The binaries are linked against a musl compiled with frame pointers, in place of the libc that
# Rust bundles, so that a stack recorded from a thread blocked in libc reaches the code that made
# it wait (scripts/frame-pointer-musl.py says how). The flake builds that musl, so this needs Nix
# beside the Rust toolchain. The benchmark workflow builds its binaries with this script and so
# does a validation job, where a recipe that no longer builds fails a pull request and not a
# scheduled run.

set -euo pipefail

if [ "$#" -ne 1 ]; then
    echo 'usage: build-benchmark-binaries.sh OUTPUT_DIRECTORY' >&2
    exit 2
fi
# RUSTFLAGS in the environment replaces the flags in .cargo/config.toml. The workflows set it to
# the flags of the workspace; adding the libc directory to an empty value would drop them all.
if [ -z "${RUSTFLAGS:-}" ]; then
    echo 'RUSTFLAGS must carry the flags of the workspace (.cargo/config.toml), as the workflows set it' >&2
    exit 2
fi

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
OUTPUT="$(realpath -m -- "$1")"
cd "$REPO_ROOT"

TARGET_DIR="$(realpath -m -- "${CARGO_TARGET_DIR:-target}")"
LIBC_DIR="$TARGET_DIR/frame-pointer-musl"
case "$LIBC_DIR" in
    *[[:space:]]*)
        echo "RUSTFLAGS cannot carry a directory with whitespace in its name: $LIBC_DIR" >&2
        exit 2
        ;;
esac

python3 scripts/frame-pointer-musl.py build "$LIBC_DIR"
# rustc searches the directories of -L before the libc that it bundles
RUSTFLAGS="$RUSTFLAGS -L native=$LIBC_DIR" just build-release

mkdir -p "$OUTPUT"
binaries=()
for name in rcp rcpd filegen rcmp rlink rrm; do
    install -m 0755 "$TARGET_DIR/x86_64-unknown-linux-musl/release/$name" "$OUTPUT/$name"
    strip --strip-debug "$OUTPUT/$name"
    size=$(stat -c %s "$OUTPUT/$name")
    if [ "$size" -le 0 ] || [ "$size" -gt 134217728 ]; then
        echo "$name is $size bytes: not a binary that a run accepts" >&2
        exit 1
    fi
    # a binary that links and does not start would cost a run its day: each one runs here
    "$OUTPUT/$name" --version > /dev/null
    binaries+=("$OUTPUT/$name")
done
python3 scripts/frame-pointer-musl.py check "${binaries[@]}"
