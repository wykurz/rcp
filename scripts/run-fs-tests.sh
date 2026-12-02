#!/bin/bash
# run capability-matched test suites on one or all disposable mounted POSIX filesystems

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
CARGO_HOST="$SCRIPT_DIR/cargo-host.sh"
WITH_FS="$SCRIPT_DIR/with-fs.sh"
ALL_PROFILES=(btrfs btrfs-noacl btrfs-compress xfs ext4 tmpfs overlayfs fuse nfs3 nfs42)

usage() {
    cat >&2 <<'EOF'
usage: run-fs-tests.sh PROFILE [NEXTEST_ARG ...]
       run-fs-tests.sh --all [NEXTEST_ARG ...]
profiles: btrfs, btrfs-noacl, btrfs-compress, xfs, ext4, tmpfs, overlayfs, fuse, nfs3, nfs42
EOF
}

if [[ "$#" -lt 1 ]]; then
    usage
    exit 2
fi

run_nextest() {
    "$CARGO_HOST" nextest run --no-tests=fail "$@"
}

run_profile_inner() {
    local profile="$1"
    shift
    local common_dir_filter='test(read_entries_) | test(capped_entries_) | test(cursor_) | test(independent_cursors_) | test(make_dir_creates_and_returns_usable_dir) | test(reopen_) | test(hard_link_entry_swap_never_leaks_sentinel)'

    case "$profile" in
        btrfs | xfs)
            run_nextest -p rcp-tools-common --lib "$@"
            run_nextest -p rcp-tools-rcp --lib \
                -E 'test(discovery_sees_file_replaced_after_cursor_open)' "$@"
            run_nextest -p rcp-tools-rcp --test filesystem_semantics "$@"
            run_nextest -p rcp-tools-rcp --test cli \
                -E 'test(/^acls::/) | test(/^reflink::/) | test(/^delete::/)' "$@"
            run_nextest -p rcp-tools-rlink --test acls --test reflink --test delete "$@"
            run_nextest -p rcp-tools-rrm --test tests "$@"
            run_nextest -p rcp-tools-rchm --test tests "$@"
            run_nextest -p rcp-tools-rcmp --test tests "$@"
            run_nextest -p rcp-tools-rcp --test remote_tests \
                -E 'test(test_remote_filesystem_multi_batch_cursor_and_dereference)' "$@"
            ;;
        tmpfs)
            run_nextest -p rcp-tools-common --lib "$@"
            run_nextest -p rcp-tools-rcp --test filesystem_semantics "$@"
            run_nextest -p rcp-tools-rcp --test cli \
                -E 'test(/^acls::/) | test(/^reflink::/) | test(/^delete::/)' "$@"
            ;;
        overlayfs)
            run_nextest -p rcp-tools-common --lib "$@"
            run_nextest -p rcp-tools-rcp --test filesystem_semantics "$@"
            run_nextest -p rcp-tools-rcp --test cli \
                -E 'test(/^acls::/) | test(/^delete::/)' "$@"
            run_nextest -p rcp-tools-rlink --test tests "$@"
            run_nextest -p rcp-tools-rrm --test tests "$@"
            run_nextest -p rcp-tools-rchm --test tests "$@"
            ;;
        btrfs-noacl)
            run_nextest -p rcp-tools-rcp --test filesystem_semantics "$@"
            run_nextest -p rcp-tools-rcp --test cli \
                -E 'test(/^reflink::/) | test(/^delete::/)' "$@"
            run_nextest -p rcp-tools-rrm --test tests "$@"
            run_nextest -p rcp-tools-rchm --test tests "$@"
            run_nextest -p rcp-tools-rcmp --test tests "$@"
            run_nextest -p rcp-tools-rcp --test remote_tests \
                -E 'test(test_remote_filesystem_multi_batch_cursor_and_dereference)' "$@"
            ;;
        btrfs-compress)
            run_nextest -p rcp-tools-rcp --test filesystem_semantics "$@"
            run_nextest -p rcp-tools-rcp --test cli \
                -E 'test(/^reflink::/) | test(/^delete::/)' "$@"
            run_nextest -p rcp-tools-rlink --test reflink "$@"
            run_nextest -p rcp-tools-rcp --test remote_tests \
                -E 'test(test_remote_sparse_)' "$@"
            ;;
        ext4)
            run_nextest -p rcp-tools-rcp --test filesystem_semantics "$@"
            run_nextest -p rcp-tools-rcp --test cli \
                -E 'test(/^acls::/) | test(/^reflink::/) | test(/^delete::/)' "$@"
            run_nextest -p rcp-tools-rlink --test acls --test reflink --test delete "$@"
            run_nextest -p rcp-tools-rrm --test tests "$@"
            run_nextest -p rcp-tools-rchm --test tests "$@"
            run_nextest -p rcp-tools-rcmp --test tests "$@"
            run_nextest -p rcp-tools-rcp --test remote_tests \
                -E 'test(test_remote_filesystem_multi_batch_cursor_and_dereference)' "$@"
            ;;
        fuse)
            run_nextest -p rcp-tools-common --lib \
                -E "($common_dir_filter) & not test(acl) & not test(read_entries_lists_children_with_dtype_hints) & not test(cursor_handles_empty_and_non_utf8_names)" "$@"
            run_nextest -p rcp-tools-rcp --test filesystem_semantics "$@"
            run_nextest -p rcp-tools-rcp --test remote_tests \
                -E 'test(test_remote_filesystem_multi_batch_cursor_and_dereference)' "$@"
            ;;
        nfs3)
            run_nextest -p rcp-tools-common --lib -E "$common_dir_filter" "$@"
            run_nextest -p rcp-tools-rcp --test filesystem_semantics "$@"
            run_nextest -p rcp-tools-rcp --test remote_tests \
                -E 'test(test_remote_filesystem_multi_batch_cursor_and_dereference)' "$@"
            ;;
        nfs42)
            run_nextest -p rcp-tools-common --lib \
                -E "($common_dir_filter) & not test(acl)" "$@"
            run_nextest -p rcp-tools-rcp --test filesystem_semantics "$@"
            run_nextest -p rcp-tools-rcp --test remote_tests \
                -E 'test(test_remote_filesystem_multi_batch_cursor_and_dereference)' "$@"
            ;;
        *)
            echo "run-fs-tests: unknown profile '$profile'" >&2
            exit 2
            ;;
    esac
}

run_profile() {
    local profile="$1"
    shift
    echo "=== Running POSIX filesystem suite: $profile ==="
    if [[ "$profile" == "fuse" ]]; then
        local target target_dir fuse_bin
        "$CARGO_HOST" build -p rcp-tools-common --example rcp_test_fuse
        target="$("$CARGO_HOST" --print-target)"
        target_dir="${CARGO_TARGET_DIR:-$REPO_ROOT/target}"
        fuse_bin="$target_dir/$target/debug/examples/rcp_test_fuse"
        RCP_TEST_FUSE_BIN="$fuse_bin" "$WITH_FS" "$profile" -- "$0" --inner "$profile" "$@"
    else
        "$WITH_FS" "$profile" -- "$0" --inner "$profile" "$@"
    fi
}

if [[ "$1" == "--inner" ]]; then
    shift
    if [[ "$#" -lt 1 ]]; then
        usage
        exit 2
    fi
    run_profile_inner "$@"
    exit 0
fi

if [[ "$1" == "--all" ]]; then
    shift
    for profile in "${ALL_PROFILES[@]}"; do
        run_profile "$profile" "$@"
    done
    exit 0
fi

case "$1" in
    btrfs | btrfs-noacl | btrfs-compress | xfs | ext4 | tmpfs | overlayfs | fuse | nfs3 | nfs42)
        run_profile "$@"
        ;;
    *)
        echo "run-fs-tests: unknown profile '$1'" >&2
        usage
        exit 2
        ;;
esac
