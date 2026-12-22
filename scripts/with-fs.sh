#!/bin/bash
# run a command as the caller, with temporary files on a disposable mounted POSIX filesystem

set -euo pipefail

usage() {
    cat >&2 <<'EOF'
usage: with-fs.sh PROFILE [--] COMMAND [ARG ...]
profiles: btrfs, btrfs-noacl, btrfs-compress, xfs, ext4, tmpfs, overlayfs, fuse, nfs3, nfs42
EOF
}

if [[ "$#" -lt 2 ]]; then
    usage
    exit 2
fi

profile="$1"
shift
if [[ "${1:-}" == "--" ]]; then
    shift
fi
if [[ "$#" -eq 0 ]]; then
    usage
    exit 2
fi

case "$profile" in
    btrfs | btrfs-noacl | btrfs-compress | xfs | ext4 | tmpfs | overlayfs | fuse | nfs3 | nfs42) ;;
    *)
        echo "with-fs: unknown profile '$profile'" >&2
        usage
        exit 2
        ;;
esac

# keep caller PATH first (for offline test stubs) while finding /usr/sbin tools on Debian/minimal shells
export PATH="$PATH:/usr/sbin:/sbin"

uid="$(id -u)"
gid="$(id -g)"
if [[ "$uid" -eq 0 ]]; then
    echo "with-fs: run as a non-root user" >&2
    exit 1
fi

require_cmd() {
    local tool="$1"
    if ! command -v "$tool" >/dev/null 2>&1; then
        echo "with-fs: required command '$tool' is unavailable" >&2
        exit 127
    fi
}

require_cmd mountpoint
require_cmd stat

fusermount_bin=""
case "$profile" in
    btrfs)
        for tool in mkfs.btrfs btrfs sudo truncate; do
            require_cmd "$tool"
        done
        ;;
    btrfs-noacl | btrfs-compress)
        for tool in mkfs.btrfs sudo truncate; do
            require_cmd "$tool"
        done
        ;;
    xfs)
        for tool in mkfs.xfs sudo truncate; do
            require_cmd "$tool"
        done
        ;;
    ext4)
        for tool in mkfs.ext4 sudo truncate; do
            require_cmd "$tool"
        done
        ;;
    tmpfs | overlayfs)
        require_cmd sudo
        ;;
    fuse)
        if [[ -z "${RCP_TEST_FUSE_BIN:-}" ]] || [[ ! -x "$RCP_TEST_FUSE_BIN" ]]; then
            echo "with-fs: RCP_TEST_FUSE_BIN must point to an executable rcp_test_fuse binary" >&2
            exit 127
        fi
        if [[ "${RCP_TEST_FUSE_SUDO:-0}" == "1" ]]; then
            require_cmd sudo
        elif command -v fusermount3 >/dev/null 2>&1; then
            fusermount_bin="fusermount3"
        elif command -v fusermount >/dev/null 2>&1; then
            fusermount_bin="fusermount"
        else
            echo "with-fs: required command 'fusermount3' (or 'fusermount') is unavailable" >&2
            exit 127
        fi
        ;;
    nfs3 | nfs42)
        for tool in sudo exportfs mount.nfs; do
            require_cmd "$tool"
        done
        ;;
esac

mountinfo_has_option() {
    local target="$1"
    local expected_fs="$2"
    local expected_opt="$3"
    local mountinfo="${RCP_TEST_MOUNTINFO:-/proc/self/mountinfo}"
    [[ -r "$mountinfo" ]] || return 1
    awk -F ' ' -v target="$target" -v fs="$expected_fs" -v opt="$expected_opt" '
        {
            sep = 0
            for (i = 1; i <= NF; i++) {
                if ($i == "-") { sep = i; break }
            }
            if (sep == 0 || $5 != target) next
            fstype = $(sep + 1)
            super_opts = $(sep + 3)
            if (fs != "" && fstype != fs) next
            if (opt == "" || index("," super_opts ",", "," opt ",") > 0 || index("," $6 ",", "," opt ",") > 0) {
                found = 1
                exit 0
            }
        }
        END { exit(found ? 0 : 1) }
    ' "$mountinfo"
}

# keep Unix socket fixture paths short, independently of the caller's TMPDIR
fixture="$(mktemp -d /tmp/rcp-fs.XXXXXX)"
mount_dir="$fixture/m"
mkdir "$mount_dir"
cmd_pid=""
fuse_pid=""
nfs_export=""
nfs_localio_path=""
nfs_localio_prev=""
overlay_mounted=0

unmount_fixture() {
    if [[ "$profile" == "fuse" && "${RCP_TEST_FUSE_SUDO:-0}" != "1" ]]; then
        "$fusermount_bin" -u "$mount_dir"
    else
        sudo -n umount "$mount_dir"
    fi
}

fuse_pid_alive() {
    [[ -n "$fuse_pid" ]] || return 1
    if [[ "${RCP_TEST_FUSE_SUDO:-0}" == "1" ]]; then
        sudo -n kill -0 "$fuse_pid" 2>/dev/null
    else
        kill -0 "$fuse_pid" 2>/dev/null
    fi
}

stop_fuse_daemon() {
    [[ -n "$fuse_pid" ]] || return 0
    for _ in $(seq 1 30); do
        if ! fuse_pid_alive; then
            wait "$fuse_pid" 2>/dev/null || true
            fuse_pid=""
            return 0
        fi
        sleep 0.1
    done
    if [[ "${RCP_TEST_FUSE_SUDO:-0}" == "1" ]]; then
        sudo -n kill -TERM "$fuse_pid" 2>/dev/null || true
    else
        kill -TERM "$fuse_pid" 2>/dev/null || true
    fi
    wait "$fuse_pid" 2>/dev/null || true
    fuse_pid=""
}

restore_nfs_localio() {
    if [[ -n "$nfs_localio_path" && -n "$nfs_localio_prev" ]]; then
        sudo -n sh -c 'printf "%s" "$2" > "$1"' _ "$nfs_localio_path" "$nfs_localio_prev" 2>/dev/null || true
        nfs_localio_path=""
        nfs_localio_prev=""
    fi
}

cleanup_fixture() {
    local mount_status=0 cleanup_rc=0
    mountpoint -q "$mount_dir" || mount_status=$?
    case "$mount_status" in
        0)
            if ! unmount_fixture; then
                echo "with-fs: cannot unmount; preserved fixture at $fixture" >&2
                return 1
            fi
            ;;
        32)
            # an early signal can arrive while rcp_test_fuse is still finishing mount()
            if [[ "$profile" == "fuse" && -n "$fuse_pid" ]]; then
                if [[ "${RCP_TEST_FUSE_SUDO:-0}" == "1" ]]; then
                    sudo -n kill -TERM "$fuse_pid" 2>/dev/null || true
                else
                    kill -TERM "$fuse_pid" 2>/dev/null || true
                fi
                wait "$fuse_pid" 2>/dev/null || true
                fuse_pid=""
                if mountinfo_has_option "$mount_dir" "" ""; then
                    if ! unmount_fixture; then
                        echo "with-fs: cannot unmount; preserved fixture at $fixture" >&2
                        return 1
                    fi
                fi
            fi
            ;;
        1)
            # a disconnected (ENOTCONN) FUSE mount causes mountpoint(1) to exit 1 rather than 0
            if [[ "$profile" == "fuse" ]] && mountinfo_has_option "$mount_dir" "" ""; then
                if ! unmount_fixture; then
                    echo "with-fs: cannot unmount disconnected FUSE mount; preserved fixture at $fixture" >&2
                    return 1
                fi
            else
                echo "with-fs: cannot verify mount state; preserved fixture at $fixture" >&2
                return 1
            fi
            ;;
        *)
            echo "with-fs: cannot verify mount state; preserved fixture at $fixture" >&2
            return 1
            ;;
    esac
    stop_fuse_daemon
    if [[ -n "$nfs_export" ]]; then
        if ! sudo -n exportfs -u "$nfs_export"; then
            echo "with-fs: failed to remove NFS export $nfs_export; preserved fixture at $fixture" >&2
            return 1
        fi
    fi
    if [[ "$overlay_mounted" -eq 1 && -d "$fixture/work" ]]; then
        # the kernel creates overlayfs work/work owned by root mode 0000 during mount
        if ! sudo -n rm -rf -- "$fixture/work"; then
            cleanup_rc=1
        fi
    fi
    case "$profile" in
        overlayfs | fuse | nfs3 | nfs42)
            # host-backed test trees may retain 0444/0000 directories after an aborted test
            chmod -R u+rwx -- "$fixture" 2>/dev/null || true
            ;;
    esac
    if ! rm -rf -- "$fixture"; then
        if [[ "$overlay_mounted" -eq 1 && -d "$fixture/upper" ]]; then
            sudo -n rm -rf -- "$fixture/upper" || true
            if ! rm -rf -- "$fixture"; then
                cleanup_rc=1
            fi
        else
            cleanup_rc=1
        fi
    fi
    return "$cleanup_rc"
}

cleanup() {
    local status=$?
    trap - EXIT INT TERM
    if ! cleanup_fixture; then
        [[ "$status" -ne 0 ]] || status=1
    fi
    restore_nfs_localio
    exit "$status"
}

stop_command() {
    trap '' INT TERM
    if [[ -n "$cmd_pid" ]]; then
        kill -s "$1" -- "-$cmd_pid" 2>/dev/null || true
        wait "$cmd_pid" 2>/dev/null || true
    fi
    exit "$2"
}

trap cleanup EXIT
trap 'stop_command INT 130' INT
trap 'stop_command TERM 143' TERM

extra_env=()

case "$profile" in
    btrfs)
        truncate -s 8G "$fixture/image"
        mkfs.btrfs -q "$fixture/image"
        sudo -n mount -t btrfs -o loop "$fixture/image" "$mount_dir"
        if [[ "$(stat -f -c %T "$mount_dir")" != "btrfs" ]]; then
            echo "with-fs: temporary filesystem is not btrfs" >&2
            exit 1
        fi
        sudo -n chown "$uid:$gid" "$mount_dir"
        btrfs subvolume create "$mount_dir/subvol-b" >/dev/null
        extra_env+=("RCP_TEST_FS_SUBVOL_B=$mount_dir/subvol-b")
        ;;
    btrfs-noacl)
        truncate -s 2G "$fixture/image"
        mkfs.btrfs -q "$fixture/image"
        sudo -n mount -t btrfs -o loop,noacl "$fixture/image" "$mount_dir"
        if [[ "$(stat -f -c %T "$mount_dir")" != "btrfs" ]]; then
            echo "with-fs: temporary filesystem is not btrfs" >&2
            exit 1
        fi
        if ! mountinfo_has_option "$mount_dir" "btrfs" "noacl"; then
            echo "with-fs: btrfs mount does not report noacl option" >&2
            exit 1
        fi
        sudo -n chown "$uid:$gid" "$mount_dir"
        ;;
    btrfs-compress)
        truncate -s 2G "$fixture/image"
        mkfs.btrfs -q "$fixture/image"
        sudo -n mount -t btrfs -o loop,compress-force=zstd:3 "$fixture/image" "$mount_dir"
        if [[ "$(stat -f -c %T "$mount_dir")" != "btrfs" ]]; then
            echo "with-fs: temporary filesystem is not btrfs" >&2
            exit 1
        fi
        if ! mountinfo_has_option "$mount_dir" "btrfs" "compress-force=zstd:3" \
            && ! mountinfo_has_option "$mount_dir" "btrfs" "compress-force=zstd"; then
            echo "with-fs: btrfs mount does not report compress-force=zstd option" >&2
            exit 1
        fi
        sudo -n chown "$uid:$gid" "$mount_dir"
        ;;
    xfs)
        truncate -s 2G "$fixture/image"
        mkfs.xfs -q -m reflink=1 "$fixture/image"
        sudo -n mount -t xfs -o loop "$fixture/image" "$mount_dir"
        if [[ "$(stat -f -c %T "$mount_dir")" != "xfs" ]]; then
            echo "with-fs: temporary filesystem is not xfs" >&2
            exit 1
        fi
        sudo -n chown "$uid:$gid" "$mount_dir"
        ;;
    ext4)
        truncate -s 2G "$fixture/image"
        mkfs.ext4 -q "$fixture/image"
        sudo -n mount -t ext4 -o loop "$fixture/image" "$mount_dir"
        if [[ "$(stat -f -c %T "$mount_dir")" != "ext2/ext3" ]]; then
            echo "with-fs: temporary filesystem is not ext4" >&2
            exit 1
        fi
        if ! mountinfo_has_option "$mount_dir" "ext4" ""; then
            echo "with-fs: temporary filesystem mountinfo is not ext4" >&2
            exit 1
        fi
        sudo -n chown "$uid:$gid" "$mount_dir"
        ;;
    tmpfs)
        sudo -n mount -t tmpfs -o size=2G,mode=0755 tmpfs "$mount_dir"
        if [[ "$(stat -f -c %T "$mount_dir")" != "tmpfs" ]]; then
            echo "with-fs: temporary filesystem is not tmpfs" >&2
            exit 1
        fi
        sudo -n chown "$uid:$gid" "$mount_dir"
        ;;
    overlayfs)
        mkdir -p "$fixture/lower/lower_fixture/sub" "$fixture/upper" "$fixture/work"
        printf 'lower-file-content\n' > "$fixture/lower/lower_fixture/plain.txt"
        printf 'lower-readonly\n' > "$fixture/lower/lower_fixture/readonly.txt"
        chmod 0444 "$fixture/lower/lower_fixture/readonly.txt"
        printf 'lower-nested\n' > "$fixture/lower/lower_fixture/sub/nested.txt"
        ln -s plain.txt "$fixture/lower/lower_fixture/link.txt"
        overlay_mounted=1
        sudo -n mount -t overlay overlay \
            -o "lowerdir=$fixture/lower,upperdir=$fixture/upper,workdir=$fixture/work" \
            "$mount_dir"
        if [[ "$(stat -f -c %T "$mount_dir")" != "overlayfs" ]]; then
            echo "with-fs: temporary filesystem is not overlayfs" >&2
            exit 1
        fi
        extra_env+=("RCP_TEST_FS_LOWER_FIXTURE=$mount_dir/lower_fixture")
        ;;
    fuse)
        mkdir -p "$fixture/backing"
        ready_file="$fixture/fuse.ready"
        fuse_log="$fixture/fuse.log"
        fuse_args=(
            --backing "$fixture/backing"
            --mount "$mount_dir"
            --ready-file "$ready_file"
            --nonseekable
            --dt-unknown
            --no-seek-data
            --no-xattr
        )
        # detach daemon stdio from caller pipes so an unmount failure cannot hang downstream tee
        if [[ "${RCP_TEST_FUSE_SUDO:-0}" == "1" ]]; then
            # invoking user owns $fixture and opens the diagnostic log so it stays readable and removable
            # shellcheck disable=SC2024
            sudo -n "$RCP_TEST_FUSE_BIN" --uid "$uid" --gid "$gid" "${fuse_args[@]}" \
                >"$fuse_log" 2>&1 </dev/null &
        else
            "$RCP_TEST_FUSE_BIN" "${fuse_args[@]}" >"$fuse_log" 2>&1 </dev/null &
        fi
        fuse_pid=$!
        ready=0
        for _ in $(seq 1 50); do
            if [[ -f "$ready_file" ]]; then
                ready=1
                break
            fi
            if ! fuse_pid_alive; then
                wait "$fuse_pid" || true
                fuse_pid=""
                if [[ -s "$fuse_log" ]]; then
                    cat "$fuse_log" >&2
                fi
                echo "with-fs: FUSE daemon exited before becoming ready" >&2
                exit 1
            fi
            sleep 0.1
        done
        if [[ "$ready" -ne 1 ]]; then
            if [[ -s "$fuse_log" ]]; then
                cat "$fuse_log" >&2
            fi
            echo "with-fs: timed out waiting for FUSE mount readiness" >&2
            exit 1
        fi
        fs_type="$(stat -f -c %T "$mount_dir")"
        case "$fs_type" in
            fuse | fuseblk) ;;
            *)
                echo "with-fs: temporary filesystem is not fuse (got '$fs_type')" >&2
                exit 1
                ;;
        esac
        ;;
    nfs3 | nfs42)
        chmod 0755 "$fixture"
        mkdir -p "$fixture/export"
        nfsd_threads_path="${RCP_TEST_NFSD_THREADS:-/proc/fs/nfsd/threads}"
        # /proc/fs/nfsd/{threads,v4_end_grace} are 0600 root:root on Linux, so inspect via sudo
        nfsd_threads="$(sudo -n sh -c 'cat "$1" 2>/dev/null || echo 0' _ "$nfsd_threads_path")"
        if [[ "${nfsd_threads:-0}" == "0" ]]; then
            sudo -n systemctl start nfs-server
        fi
        if [[ -z "${RCP_TEST_NFS_LOCALIO:-}" ]]; then
            # load the NFS client module before the first mount so localio_enabled exists
            sudo -n modprobe nfs 2>/dev/null || true
        fi
        localio_path="${RCP_TEST_NFS_LOCALIO:-/sys/module/nfs/parameters/localio_enabled}"
        if sudo -n test -e "$localio_path"; then
            localio_prev="$(sudo -n sh -c 'cat "$1" 2>/dev/null || true' _ "$localio_path")"
            case "$localio_prev" in
                N | n | 0 | "") ;;
                *)
                    nfs_localio_path="$localio_path"
                    nfs_localio_prev="$localio_prev"
                    if ! sudo -n sh -c 'printf N > "$1"' _ "$localio_path" 2>/dev/null; then
                        nfs_localio_path=""
                        nfs_localio_prev=""
                    fi
                    ;;
            esac
        fi
        grace_path="${RCP_TEST_NFSD_GRACE:-/proc/fs/nfsd/v4_end_grace}"
        if sudo -n test -e "$grace_path"; then
            grace_state="$(sudo -n sh -c 'cat "$1" 2>/dev/null || true' _ "$grace_path")"
            if [[ "$grace_state" != "Y" ]]; then
                sudo -n sh -c 'printf Y > "$1"' _ "$grace_path" 2>/dev/null || true
            fi
        fi
        nfs_fsid="$(printf '%s' "$fixture" | cksum | awk '{ id = $1 % 2147483646; if (id == 0) id = 1; print id }')"
        nfs_export_candidate="127.0.0.1:$fixture/export"
        sudo -n exportfs -o "rw,async,no_subtree_check,fsid=$nfs_fsid" "$nfs_export_candidate"
        nfs_export="$nfs_export_candidate"
        if [[ "$profile" == "nfs3" ]]; then
            sudo -n mount -t nfs -o vers=3,nolock,proto=tcp,actimeo=0 "$nfs_export" "$mount_dir"
            expected_nfs_type="nfs"
            expected_nfs_opt="vers=3"
        else
            sudo -n mount -t nfs -o vers=4.2,proto=tcp,actimeo=0 "$nfs_export" "$mount_dir"
            expected_nfs_type="nfs4"
            expected_nfs_opt="vers=4.2"
        fi
        if [[ "$(stat -f -c %T "$mount_dir")" != "nfs" ]]; then
            echo "with-fs: temporary filesystem is not nfs" >&2
            exit 1
        fi
        if ! mountinfo_has_option "$mount_dir" "$expected_nfs_type" "$expected_nfs_opt"; then
            echo "with-fs: NFS mount does not report $expected_nfs_type with $expected_nfs_opt" >&2
            exit 1
        fi
        extra_env+=("RCP_TEST_FS_EXPORT_DIR=$fixture/export")
        ;;
esac

tmp_dir="$mount_dir/tmp"
mkdir -p "$tmp_dir"
echo "Test filesystem ($profile): $tmp_dir (uid=$uid)"

# job control gives the command its own process group; the interruptible wait lets
# signal handlers terminate only that command group and reap it before unmounting
set -m
env "TMPDIR=$tmp_dir" "RCP_TEST_FS_PROFILE=$profile" ${extra_env[@]+"${extra_env[@]}"} "$@" &
cmd_pid=$!
wait "$cmd_pid"
