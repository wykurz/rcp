#!/bin/bash
# the first process of the kernel test machine, which scripts/kernel-tests.py builds around it.
#
# usage, in the machine:  /init                   (the kernel starts it)
#        anywhere else:   kernel-tests-init.sh PLAN RESULTS JOBS LIMIT_SECONDS
#
# Runs every test executable of the plan (lines of NUMBER<tab>DIRECTORY<tab>EXECUTABLE), JOBS of
# them side by side and one test at a time within each, as a Nix build of the package runs them.
# What each one did is written to RESULTS when it ends:
#
#     RCP-KERNEL-TESTS kernel RELEASE
#     RCP-KERNEL-TESTS result NUMBER EXIT_STATUS SECONDS
#     | a line that the executable printed
#     RCP-KERNEL-TESTS end NUMBER
#
# An executable that ended cleanly is summed up by its "test result:" lines, and anything else is
# sent whole. No executable gets more than LIMIT_SECONDS.
#
# In the machine this script also mounts what a process expects to find, runs the executables as
# the user of a Nix build, and powers the machine off at the end. RESULTS is the second serial port
# there: the kernel keeps the first one for its console, so a line of its log cannot land inside a
# result. The second form runs a plan as the calling user, which is how
# scripts/test-kernel-tests.py exercises the script.

set -u

MARKER=RCP-KERNEL-TESTS

# run one test executable; what it printed and how it ended stay in its directory under $WORK
run_one() { # number directory executable
    local number=$1 directory=$2 executable=$3
    local work=$WORK/$number started status
    mkdir -p "$work/tmp"
    [ -z "$OWNER" ] || chown "$OWNER" "$work/tmp"
    started=$(date +%s)
    (
        cd "$directory" || exit 127
        # timeout ends the executable and whatever it started. It and env are looked up here,
        # before the environment becomes the one of a build. A shell ignores the interrupt and the
        # quit signal in what it starts in the background, which a test must not inherit. The
        # queue of ended executables stays behind as well.
        exec timeout --signal=KILL "$LIMIT" "${AS_BUILD_USER[@]}" \
            env -i --default-signal=INT,QUIT PATH=/bin HOME=/homeless-shelter TMPDIR="$work/tmp" \
            "$executable" --test-threads=1 4>&-
    ) > "$work/output" 2>&1
    status=$?
    echo "$status $(($(date +%s) - started))" > "$work/status"
}

# wait for an executable to end, and send its result
send_next() {
    local number status seconds line
    # an executable ends within its limit, so a longer wait means that its result was lost
    read -r -t "$((LIMIT + 120))" number <&4 || return 1
    read -r status seconds < "$WORK/$number/status"
    {
        printf '%s result %s %s %s\n' "$MARKER" "$number" "$status" "$seconds"
        while IFS= read -r line || [ -n "$line" ]; do
            if [ "$status" != 0 ] || [[ $line == "test result:"* ]]; then
                printf '| %s\n' "$line"
            fi
        done < "$WORK/$number/output"
        printf '%s end %s\n' "$MARKER" "$number"
    } >&3
}

run_plan() { # plan results jobs
    local plan=$1 results=$2 jobs=$3 running=0 number directory executable
    exec 3>> "$results"
    # each executable that ends writes its number here: nothing is polled, and no end is missed
    mkfifo "$WORK/ended"
    exec 4<> "$WORK/ended"
    printf '%s kernel %s\n' "$MARKER" "$(uname -r)" >&3
    while IFS=$'\t' read -r number directory executable; do
        if [ "$running" -ge "$jobs" ]; then
            send_next || return 1
            running=$((running - 1))
        fi
        # the results port is the main shell's alone: closing it at the end waits for what was
        # written only if nothing else holds it
        {
            run_one "$number" "$directory" "$executable"
            echo "$number" >&4
        } < /dev/null 3>&- &
        running=$((running + 1))
    done < "$plan"
    while [ "$running" -gt 0 ]; do
        send_next || return 1
        running=$((running - 1))
    done
    # closing the port waits until what was written to it has been sent
    exec 3>&-
}

if [ "$$" = 1 ]; then
    # the kernel started this script as root, and put the words of its command line that it does
    # not know itself (kernel_tests_jobs=, kernel_tests_limit=) into the environment
    export PATH=/bin
    tool=/kernel-tests/busybox
    $tool mount -t proc proc /proc
    $tool mount -t sysfs sysfs /sys
    $tool mount -t devtmpfs devtmpfs /dev
    mkdir -p /dev/shm
    $tool mount -t tmpfs -o mode=1777 tmpfs /dev/shm
    # nothing has configured this machine, so its loopback interface is still down
    $tool ifconfig lo up
    # what a build under the systemd unit of nix-daemon may open
    ulimit -n 1048576
    # the results port carries the bytes as they are written
    stty -F /dev/ttyS1 raw -echo clocal
    WORK=/tmp/kernel-tests
    mkdir -p "$WORK"
    # the user and the group of a Nix build
    OWNER=1000:100
    AS_BUILD_USER=(chroot --userspec="$OWNER" --groups=100 --skip-chdir /)
    LIMIT=${kernel_tests_limit:-1800}
    run_plan /kernel-tests/plan /dev/ttyS1 "${kernel_tests_jobs:-2}"
    exec $tool poweroff -f
fi

if [ "$#" -ne 4 ]; then
    echo 'usage: kernel-tests-init.sh PLAN RESULTS JOBS LIMIT_SECONDS' >&2
    exit 2
fi
WORK=$(mktemp -d)
trap 'rm -rf "$WORK"' EXIT
OWNER=
AS_BUILD_USER=()
LIMIT=$4
run_plan "$1" "$2" "$3"
