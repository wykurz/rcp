"""Storage beside the two arrays, for the matrix cells that measure there.

`nfs`: the two arrays, served by the kernel NFS server on the loopback and mounted back, with a
fixed delay on the loopback, so that every operation costs a request to a server. `memory`: two
roots in memory. `ebs`: the two network volumes that the launch template gives a worker beside
its root, each with a filesystem of its own, so that what the cache does not hold is paid for
from the requests a volume answers in a second. All are prepared by the trusted supervisor before
any candidate process exists, as the arrays are (large_storage.py); the measurement unit only
finds the mounts.

The image has the NFS packages installed and their services masked: the supervisor starts from
a machine where no NFS program runs, mounts what the server needs itself, and refuses a machine
where a server runs already.
"""

from contextlib import ExitStack
from dataclasses import dataclass
import os
from pathlib import Path
import re
import socket
import statistics
import time

from . import large_storage
from .common import require
from .large_storage import SIDES

NFS_MOUNTS = {"source": "nfs-source", "destination": "nfs-destination"}
MEMORY_MOUNTS = {"source": "memory-source", "destination": "memory-destination"}
EBS_MOUNTS = {"source": "ebs-source", "destination": "ebs-destination"}
# where each kind of storage is found under the data directory, by its side
MOUNTS = {"nfs": NFS_MOUNTS, "memory": MEMORY_MOUNTS, "ebs": EBS_MOUNTS}
# the two network volumes of a worker, as its launch template makes them: the general-purpose
# kind, with the requests and the megabytes a second that such a volume has at no further price
EBS_BYTES = 64 * 1024 ** 3
EBS_IOPS = 3000
EBS_THROUGHPUT_MIBPS = 125
# what names each storage in a result. A result is kept on the line of its storage: another
# protocol version, another delay or a server that waits for its disks is other storage and
# takes another name here, and so is a volume of another kind or with other limits
STORAGE_IDS = {"nfs": {side: f"c5d-raid0-ext4-{side}-nfs42-5ms-v1" for side in SIDES},
               "memory": {side: f"c5d-tmpfs-{side}-v1" for side in SIDES},
               "ebs": {side: f"c5d-ebs-gp3-{EBS_IOPS}iops-{EBS_THROUGHPUT_MIBPS}mibps-ext4-{side}-v1" for side in SIDES}}
NFS_VERSION = "4.2"
# an NFS 4 server answers no more requests at once than it has threads, and the tools keep one
# request per file in flight: as many as the machine has CPUs, 96 on the worker
NFS_THREADS = 256
# added to every packet on the loopback: a request and its reply cost twice this
NFS_DELAY_MICROSECONDS = 2500
# what a round trip may measure before the mounts are trusted: the two delays, and little more
ROUND_TRIP_SECONDS = (0.0050, 0.0080)
NFS_PORT = 2049
# each root in memory, with limits that keep a runaway copy from taking the machine's memory. The
# bytes: ten million files of 1 KB take a page each, 39 GiB. The inodes: a hard link takes one of
# the limit as a file does, and the destination holds a copy of the ten million files and the
# tree that rlink makes of it
MEMORY_BYTES = 64 * 1024 ** 3
MEMORY_INODES = 24_000_000
# where the traced runs of a suite that records traces leave them, and the room there: what a run
# may leave before it records no more, what the last command may add to that, and some to spare
TRACES = "traces"
TRACE_BYTES = 5 * 1024 ** 3
# who may open perf events, where the kernel says it, and the level a run that records needs
PERF_PARANOID = Path("/proc/sys/kernel/perf_event_paranoid")
PERF_PARANOID_LEVEL = 1
# the two daemons a server for NFS 4 alone needs, as transient units. The client tracker has to
# run before the server starts, or the first create waits out the server's grace period; mountd
# answers the kernel's questions about exports and opens no socket of its own with the two old
# protocol versions off
TRACKER, MOUNTD = "rcp-nfsdcld", "rcp-nfs-mountd"


@dataclass(frozen=True)
class Kernel:
    """Where the kernel shows and takes the state of its NFS client and server."""

    # from Linux 6.12 a client that finds its server on the same host reads and writes files
    # directly, past the network ("LOCALIO"): the delay would then reach every request but those
    # for file data
    localio: Path = Path("/sys/module/nfs/parameters/localio_enabled")
    clients: Path = Path("/sys/fs/nfs")
    server: Path = Path("/proc/fs/nfsd")
    # where Ubuntu's nfs.conf tells the daemons to find the kernel's pipes
    pipes: Path = Path("/run/rpc_pipefs")


def _mountinfo():
    return Path("/proc/self/mountinfo").read_text()


def _mounted(inventory):
    """Each mount point of a mount inventory with its filesystem type and source."""
    found = {}
    for line in inventory.splitlines():
        before, separator, after = line.partition(" - ")
        left, right = before.split(), after.split()
        if separator and len(left) >= 5 and len(right) >= 2:
            found[left[4]] = (right[0], right[1])
    return found


def _round_trip(samples=9):
    """Seconds one round trip to the server takes: a connection is open after one."""
    times = []
    for _ in range(samples):
        started = time.monotonic()
        with socket.create_connection(("127.0.0.1", NFS_PORT), timeout=5):
            times.append(time.monotonic() - started)
    return statistics.median(times)


def prepare_nfs(data, state, budget, execute, *, kernel=Kernel(), inventory=_mountinfo, round_trip=_round_trip,
                pause=time.sleep):
    """Serve the two arrays over NFS on the loopback, delay the loopback and mount them back.

    `state` is the supervisor's own directory in memory. Returns what was set up, for the report.
    Nothing is trusted before it is checked: the daemons run, the server waits for no client of an
    earlier life, the mounts are the loopback exports, none takes the same-host shortcut, and a
    round trip costs what the delay says.
    """
    exports = {side: data / side for side in SIDES}
    mounts = {side: data / NFS_MOUNTS[side] for side in SIDES}
    # the tracker's record of clients: one from an earlier boot would have the server wait for them
    tracking = state / "nfsdcld"
    require(all(not os.path.lexists(path) for path in (*mounts.values(), tracking)),
            "NFS mount point or client record already exists")
    execute(["modprobe", "--all", "sch_netem", "nfsd", "nfs", "nfsv4"], budget)
    # before any mount: a mount keeps the choice it was made with
    if kernel.localio.exists():
        kernel.localio.write_text("N\n")
    # no delegations: a client then opens and closes every file at the server, whatever the
    # kernel's version thinks of handing out delegations, and a cache drop returns none one by one
    execute(["sysctl", "--quiet", "--write", "fs.leases-enable=0"], budget)
    present = _mounted(inventory())
    kernel.pipes.mkdir(exist_ok=True)
    for kind, source, target in (("nfsd", "nfsd", kernel.server), ("rpc_pipefs", "sunrpc", kernel.pipes)):
        if str(target) not in present:
            execute(["mount", "-t", kind, source, str(target)], budget)
    # a server someone else started would keep its listeners, its protocol versions and its exports
    require((kernel.server / "threads").read_text().strip() == "0", "an NFS server is already running")
    tracking.mkdir(mode=0o700)
    daemons = {TRACKER: ("/usr/sbin/nfsdcld", "--foreground", "--storagedir", str(tracking)),
               MOUNTD: ("/usr/sbin/rpc.mountd", "--foreground", "--no-nfs-version", "2", "--no-nfs-version", "3")}

    def running():
        for unit in daemons:
            execute(["systemctl", "is-active", "--quiet", unit + ".service"], budget)

    for unit, program in daemons.items():
        execute(["systemd-run", "--quiet", "--collect", "--unit=" + unit, *program], budget)
    # the tracker opens its pipe a moment after it starts, and a daemon that cannot start is gone by then
    pause(1)
    running()
    for side in SIDES:
        # async: the server answers without waiting for its disks, so the arrays add no latency of
        # their own to the delay
        execute(["exportfs", "-o", "rw,async,no_subtree_check", f"127.0.0.1:{exports[side]}"], budget)
    execute(["rpc.nfsd", "--host", "127.0.0.1", "--no-nfs-version", "3", str(NFS_THREADS)], budget)
    # on the supervisor's loopback only: the measurement unit has a network of its own
    execute(["tc", "qdisc", "add", "dev", "lo", "root", "netem", "delay", f"{NFS_DELAY_MICROSECONDS}us",
             "limit", "100000"], budget)
    for side in SIDES:
        mounts[side].mkdir()
        execute(["mount.nfs", f"127.0.0.1:{exports[side]}", str(mounts[side]), "-o", "vers=" + NFS_VERSION], budget)
    running()
    # a server that found no tracker, or a client to wait for, answers no create for 90 seconds
    require((kernel.server / "v4_end_grace").read_text().strip() == "Y", "the NFS server is in its grace period")
    for entry in sorted(kernel.clients.glob("*/localio")):
        require(entry.read_text().strip() == "0", "an NFS mount still takes the same-host shortcut")
    found = _mounted(inventory())
    for side in SIDES:
        require(found.get(str(mounts[side])) == ("nfs4", f"127.0.0.1:{exports[side]}"),
                "NFS mount is not the loopback export")
    seconds = round_trip()
    require(ROUND_TRIP_SECONDS[0] <= seconds <= ROUND_TRIP_SECONDS[1],
            f"an NFS round trip takes {seconds * 1000:.2f} ms, not the intended one")
    return dict(layout="nfs-loopback-v1", version=NFS_VERSION, threads=NFS_THREADS,
                delay_microseconds=NFS_DELAY_MICROSECONDS, round_trip_seconds=seconds,
                exports={side: str(path) for side, path in exports.items()},
                mounts={side: str(path) for side, path in mounts.items()})


def prepare_traces(data, budget, uid, gid, execute):
    """Make room in memory for the traces of a run and let the benchmark account record them.

    The traces are kept off the arrays, so that writing them costs a traced command no
    input or output there. dial9 samples the stacks of a process through perf events. An account
    without privileges may open those for its own processes from `kernel.perf_event_paranoid`
    2 down, and the events that record a thread leaving the CPU from 1 down; the image has the
    distribution's 4. The setting says who may observe, and costs a command that records nothing
    nothing. A kernel that already allows more is left as it is.
    """
    mount = data / TRACES
    require(not os.path.lexists(mount), "trace root already exists")
    mount.mkdir()
    execute(["mount", "-t", "tmpfs", "-o", f"size={TRACE_BYTES // 1024 ** 3}g,nosuid,nodev,noexec,mode=0755",
             "tmpfs", str(mount)], budget)
    os.chown(mount, uid, gid)
    before = now = int(PERF_PARANOID.read_text())
    if before > PERF_PARANOID_LEVEL:
        execute(["sysctl", "--quiet", "--write", f"kernel.perf_event_paranoid={PERF_PARANOID_LEVEL}"], budget)
        now = PERF_PARANOID_LEVEL
    return dict(layout="tmpfs-traces-v1", size_bytes=TRACE_BYTES, mount=str(mount),
                perf_event_paranoid=dict(before=before, now=now))


def prepare_memory(data, budget, uid, gid, execute):
    """Mount the two roots in memory and hand them to the benchmark account."""
    mounts = {side: data / MEMORY_MOUNTS[side] for side in SIDES}
    require(all(not os.path.lexists(path) for path in mounts.values()), "memory root already exists")
    options = f"size={MEMORY_BYTES // 1024 ** 3}g,nr_inodes={MEMORY_INODES},nosuid,nodev,mode=0755"
    for side in SIDES:
        mounts[side].mkdir()
        execute(["mount", "-t", "tmpfs", "-o", options, "tmpfs", str(mounts[side])], budget)
        os.chown(mounts[side], uid, gid)
    return dict(layout="tmpfs-pair-v1", size_bytes=MEMORY_BYTES, inodes=MEMORY_INODES,
                mounts={side: str(path) for side, path in mounts.items()})


def select_volumes(tree):
    """The two network volumes of a worker in its block-device inventory, the one for the source first.

    The root is a network volume too and is in use: it has partitions. The two that are not are
    alike in everything, so their serial numbers, which are their names at the provider, say
    which holds the source: the names of their devices follow the order the kernel found them in.
    """
    require(isinstance(tree, dict) and isinstance(tree.get("blockdevices"), list), "missing block-device inventory")
    volumes = []
    for disk in tree["blockdevices"]:
        require(isinstance(disk, dict), "invalid block-device inventory entry")
        if (disk.get("model") or "").strip() != large_storage.EBS_MODEL or disk.get("children"):
            continue
        require(disk.get("type") == "disk" and re.fullmatch(r"/dev/nvme[0-9]+n1", disk.get("path") or ""),
                "unexpected network volume device")
        require(disk.get("mountpoints") in ([], [None]) and disk.get("fstype") is None and disk.get("ro") is False,
                "network volume is mounted, occupied or read-only")
        require(type(disk.get("size")) is int and disk["size"] == EBS_BYTES, "unexpected network volume size")
        require(isinstance(disk.get("serial"), str) and 0 < len(disk["serial"].strip()) <= 64
                and isinstance(disk.get("maj:min"), str)
                and re.fullmatch(r"[0-9]+:[0-9]+", disk["maj:min"]), "missing volume identity")
        volumes.append(disk)
    require(len(volumes) == 2, "expected exactly two unused volumes beside the root volume")
    for field in ("path", "maj:min", "serial"):
        require(len({volume[field].strip() for volume in volumes}) == 2, "duplicate volume identity")
    return sorted(volumes, key=lambda volume: volume["serial"].strip())


def prepare_ebs(data, budget, uid, gid, execute):
    """Format the worker's two network volumes, mount each as a root and hand them to the benchmark account.

    The filesystem is the one `mkfs.ext4` makes when nothing is said of its geometry, as a user
    of such a volume has it, mounted as the arrays are. Its tables are written when it is made:
    left to the kernel, they would be written in the background of the first copies and take
    requests that the volume then has not left for the copy. Both volumes are checked before
    either is changed, and each is formatted and mounted through the descriptor it was checked
    through.
    """
    mounts = {side: data / EBS_MOUNTS[side] for side in SIDES}
    require(all(not os.path.lexists(path) for path in mounts.values()), "volume root already exists")
    with ExitStack() as stack:
        volumes = select_volumes(large_storage.inventory(execute, budget))
        held = []
        for volume in volumes:
            fd, number = large_storage.open_block(volume["path"], stack)
            large_storage.check_disk(volume, fd, number, execute, budget, model=large_storage.EBS_MODEL)
            held.append((fd, number))
        require(len({number for _, number in held}) == 2, "overlapping opened volumes")
        for side, (fd, number) in zip(SIDES, held):
            large_storage.format_mount(fd, number, mounts[side], budget, execute)
            os.chown(mounts[side], uid, gid)
    return dict(layout="ebs-gp3-pair-ext4-v1", volume_bytes=EBS_BYTES,
                volumes={side: volume["serial"].strip() for side, volume in zip(SIDES, volumes)},
                mounts={side: str(path) for side, path in mounts.items()})
