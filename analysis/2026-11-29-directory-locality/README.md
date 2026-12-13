# Directory scheduling for local copies

Forcing RCP to draw all 32 file slots from one destination directory made a tree of 8,192 small
files take **32% longer on ext4 and 115% longer on XFS** with default copy acceleration. It lost all
20 paired rounds on each filesystem. Including the following filesystem flush reduced those
penalties to 20% and 85%. Eight active directories came within about 1% of the current walker on
both. Thirty-two saved 6.5% on this XFS workload and tied on ext4.

I would keep the current scheduling default. A bounded file queue can still provide backpressure. If
one is introduced, let several destination parents feed it and allow one busy parent to use the
spare capacity when the tree offers no alternatives.

## Directory window results

The tiny tree has 32 leaf directories with 256 files of 1 KiB each. The flat tree has the same 8,192
files under one leaf directory. The medium tree has 32 leaf directories with 16 files of 256 KiB
each, totaling 128 MiB.

The figures below are median paired changes in elapsed time against the existing walker at the same
32-file limit. Positive values mean the copy took longer. Each row has ten paired rounds on each of
two boots. Native ms is the baseline's median elapsed time. Automatic mode allows either tool to use
the filesystem's copy acceleration.

| Filesystem, copy mode | Shape  | Native ms | 1 parent | 8 parents | 32 parents | 1 parent through sync |
| --------------------- | ------ | --------: | -------: | --------: | ---------: | --------------------: |
| ext4, auto            | tiny   |      90.2 |   +32.0% |     −1.1% |       0.0% |                +19.9% |
| ext4, auto            | medium |      26.2 |   +21.3% |     +2.8% |      −0.6% |                 +8.2% |
| ext4, auto            | flat   |     119.7 |    −0.5% |     −1.5% |      −0.8% |                 +1.6% |
| XFS, auto             | tiny   |     114.9 |  +115.0% |     −0.3% |      −6.5% |                +85.2% |
| XFS, auto             | medium |      25.1 |   +54.8% |     −1.8% |      +5.6% |                +51.1% |
| XFS, auto             | flat   |     238.8 |    −1.8% |     −1.2% |      +2.2% |                 +0.6% |
| XFS, never            | tiny   |      94.7 |   +39.6% |     +0.3% |      +1.5% |                +11.6% |
| XFS, never            | medium |      31.1 |   +24.0% |     −4.0% |      −8.0% |                +11.4% |
| tmpfs, auto           | tiny   |      87.9 |   +30.0% |     +1.5% |      −2.6% |                +30.3% |
| tmpfs, auto           | medium |      26.6 |   +30.3% |     +7.9% |      +3.8% |                +28.8% |

Disabling XFS reflinks reduced the one-parent penalty on tiny files from 115% to 40%. It still lost
all 20 rounds, as it did on memory-backed tmpfs. The smaller differences were less consistent. For
example, on XFS with automatic copying, eight parents took 9.3% longer on the first boot and 7.6%
less time on the second. Thirty-two parents finished sooner in 13 of 20 rounds there.

### What changed inside the copy

On the 32-parent tiny-file workload, the eight-parent window admitted files with about four live
copies in the same parent. At 32 parents the mean was 1.1. At one parent it was 25.1 on ext4 and
29.7 on XFS. The mean time inside the destination file-create call, taking the median across trials,
rose from 14.0 to 28.5 µs on ext4 and from 30.2 to 51.5 µs on XFS. The corresponding p95 histogram
ceilings on XFS rose from 116 to 334 µs. Linux takes the destination directory's lock exclusively
when creating an entry. These timings are consistent with contention. Measuring lock wait separately
would be necessary to attribute a share of the slowdown to it.
[Linux directory locking](https://docs.kernel.org/filesystems/directory-locking.html)

With the same file count and sizes in a single flat directory, every policy had exactly one eligible
parent. The one-parent window finished within 2% of native on both ext4 and XFS. On the medium
workload each parent contains only 16 files, so a one-parent policy can use at most half of the 32
file slots. File-create times could fall while the whole copy took longer. The experiment pre-read
the complete source, leaving the effect of cold directory and file caches open.

The deep test completed on ext4 and XFS on both boots with just one file permit and one directory
slot. It verified 1,601 files in twenty 80-level chains with files at every level. An ancestor
waiting for descendants did not consume the only slot.

## Stock RCP and GNU cp

The stock trials timed GNU coreutils 9.4 and unmodified RCP 0.43.0 without probes. Each table entry
is the median command-return time across ten runs. The win count pairs default-resource RCP with
`cp -R` in the same round. The tuned RCP column uses four Tokio workers, up to 32 blocking threads,
and up to 32 files in flight.

| Filesystem, copy mode | Shape  | Stock RCP ms | Tuned RCP ms | `cp -R` ms | `cp -a` ms | Stock RCP wins vs. `cp -R` |
| --------------------- | ------ | -----------: | -----------: | ---------: | ---------: | -------------------------: |
| ext4, auto            | tiny   |        144.4 |         92.1 |       81.9 |       94.5 |                       0/10 |
| ext4, auto            | medium |         32.0 |         26.4 |       32.2 |       32.8 |                       5/10 |
| ext4, auto            | flat   |        152.9 |        122.1 |       93.0 |      106.4 |                       0/10 |
| XFS, auto             | tiny   |        172.8 |        104.8 |      126.2 |      145.8 |                       0/10 |
| XFS, auto             | medium |         27.7 |         24.0 |        9.7 |       10.7 |                       0/10 |
| XFS, auto             | flat   |        231.3 |        237.3 |      141.3 |      156.3 |                       0/10 |
| XFS, never            | tiny   |        157.6 |         95.9 |      154.7 |      170.3 |                       4/10 |
| XFS, never            | medium |         35.2 |         31.2 |       48.3 |       51.2 |                      10/10 |

The XFS medium workload changed winner with the copy mode. With cloning enabled, `cp -R` returned in
9.7 ms against 27.7 ms for default RCP. With cloning disabled, RCP finished in 35.2 ms against 48.3
ms for `cp -R`, winning all ten rounds. Its paired advantage there was 27.1% at command return and
6.3% through the subsequent flush. On ext4 the same shape split the rounds five apiece.

Tuning concurrency alone also changed the result for the XFS tiny tree in automatic mode. The
unmodified RCP binary went from 172.8 to 104.8 ms, ahead of `cp -R` at 126.2 ms. On ext4 the same
change reduced RCP's time from 144.4 to 92.1 ms, with `cp -R` still ahead at 81.9 ms.

### EBS

These timings cover local virtual disks with a warm source. The published AWS bulk benchmark puts
its source and destination on two ext4 arrays built from EC2 instance-store NVMe. Its EBS volume
holds the OS. An EBS comparison still needs measured RCP and GNU cp runs on volumes with recorded
IOPS and throughput. Same-volume XFS clones and copies that write the payload should be reported
separately, with warm and cold source runs.
[AWS benchmark storage layout](../../infra/aws_benchmark/LARGE_WORKLOADS.md#storage-admission)

## Experiment

The experiment changes which destination parent gets the next regular-file copy in a fresh local
tree. It targets the RCP 0.43.0 checkout at `15f3aa1d28b246de198282e2bcd34db7c491e872`. Both patches
apply to that revision.

The window comparison uses one release executable. In the control, the ordinary walker acquires its
file permit before spawning each file. The three treatments keep this admission and set a maximum of
1, 8 or 32 destination parents supplying regular-file work at once. With 32 file slots, a busy
balanced tree targets roughly 32, 4 or 1 simultaneous files per active parent, respectively. When
fewer parents have work, one parent can use spare file slots. Existing jobs finish when another
parent becomes ready, so the per-parent shares can change during a run.

Only files being admitted or copied hold a slot. The directory walker holds a weak reference to the
slot between admissions and drops it before joining its children. A parent can retain its descriptor
and finalization state. A subdirectory needs no file reservation to descend. A file waiting for
admission can still delay the discovery of later entries in the same listing. The experiment covers
filesystems that supply regular-file type hints. The window bounds parents supplying file copies.
Directory traversal and its descriptors remain under the walker's existing resource policy.

The reference comparison uses the unmodified release binary at its default resource settings and at
the same four-worker, 32-file settings as the prototype. It also times the inactive prototype, GNU
`cp -R` and GNU `cp -a`. All five commands in this comparison run without timing probes.

### Machine and storage

Each boot used an offline Linux 6.18.60 KVM guest with eight vCPUs on an Intel Core i7-12700K and 6
GiB RAM. Ext4 and XFS each had a fresh 4 GiB virtio-blk disk on the same WSL2 ext4 backing
filesystem. QEMU opened the images with `cache=none`. Both guest devices reported 512-byte sectors
and the `none` I/O scheduler. Both filesystems used 4 KiB blocks. XFS enabled reflinks. A 3 GiB
tmpfs mount provided a memory-backed control. A trial's source and destination always shared the
same mount.

Before timing, a separate 1 MiB RCP copy checked the copy mode. FIEMAP showed identical shared
source and destination extents for XFS in automatic mode. XFS with cloning disabled and ext4 in both
modes had zero shared bytes. Tmpfs did not support the query. This check sampled one file per mode.
The workload measurements retain each tool's actual copy implementation.

## Comparing runs

The controlled RCP variants use four Tokio workers, up to 32 blocking threads, and 32 file slots.
The stock default resolves its file limit to eight on this guest.
[Automatic file limit](../../common/src/config.rs)

Every variant copies the same generated source within its fixture run. Before each copy the harness
flushes the scratch filesystem and reads and hashes the entire source. The destination is new each
time. The harness verifies the path, size and SHA-256 content of every output file, as well as the
directory tree. Each filesystem and copy-mode run generates its own source bytes. GNU `cp -a` uses
archive preservation, `cp -R` uses recursive defaults, and RCP uses its default preservation.
Validation covers names, sizes, and contents.

Wall time ends when the foreground command returns. A separate clock ends after a successful
`sync -f` on the scratch filesystem. Both exclude content validation and cleanup. Every RCP variant
in the window comparison includes the same destination-create instrumentation. It times successful
exclusive file creates on the blocking worker. Queueing, copying payloads, and setting attributes
occur outside that interval. Time inside the syscall can include descheduling and filesystem work.
The mean uses summed nanoseconds and the exact successful-create count. Each p95 is a histogram
bucket upper bound. Scheduler occupancy is sampled when a file is admitted. Its per-parent count
includes the new file, and its directory count includes slots reserved during admission. The
windowed variants also pay for admission bookkeeping and these counters. Occupancy was recorded only
for those variants, so the native walker's distribution across parents is unknown.

Each five-round sequence puts every variant in each of the five positions. The second sequence
reverses the ordering to balance which variant precedes which over ten rounds. A paired wall-time
change compares a treatment with the native control in the same round of the same boot, then takes
the median of those changes. The stock comparison uses unmodified RCP with its default resource
settings as its baseline within the selected copy mode. A negative change means the treatment
finished sooner.

All 1,404 copies passed content and tree verification. The two boots contributed 1,000 window
performance trials and four deep correctness checks. The second boot added 400 stock-tool comparison
trials. The create probe counted all 4,102,404 expected regular-file creates in the instrumented RCP
runs.

## Reproducing the experiment

In a disposable checkout at the source revision above, copy this experiment directory to
`analysis/2026-11-29-directory-locality/`. The driver loads the fixture manifest and benchmark
helpers from that checkout. Set `exp` to the absolute path of the copied directory and `bin` to an
existing directory for the binaries. From the repository root, save the stock release before
applying the patches. The paths below use the project's default Linux x86-64 musl release target.

```sh
just build-release
cp target/x86_64-unknown-linux-musl/release/rcp "$bin/stock-rcp"
git apply "$exp/directory-window.patch" "$exp/create-latency.patch"
just build-release
cp target/x86_64-unknown-linux-musl/release/rcp target/x86_64-unknown-linux-musl/release/filegen "$bin/"
strip "$bin/stock-rcp" "$bin/rcp" "$bin/filegen"
```

Put the patched release `rcp` and the release `filegen` on the benchmark host. The harness needs the
repository's `benchmarks/` directory, Python 3, and GNU coreutils. Run it once per filesystem on an
existing scratch directory. Use a new result filename outside that directory.

```sh
python3 "$exp/run.py" --rcp "$bin/rcp" --filegen "$bin/filegen" \
  --scratch "$scratch" --output "$results" --repeats 10 \
  --case deep-20x80 --case tiny --case medium --case flat
```

Use `--reflink never` to bypass the kernel copy shortcut in RCP and disable cloning in GNU cp. The
two tools may still use different data-copy implementations. For the stock comparisons, add
`--stock-rcp "$bin/stock-rcp"` and select just the performance cases.

The summary checks the raw runs and prints per-workload wall, CPU, create, and occupancy
measurements. Give it both boot directories to pool the within-round comparisons.

```sh
python3 "$exp/summarize.py" "$exp"/results/boot-*/*.json
```

The two boots use the same release executables and fixture definitions. Boot one ran the ext4
automatic-copy series before XFS. Boot two reversed that order, then ran the stock comparisons. The
second driver also relaxed an output check so directory reservations and occupied file permits are
checked against their respective limits. A parent may reserve a slot before a file permit becomes
available. The measured scheduling code and commands are identical across boots.

The raw records include the commands, source and destination digests, file counts, run order,
timings, and scheduler observations for each trial. The environment files record the disk geometry,
mounts, copy-mode witness, and SHA-256 of the executables, harness and raw records. A patch
reconstructs the exact first driver from the supplied second driver.

- [Boot one records](results/boot-1/) and [guest configuration](results/environment/boot-1.json)
- [Boot two records](results/boot-2/) and [guest configuration](results/environment/boot-2.json)
- [First driver reconstruction](results/environment/boot-1-driver.patch)
