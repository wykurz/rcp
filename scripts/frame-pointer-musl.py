#!/usr/bin/env python3
"""Build musl with frame pointers, and check that a binary was linked against it.

    frame-pointer-musl.py build OUTPUT_DIRECTORY
    frame-pointer-musl.py check BINARY...

Rust's musl targets link the `libc.a` that ships with the toolchain, and that archive is compiled
without frame pointers. A stack that is walked by frame pointer, as the kernel does for `perf` and
for `--dial9-trace`, therefore ends at the first libc function: a thread parked in a futex wait
shows one frame, and nothing of the code that made it wait.

`build` compiles the same musl release with frame pointers and leaves its `libc.a`, alone, in the
output directory. Passing that directory to rustc as `-L native=DIRECTORY` makes the linker take
this archive in place of the bundled one, because rustc searches the directories of `-L` before its
own. The start files stay the toolchain's, which is why `build` refuses a toolchain that bundles
another release than the pinned one.

The archive is to differ from the bundled one in its frame pointers and in as little else as can
be, so `build` compiles it with the GCC series that compiled the bundled one, which the objects of
the bundled archive name. The compiler matters more than the frame pointers do: with a libc from
GCC 13, `rrm` used about 2 % more CPU than with the bundled libc from GCC 9.4, with frame pointers
or without, and with a libc from GCC 9.5 it used the same as with the bundled one, with frame
pointers too.

`check` reads the linked binaries, so that a toolchain which orders that search differently fails
the build and does not quietly bring the shallow stacks back. It looks at one function, `syscall`:
the futex waits of Rust's standard library and of parking_lot go through it, and the archive is
compiled as a whole, so what holds for this function holds for the rest of libc.

x86-64 only: nothing else is built this way, and `check` reads x86-64 instructions.
"""

import hashlib
import http.client
import io
import os
from pathlib import Path
import platform
import re
import shutil
import subprocess
import sys
import tarfile
import tempfile
import time
import urllib.request


ROOT = Path(__file__).resolve().parents[1]
TARGET = "x86_64-unknown-linux-musl"

# the release that the pinned Rust toolchain bundles for its musl targets
VERSION = "1.2.5"
SHA256 = "a9a118bbe84d8764da0ea0d28b3ab3fae8477fc7e4085d90102b8596fc7c75e4"
# where the release tarball is served byte for byte, in the order tried: two distribution archives
# that are made to be fetched by every build, then the project's own server
SOURCES = (
    f"https://deb.debian.org/debian/pool/main/m/musl/musl_{VERSION}.orig.tar.gz",
    f"https://archive.ubuntu.com/ubuntu/pool/universe/m/musl/musl_{VERSION}.orig.tar.gz",
    f"https://musl.libc.org/releases/musl-{VERSION}.tar.gz",
)
# the release is about 1 MiB; a source that serves more than this, or takes longer, is not it
LIMIT = 16 * 1024 * 1024
SECONDS_PER_READ = 120
SECONDS_PER_SOURCE = 300

# -fPIC because rustc links the archive into position-independent executables, as it does with the
# bundled one. GCC omits the frame pointer of leaf functions on x86-64 unless told otherwise, and a
# frame missing there hides the caller of every such function.
CFLAGS = "-fPIC -fno-omit-frame-pointer -mno-omit-leaf-frame-pointer"

USAGE = """usage: frame-pointer-musl.py build OUTPUT_DIRECTORY
       frame-pointer-musl.py check BINARY...
"""


class Failure(Exception):
    """A reason to stop, which the command line reports without a traceback."""


def _read(source, limit):
    """Read a source to its end, or to one byte past `limit`."""
    deadline = time.monotonic() + SECONDS_PER_SOURCE
    chunks, size = [], 0
    with urllib.request.urlopen(source, timeout=SECONDS_PER_READ) as response:
        while size <= limit:
            if time.monotonic() > deadline:
                raise TimeoutError(f"not served within {SECONDS_PER_SOURCE} s")
            chunk = response.read(min(1 << 16, limit + 1 - size))
            if not chunk:
                break
            chunks.append(chunk)
            size += len(chunk)
    return b"".join(chunks)


def fetch(sources, sha256, limit=LIMIT):
    """Return the bytes with this SHA-256 from the first source that serves exactly them."""
    refused = []
    for source in sources:
        try:
            data = _read(source, limit)
        except (OSError, ValueError, http.client.HTTPException) as error:
            refused.append(f"{source}: {error}")
            continue
        if len(data) > limit:
            refused.append(f"{source}: served more than {limit} bytes")
            continue
        digest = hashlib.sha256(data).hexdigest()
        if digest != sha256:
            refused.append(f"{source}: SHA-256 {digest}, not the pinned {sha256}")
            continue
        return data
    raise Failure("no source served the pinned release:\n  " + "\n  ".join(refused))


def bundled_archive():
    """Where the Rust toolchain of this repository keeps the libc that it links into musl binaries."""
    arguments = ["rustc", "--print", "target-libdir", "--target", TARGET]
    try:
        done = subprocess.run(arguments, cwd=ROOT, capture_output=True, text=True)
    except OSError as error:
        raise Failure(f"cannot run rustc: {error}") from error
    if done.returncode != 0:
        raise Failure(f"rustc does not name its {TARGET} libraries:\n{done.stderr.strip()}")
    return Path(done.stdout.strip()) / "self-contained" / "libc.a"


def bundled_releases(archive):
    """The musl releases that a bundled `libc.a` names: its own version, as it reports it at run time."""
    return sorted({match.decode() for match in re.findall(rb"(?<=\x00)\d+\.\d+\.\d+(?=\x00)", archive.read_bytes())})


def require_bundled_release(archive):
    """Stop unless the toolchain bundles the pinned release: its start files are linked beside our archive."""
    try:
        releases = bundled_releases(archive)
    except OSError as error:
        raise Failure(f"cannot read the libc that the Rust toolchain bundles, {archive}: {error}") from error
    if VERSION not in releases:
        raise Failure(f"the Rust toolchain bundles musl {' '.join(releases) or 'of an unknown release'}, not {VERSION}"
                      f" ({archive}): pin its release in {Path(__file__).name} (VERSION, SHA256)")


def bundled_compiler(archive):
    """The command of the GCC series that compiled a bundled `libc.a`, such as `gcc-9`: its objects name it."""
    try:
        named = re.findall(rb"GCC: \([^)\x00]*\) (\d+)\.", archive.read_bytes())
    except OSError as error:
        raise Failure(f"cannot read the libc that the Rust toolchain bundles, {archive}: {error}") from error
    series = sorted({int(major) for major in named})
    if len(series) != 1:
        raise Failure(f"cannot tell which GCC compiled the libc that the Rust toolchain bundles, {archive}:"
                      f" its objects name {' and '.join(map(str, series)) or 'none'}")
    return f"gcc-{series[0]}"


def _run(arguments, directory):
    try:
        done = subprocess.run(arguments, cwd=directory, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                              text=True, errors="replace")
    except OSError as error:
        raise Failure(f"cannot run {arguments[0]}: {error}") from error
    if done.returncode != 0:
        raise Failure(f"{' '.join(arguments)} failed with status {done.returncode}:\n{done.stdout[-4000:]}")


def build(tarball, output, jobs, compiler):
    """Compile the release in `tarball` with frame pointers and leave its `libc.a`, alone, in `output`."""
    output.mkdir(parents=True, exist_ok=True)
    archive = output / "libc.a"
    # the archive of an earlier build must not be linked in place of one that fails here
    archive.unlink(missing_ok=True)
    if shutil.which(compiler) is None:
        raise Failure(f"{compiler} is not installed: it is the GCC series that compiled the libc that the Rust"
                      " toolchain bundles, and this one is to differ from that in its frame pointers alone")
    with tempfile.TemporaryDirectory(prefix="frame-pointer-musl-") as directory:
        try:
            with tarfile.open(fileobj=io.BytesIO(tarball), mode="r:gz") as release:
                release.extractall(directory, filter="data")
        except (tarfile.TarError, OSError) as error:
            raise Failure(f"cannot unpack the release: {error}") from error
        source = Path(directory) / f"musl-{VERSION}"
        _run(["./configure", "--disable-shared", f"CC={compiler}", f"CFLAGS={CFLAGS}"], source)
        _run(["make", f"-j{jobs}", "lib/libc.a"], source)
        try:
            archive.write_bytes((source / "lib" / "libc.a").read_bytes())
        except OSError as error:
            archive.unlink(missing_ok=True)
            raise Failure(f"cannot keep the archive: {error}") from error
    return archive


def problem(disassembly):
    """Why the libc function `syscall` in this objdump output keeps no frame pointer; None when it does."""
    file_format = re.search(r"file format (\S+)", disassembly)
    if file_format and file_format.group(1) != "elf64-x86-64":
        return f"is {file_format.group(1)}: only x86-64 binaries can be checked"
    lines = disassembly.splitlines()
    starts = [index for index, line in enumerate(lines) if re.fullmatch(r"[0-9a-f]+ <syscall>:", line)]
    if not starts:
        return "has no function `syscall`: it is stripped of its symbols, or not linked statically against musl"
    instructions = []
    for line in lines[starts[0] + 1:]:
        instruction = re.fullmatch(r"\s*[0-9a-f]+:\t(.*)", line)
        if not instruction:
            break
        instructions.append(" ".join(instruction.group(1).split()))
    if "syscall" not in instructions:
        return "has no `syscall` instruction in its function `syscall`: not the musl that this check knows"
    if "mov %rsp,%rbp" not in instructions[:instructions.index("syscall")]:
        return ("was linked against a libc without frame pointers:"
                " its `syscall` enters the kernel without a frame of its own")
    return None


def check(binary):
    """Why this binary would record shallow stacks from blocked threads; None when it would not."""
    arguments = ["objdump", "--disassemble=syscall", "--no-show-raw-insn", str(binary)]
    try:
        done = subprocess.run(arguments, capture_output=True, text=True, errors="replace")
    except OSError as error:
        return f"cannot run objdump: {error}"
    if done.returncode != 0:
        return f"objdump failed with status {done.returncode}: {done.stderr.strip()}"
    return problem(done.stdout)


def main(arguments):
    if len(arguments) == 2 and arguments[0] == "build" and not arguments[1].startswith("-"):
        output = Path(arguments[1])
        try:
            if platform.machine() != "x86_64":
                raise Failure(f"this machine is {platform.machine()}: only x86-64 is built this way")
            bundled = bundled_archive()
            require_bundled_release(bundled)
            compiler = bundled_compiler(bundled)
            started = time.monotonic()
            archive = build(fetch(SOURCES, SHA256), output, jobs=len(os.sched_getaffinity(0)), compiler=compiler)
        except Failure as failure:
            print(f"error: {failure}", file=sys.stderr)
            return 1
        print(f"musl {VERSION} with frame pointers, compiled by {compiler}: {archive} ({time.monotonic() - started:.0f} s)")
        return 0
    if len(arguments) >= 2 and arguments[0] == "check":
        problems = [(binary, found) for binary in arguments[1:] if (found := check(binary))]
        for binary, found in problems:
            print(f"error: {binary}: {found}", file=sys.stderr)
        if not problems:
            print(f"libc keeps frame pointers in: {' '.join(arguments[1:])}")
        return 1 if problems else 0
    sys.stderr.write(USAGE)
    return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
