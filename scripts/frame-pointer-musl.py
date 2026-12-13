#!/usr/bin/env python3
"""Link a musl with frame pointers into a static binary, and check that a binary was linked against it.

    frame-pointer-musl.py build OUTPUT_DIRECTORY
    frame-pointer-musl.py check BINARY...

Rust's musl targets link the `libc.a` that ships with the toolchain, and that archive is compiled
without frame pointers. A stack that is walked by frame pointer, as the kernel does for `perf` and
for `--dial9-trace`, therefore ends at the first libc function: a thread parked in a futex wait
shows one frame, and nothing of the code that made it wait.

The flake builds the same musl release with frame pointers (`nix/frame-pointer-musl.nix`, the output
`frame-pointer-musl`). `build` has Nix build that output and leaves its `libc.a`, alone, in the
output directory. Passing that directory to rustc as `-L native=DIRECTORY` makes the linker take
this archive in place of the bundled one, because rustc searches the directories of `-L` before its
own. The start files stay the toolchain's, which is why `build` refuses an archive of another
release than the one that the toolchain bundles.

The archive is compiled by the default GCC of the pinned nixpkgs, the compiler that nixpkgs builds
its own musl with. Against the bundled libc, which GCC 9.4 compiled, the tools use the same CPU
time over a whole sequence of copies, comparisons, links and removals of 716,800 small files; only
`rrm` leaned one to three percent higher, in a comparison of sixteen trials that could not settle
it. A libc from Ubuntu's GCC 13 had cost `rrm` about 2 %, and one from gcc-9 nothing.

`check` reads the linked binaries, so that a toolchain which orders that search differently fails
the build and does not quietly bring the shallow stacks back. It looks at one function, `syscall`:
the futex waits of Rust's standard library and of parking_lot go through it, and the archive is
compiled as a whole, so what holds for this function holds for the rest of libc.

x86-64 only: nothing else is built this way, and `check` reads x86-64 instructions.
"""

from pathlib import Path
import platform
import re
import shutil
import subprocess
import sys
import time


ROOT = Path(__file__).resolve().parents[1]
TARGET = "x86_64-unknown-linux-musl"
# the output of the flake that builds the archive
FLAKE_OUTPUT = "frame-pointer-musl"

USAGE = """usage: frame-pointer-musl.py build OUTPUT_DIRECTORY
       frame-pointer-musl.py check BINARY...
"""


class Failure(Exception):
    """A reason to stop, which the command line reports without a traceback."""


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


def flake_archive():
    """Have Nix build the flake's musl with frame pointers, and return where its `libc.a` is."""
    if shutil.which("nix") is None:
        raise Failure("nix is not installed: the libc with frame pointers is built by the flake")
    arguments = ["nix", "--extra-experimental-features", "nix-command flakes", "build", "--no-update-lock-file",
                 "--no-link", "--print-out-paths", f".#{FLAKE_OUTPUT}"]
    try:
        done = subprocess.run(arguments, cwd=ROOT, capture_output=True, text=True, errors="replace")
    except OSError as error:
        raise Failure(f"cannot run nix: {error}") from error
    if done.returncode != 0:
        raise Failure(f"{' '.join(arguments)} failed with status {done.returncode}:\n{done.stderr[-4000:].strip()}")
    paths = done.stdout.split()
    if len(paths) != 1:
        raise Failure(f"{' '.join(arguments)} named {len(paths)} outputs, not one: {' '.join(paths)}")
    archive = Path(paths[0]) / "lib" / "libc.a"
    if not archive.is_file():
        raise Failure(f"the flake's {FLAKE_OUTPUT} has no lib/libc.a: {paths[0]}")
    return archive


def releases(archive):
    """The musl releases that a `libc.a` names: its own version, as it reports it at run time."""
    return sorted({match.decode() for match in re.findall(rb"(?<=\x00)\d+\.\d+\.\d+(?=\x00)", archive.read_bytes())})


def compilers(archive):
    """The compilers that the objects of a `libc.a` record, such as `GCC 16.2.0`."""
    return sorted({f"GCC {version.decode()}" for version in re.findall(rb"GCC: \([^)\x00]*\) (\d+\.\d+\.\d+)", archive.read_bytes())})


def require_same_release(bundled, built):
    """Stop unless `built` is of the release that the toolchain bundles: its start files are linked beside it."""
    try:
        theirs = releases(bundled)
    except OSError as error:
        raise Failure(f"cannot read the libc that the Rust toolchain bundles, {bundled}: {error}") from error
    try:
        ours = releases(built)
    except OSError as error:
        raise Failure(f"cannot read the libc that the flake built, {built}: {error}") from error
    if not theirs or theirs != ours:
        raise Failure(f"the Rust toolchain bundles musl {' '.join(theirs) or 'of an unknown release'} ({bundled}) and"
                      f" the flake builds musl {' '.join(ours) or 'of an unknown release'}: pin the toolchain's release"
                      " in nix/frame-pointer-musl.nix (version, hash)")


def build(output):
    """Leave the flake's `libc.a`, alone, in `output`; return it and the archive that it is a copy of."""
    output.mkdir(parents=True, exist_ok=True)
    archive = output / "libc.a"
    # the archive of an earlier build must not be linked in place of one that fails here
    archive.unlink(missing_ok=True)
    built = flake_archive()
    require_same_release(bundled_archive(), built)
    try:
        archive.write_bytes(built.read_bytes())
    except OSError as error:
        archive.unlink(missing_ok=True)
        raise Failure(f"cannot keep the archive: {error}") from error
    return archive, built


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
        try:
            if platform.machine() != "x86_64":
                raise Failure(f"this machine is {platform.machine()}: only x86-64 is built this way")
            started = time.monotonic()
            archive, built = build(Path(arguments[1]))
            release, compiler = " ".join(releases(built)), " and ".join(compilers(built)) or "an unnamed compiler"
        except Failure as failure:
            print(f"error: {failure}", file=sys.stderr)
            return 1
        print(f"musl {release} with frame pointers, compiled by {compiler} ({built.parents[1]}): {archive}"
              f" ({time.monotonic() - started:.0f} s)")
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
