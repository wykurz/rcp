#!/usr/bin/env python3
"""Tests for scripts/frame-pointer-musl.py and for the script that builds the benchmark binaries with it.

Nothing here reaches the network or compiles musl: the sources are local files, and the release that
is "built" is a two-file archive whose configure script records how it was called. The real release
is fetched, compiled and linked by the validation job that runs scripts/build-benchmark-binaries.sh.
"""

import hashlib
import importlib.util
import io
import os
from pathlib import Path
import platform
import subprocess
import sys
import tarfile
import tempfile
import unittest
from unittest import mock


ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "scripts/frame-pointer-musl.py"
BENCHMARK_BINARIES = ROOT / "scripts/build-benchmark-binaries.sh"
spec = importlib.util.spec_from_file_location("frame_pointer_musl", SCRIPT)
MUSL = importlib.util.module_from_spec(spec)
spec.loader.exec_module(MUSL)

# `objdump -d --no-show-raw-insn --disassemble=syscall` of an rcp that was linked against the libc
# that Rust 1.95 bundles: the system call number travels in %rbp, so a walk by frame pointer from a
# thread blocked in here ends at once
BUNDLED = """
/tmp/rcp:     file format elf64-x86-64


Disassembly of section .text:

0000000000980208 <syscall>:
  980208:\tpush   %rbp
  980209:\tmov    %rdi,%rbp
  98020c:\tsub    $0x50,%rsp
  980210:\tlea    0x60(%rsp),%rax
  980215:\tmov    %r9,0x48(%rsp)
  98021a:\tmov    0x60(%rsp),%r9
  98025e:\tmov    %rbp,%rax
  980261:\tsyscall
  980263:\tmov    %rax,%rdi
  980266:\tcall   97cf09 <__syscall_ret>
  98026b:\tadd    $0x50,%rsp
  98026f:\tpop    %rbp
  980270:\tret

Disassembly of section .fini:
"""

# the same function of the same musl release, compiled with frame pointers by Ubuntu's GCC 13.3
FRAME = """
/tmp/rcp:     file format elf64-x86-64


Disassembly of section .text:

00000000009971d4 <syscall>:
  9971d4:\tendbr64
  9971d8:\tpush   %rbp
  9971d9:\tmov    %rdi,%rax
  9971dc:\tmov    %rsp,%rbp
  9971df:\tsub    $0x50,%rsp
  9971e3:\tmov    %rsi,-0x28(%rbp)
  997225:\tmov    0x10(%rsi),%rsi
  997229:\tsyscall
  99722b:\tmov    %rax,%rdi
  99722e:\tcall   993da8 <__syscall_ret>
  997233:\tleave
  997234:\tret

Disassembly of section .fini:
"""

WITH_FRAME = """
    .text
    .globl syscall
    .type syscall, @function
syscall:
    push %rbp
    mov %rsp, %rbp
    mov %rdi, %rax
    syscall
    pop %rbp
    ret
"""

WITHOUT_FRAME = """
    .text
    .globl syscall
    .type syscall, @function
syscall:
    push %rbp
    mov %rdi, %rbp
    mov %rbp, %rax
    syscall
    pop %rbp
    ret
"""

OTHER_FUNCTION = """
    .text
    .globl other
    .type other, @function
other:
    ret
"""


def command(*arguments, cwd=None):
    return subprocess.run([sys.executable, str(SCRIPT), *arguments], capture_output=True, text=True, cwd=cwd)


class SyscallFrameTests(unittest.TestCase):
    """What the check reads in the disassembly of the libc function `syscall`."""

    def test_a_frame_set_up_before_entering_the_kernel_is_accepted(self):
        self.assertIsNone(MUSL.problem(FRAME))

    def test_the_libc_that_rust_bundles_is_rejected(self):
        self.assertIn("without frame pointers", MUSL.problem(BUNDLED))

    def test_a_frame_set_up_only_after_the_kernel_entry_is_rejected(self):
        late = BUNDLED.replace("  980263:\tmov    %rax,%rdi\n", "  980263:\tmov    %rsp,%rbp\n")
        self.assertIn("without frame pointers", MUSL.problem(late))

    def test_a_binary_without_the_function_is_rejected(self):
        absent = "\n/tmp/rcp:     file format elf64-x86-64\n\n\nDisassembly of section .text:\n"
        self.assertIn("no function `syscall`", MUSL.problem(absent))

    def test_a_function_that_never_enters_the_kernel_is_rejected(self):
        wrapper = FRAME.replace("  997229:\tsyscall\n", "  997229:\tcall   993d00 <__syscall6>\n")
        self.assertIn("no `syscall` instruction", MUSL.problem(wrapper))

    def test_another_architecture_is_rejected(self):
        self.assertIn("elf64-littleaarch64", MUSL.problem(FRAME.replace("elf64-x86-64", "elf64-littleaarch64")))


@unittest.skipUnless(platform.machine() == "x86_64", "assembles x86-64 code")
class CheckCommandTests(unittest.TestCase):
    """The command on object files assembled here, so that objdump's own output is what it reads."""

    def setUp(self):
        temporary = tempfile.TemporaryDirectory(prefix="rcp-frame-pointer-musl-")
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)

    def assembled(self, name, source):
        text = self.root / (name + ".s")
        text.write_text(source)
        subprocess.run(["as", "--64", "-o", str(self.root / name), str(text)], check=True)
        return str(self.root / name)

    def test_passes_when_every_binary_keeps_the_frame(self):
        done = command("check", self.assembled("rcp", WITH_FRAME), self.assembled("rcpd", WITH_FRAME))
        self.assertEqual((done.returncode, done.stderr), (0, ""))

    def test_fails_and_names_the_binary_that_does_not(self):
        bad = self.assembled("rcpd", WITHOUT_FRAME)
        done = command("check", self.assembled("rcp", WITH_FRAME), bad)
        self.assertEqual(done.returncode, 1)
        self.assertIn(bad + ": ", done.stderr)
        self.assertIn("without frame pointers", done.stderr)
        self.assertNotIn(str(self.root / "rcp") + ": ", done.stderr)

    def test_fails_for_a_binary_without_the_function(self):
        done = command("check", self.assembled("rcp", OTHER_FUNCTION))
        self.assertEqual(done.returncode, 1)
        self.assertIn("no function `syscall`", done.stderr)

    def test_fails_for_a_file_that_objdump_cannot_read(self):
        text = self.root / "rcp"
        text.write_text("not an object file\n")
        done = command("check", str(text))
        self.assertEqual(done.returncode, 1)
        self.assertIn(str(text) + ": objdump failed", done.stderr)

    def test_fails_for_a_missing_file(self):
        self.assertEqual(command("check", str(self.root / "absent")).returncode, 1)

    def test_checking_nothing_is_a_usage_error(self):
        # an empty glob must not pass as "every binary is fine"
        self.assertEqual(command("check").returncode, 2)


class FetchTests(unittest.TestCase):
    """Only bytes with the pinned digest are accepted, whichever source serves them."""

    RELEASE = b"the release"

    def setUp(self):
        temporary = tempfile.TemporaryDirectory(prefix="rcp-frame-pointer-musl-")
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.digest = hashlib.sha256(self.RELEASE).hexdigest()

    def source(self, name, data):
        (self.root / name).write_bytes(data)
        return (self.root / name).as_uri()

    def test_takes_the_first_source_that_serves_the_pinned_bytes(self):
        sources = [self.source("tampered", b"something else"), self.source("release", self.RELEASE)]
        self.assertEqual(MUSL.fetch(sources, self.digest), self.RELEASE)

    def test_goes_on_past_a_source_that_cannot_be_read(self):
        sources = [(self.root / "absent").as_uri(), self.source("release", self.RELEASE)]
        self.assertEqual(MUSL.fetch(sources, self.digest), self.RELEASE)

    def test_goes_on_past_a_source_that_serves_more_than_the_limit(self):
        sources = [self.source("endless", b"x" * 64), self.source("release", self.RELEASE)]
        self.assertEqual(MUSL.fetch(sources, self.digest, limit=len(self.RELEASE)), self.RELEASE)

    def test_refuses_a_source_that_goes_on_after_the_pinned_bytes(self):
        with self.assertRaises(MUSL.Failure) as raised:
            MUSL.fetch([self.source("endless", self.RELEASE + b"x")], self.digest, limit=len(self.RELEASE))
        self.assertIn("more than", str(raised.exception))

    def test_refuses_when_no_source_serves_the_pinned_bytes(self):
        sources = [self.source("tampered", b"something else"), (self.root / "absent").as_uri()]
        with self.assertRaises(MUSL.Failure) as raised:
            MUSL.fetch(sources, self.digest)
        message = str(raised.exception)
        self.assertIn(sources[0], message)
        self.assertIn(hashlib.sha256(b"something else").hexdigest(), message)
        self.assertIn(sources[1], message)

    def test_every_pinned_source_names_the_pinned_release(self):
        self.assertGreaterEqual(len(MUSL.SOURCES), 2)
        for source in MUSL.SOURCES:
            self.assertIn(MUSL.VERSION, source)
            self.assertTrue(source.startswith("https://"), source)
        self.assertRegex(MUSL.SHA256, r"^[0-9a-f]{64}$")


class BundledArchiveTests(unittest.TestCase):
    """What is read from the libc that the toolchain bundles, so that ours differs in frame pointers alone."""

    def setUp(self):
        temporary = tempfile.TemporaryDirectory(prefix="rcp-frame-pointer-musl-")
        self.addCleanup(temporary.cleanup)
        self.archive = Path(temporary.name) / "libc.a"

    def test_reads_the_release_out_of_the_archive_that_the_toolchain_bundles(self):
        self.archive.write_bytes(b"!<arch>\nversion.lo/\x00\x001.2.5\x00GCC: (GNU) 9.4.0\x00musl-1.2.9/src")
        self.assertEqual(MUSL.bundled_releases(self.archive), ["1.2.5"])

    def test_accepts_the_pinned_release(self):
        self.archive.write_bytes(b"\x00" + MUSL.VERSION.encode() + b"\x00")
        MUSL.require_bundled_release(self.archive)

    def test_refuses_another_release_and_says_which(self):
        self.archive.write_bytes(b"\x009.8.7\x00")
        with self.assertRaises(MUSL.Failure) as raised:
            MUSL.require_bundled_release(self.archive)
        self.assertIn("9.8.7", str(raised.exception))
        self.assertIn(MUSL.VERSION, str(raised.exception))

    def test_refuses_a_toolchain_without_the_archive(self):
        with self.assertRaises(MUSL.Failure) as raised:
            MUSL.require_bundled_release(self.archive)
        self.assertIn(str(self.archive), str(raised.exception))

    def test_names_the_compiler_series_that_built_the_archive(self):
        # every object of the archive records its compiler; rustc's own objects record another
        self.archive.write_bytes(b"\x00GCC: (GNU) 9.4.0\x00malloc.lo/\x00GCC: (GNU) 9.4.0\x00rustc version 1.95.0\x00")
        self.assertEqual(MUSL.bundled_compiler(self.archive), "gcc-9")
        self.archive.write_bytes(b"\x00GCC: (Ubuntu 13.3.0-6ubuntu2~24.04.1) 13.3.0\x00")
        self.assertEqual(MUSL.bundled_compiler(self.archive), "gcc-13")

    def test_refuses_an_archive_that_names_no_compiler_or_two(self):
        for content in (b"\x001.2.5\x00", b"\x00GCC: (GNU) 9.4.0\x00GCC: (GNU) 13.2.0\x00", b"clang version 18.1.0"):
            with self.subTest(content=content):
                self.archive.write_bytes(content)
                with self.assertRaises(MUSL.Failure) as raised:
                    MUSL.bundled_compiler(self.archive)
                self.assertIn(str(self.archive), str(raised.exception))


def release(makefile):
    """A stand-in for the musl release: its configure script records its arguments in $RECORD."""
    files = {
        "configure": ("#!/bin/sh\nprintf '%s\\n' \"$@\" > \"$RECORD\"\n", 0o755),
        "Makefile": (makefile, 0o644),
    }
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode="w:gz") as archive:
        for name, (text, mode) in files.items():
            data = text.encode()
            member = tarfile.TarInfo(f"musl-{MUSL.VERSION}/{name}")
            member.size, member.mode = len(data), mode
            archive.addfile(member, io.BytesIO(data))
    return buffer.getvalue()


class BuildTests(unittest.TestCase):
    """How the release is compiled, and what is left in the output directory."""

    WORKING = "lib/libc.a:\n\tmkdir -p lib\n\tprintf 'the archive' > lib/libc.a\n"
    BROKEN = "lib/libc.a:\n\t@echo 'cannot compile this' >&2; exit 1\n"

    def setUp(self):
        temporary = tempfile.TemporaryDirectory(prefix="rcp-frame-pointer-musl-")
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.output = self.root / "out" / "libc"
        self.record = self.root / "configure-arguments"
        # the stand-in release compiles nothing, so the compiler only has to be a command that exists
        self.compiler = self.root / "gcc-9"
        self.compiler.write_text("#!/bin/sh\n")
        self.compiler.chmod(0o755)
        environment = mock.patch.dict(os.environ, {"RECORD": str(self.record)})
        environment.start()
        self.addCleanup(environment.stop)

    def test_compiles_the_archive_with_frame_pointers(self):
        MUSL.build(release(self.WORKING), self.output, jobs=2, compiler=str(self.compiler))
        arguments = self.record.read_text().splitlines()
        self.assertIn("--disable-shared", arguments)
        self.assertIn(f"CC={self.compiler}", arguments)
        flags = [argument for argument in arguments if argument.startswith("CFLAGS=")]
        self.assertEqual(len(flags), 1)
        # every function keeps its frame, leaf functions too; position independent, as rustc links it
        self.assertEqual(flags[0].removeprefix("CFLAGS=").split(),
                         ["-fPIC", "-fno-omit-frame-pointer", "-mno-omit-leaf-frame-pointer"])

    def test_leaves_the_archive_and_nothing_else(self):
        MUSL.build(release(self.WORKING), self.output, jobs=2, compiler=str(self.compiler))
        self.assertEqual([path.name for path in self.output.iterdir()], ["libc.a"])
        self.assertEqual((self.output / "libc.a").read_bytes(), b"the archive")

    def test_replaces_the_archive_of_an_earlier_build(self):
        self.output.mkdir(parents=True)
        (self.output / "libc.a").write_bytes(b"an older archive")
        MUSL.build(release(self.WORKING), self.output, jobs=2, compiler=str(self.compiler))
        self.assertEqual((self.output / "libc.a").read_bytes(), b"the archive")

    def test_a_failed_compile_fails_the_build_and_shows_why(self):
        self.output.mkdir(parents=True)
        (self.output / "libc.a").write_bytes(b"an older archive")
        with self.assertRaises(MUSL.Failure) as raised:
            MUSL.build(release(self.BROKEN), self.output, jobs=2, compiler=str(self.compiler))
        self.assertIn("cannot compile this", str(raised.exception))
        # an archive from an earlier build must not be linked in place of the one that failed
        self.assertEqual(list(self.output.iterdir()), [])

    def test_a_compiler_that_is_not_installed_is_named_before_anything_is_built(self):
        self.output.mkdir(parents=True)
        (self.output / "libc.a").write_bytes(b"an older archive")
        with self.assertRaises(MUSL.Failure) as raised:
            MUSL.build(release(self.WORKING), self.output, jobs=2, compiler="gcc-of-no-series")
        self.assertIn("gcc-of-no-series is not installed", str(raised.exception))
        self.assertFalse(self.record.exists())
        self.assertEqual(list(self.output.iterdir()), [])

    def test_an_archive_that_would_write_outside_its_directory_is_refused(self):
        buffer = io.BytesIO()
        with tarfile.open(fileobj=buffer, mode="w:gz") as archive:
            member = tarfile.TarInfo("../escaped")
            member.size = 1
            archive.addfile(member, io.BytesIO(b"x"))
        with self.assertRaises(MUSL.Failure):
            MUSL.build(buffer.getvalue(), self.output, jobs=2, compiler=str(self.compiler))
        self.assertFalse((self.root / "escaped").exists())


class CommandLineTests(unittest.TestCase):
    def setUp(self):
        # a command that is wrongly accepted must not build into the repository
        temporary = tempfile.TemporaryDirectory(prefix="rcp-frame-pointer-musl-")
        self.addCleanup(temporary.cleanup)
        self.cwd = temporary.name

    def test_build_wants_one_output_directory(self):
        self.assertEqual(command("build", cwd=self.cwd).returncode, 2)
        self.assertEqual(command("build", "one", "two", cwd=self.cwd).returncode, 2)

    def test_the_pins_cannot_be_replaced_from_the_command_line(self):
        for option in ("--sha256=" + "0" * 64, "--source=https://example.invalid/musl.tar.gz", "--version=1.2.4"):
            with self.subTest(option=option):
                self.assertEqual(command("build", option, "out", cwd=self.cwd).returncode, 2)
                # nor is an option taken for the output directory
                self.assertEqual(command("build", option, cwd=self.cwd).returncode, 2)

    def test_an_unknown_command_is_a_usage_error(self):
        self.assertEqual(command(cwd=self.cwd).returncode, 2)
        self.assertEqual(command("install", cwd=self.cwd).returncode, 2)


class BenchmarkBinariesScriptTests(unittest.TestCase):
    """What scripts/build-benchmark-binaries.sh refuses before it builds anything."""

    def setUp(self):
        temporary = tempfile.TemporaryDirectory(prefix="rcp-frame-pointer-musl-")
        self.addCleanup(temporary.cleanup)
        self.output = Path(temporary.name) / "binaries"

    def run_script(self, *arguments, **changes):
        env = {key: value for key, value in os.environ.items() if key != "RUSTFLAGS"}
        env.update(changes)
        return subprocess.run([str(BENCHMARK_BINARIES), *arguments], capture_output=True, text=True, env=env)

    def test_refuses_to_replace_the_flags_of_the_workspace(self):
        # RUSTFLAGS in the environment replaces the flags in .cargo/config.toml, so the script may
        # only add to a value that already carries them
        for changes in ({}, {"RUSTFLAGS": ""}):
            with self.subTest(changes=changes):
                done = self.run_script(str(self.output), **changes)
                self.assertEqual(done.returncode, 2)
                self.assertIn("RUSTFLAGS", done.stderr)
                self.assertFalse(self.output.exists())

    def test_wants_one_output_directory(self):
        for arguments in ((), (str(self.output), "extra")):
            with self.subTest(arguments=arguments):
                done = self.run_script(*arguments, RUSTFLAGS="--cfg tokio_unstable")
                self.assertEqual(done.returncode, 2)
                self.assertIn("usage:", done.stderr)
                self.assertFalse(self.output.exists())


if __name__ == "__main__":
    unittest.main()
