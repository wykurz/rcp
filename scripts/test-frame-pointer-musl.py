#!/usr/bin/env python3
"""Tests for scripts/frame-pointer-musl.py and for the script that builds the benchmark binaries with it.

Nothing here builds musl or runs Nix: `nix` and `rustc` are stand-ins that print what the real ones
would, and the archives are a few bytes. The flake's libc is built, linked and checked for real by
the validation job that runs scripts/build-benchmark-binaries.sh.
"""

import importlib.util
import os
from pathlib import Path
import platform
import subprocess
import sys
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


class ReleaseTests(unittest.TestCase):
    """What is read out of an archive: its release, so that ours is the one whose start files rustc links."""

    def setUp(self):
        temporary = tempfile.TemporaryDirectory(prefix="rcp-frame-pointer-musl-")
        self.addCleanup(temporary.cleanup)
        self.bundled = Path(temporary.name) / "bundled.a"
        self.built = Path(temporary.name) / "built.a"

    def test_reads_the_release_out_of_an_archive(self):
        self.bundled.write_bytes(b"!<arch>\nversion.lo/\x00\x001.2.5\x00GCC: (GNU) 9.4.0\x00musl-1.2.9/src")
        self.assertEqual(MUSL.releases(self.bundled), ["1.2.5"])

    def test_accepts_the_release_that_the_toolchain_bundles(self):
        self.bundled.write_bytes(b"\x001.2.5\x00GCC: (GNU) 9.4.0\x00")
        self.built.write_bytes(b"\x00GCC: (GNU) 16.2.0\x00\x001.2.5\x00")
        MUSL.require_same_release(self.bundled, self.built)

    def test_refuses_another_release_and_names_both(self):
        self.bundled.write_bytes(b"\x001.2.5\x00")
        self.built.write_bytes(b"\x001.2.6\x00")
        with self.assertRaises(MUSL.Failure) as raised:
            MUSL.require_same_release(self.bundled, self.built)
        self.assertIn("bundles musl 1.2.5", str(raised.exception))
        self.assertIn("builds musl 1.2.6", str(raised.exception))
        self.assertIn("nix/frame-pointer-musl.nix", str(raised.exception))

    def test_refuses_archives_that_name_no_release(self):
        self.bundled.write_bytes(b"no release in here")
        self.built.write_bytes(b"nor in here")
        with self.assertRaises(MUSL.Failure):
            MUSL.require_same_release(self.bundled, self.built)

    def test_refuses_a_toolchain_without_the_archive(self):
        self.built.write_bytes(b"\x001.2.5\x00")
        with self.assertRaises(MUSL.Failure) as raised:
            MUSL.require_same_release(self.bundled, self.built)
        self.assertIn(str(self.bundled), str(raised.exception))

    def test_names_the_compilers_that_an_archive_records(self):
        # every object of an archive records its compiler
        self.built.write_bytes(b"\x00GCC: (GNU) 16.2.0\x00malloc.lo/\x00GCC: (GNU) 16.2.0\x00rustc version 1.95.0\x00")
        self.assertEqual(MUSL.compilers(self.built), ["GCC 16.2.0"])
        self.built.write_bytes(b"\x00GCC: (Ubuntu 9.5.0-6ubuntu2.1) 9.5.0\x00GCC: (GNU) 16.2.0\x00")
        self.assertEqual(MUSL.compilers(self.built), ["GCC 16.2.0", "GCC 9.5.0"])
        self.built.write_bytes(b"clang version 18.1.0")
        self.assertEqual(MUSL.compilers(self.built), [])


class Toolchain:
    """Stand-ins for `nix` and `rustc` in a directory that is put first on PATH."""

    def __init__(self, test):
        temporary = tempfile.TemporaryDirectory(prefix="rcp-frame-pointer-musl-")
        test.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.bin = self.root / "bin"
        self.bin.mkdir()
        self.record = self.root / "nix-was-called"
        # the libc that the toolchain bundles, where rustc says its libraries are
        self.bundled = self.root / "sysroot" / "self-contained" / "libc.a"
        self.bundled.parent.mkdir(parents=True)
        self.bundled.write_bytes(b"\x001.2.5\x00GCC: (GNU) 9.4.0\x00")
        self.script("rustc", f"echo '{self.root}/sysroot'\n")
        # the output of the flake, as `nix build --print-out-paths` names it
        self.store = self.root / "store" / "musl-frame-pointers-1.2.5"
        (self.store / "lib").mkdir(parents=True)
        (self.store / "lib" / "libc.a").write_bytes(b"\x001.2.5\x00GCC: (GNU) 16.2.0\x00the archive")
        self.nix(f"echo '{self.store}'\n")
        environment = mock.patch.dict(os.environ, {"PATH": f"{self.bin}{os.pathsep}{os.environ['PATH']}"})
        environment.start()
        test.addCleanup(environment.stop)

    def script(self, name, body):
        (self.bin / name).write_text("#!/bin/sh\n" + body)
        (self.bin / name).chmod(0o755)

    def nix(self, body):
        """`nix` records where and how it was called, then does `body`."""
        self.script("nix", f"{{ pwd; printf '%s\\n' \"$@\"; }} > '{self.record}'\n" + body)


class FlakeArchiveTests(unittest.TestCase):
    """The libc comes out of the flake, built by Nix."""

    def setUp(self):
        self.toolchain = Toolchain(self)

    def test_builds_the_output_of_this_repository_s_flake_and_returns_its_archive(self):
        # wherever the script is called from, the flake is the one of the repository it lies in
        here = os.getcwd()
        self.addCleanup(os.chdir, here)
        os.chdir(self.toolchain.root)
        self.assertEqual(MUSL.flake_archive(), self.toolchain.store / "lib" / "libc.a")
        where, *arguments = self.toolchain.record.read_text().splitlines()
        self.assertEqual(Path(where), ROOT)
        self.assertEqual(arguments[-1], ".#frame-pointer-musl")
        self.assertIn("build", arguments)
        self.assertIn("--print-out-paths", arguments)
        # the build must not leave a result link in the repository, nor change the lock file
        self.assertIn("--no-link", arguments)
        self.assertIn("--no-update-lock-file", arguments)

    def test_a_machine_without_nix_is_told_so(self):
        (self.toolchain.bin / "nix").unlink()
        with mock.patch.dict(os.environ, {"PATH": str(self.toolchain.bin)}):
            with self.assertRaises(MUSL.Failure) as raised:
                MUSL.flake_archive()
        self.assertIn("nix is not installed", str(raised.exception))

    def test_a_build_that_fails_shows_what_nix_said(self):
        self.toolchain.nix("echo 'error: hash mismatch in fixed-output derivation' >&2\nexit 1\n")
        with self.assertRaises(MUSL.Failure) as raised:
            MUSL.flake_archive()
        self.assertIn("hash mismatch in fixed-output derivation", str(raised.exception))

    def test_an_output_without_the_archive_is_refused(self):
        (self.toolchain.store / "lib" / "libc.a").unlink()
        with self.assertRaises(MUSL.Failure) as raised:
            MUSL.flake_archive()
        self.assertIn(str(self.toolchain.store), str(raised.exception))

    def test_an_answer_that_is_not_one_path_is_refused(self):
        for answer in ("", f"echo '{self.toolchain.store}'\necho '{self.toolchain.store}-dev'\n"):
            with self.subTest(answer=answer):
                self.toolchain.nix(answer)
                with self.assertRaises(MUSL.Failure):
                    MUSL.flake_archive()


class BuildTests(unittest.TestCase):
    """What `build` leaves in the output directory, and when it leaves nothing."""

    def setUp(self):
        self.toolchain = Toolchain(self)
        self.output = self.toolchain.root / "out" / "libc"

    def test_leaves_the_flake_s_archive_and_nothing_else(self):
        archive, built = MUSL.build(self.output)
        self.assertEqual(archive, self.output / "libc.a")
        self.assertEqual(built, self.toolchain.store / "lib" / "libc.a")
        self.assertEqual([path.name for path in self.output.iterdir()], ["libc.a"])
        self.assertEqual(archive.read_bytes(), built.read_bytes())
        # rustc and later builds may replace it: nothing of the store's read-only mode is kept
        self.assertTrue(os.access(archive, os.W_OK))

    def test_replaces_the_archive_of_an_earlier_build(self):
        self.output.mkdir(parents=True)
        (self.output / "libc.a").write_bytes(b"an older archive")
        MUSL.build(self.output)
        self.assertIn(b"the archive", (self.output / "libc.a").read_bytes())

    def test_a_failed_build_leaves_no_archive_of_an_earlier_one(self):
        self.output.mkdir(parents=True)
        (self.output / "libc.a").write_bytes(b"an older archive")
        self.toolchain.nix("echo 'error: cannot build' >&2\nexit 1\n")
        with self.assertRaises(MUSL.Failure):
            MUSL.build(self.output)
        # an archive from an earlier build must not be linked in place of the one that failed
        self.assertEqual(list(self.output.iterdir()), [])

    def test_another_release_than_the_toolchain_bundles_is_not_kept(self):
        self.toolchain.bundled.write_bytes(b"\x001.2.6\x00")
        with self.assertRaises(MUSL.Failure) as raised:
            MUSL.build(self.output)
        self.assertIn("1.2.6", str(raised.exception))
        self.assertEqual(list(self.output.iterdir()), [])

    def test_the_command_says_which_release_and_compiler_it_linked(self):
        if platform.machine() != "x86_64":
            self.skipTest("only x86-64 is built this way")
        done = subprocess.run([sys.executable, str(SCRIPT), "build", str(self.output)], capture_output=True, text=True)
        self.assertEqual(done.returncode, 0, done.stderr)
        self.assertIn("musl 1.2.5 with frame pointers, compiled by GCC 16.2.0", done.stdout)
        self.assertIn(str(self.toolchain.store), done.stdout)
        self.assertIn(str(self.output / "libc.a"), done.stdout)

    def test_the_command_fails_without_a_traceback(self):
        if platform.machine() != "x86_64":
            self.skipTest("only x86-64 is built this way")
        self.toolchain.nix("echo 'error: cannot build' >&2\nexit 1\n")
        done = subprocess.run([sys.executable, str(SCRIPT), "build", str(self.output)], capture_output=True, text=True)
        self.assertEqual(done.returncode, 1)
        self.assertTrue(done.stderr.startswith("error: "), done.stderr)
        self.assertNotIn("Traceback", done.stderr)


class DerivationTests(unittest.TestCase):
    """The flake's derivation says what the script's comment says about it."""

    def test_the_flags_keep_a_frame_in_every_function(self):
        derivation = (ROOT / "nix/frame-pointer-musl.nix").read_text()
        flags = [line.split('"')[1].split() for line in derivation.splitlines() if line.strip().startswith("env.CFLAGS")]
        # every function keeps its frame, leaf functions too; position independent, as rustc links it
        self.assertEqual(flags, [["-fPIC", "-fno-omit-frame-pointer", "-mno-omit-leaf-frame-pointer"]])
        # and the compiler's wrapper adds nothing to them
        self.assertIn('hardeningDisable = [ "all" ];', derivation)

    def test_the_flake_offers_the_derivation_under_the_name_that_the_script_builds(self):
        flake = (ROOT / "flake.nix").read_text()
        self.assertIn("frame-pointer-musl = targetPlatform.packagePkgs.callPackage ./nix/frame-pointer-musl.nix { };", flake)
        self.assertEqual(MUSL.FLAKE_OUTPUT, "frame-pointer-musl")


class CommandLineTests(unittest.TestCase):
    def setUp(self):
        # a command that is wrongly accepted must not build into the repository
        temporary = tempfile.TemporaryDirectory(prefix="rcp-frame-pointer-musl-")
        self.addCleanup(temporary.cleanup)
        self.cwd = temporary.name

    def test_build_wants_one_output_directory(self):
        self.assertEqual(command("build", cwd=self.cwd).returncode, 2)
        self.assertEqual(command("build", "one", "two", cwd=self.cwd).returncode, 2)

    def test_an_option_is_not_taken_for_the_output_directory(self):
        for option in ("--release=1.2.4", "-o"):
            with self.subTest(option=option):
                self.assertEqual(command("build", option, cwd=self.cwd).returncode, 2)
                self.assertEqual(command("build", option, "out", cwd=self.cwd).returncode, 2)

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
