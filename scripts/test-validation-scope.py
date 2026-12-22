#!/usr/bin/env python3
"""Exercise lightweight validation with real Git history and workflow gates."""

import importlib.util
import os
from pathlib import Path
import shlex
import subprocess
import sys
import tempfile
import unittest


ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("release_refs", ROOT / "scripts/test-release-refs.py")
REFS = importlib.util.module_from_spec(spec)
spec.loader.exec_module(REFS)


class GitFixture(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory(prefix="rcp-validation-scope-")
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.env = dict(os.environ, GIT_CONFIG_NOSYSTEM="1", GIT_CONFIG_GLOBAL=os.devnull)
        self.git("init", "-q", "--initial-branch=main")
        self.git("config", "user.name", "Test")
        self.git("config", "user.email", "test@example.invalid")
        self.write("CHANGELOG.md", "# Changelog\n")
        self.write("Cargo.toml", "version = '1.0.0'\n")
        self.base = self.commit()

    def git(self, *args):
        return subprocess.check_output(["git", *args], cwd=self.root, env=self.env, text=True).strip()

    def write(self, path, content="changed\n"):
        destination = self.root / path
        destination.parent.mkdir(parents=True, exist_ok=True)
        destination.write_text(content)

    def commit(self):
        self.git("add", "--all")
        self.git("commit", "-qm", "fixture", "--no-gpg-sign")
        return self.git("rev-parse", "HEAD")

    def classify(self, base=None, head=None):
        return subprocess.run([sys.executable, str(ROOT / "scripts/validation-scope.py"),
                               base or self.base, head or self.git("rev-parse", "HEAD")],
                              cwd=self.root, env=self.env, text=True, capture_output=True)

    def assert_scope(self, expected, **kwargs):
        result = self.classify(**kwargs)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout, expected + "\n")


class ScopeTests(GitFixture):
    def test_changelog_content_edit_is_lightweight(self):
        self.write("CHANGELOG.md", "# Changelog\n\nRelease notes.\n")
        self.commit()
        self.assert_scope("docs")

    def test_documentation_and_assets_are_recognized_without_file_allowlists(self):
        for path in ("README.md", "docs/new-guide.md", ".github/workflows/README.md",
                     "common/README.MD", "CONTRIBUTING.rst", "notes.adoc", "odd\nname.md",
                     "docs/assets/new-diagram.svg", "docs/reports/new-figure.png",
                     "assets/demo.gif", "assets/site-theme.html"):
            with self.subTest(path=path):
                self.git("reset", "--hard", self.base)
                self.write(path)
                self.commit()
                self.assert_scope("docs")

    def test_renaming_documentation_is_lightweight(self):
        (self.root / "CHANGELOG.md").rename(self.root / "HISTORY.md")
        self.commit()
        self.assert_scope("docs")

    def test_empty_diff_runs_full_validation(self):
        self.assert_scope("full")

    def test_other_paths_including_version_bumps_run_full_validation(self):
        for path in ("Cargo.toml", "Cargo.lock", "src/main.rs", "flake.nix", "requirements.txt",
                     ".github/workflows/validate.yml", "scripts/release.sh", "CHANGELOG.md.bak",
                     "docs/example.rs", "odd\nCargo.toml", "tests/fixture.svg", "assets/build.py"):
            with self.subTest(path=path):
                self.git("reset", "--hard", self.base)
                self.write("CHANGELOG.md", "Release notes.\n")
                self.write(path)
                self.commit()
                self.assert_scope("full")

    def test_checks_all_pr_commits_not_only_the_latest(self):
        self.write("src/main.rs")
        self.commit()
        self.write("CHANGELOG.md", "Release notes.\n")
        self.commit()
        self.assert_scope("full")

    def test_base_branch_advancement_does_not_count_as_pr_changes(self):
        self.git("checkout", "-qb", "feature")
        self.write("CHANGELOG.md", "Release notes.\n")
        head = self.commit()
        self.git("checkout", "-q", "main")
        self.write("src/main.rs")
        base = self.commit()
        self.assert_scope("docs", base=base, head=head)

    def test_deleting_documentation_is_lightweight(self):
        (self.root / "CHANGELOG.md").unlink()
        self.commit()
        self.assert_scope("docs")

    def test_adding_documentation_is_lightweight(self):
        (self.root / "CHANGELOG.md").unlink()
        base = self.commit()
        self.write("CHANGELOG.md")
        self.commit()
        self.assert_scope("docs", base=base)

    def test_renaming_a_file_to_changelog_runs_full_validation(self):
        (self.root / "CHANGELOG.md").unlink()
        (self.root / "Cargo.toml").rename(self.root / "CHANGELOG.md")
        self.commit()
        self.assert_scope("full")

    def test_changelog_mode_or_type_change_runs_full_validation(self):
        for mode in ("executable", "symlink"):
            with self.subTest(mode=mode):
                self.git("reset", "--hard", self.base)
                changelog = self.root / "CHANGELOG.md"
                if mode == "executable":
                    changelog.chmod(0o755)
                else:
                    changelog.unlink()
                    changelog.symlink_to("Cargo.toml")
                self.commit()
                self.assert_scope("full")

    def test_unavailable_or_invalid_commits_fail_instead_of_exempting(self):
        for base in ("0" * 40, "--help", "main"):
            with self.subTest(base=base):
                result = self.classify(base=base)
                self.assertNotEqual(result.returncode, 0)
                self.assertNotIn("docs", result.stdout)

    def test_scope_job_uses_the_pr_commits_and_publishes_its_decision(self):
        flow = REFS.workflow("validate.yml")
        job = flow["jobs"]["scope"]
        checkout = next(s for s in job["steps"] if s.get("uses", "").startswith("actions/checkout@"))
        self.assertEqual(checkout["with"]["fetch-depth"], "0", "the complete PR history is needed")
        step = next(s for s in job["steps"] if s.get("id") == "changes")
        self.write("CHANGELOG.md", "Release notes.\n")
        for expected in ("docs", "full"):
            if expected == "full":
                self.write("Cargo.toml", "version = '1.1.0'\n")
            head = self.commit()
            # the fixture has no workflow helper in its history; supply the real helper after commit
            helper = self.root / "scripts/validation-scope.py"
            helper.parent.mkdir(exist_ok=True)
            helper.write_bytes((ROOT / "scripts/validation-scope.py").read_bytes())
            values = REFS.WorkflowContext({"github.event_name": "pull_request", "inputs.ref": "",
                                           "github.event.pull_request.base.sha": self.base,
                                           "github.event.pull_request.head.sha": head})
            self.assertTrue(REFS.Condition(checkout["if"], values, []).result())
            with tempfile.TemporaryDirectory() as temporary:
                output = Path(temporary) / "output"
                env = dict(self.env, GITHUB_OUTPUT=str(output),
                           **{k: REFS.expression(v, values) for k, v in step["env"].items()})
                result = subprocess.run(REFS.shell_command(flow, job, step), input=step["run"],
                                        cwd=self.root, env=env, text=True, capture_output=True)
                self.assertEqual(result.returncode, 0, result.stderr)
                output_value = output.read_text().strip().split("=", 1)[1]
                values["steps.changes.outputs.mode"] = output_value
                self.assertEqual(REFS.expression(job["outputs"]["mode"], values), expected)
            helper.unlink()


class VersionTests(GitFixture):
    def setUp(self):
        super().setUp()
        self.write("Cargo.toml", '''[workspace]
members = ["common", "tool"]
resolver = "3"
[workspace.package]
version = "1.0.0"
[workspace.dependencies]
commonlib = { package = "rcp-tools-common", path = "common", version = "1.0.0" }
external = "2.0.0"
''')
        self.write("common/Cargo.toml", '''[package]
name = "rcp-tools-common"
version.workspace = true
[dependencies]
external.workspace = true
''')
        self.write("tool/Cargo.toml", '''[package]
name = "rcp-tools-tool"
version.workspace = true
[dependencies]
commonlib.workspace = true
''')
        self.write("Cargo.lock", '''version = 4
[[package]]
name = "rcp-tools-common"
version = "1.0.0"
dependencies = ["external"]
[[package]]
name = "rcp-tools-tool"
version = "1.0.0"
dependencies = ["rcp-tools-common"]
[[package]]
name = "external"
version = "2.0.0"
source = "registry+https://github.com/rust-lang/crates.io-index"
checksum = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
''')
        self.base = self.commit()

    def replace(self, path, before, after):
        original = (self.root / path).read_text()
        self.assertIn(before, original, "fixture replacement must change its input")
        self.write(path, original.replace(before, after))

    def bump(self, version="1.1.0", paths=("Cargo.toml", "Cargo.lock")):
        for path in paths:
            self.replace(path, "1.0.0", version)

    def test_consistent_workspace_version_bump_is_lightweight(self):
        self.bump()
        self.commit()
        self.assert_scope("version")

    def test_version_bump_can_include_documentation_and_toml_formatting(self):
        self.bump()
        self.write("docs/new.md")
        self.replace("Cargo.toml", 'version = "1.1.0"\n', "version = '1.1.0' # new release\n")
        self.commit()
        self.assert_scope("version")

    def test_workspace_members_are_discovered_from_manifests(self):
        self.replace("Cargo.toml", '["common", "tool"]', '["common", "tool", "new-member"]')
        self.write("new-member/Cargo.toml", '[package]\nname = "another-local-package"\nversion.workspace = true\n')
        with (self.root / "Cargo.lock").open("a") as stream:
            stream.write('[[package]]\nname = "another-local-package"\nversion = "1.0.0"\n')
        self.base = self.commit()
        self.bump()
        self.commit()
        self.assert_scope("version")

    def test_partial_or_inconsistent_bumps_run_full_validation(self):
        for paths in (("Cargo.toml",), ("Cargo.lock",)):
            with self.subTest(paths=paths):
                self.git("reset", "--hard", self.base)
                self.bump(paths=paths)
                self.commit()
                self.assert_scope("full")
        for path, before, after in (
            ("Cargo.toml", 'path = "common", version = "1.1.0"', 'path = "common", version = "1.0.0"'),
            ("Cargo.lock", 'name = "rcp-tools-tool"\nversion = "1.1.0"', 'name = "rcp-tools-tool"\nversion = "1.0.0"'),
        ):
            with self.subTest(path=path):
                self.git("reset", "--hard", self.base)
                self.bump()
                self.replace(path, before, after)
                self.commit()
                self.assert_scope("full")

    def test_unrelated_manifest_or_lockfile_changes_run_full_validation(self):
        changes = (
            ("Cargo.toml", 'external = "2.0.0"', 'external = "2.1.0"'),
            ("Cargo.toml", 'resolver = "3"', 'resolver = "2"'),
            ("Cargo.toml", 'path = "common"', 'path = "elsewhere"'),
            ("Cargo.toml", 'package = "rcp-tools-common"', 'features = ["extra"], package = "rcp-tools-common"'),
            ("Cargo.lock", 'version = "2.0.0"', 'version = "2.1.0"'),
            ("Cargo.lock", 'checksum = "aaaa', 'checksum = "bbbb'),
            ("Cargo.lock", 'dependencies = ["external"]', 'dependencies = []'),
            ("Cargo.lock", 'name = "rcp-tools-tool"', 'name = "rcp-tools-other"'),
        )
        for path, before, after in changes:
            with self.subTest(path=path, change=before):
                self.git("reset", "--hard", self.base)
                self.bump()
                self.replace(path, before, after)
                self.commit()
                self.assert_scope("full")

    def test_new_or_removed_packages_do_not_hide_in_a_version_bump(self):
        self.bump()
        with (self.root / "Cargo.lock").open("a") as stream:
            stream.write('[[package]]\nname = "new-dependency"\nversion = "1.0.0"\n')
        self.commit()
        self.assert_scope("full")
        self.git("reset", "--hard", self.base)
        self.bump()
        self.replace("Cargo.lock", '[[package]]\nname = "rcp-tools-tool"\nversion = "1.1.0"\ndependencies = ["rcp-tools-common"]\n', '')
        self.commit()
        self.assert_scope("full")

    def test_registry_package_with_workspace_name_is_not_a_local_package(self):
        with (self.root / "Cargo.lock").open("a") as stream:
            stream.write('''[[package]]
name = "rcp-tools-common"
version = "1.0.0"
source = "registry+https://github.com/rust-lang/crates.io-index"
''')
        self.base = self.commit()
        self.bump()
        self.commit()
        self.assert_scope("full")

    def test_toml_value_type_changes_are_not_version_only(self):
        with (self.root / "Cargo.toml").open("a") as stream:
            stream.write("[profile.release]\ndebug = 1\n")
        self.base = self.commit()
        for path, before, after in (
            ("Cargo.toml", "debug = 1", "debug = true"),
            ("Cargo.toml", "debug = 1", "debug = 1.0"),
            ("Cargo.lock", "version = 4", "version = 4.0"),
        ):
            with self.subTest(path=path, change=after):
                self.git("reset", "--hard", self.base)
                self.bump()
                self.replace(path, before, after)
                self.commit()
                self.assert_scope("full")

    def test_unchanged_versions_and_unsupported_layouts_use_full_validation(self):
        for before, after in (
            ('members = ["common", "tool"]', 'members = ["*"]'),
            ('members = ["common", "tool"]', 'members = []'),
            ('members = ["common", "tool"]', 'members = ["../common", "tool"]'),
        ):
            with self.subTest(layout=after):
                original_base = self.base
                self.git("reset", "--hard", original_base)
                self.replace("Cargo.toml", before, after)
                base = self.commit()
                self.bump()
                self.commit()
                self.assert_scope("full", base=base)
        self.git("reset", "--hard", self.base)
        for path in ("Cargo.toml", "Cargo.lock"):
            with (self.root / path).open("a") as stream:
                stream.write("# formatting only\n")
        self.commit()
        self.assert_scope("full")

    def test_invalid_versions_or_metadata_run_full_validation(self):
        for version in ("01.1.0", "1.1", "1.1.0-01", "garbage"):
            with self.subTest(version=version):
                self.git("reset", "--hard", self.base)
                self.bump(version)
                self.commit()
                self.assert_scope("full")
        self.git("reset", "--hard", self.base)
        self.bump()
        self.write("Cargo.toml", "not TOML")
        self.commit()
        self.assert_scope("full")

    def test_prerelease_and_build_metadata_versions_are_supported(self):
        self.bump("1.1.0-rc.1+build.5")
        self.commit()
        self.assert_scope("version")

    def test_compares_versions_against_the_merge_base(self):
        self.git("checkout", "-qb", "feature")
        self.bump()
        head = self.commit()
        self.git("checkout", "-q", "main")
        self.replace("Cargo.toml", 'resolver = "3"', 'resolver = "2"')
        base = self.commit()
        self.assert_scope("version", base=base, head=head)


class WorkflowTests(unittest.TestCase):
    def setUp(self):
        self.flow = REFS.workflow("validate.yml")

    def values(self, mode="full", result="success", event="pull_request", ref=""):
        values = REFS.WorkflowContext({"github.event_name": event, "inputs.ref": ref,
                                       "needs.scope.result": result,
                                       "needs.scope.outputs.mode": mode})
        return values

    def job_runs(self, name, mode, result="success", lint_result="success"):
        job = self.flow["jobs"][name]
        states = {"scope": result, "lint-and-docs": lint_result}
        dependencies = [states[n] for n in REFS.ancestors(self.flow["jobs"], name)]
        return REFS.Condition(job.get("if", "true"), self.values(mode, result), dependencies).result()

    def steps(self, mode, event="pull_request", ref=""):
        return [s for s in self.flow["jobs"]["lint-and-docs"]["steps"]
                if REFS.Condition(s.get("if", "true"),
                                  self.values(mode, event=event, ref=ref), []).result()]

    def test_workflow_lint_runs_for_every_unpinned_validation_scope(self):
        for mode in ("docs", "version", "full"):
            with self.subTest(mode=mode):
                steps = self.steps(mode)
                setup = next(s for s in steps if s.get("name") == "Install actionlint")
                check = next(s for s in steps if s.get("name") == "Check GitHub workflows")
                self.assertEqual(setup["uses"], "./.depot/actions/setup-actionlint")
                self.assertEqual(check["run"], "just workflow-lint-test lint-workflows")
                self.assertLess(steps.index(setup), steps.index(check))

    def test_shell_lint_runs_for_every_unpinned_validation_scope(self):
        for mode in ("docs", "version", "full"):
            with self.subTest(mode=mode):
                steps = self.steps(mode)
                setup = next(s for s in steps if s.get("name") == "Install ShellCheck")
                check = next(s for s in steps if s.get("name") == "Check shell scripts")
                self.assertEqual(setup["uses"], "./.depot/actions/setup-shellcheck")
                self.assertEqual(check["run"], "just shell-lint-test lint-shell")
                self.assertLess(steps.index(setup), steps.index(check))

    def test_changed_dependency_candidate_passes_ci_clippy_before_publication(self):
        update = REFS.workflow("cargo-update.yml")
        steps = update["jobs"]["build"]["steps"]
        checks = [step for step in steps if "clippy" in step.get("run", "")]
        self.assertEqual(len(checks), 1, "the updater must lint its candidate on the build runner")
        check, = checks
        upload = next(step for step in steps if step.get("uses", "").startswith("actions/upload-artifact@"))
        self.assertLess(steps.index(upload), steps.index(check))
        for changed, expected in (("true", True), ("false", False), ("", False)):
            with self.subTest(changed=changed):
                values = REFS.WorkflowContext({"steps.diff.outputs.has-changes": changed})
                self.assertEqual(REFS.Condition(check.get("if", "true"), values, []).result(), expected)
        ci = next(step["run"] for step in self.steps("full") if step.get("name") == "Lint")
        args = shlex.split(ci)
        if "--locked" not in args:
            args.insert(args.index("--"), "--locked")
        self.assertEqual(shlex.split(check["run"]),
                         ["nix", "develop", "--no-update-lock-file", "--command", *args])
        self.assertEqual(check["env"]["RUSTFLAGS"], self.flow["env"]["RUSTFLAGS"])
        self.assertEqual(check.get("continue-on-error", "false"), "false")
        states = {"preflight": "success", "build": "failure"}
        self.assertFalse(REFS.runs(update, "publish", states, event="schedule"))

    def test_pinned_validation_does_not_require_workflow_lint_support(self):
        names = {s.get("name") for s in self.steps(
            "full", event="workflow_dispatch", ref="older-release-commit")}
        self.assertNotIn("Install actionlint", names)
        self.assertNotIn("Check GitHub workflows", names)
        self.assertNotIn("Install ShellCheck", names)
        self.assertNotIn("Check shell scripts", names)

    def test_pinned_validation_does_not_require_multi_fs_helpers(self):
        pinned_lint = {s.get("name") for s in self.steps(
            "full", event="workflow_dispatch", ref="older-release-commit")}
        self.assertNotIn("Test filesystem mount helper", pinned_lint)
        current_lint = {s.get("name") for s in self.steps("full")}
        self.assertIn("Test filesystem mount helper", current_lint)
        pinned_values = self.values(event="workflow_dispatch", ref="older-release-commit")
        pinned_debug = [
            s.get("name", "") for s in self.flow["jobs"]["test-musl-debug"]["steps"]
            if REFS.Condition(s.get("if", "true"), pinned_values, []).result()
        ]
        self.assertFalse(any("Test filesystem semantics" in name for name in pinned_debug))
        current_values = self.values()
        current_debug = [
            s.get("name", "") for s in self.flow["jobs"]["test-musl-debug"]["steps"]
            if REFS.Condition(s.get("if", "true"), current_values, []).result()
        ]
        self.assertEqual(
            sum("Test filesystem semantics" in name for name in current_debug), 10
        )

    def test_build_metadata_only_runs_with_full_current_sources(self):
        for mode, ref, expected in (("full", "", True), ("docs", "", False),
                                    ("version", "", False),
                                    ("full", "older-release-commit", False)):
            with self.subTest(mode=mode, ref=ref):
                steps = self.steps(mode, ref=ref)
                checks = [step for step in steps
                          if step.get("name") == "Test Git build metadata and caching"]
                self.assertEqual(bool(checks), expected)
                if expected:
                    self.assertEqual(checks[0]["run"], "just build-metadata-test")

    def test_expensive_jobs_skip_for_docs_and_verified_versions(self):
        for name in ("msrv", "test-musl-debug", "test-musl-release", "test-docker", "build-glibc",
                     "build-benchmark-binaries", "kernels", "nix"):
            with self.subTest(job=name):
                self.assertFalse(self.job_runs(name, "docs"))
                self.assertFalse(self.job_runs(name, "version"))
                self.assertTrue(self.job_runs(name, "full"))

    def test_full_validation_starts_without_waiting_for_lint(self):
        for name in ("msrv", "test-musl-debug", "test-musl-release", "test-docker", "build-glibc",
                     "build-benchmark-binaries", "kernels", "nix"):
            for lint_result in ("queued", "in_progress", "failure"):
                with self.subTest(job=name, lint=lint_result):
                    self.assertTrue(self.job_runs(name, "full", lint_result=lint_result))

    def test_expensive_jobs_do_not_run_when_scope_fails(self):
        for name in ("msrv", "test-musl-debug", "test-musl-release", "test-docker", "build-glibc",
                     "build-benchmark-binaries", "kernels", "nix"):
            for result in ("failure", "cancelled", "skipped"):
                with self.subTest(job=name, scope=result):
                    self.assertFalse(self.job_runs(name, "full", result=result))

    def test_pinned_validation_does_not_require_the_benchmark_build_script(self):
        # a release can be cut from a commit that predates the script and its helper
        job = self.flow["jobs"]["build-benchmark-binaries"]
        helper = "Test the frame-pointer musl helper"
        for event, ref, expected in (("pull_request", "", True), ("push", "", True),
                                     ("workflow_dispatch", "older-release-commit", False)):
            with self.subTest(event=event, ref=ref):
                values = self.values(event=event, ref=ref)
                self.assertEqual(REFS.Condition(job["if"], values, ["success"]).result(), expected)
                names = {s.get("name") for s in self.steps("full", event=event, ref=ref)}
                self.assertEqual(helper in names, expected)
        for mode in ("docs", "version"):
            with self.subTest(mode=mode):
                self.assertNotIn(helper, {s.get("name") for s in self.steps(mode)})
        step = next(s for s in self.steps("full") if s.get("name") == helper)
        self.assertEqual(step["run"], "python3 scripts/test-frame-pointer-musl.py")

    def test_pinned_validation_does_not_require_the_kernel_test_script(self):
        # a release can be cut from a commit that predates the script and its helper
        job = self.flow["jobs"]["kernels"]
        helper = "Test the kernel test helper"
        for event, ref, expected in (("pull_request", "", True), ("push", "", True),
                                     ("workflow_dispatch", "older-release-commit", False)):
            with self.subTest(event=event, ref=ref):
                values = self.values(event=event, ref=ref)
                self.assertEqual(REFS.Condition(job["if"], values, ["success"]).result(), expected)
                names = {s.get("name") for s in self.steps("full", event=event, ref=ref)}
                self.assertEqual(helper in names, expected)
        for mode in ("docs", "version"):
            with self.subTest(mode=mode):
                self.assertNotIn(helper, {s.get("name") for s in self.steps(mode)})
        step = next(s for s in self.steps("full") if s.get("name") == helper)
        self.assertEqual(step["run"], "python3 scripts/test-kernel-tests.py")

    def test_the_kernel_job_boots_the_usual_kernels_with_the_runner_s_virtualization(self):
        steps = self.flow["jobs"]["kernels"]["steps"]
        run = next(s for s in steps if "scripts/kernel-tests.py" in s.get("run", ""))
        # without arguments the script chooses the kernels, and the summary of the job shows the run
        self.assertEqual(run["run"], 'python3 scripts/kernel-tests.py --summary "$GITHUB_STEP_SUMMARY"')
        # the kernels and the emulator come from the pinned nixpkgs, by the installer of the Nix job
        nix = next(s for s in steps if s.get("name") == "Install Nix")
        self.assertEqual(nix["uses"], next(s for s in self.flow["jobs"]["nix"]["steps"]
                                           if s.get("name") == "Install Nix")["uses"])
        self.assertLess(steps.index(nix), steps.index(run))
        # the runner's user may not use /dev/kvm until the installer has allowed it, and the job
        # asks for that itself: it does not lean on a default of the installer
        self.assertEqual(str(nix["with"]["kvm"]).lower(), "true")

    def test_a_machine_that_hangs_does_not_hold_a_pull_request_for_hours(self):
        self.assertLessEqual(int(self.flow["jobs"]["kernels"]["timeout-minutes"]), 60)

    def test_pinned_validation_does_not_require_optional_nix_cache_support(self):
        values = self.values(event="workflow_dispatch", ref="older-release-commit")
        steps = [s for s in self.flow["jobs"]["nix"]["steps"]
                 if REFS.Condition(s.get("if", "true"), values, []).result()]
        self.assertEqual({s.get("name") for s in steps if "name" in s}, {
            "Install Nix", "Test Nix target selection",
            "Flake check (evaluate supported systems)",
            "Build the full suite with Nix sandbox test selection", "Build the dev shell",
        })

    def test_nix_cache_hit_imports_and_miss_exports_without_skipping_validation(self):
        for event in ("pull_request", "push"):
            for hit in ("true", "false", ""):
                with self.subTest(event=event, hit=hit):
                    values = self.values(event=event)
                    values["steps.nextest.outputs.path"] = "/nix/store/current-nextest"
                    values["steps.nextest-cache.outputs.cache-hit"] = hit
                    names = {s.get("name") for s in self.flow["jobs"]["nix"]["steps"]
                             if REFS.Condition(s.get("if", "true"), values, []).result()}
                    self.assertEqual("Import cached Nix nextest" in names, hit == "true")
                    self.assertEqual("Export Nix nextest closure" in names, hit != "true")
                    self.assertLessEqual({"Identify Nix nextest output", "Cache Nix nextest closure",
                                          "Test Nix target selection",
                                          "Flake check (evaluate supported systems)",
                                          "Build the full suite with Nix sandbox test selection",
                                          "Build the dev shell"}, names)

    def test_lint_keeps_lightweight_checks_and_skips_builds(self):
        steps = self.steps("docs")
        names = {s.get("name") for s in steps}
        self.assertLessEqual({"Check markdown formatting", "Test release source identity",
                              "Check action pins", "Check package metadata",
                              "Check report publishing, links, and preserved measurement hashes"}, names)
        for name in ("Install Nix", "Setup Rust", "Format", "Lint", "Documentation",
                     "Test benchmark harness", "Test AWS benchmark safety offline"):
            self.assertNotIn(name, names)
        full_names = {s.get("name") for s in self.steps("full")}
        self.assertLessEqual({"Install Nix", "Setup Rust", "Format", "Lint", "Documentation"}, full_names)
        self.assertEqual(steps, self.steps("version"))

    def test_reports_always_run_but_only_full_validation_installs_the_aws_sdk(self):
        for mode in ("docs", "version", "full"):
            with self.subTest(mode=mode):
                setup = next(s for s in self.steps(mode)
                             if s.get("uses") == "./.depot/actions/setup-report-python")
                self.assertEqual(REFS.expression(setup["with"]["aws-benchmark-tests"],
                                                 self.values(mode)),
                                 "true" if mode == "full" else "false")

    def test_required_lint_rejects_failed_or_missing_scope(self):
        job = self.flow["jobs"]["lint-and-docs"]
        guard = job["steps"][0]
        self.assertIn("scope", REFS.dependencies(job))
        for result, mode, success in (("success", "docs", True), ("success", "full", True),
                                         ("success", "version", True),
                                         ("failure", "docs", False), ("cancelled", "docs", False),
                                         ("skipped", "", False), ("success", "", False),
                                         ("success", "unexpected", False)):
            with self.subTest(result=result, mode=mode):
                self.assertTrue(self.job_runs("lint-and-docs", mode, result))
                values = self.values(mode, result)
                env = dict(os.environ, **{k: REFS.expression(v, values) for k, v in guard["env"].items()})
                run = subprocess.run(REFS.shell_command(self.flow, job, guard), input=guard["run"],
                                     text=True, capture_output=True, env=env)
                self.assertEqual(run.returncode == 0, success, run.stdout + run.stderr)

    def test_release_and_non_pr_calls_never_inspect_source_scope(self):
        scope = self.flow["jobs"].get("scope")
        self.assertIsNotNone(scope, "validation needs a scope job")
        checkout = next(s for s in scope["steps"] if s.get("uses", "").startswith("actions/checkout@"))
        decision = next(s for s in scope["steps"] if s.get("id") == "changes")
        for event, ref in (("push", ""), ("workflow_dispatch", ""), ("pull_request", "pinned-commit")):
            with self.subTest(event=event, ref=ref), tempfile.TemporaryDirectory() as temporary:
                values = self.values(event=event, ref=ref)
                values.update({"github.event.pull_request.base.sha": "", "github.event.pull_request.head.sha": ""})
                self.assertFalse(REFS.Condition(checkout.get("if", "true"), values, []).result())
                output = Path(temporary) / "output"
                env = dict(os.environ, GITHUB_OUTPUT=str(output),
                           **{k: REFS.expression(v, values) for k, v in decision["env"].items()})
                run = subprocess.run(REFS.shell_command(self.flow, scope, decision), input=decision["run"],
                                     cwd=temporary, text=True, capture_output=True, env=env)
                self.assertEqual(run.returncode, 0, run.stderr)
                self.assertEqual(output.read_text(), "mode=full\n")


class DepotWorkflowTests(unittest.TestCase):
    def setUp(self):
        self.flow = REFS.workflow(ROOT / ".depot/workflows/ci.yml")
        self.job = self.flow["jobs"]["lint"]

    def test_shared_cache_stays_in_manual_validation(self):
        self.assertEqual(set(self.flow["on"]), {"workflow_dispatch"})
        self.assertEqual(self.flow["permissions"], {"contents": "read"})

    def test_cache_hit_miss_and_restore_failure_keep_all_checks(self):
        for hit in ("true", "false", ""):
            with self.subTest(hit=hit):
                values = REFS.WorkflowContext({"steps.nextest.outputs.path": "/nix/store/current-nextest",
                                               "steps.nextest-cache.outputs.cache-hit": hit})
                steps = [s for s in self.job["steps"]
                         if REFS.Condition(s.get("if", "true"), values, []).result()]
                names = [s.get("name") for s in steps]
                self.assertIn("Identify Nix nextest output", names)
                self.assertIn("Cache Nix nextest closure", names)
                self.assertIn("Run lints", names)
                self.assertIn("Verify Nix build targets", names)
                self.assertEqual("Import cached Nix nextest" in names, hit == "true")
                self.assertEqual("Export Nix nextest closure" in names, hit != "true")
                restore = next(s for s in steps if s.get("name") == "Cache Nix nextest closure")
                self.assertEqual(restore["continue-on-error"], "true")
                self.assertNotIn("restore-keys", restore["with"])
                self.assertLess(names.index("Cache Nix nextest closure"), names.index("Run lints"))
                if hit == "true":
                    self.assertLess(names.index("Import cached Nix nextest"), names.index("Run lints"))
                else:
                    export = next(s for s in steps if s.get("name") == "Export Nix nextest closure")
                    self.assertEqual(export["continue-on-error"], "true")
                    for check in ("Run lints", "Verify Nix build targets"):
                        self.assertLess(names.index(check), names.index("Export Nix nextest closure"))

    def test_damaged_archive_warns_and_allows_normal_build(self):
        step = next((s for s in self.job["steps"] if s.get("name") == "Import cached Nix nextest"), None)
        self.assertIsNotNone(step, "Depot needs a best-effort cache import")
        with tempfile.TemporaryDirectory(prefix="rcp-depot-cache-") as temporary:
            nix = Path(temporary) / "nix"
            nix.write_text("#!/bin/sh\necho 'archive unavailable' >&2\nexit 1\n")
            nix.chmod(0o755)
            env = dict(os.environ, PATH=temporary + os.pathsep + os.environ["PATH"],
                       NEXTEST_PATH="/nix/store/current-nextest", NIX_NEXTEST_CACHE=temporary)
            run = subprocess.run(REFS.shell_command(self.flow, self.job, step), input=step["run"],
                                 text=True, capture_output=True, env=env)
            self.assertEqual(run.returncode, 0, run.stderr)
            self.assertIn("archive unavailable", run.stderr)
            self.assertIn("::warning::", run.stdout)


if __name__ == "__main__":
    unittest.main()
