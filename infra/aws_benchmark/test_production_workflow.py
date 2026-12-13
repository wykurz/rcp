import os
from pathlib import Path
import subprocess
import tempfile
import unittest

import yaml

ROOT = Path(__file__).resolve().parents[2]


class ProductionWorkflowTests(unittest.TestCase):
    def setUp(self):
        self.workflow = yaml.load((ROOT / ".github/workflows/aws-benchmark-production.yml").read_text(), Loader=yaml.BaseLoader)

    def test_only_owner_manual_or_explicitly_enabled_schedule_can_build(self):
        self.assertEqual(set(self.workflow["on"]), {"workflow_dispatch", "schedule"})
        # one weekly slot: Monday 08:17 UTC
        self.assertEqual(self.workflow["on"]["schedule"],
                         [{"cron": "17 8 * * 1"}])
        guard = self.workflow["jobs"]["validate"]["if"]
        for check in ("github.repository == 'wykurz/rcp'", "github.ref == 'refs/heads/main'",
                      "github.event_name == 'workflow_dispatch'", "vars.RCP_AWS_PRODUCTION_ENABLED == 'true'",
                      "vars.RCP_AWS_PRODUCTION_SCHEDULE_ENABLED == 'true'", "github.actor_id == '483465'",
                      "github.run_attempt == '1'"):
            self.assertIn(check, guard)
        self.assertEqual(self.workflow["permissions"], {"contents": "read"})

    def test_real_early_guard_rejects_other_requesters_and_unpinned_sources(self):
        from .test_production_workflow_request import environment
        step = next(step for step in self.workflow["jobs"]["validate"]["steps"] if step.get("id") == "source")
        for actor, revision, valid in (("483465", "a" * 40, True), ("1", "a" * 40, False),
                                       ("483465", "main", False), ("483465", "a" * 39, False)):
            with self.subTest(actor=actor, revision=revision), tempfile.TemporaryDirectory() as directory:
                output = Path(directory) / "output"
                env = dict(os.environ, **environment(GITHUB_ACTOR_ID=actor, RCP_REQUESTED_REVISION=revision),
                           GITHUB_OUTPUT=str(output))
                result = subprocess.run(["bash", "-e", "-c", step["run"]], env=env,
                                        cwd=ROOT, capture_output=True, timeout=5)
                self.assertEqual(result.returncode == 0, valid, result.stderr)
                if valid:
                    self.assertEqual(output.read_text(), "revision=" + revision + "\nsuite=bulk-1g-metadata\n")
                else:
                    self.assertFalse(output.exists())

    def test_retired_commissioning_schedule_cannot_emit_a_build_revision(self):
        from .test_production_workflow_request import environment
        step = next(step for step in self.workflow["jobs"]["validate"]["steps"] if step.get("id") == "source")
        self.assertEqual(step["env"]["RCP_EVENT_SCHEDULE"], "${{ github.event.schedule }}")
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "output"
            env = dict(os.environ, **environment(GITHUB_EVENT_NAME="schedule", RCP_SCHEDULE_ENABLED="true",
                RCP_REQUESTED_REVISION="", RCP_EVENT_SCHEDULE="17 7 8 11 *"), GITHUB_OUTPUT=str(output))
            result = subprocess.run(["bash", "-e", "-c", step["run"]], env=env,
                                    cwd=ROOT, capture_output=True, timeout=5)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn(b"Benchmark request rejected", result.stderr)
            self.assertFalse(output.exists())

    def test_schedule_has_no_privileged_dispatch_or_unreviewed_credentials(self):
        validate = self.workflow["jobs"]["validate"]
        self.assertEqual(validate["steps"][0]["with"]["ref"], "${{ github.sha }}")
        self.assertNotIn("actions: write", str(self.workflow))
        for job in ("build", "submit"):
            self.assertIn("github.event_name == 'schedule'", self.workflow["jobs"][job]["if"])
        self.assertEqual(self.workflow["jobs"]["build"]["needs"], "validate")
        self.assertNotIn("environment", validate)

    def test_candidate_builds_without_cloud_credentials_or_shared_cache(self):
        job = self.workflow["jobs"]["build"]
        self.assertEqual(job["permissions"], {"contents": "read"})
        self.assertEqual(job["cache-mode"], "none")
        self.assertNotIn("environment", job)
        self.assertEqual(job["runs-on"], "ubuntu-24.04")
        steps = job["steps"]
        self.assertEqual(steps[0]["with"], {"ref": "${{ needs.validate.outputs.revision }}", "persist-credentials": "false"})
        self.assertEqual(steps[1]["with"]["cache"], "false")
        self.assertNotIn("matrix", job)
        text = str(job)
        for forbidden in ("id-token", "secrets.", "configure-aws-credentials", "self-hosted"):
            self.assertNotIn(forbidden, text)

    def test_validation_builds_the_candidate_the_same_way(self):
        """A build recipe that stops working must fail a pull request, not a scheduled run."""
        build = self.workflow["jobs"]["build"]
        validation = yaml.load((ROOT / ".github/workflows/validate.yml").read_text(), Loader=yaml.BaseLoader)
        rehearsal = validation["jobs"]["build-benchmark-binaries"]

        def commands(job):
            lines = (line.strip() for step in job["steps"] for line in step.get("run", "").splitlines())
            return [line for line in lines if line]

        def action(job, name):
            step, = (step for step in job["steps"] if step.get("uses", "").startswith(name + "@"))
            return step["uses"], {key: value for key, value in step.get("with", {}).items() if key != "ref"}

        # the build runs the script of the revision it checked out; validation always has the script
        script = './scripts/build-benchmark-binaries.sh "$RUNNER_TEMP/binaries"'
        lines = commands(build)
        choice = lines.index("if [ -x scripts/build-benchmark-binaries.sh ]; then")
        self.assertEqual(lines[choice + 1:choice + 3], [script, "else"])
        self.assertEqual(commands(rehearsal), lines[:choice] + [script])
        self.assertEqual(rehearsal["runs-on"], build["runs-on"])
        for name in ("actions-rust-lang/setup-rust-toolchain", "taiki-e/install-action",
                     "DeterminateSystems/nix-installer-action"):
            with self.subTest(action=name):
                self.assertEqual(action(rehearsal, name), action(build, name))
        # the flags and the settings that the script and the build under it read
        self.assertEqual(validation["env"]["RUSTFLAGS"], build["env"]["RUSTFLAGS"])
        self.assertEqual(rehearsal["env"]["PKG_CONFIG_ALLOW_CROSS"], build["env"]["PKG_CONFIG_ALLOW_CROSS"])
        self.assertNotIn("RUSTFLAGS", rehearsal.get("env", {}))
        # what validation builds is thrown away: only the benchmark workflow hands binaries on
        self.assertFalse([step for step in rehearsal["steps"] if step.get("uses", "").startswith("actions/upload-")])

    def test_a_revision_from_before_the_script_builds_as_it_did_then(self):
        """The `revision` input may name a commit that has no build script: it must still build."""
        step, = (step for step in self.workflow["jobs"]["build"]["steps"] if "apt-get install" in step.get("run", ""))
        lines = [line.strip() for line in step["run"].splitlines() if line.strip()]
        start = lines.index("else")
        self.assertEqual(lines[-1], "fi")
        earlier = [line for line in lines[start + 1:-1] if not line.startswith("#")]
        self.assertEqual(earlier, [
            "just build-release",
            'mkdir -p "$RUNNER_TEMP/binaries"',
            "for name in rcp rcpd filegen rcmp rlink rrm; do",
            'install -m 0755 "target/x86_64-unknown-linux-musl/release/$name" "$RUNNER_TEMP/binaries/$name"',
            'strip --strip-debug "$RUNNER_TEMP/binaries/$name"',
            'size=$(stat -c %s "$RUNNER_TEMP/binaries/$name")',
            'if [ "$size" -le 0 ] || [ "$size" -gt 134217728 ]; then exit 1; fi',
            "done",
        ])
        # nothing of the script's own path is run for such a revision
        self.assertFalse([line for line in earlier if "frame-pointer" in line or "build-benchmark" in line])

    def test_candidate_is_linked_against_a_libc_with_frame_pointers_and_proved_so(self):
        script = (ROOT / "scripts/build-benchmark-binaries.sh").read_text().splitlines()
        lines = [line.strip() for line in script if line.strip() and not line.strip().startswith("#")]
        libc = lines.index('python3 scripts/frame-pointer-musl.py build "$LIBC_DIR"')
        release = lines.index('RUSTFLAGS="$RUSTFLAGS -L native=$LIBC_DIR" just build-release')
        check = lines.index('python3 scripts/frame-pointer-musl.py check "${binaries[@]}"')
        self.assertLess(libc, release)
        # the check reads what the run would be sent: after the copy and after strip
        self.assertEqual(check, len(lines) - 1)
        strip = lines.index('strip --strip-debug "$OUTPUT/$name"')
        self.assertLess(strip, check)
        self.assertIn('binaries+=("$OUTPUT/$name")', lines)
        # a binary that links and does not start would cost a run its day, so each one runs here
        self.assertLess(strip, lines.index('"$OUTPUT/$name" --version > /dev/null'))

    def test_the_build_has_what_the_libc_is_built_with(self):
        steps = self.workflow["jobs"]["build"]["steps"]
        build, = (step for step in steps if "apt-get install" in step.get("run", ""))
        # the flake builds the libc, so Nix is installed before the build, and for nothing else:
        # no machine is booted here, so the installer leaves the runner's virtualization alone
        nix, = (step for step in steps if step.get("uses", "").startswith("DeterminateSystems/nix-installer-action@"))
        self.assertLess(steps.index(nix), steps.index(build))
        self.assertEqual(nix["with"], {"kvm": "false"})
        validation = yaml.load((ROOT / ".github/workflows/validate.yml").read_text(), Loader=yaml.BaseLoader)
        pinned, = {step["uses"] for job in validation["jobs"].values() for step in job["steps"]
                   if step.get("uses", "").startswith("DeterminateSystems/nix-installer-action@")}
        self.assertEqual(nix["uses"], pinned)
        install, = (line.split() for line in build["run"].splitlines() if "apt-get install" in line)
        # gcc-9 and make are for a revision whose script still compiles the libc itself
        for package in ("binutils", "gcc-9", "make", "musl-tools"):
            with self.subTest(package=package):
                self.assertIn(package, install)

    def test_privileged_submit_checks_out_controller_and_never_executes_candidate(self):
        job = self.workflow["jobs"]["submit"]
        self.assertEqual(job["needs"], ["validate", "build"])
        self.assertEqual(job["permissions"], {"contents": "read", "id-token": "write"})
        self.assertEqual(job["timeout-minutes"], "15")
        self.assertNotIn("environment", job)
        self.assertEqual(job["steps"][0]["with"], {"ref": "${{ github.sha }}", "persist-credentials": "false"})
        download = job["steps"][1]["with"]
        self.assertEqual(download, {"name": "production-aa-binaries", "path": "${{ runner.temp }}/candidate-data"})
        run = next(step["run"] for step in job["steps"] if step.get("name") == "Reserve, upload data and submit the existing run")
        self.assertIn("infra.aws_benchmark.production_client", run)
        self.assertNotIn("chmod", run)
        self.assertNotIn("eval", run)
        self.assertNotIn("source ", run)
        self.assertEqual(job["concurrency"]["cancel-in-progress"], "false")

    def test_capabilities_never_become_workflow_artifacts(self):
        job = self.workflow["jobs"]["submit"]
        uploads = [step for step in job["steps"] if step.get("uses", "").startswith("actions/upload-artifact@")]
        self.assertEqual(len(uploads), 1)
        self.assertEqual(uploads[0]["with"]["path"], "${{ runner.temp }}/production-admission.json")
        self.assertEqual(uploads[0]["if"], "always()")
        self.assertEqual(uploads[0]["with"]["retention-days"], "90")
        self.assertNotIn("overwrite", uploads[0]["with"])

    def test_weekly_preservation_reuses_binaries_without_cloud_capabilities(self):
        job = self.workflow["jobs"]["preservation"]
        self.assertEqual(job["if"], "github.event_name == 'schedule'")
        self.assertEqual(job["needs"], ["validate", "build", "submit"])
        self.assertEqual(job["permissions"], {"contents": "read"})
        self.assertEqual(job["timeout-minutes"], "15")
        self.assertEqual(job["runs-on"], "ubuntu-24.04")
        self.assertNotIn("environment", job)
        for forbidden in ("id-token", "secrets.", "configure-aws-credentials", "needs.submit.outputs"):
            self.assertNotIn(forbidden, str(job))
        self.assertEqual(job["steps"][0]["with"], {
            "ref": "${{ needs.validate.outputs.revision }}", "persist-credentials": "false"})
        self.assertEqual(job["steps"][1]["with"], {
            "name": "production-aa-binaries", "path": "${{ runner.temp }}/binaries"})
        upload = next(step for step in job["steps"] if step.get("uses", "").startswith("actions/upload-artifact@"))
        self.assertEqual(upload["if"], "always()")
        self.assertEqual(upload["with"]["retention-days"], "90")
        self.assertEqual(set(upload["with"]["path"].splitlines()), {
            "${{ runner.temp }}/preservation/local/results.json",
            "${{ runner.temp }}/preservation/local/summary.md",
            "${{ runner.temp }}/preservation/loopback/results.json",
            "${{ runner.temp }}/preservation/loopback/summary.md",
            "${{ runner.temp }}/preservation/metadata.json",
        })


if __name__ == "__main__":
    unittest.main()
