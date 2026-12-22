"""Exercise the just recipe with a local GitHub CLI stand-in and no credentials."""

import json
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[2]
SHA = "a1" * 20
PAGE = "https://www.wykurz.org/rcp/aws-benchmarks/comparisons.html"
RUN = "https://github.com/wykurz/rcp/actions/runs/43212345678"
USER = ["api", "--hostname", "github.com", "/user"]
PULL = ["api", "--hostname", "github.com", "/repos/wykurz/rcp/pulls/37"]
COMMIT = ["api", "--hostname", "github.com", "/repos/wykurz/rcp/git/commits/" + SHA]
DISPATCH = ["workflow", "run", "aws-benchmark-production.yml", "--repo", "github.com/wykurz/rcp",
            "--ref", "main", "-f", "mode=benchmark", "-f", "suite=matrix-weekly-3", "-f", "revision=" + SHA]
OWNER = dict(id=483465, login="wykurz")
PR = dict(number=37, state="open", base=dict(repo=dict(id=655073755, full_name="wykurz/rcp")),
          head=dict(sha=SHA, ref="--ref=untrusted"), merge_commit_sha="b" * 40)

FAKE_GH = """
import json, os, pathlib, sys
args = sys.argv[1:]
with pathlib.Path(__file__).with_name("calls").open("a") as log:
    print(json.dumps(args), file=log)
if args == json.loads(os.environ["FAIL"]):
    sys.exit("untrusted failure details")
if args[0] == "api":
    response = json.loads(os.environ["RESPONSES"])[args[-1]]
    print(response if isinstance(response, str) else json.dumps(response))
else:
    print(os.environ["OUTPUT"])
"""


def launch(*args, user=OWNER, pull=PR, commit=None, fail=None, output="untrusted output"):
    with tempfile.TemporaryDirectory() as directory:
        # never fall through to a real gh on the developer's PATH
        root = Path(directory)
        (root / "sh").symlink_to(shutil.which("sh"))
        (root / "python3").symlink_to(sys.executable)
        gh = root / "gh"
        gh.write_text(f"#!{sys.executable}\n" + FAKE_GH)
        gh.chmod(0o700)
        calls = root / "calls"
        calls.touch()
        replies = {USER[-1]: user, PULL[-1]: pull, COMMIT[-1]: dict(sha=SHA) if commit is None else commit}
        result = subprocess.run([shutil.which("just"), "aws-compare", *args], cwd=ROOT, capture_output=True,
            text=True, timeout=10, env=dict(PATH=directory, GH_HOST="elsewhere.example", GH_REPO="other/repo",
                                          RESPONSES=json.dumps(replies), FAIL=json.dumps(fail), OUTPUT=output))
        return result, [json.loads(line) for line in calls.read_text().splitlines()]


class CompareTests(unittest.TestCase):
    def test_open_pr_pins_its_head_once_and_requests_the_weekly_suite_from_main(self):
        result, calls = launch("37")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(calls, [USER, PULL, COMMIT, DISPATCH])
        self.assertIn("#37", result.stdout)
        self.assertIn(SHA, result.stdout)
        self.assertIn(PAGE, result.stdout)
        self.assertIn("after", result.stdout)
        self.assertNotIn("untrusted", result.stdout + result.stderr)

    def test_full_sha_skips_the_mutable_pr_lookup(self):
        result, calls = launch(SHA)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(calls, [USER, COMMIT, DISPATCH])
        self.assertIn(SHA, result.stdout)

    def test_a_single_github_run_link_also_locates_the_future_report(self):
        result, calls = launch(SHA, output="untrusted text\n" + RUN + "\nuntrusted footer")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(calls, [USER, COMMIT, DISPATCH])
        self.assertIn(RUN, result.stdout)
        self.assertIn("https://www.wykurz.org/rcp/aws-benchmarks/runs/repo-655073755-run-43212345678.html",
                      result.stdout)
        self.assertIn(PAGE, result.stdout)
        self.assertNotIn("untrusted", result.stdout + result.stderr)

    def test_unrecognized_or_ambiguous_run_links_fall_back_without_dispatching_again(self):
        for output in ("", RUN.replace("wykurz", "other"), "text " + RUN, RUN + "?ref=other",
                       RUN.replace("43212345678", "0"), RUN + "0" * 10, RUN + "\n" + RUN + "1"):
            with self.subTest(output=output):
                result, calls = launch(SHA, output=output)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertEqual(calls, [USER, COMMIT, DISPATCH])
                self.assertIn("https://github.com/wykurz/rcp/actions/workflows/aws-benchmark-production.yml",
                              result.stdout)
                self.assertIn(PAGE, result.stdout)
                self.assertNotIn("/runs/", result.stdout)

    def test_dry_run_resolves_the_same_commit_without_dispatching(self):
        result, calls = launch("37", "--dry-run")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(calls, [USER, PULL, COMMIT])
        for text in ("dry run", SHA, "matrix-weekly-3", PAGE):
            self.assertIn(text, result.stdout.lower())

    def test_invalid_targets_flags_and_shell_expressions_never_reach_github(self):
        for args in [("0",), ("-1",), ("a" * 39,), ("main",), ("37 --dry-run",), ("37$(printf '')",),
                     ("37", "--ref", "branch"), ("37", "--dry")]:
            with self.subTest(args=args):
                result, calls = launch(*args)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("usage:", result.stderr)
                self.assertEqual(calls, [])

    def test_only_the_numeric_owner_with_the_expected_login_can_proceed(self):
        for user in [dict(OWNER, id=9), dict(OWNER, id="483465"), dict(OWNER, id=483465.0),
                     dict(OWNER, login="other"), '{"id":2,"id":483465,"login":"wykurz"}', []]:
            with self.subTest(user=user):
                result, calls = launch("37", user=user)
                self.assertNotEqual(result.returncode, 0)
                self.assertEqual(calls, [USER])
                self.assertNotIn("Traceback", result.stderr)

    def test_the_pr_must_match_the_request_and_have_one_valid_head_sha(self):
        for changes in [dict(number=38), dict(state="closed"), dict(base=None),
                        dict(base=dict(repo=dict(id=1, full_name="wykurz/rcp"))),
                        dict(base=dict(repo=dict(id=655073755, full_name="other/rcp"))),
                        dict(head=None), dict(head=dict(sha=SHA + "\n--ref=untrusted"))]:
            with self.subTest(changes=changes):
                result, calls = launch("37", pull=dict(PR, **changes))
                self.assertNotEqual(result.returncode, 0)
                self.assertEqual(calls, [USER, PULL])
                self.assertNotIn("Traceback", result.stderr)
                self.assertNotIn("untrusted", result.stdout + result.stderr)

    def test_mismatched_or_malformed_commit_response_stops_the_request(self):
        for commit in [dict(sha="f" * 40), "untrusted text", {}]:
            with self.subTest(commit=commit):
                result, calls = launch(SHA, commit=commit)
                self.assertNotEqual(result.returncode, 0)
                self.assertEqual(calls, [USER, COMMIT])
                self.assertNotIn("untrusted", result.stdout + result.stderr)
                self.assertNotIn("Traceback", result.stderr)

    def test_github_errors_stop_immediately_without_retrying_or_showing_raw_output(self):
        commands = [USER, PULL, COMMIT, DISPATCH]
        for index, command in enumerate(commands):
            with self.subTest(command=command):
                result, calls = launch("37", fail=command)
                self.assertNotEqual(result.returncode, 0)
                self.assertEqual(calls, commands[:index + 1])
                self.assertNotIn("untrusted", result.stdout + result.stderr)
                self.assertNotIn("Traceback", result.stderr)
                if command == DISPATCH:
                    self.assertIn(SHA, result.stdout)
                    self.assertIn("https://github.com/wykurz/rcp/actions", result.stderr)


if __name__ == "__main__":
    unittest.main()
