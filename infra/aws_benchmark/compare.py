"""Request a comparison of a reviewed revision with the weekly AWS benchmark history."""

import argparse
import re
import subprocess

from benchmarks.strict_json import parse_json
from .common import ValidationError, require
from .production_workflow import OWNER, REPOSITORY, REPOSITORY_ID, SCHEDULED_SUITE, WORKFLOW

SHA = re.compile(r"[0-9a-f]{40}")
FILENAME, BRANCH = WORKFLOW.removeprefix(f"{REPOSITORY}/.github/workflows/").split("@refs/heads/")
ACTIONS = f"https://github.com/{REPOSITORY}/actions"
REPORTS = "https://www.wykurz.org/rcp/aws-benchmarks"


def gh(*args, failure):
    try:
        return subprocess.run(["gh", *args], check=True, timeout=30, capture_output=True,
                              stdin=subprocess.DEVNULL).stdout
    except FileNotFoundError:
        raise ValidationError("Install the GitHub CLI (gh) to request a comparison.") from None
    except (OSError, subprocess.SubprocessError):
        raise ValidationError(failure) from None


def api(path):
    raw = gh("api", "--hostname", "github.com", path,
             failure=f"Could not read {path} on github.com. Check gh authentication and access.")
    try:
        value = parse_json(raw.decode("utf-8"))
    except (ValueError, RecursionError):
        raise ValidationError("Invalid JSON from GitHub.") from None
    require(isinstance(value, dict), "Expected a GitHub API object.")
    return value


def matches_id(value, expected):
    return type(value) is int and str(value) == expected


def pull_head(number):
    pull = api(f"/repos/{REPOSITORY}/pulls/{number}")
    base, head = pull.get("base"), pull.get("head")
    repo = base.get("repo") if isinstance(base, dict) else None
    require(matches_id(pull.get("number"), number) and pull.get("state") == "open"
            and isinstance(repo, dict) and repo.get("full_name") == REPOSITORY
            and matches_id(repo.get("id"), REPOSITORY_ID),
            f"Expected open PR #{number} in {REPOSITORY}.")
    sha = head.get("sha") if isinstance(head, dict) else None
    require(isinstance(sha, str) and SHA.fullmatch(sha), "Invalid PR head SHA.")
    return sha


def dispatch(sha):
    workflow = f"{ACTIONS}/workflows/{FILENAME}"
    output = gh("workflow", "run", FILENAME, "--repo", f"github.com/{REPOSITORY}", "--ref", BRANCH,
                "-f", "mode=benchmark", "-f", "suite=" + SCHEDULED_SUITE, "-f", "revision=" + sha,
                failure=f"Could not confirm dispatch. Check {workflow} before requesting another run.")
    # gh may return a run URL. Only an unambiguous, complete line identifies the run we requested
    runs = re.findall("^" + re.escape(ACTIONS) + r"/runs/([1-9][0-9]{0,19})\r?$",
                      output.decode("utf-8", errors="replace"), re.MULTILINE)
    if len(runs) == 1:
        print(f"Workflow requested. Check admission at {ACTIONS}/runs/{runs[0]}")
        print(f"Run report after publication at {REPORTS}/runs/repo-{REPOSITORY_ID}-run-{runs[0]}.html")
    else:
        print(f"Workflow requested. Check admission at {workflow}")


def main():
    parser = argparse.ArgumentParser(prog="just aws-compare", description=__doc__, allow_abbrev=False)
    parser.add_argument("target", metavar="PR_NUMBER_OR_FULL_SHA")
    parser.add_argument("--dry-run", action="store_true", help="verify the revision without dispatching")
    args = parser.parse_args()
    is_pr = re.fullmatch(r"[1-9][0-9]{0,19}", args.target)
    if not is_pr and not SHA.fullmatch(args.target):
        parser.error("supply an open PR number or a full lowercase commit SHA")
    user = api("/user")
    require(matches_id(user.get("id"), OWNER) and user.get("login") == REPOSITORY.split("/")[0],
            f"Sign in to gh as the owner of {REPOSITORY}.")
    sha = pull_head(args.target) if is_pr else args.target
    commit = api(f"/repos/{REPOSITORY}/git/commits/{sha}")
    require(commit.get("sha") == sha, "GitHub returned a different commit.")
    source = f"PR #{args.target} at {sha}" if is_pr else sha
    print(f"{SCHEDULED_SUITE} for {source} via {FILENAME} on {BRANCH}.", flush=True)
    if args.dry_run:
        print("Dry run. No workflow requested.")
    else:
        dispatch(sha)
    print(f"If admitted, results appear after collection and the next publication at {REPORTS}/comparisons.html")


if __name__ == "__main__":
    try:
        main()
    except ValidationError as error:
        raise SystemExit(str(error)) from None
