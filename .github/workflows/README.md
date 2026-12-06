# GitHub Workflows

This directory contains GitHub Actions workflows for the RCP Tools project.

## Workflow lint

`just lint-workflows` runs actionlint over every `.yml` and `.yaml` workflow in this directory,
including manual and release workflows. It checks syntax, expression types and allowed contexts, job
dependencies, and known action/reusable workflow inputs. Pass workflow paths to check selected
files. `just lint` runs the wrapper's regression fixtures and this check before the Rust lints;
GitHub's existing lint/docs job and Depot lint also run them. Documentation/version-only PRs keep
this cheap check. Explicitly pinned validation sources skip the new GitHub steps because older
releases can predate the helper and installer.

`nix develop` supplies actionlint; the shared CI installer pins the same version, currently 1.7.12,
and verifies its archive checksum. ShellCheck and Pyflakes are disabled so this remains a core
workflow check independent of optional tools on the host.

Version 1.7.12 does not recognize GitHub's valid workflow/job `cache-mode` key. The wrapper ignores
only that unknown-key diagnostic; other syntax errors and invalid expression contexts still fail.
Until upstream supports the key, actionlint cannot validate its values. Existing cache policy tests
remain in place, and `just workflow-lint-test` checks this exception against the real binary. Remove
the exception when upgrading to a release with native `cache-mode` support.

## Security conventions

These rules keep fork PRs unable to reach secrets or the release pipeline. Changing any of them is a
security-sensitive change:

- **Never use `pull_request_target` or `workflow_run`.** PR CI runs untrusted code; it must stay in
  the unprivileged `pull_request` context (read-only token, no secrets).
- **Never expose secrets to PR-triggered workflows** (no `secrets:` in `rust.yml` / `validate.yml`,
  no `secrets: inherit`). crates.io / release secrets belong only to tag- and
  `workflow_dispatch`-triggered jobs.
- **SHA-pin every third-party action** with a `# vX` comment. (The `sha_pinning_required` Actions
  policy enforces this once enabled — see repo settings.)
- **Least-privilege `permissions:`** — default `contents: read`; opt up per-job only where needed.
  Every workflow, including each reusable (`workflow_call`) workflow, must declare its own
  `permissions:`; a caller's permissions are only an upper bound (a called workflow can reduce them,
  never elevate).
- **Release tags trigger publishing.** Only repository admins may create `v*` tags (enforced by the
  tag ruleset — see repo settings).

## Monthly action updates

Dependabot updates matching action pins across GitHub workflows, Depot workflows, and Depot
composite actions in one change. Actions with independent review records go into a separate monthly
PR so routine updates can pass on their own.

For a reviewed action, inspect the upstream change before recording the new SHA. The release tests
check draft, target, and artifact handling in `scripts/test-release-refs.py`. The Pages tests check
source checkouts, artifact selection, and deployment in `benchmarks/test_workflow.py`. For the App
token action, verify token scope and revocation and update the pinned source link in
`infra/aws_benchmark/TRUST.md`.

## Workflows

### benchmark-pages.yml

Publishes the project landing page, the separate historical Depot dashboard under `ci-benchmarks/`,
and maintained [reports](../../docs/reports/README.md). Pull requests validate rendering without
publishing. Pages is enabled independently by `RCP_BENCHMARK_PAGES=true` with GitHub Actions as its
source. Rendering is Contents read only; a separate gated job deploys the unique current-run Pages
artifact and rechecks current main.

When keyless AWS reporting is disabled, main pushes/manual requests build the ordinary site. When it
is enabled, docs-only runs skip deployment to preserve the AWS dashboard. The owner/main-only
`aws-benchmark-publish.yml` builds the combined site on main push, manual `publish`, or a separately
gated daily read-only poll. It assumes the existing read-only AWS role, reads frozen retired public
records and passes the exact artifact ID, trusted inventory digest and source SHA to the renderer.
There is no writer key, Git data commit or per-report owner approval. Pending ownership remains
visible; held, deferred or incomplete reads preserve the last deployed site rather than silently
publishing a subset. Valid empty scans produce an explicit empty AWS view.

The AWS view contains still-retained objects under the existing 90-day lifecycle, not permanent
history or an exact deletion clock. Pages displays when it observed the records; a held/disabled
publisher leaves an older static site online. No workflow here starts a worker. The publication and
separate schedule flags default off; live reader/deployment acceptance and activation need their own
approval. See
[production reporting](../../infra/aws_benchmark/PRODUCTION.md#keyless-retained-reporting). Existing
dormant writer protections remain untouched. Quiesce pending runs before changing site mode flags;
preserve paid-run and canary gates.

Depot benchmark definitions are removed from refs containing the retirement commit, including PR,
push, schedule and manual benchmark triggers. Old refs and reruns can retain those definitions;
verify live Depot registration and update stale branches before treating spending as stopped. The
ordinary Depot build and test workflow remains available. Local benchmark commands, harness tests
and existing history are retained; AWS qualification is separately opt-in and does not automatically
replace those triggers. No timing threshold blocks a change.

### rust.yml

Runs on pushes to `main` and pull requests targeting any branch, including stacked pull requests
that target another feature branch:

- **format**: Checks code formatting with `cargo fmt`
- **lint**: Runs Clippy linter
- **release source identity**: Runs resolver, publication and failure-path regressions inside the
  required lint job
- **documentation**: Builds documentation with strict warnings
- **test**: Runs the full test suite using cargo-nextest
- **benchmark binaries**: Builds the binaries of the AWS benchmark as `aws-benchmark-production.yml`
  does, with the same script on the same runner, and checks that their libc keeps frame pointers
- **other kernels**: Runs the Nix sandbox test selection on the oldest long-term and the latest
  stable kernel of the pinned nixpkgs, and reports what the release candidate of the next kernel
  does, each booted in an emulated machine
- **POSIX filesystem matrix**: The debug job reruns capability-matched suites across disposable
  Btrfs (with subvolumes), Btrfs (`noacl`), Btrfs (`compress-force=zstd:3`), XFS, ext4, `tmpfs`,
  `overlayfs`, nonseekable FUSE, NFSv3, and NFSv4.2 mounts, with tests running as the ordinary
  runner user

Documentation-only pull requests and verified workspace-version bumps use lightweight validation.
This includes both PRs opened by `just release`; eligibility depends on the complete Git diff, not
the branch name, author or label. There are no labels or per-release exemptions to maintain:

- Prose files (`.md`, `.markdown`, `.rst`, `.adoc`) qualify anywhere in the repository, including
  additions, deletions and renames. Common image, PDF and HTML assets qualify under `docs/` and
  `assets/`. Executable files, symlinks and file mode/type changes do not qualify. Other extensions
  retain full validation; `.txt`, for example, can contain requirements or test fixtures.
- A version bump must change only `Cargo.toml`, `Cargo.lock` and optional documentation. The helper
  compares parsed TOML snapshots and discovers package names from the workspace member manifests.
  Only a consistent change to the workspace version, internal dependency versions and workspace
  package versions in the lockfile qualifies. Dependencies, checksums, features and all other
  metadata must stay identical. Unsupported metadata layouts retain full validation. Nix package
  versions follow `Cargo.toml` automatically, so the version helper no longer edits `flake.nix`.

Markdown formatting, report rendering/link/hash checks, release source identity regressions, package
metadata checks and lightweight policy/helper tests still run in the required
`validate / lint-and-docs` job. Rust compilation, Clippy, rustdoc, MSRV, debug/release/filesystem
tests, Docker tests, the tests on other kernels and Nix validation are skipped for these PRs. The
reporting checks install only reporting dependencies; the AWS SDK and offline AWS tests remain part
of full validation.

The workflow still starts and retains all existing required check names: a conditional job skip
[satisfies a required status check](https://docs.github.com/en/pull-requests/how-tos/merge-and-close-pull-requests/troubleshooting-required-status-checks).
Failure to read the Git evidence or determine validation scope fails the required lint job. Empty
diffs, mixed code/documentation changes and unverified version changes retain full validation. Main
pushes and release/tag or explicitly pinned validation calls also retain full coverage. This
exemption does not change release publication or its checks.

For full validation, Rust and Nix jobs start as soon as scope classification succeeds, alongside
lint/docs. This removes the lint wait from the test/build critical path; a lint failure can spend
extra runner time, but still fails the required check.

The Nix job caches the customized `cargo-nextest` runtime closure in GitHub Actions cache. Its key
uses the dev shell's actual nextest store path, so tool/input changes invalidate it while ordinary
source changes reuse it. The archive contains only that closure, not the whole Nix store. Cache
misses or failed imports fall back to the normal build, and every Nix validation step still runs.
Successful jobs save the archive; main pushes seed the default-branch cache for other PRs. PR caches
remain scoped to their own merge ref under GitHub's cache rules. An unusable exact-key entry can be
evicted or invalidated by bumping the workflow's cache version prefix. Explicitly pinned validation
calls skip cache preparation: release/publish workflows disable cache access, and their selected
source may predate the cache attribute.

The manual Depot lint job uses the same closure-only approach through Depot's native `actions/cache`
support, with a separate `depot-nix-nextest-v1` key prefix. It imports before `just lint` and
`just nix-targets`, and exports after both pass. Cache access, import and export failures are
nonfatal; all validation still runs. The custom Nix output is unsigned, so this workflow trusts
shared Depot cache writers and submitted code. The exact store-path key handles invalidation, not
authentication or branch isolation. An unusable entry falls back to rebuilding until it is evicted
or the key prefix changes.

### release.yml

Builds, publishes binary packages, and publishes to crates.io when a tag is pushed. Triggered by
`v*` tag pushes.

**Flow:**

1. Resolves the exact remote tag to one commit, then validates that commit (format, lint, tests)
2. Creates a draft GitHub release
3. Builds packages in parallel:
   - Debian packages (amd64 + arm64)
   - RPM packages (amd64 + arm64)
4. Read-only builds retain immutable package artifacts; a separate write job validates the bounded
   artifact set and uploads it to the draft release without executing package contents
5. Publishes all workspace crates to crates.io
6. Publishes the GitHub release (removes draft status) only after crates.io succeeds

All build and publish jobs check out the resolved commit SHA. Build jobs restore the validated tag
locally for version metadata. Uploads preserve an existing draft; only the final step publishes that
draft. Reruns against an already published mutable release update public assets without restoring
draft state. Manual dispatch accepts a release tag, `dry_run` (build only) and `skip_validation`;
skipping validation does not skip source resolution or downstream success gates. Prerelease versions
are marked as prereleases, while hyphens inside build metadata alone do not mark a stable version as
one. See [Release source identity](../../docs/release-identity.md) for exact source guarantees,
historical-controller compatibility, partial reruns and credential boundaries.

A crates.io failure during a new release leaves its GitHub draft unpublished. After checking the tag
and existing source provenance, prefer **Re-run failed jobs** on the original release run.
`publish.yml` can recover crates.io publication only; it cannot publish that draft. Follow the
[release recovery procedure](../../docs/release-identity.md#recovery) even after a successful
crates-only run.

**Usage:**

Run `just release`, which guides you through the whole process. Because direct pushes to `main` are
disabled, the CHANGELOG and version-bump commits land via pull requests (you merge them with
**Rebase and merge** — click **Update branch** first if GitHub reports the branch is out of date);
the helper opens those PRs for you. The separate release-tag ruleset controls tag creation, updates
and deletion with an administrator bypass. An authorized operator can push the tag to trigger this
workflow:

```bash
git tag v0.24.0
git push origin v0.24.0
```

### publish.yml

Manual-only workflow that publishes crates to crates.io; it does not publish a GitHub draft release.
For a crates.io failure in an environment-enabled `release.yml`, prefer **Re-run failed jobs** on
that original run after the [recovery checks](../../docs/release-identity.md#recovery). Historical
controllers without the environment lose credential access after cutover; use a reviewed modern
controller for those runs. This standalone workflow requires an explicit release tag input (e.g.,
`v0.28.0`), resolves it once, then validates and publishes from that commit SHA. The string-valued
`dry-run` choice defaults to `true`. The selected controller must have build and validation commands
compatible with the chosen source tag; older tags may lack required helpers. Use the current
reviewed controller, and see the
[old-ref credential boundary](../../docs/release-identity.md#separate-protection-requirements)
before changing publication access.

#### Setup Instructions

1. **Review and approve the credential cutover separately**: Follow
   [Publishing credential boundary](../../docs/publishing-credentials.md). This code does not
   create/configure `crates-io`, transfer a token, or revoke the old repository credential.
   Configure its owner approval, disabled administrator bypass and typed branch `main` / tag `v*`
   policies before storing a credential or dispatching a publishing job.

2. **Use an environment-only credential**: After explicit setup approval, store a fresh scoped token
   as `CRATES_IO_PUBLISH_TOKEN` in the `crates-io` environment, never as a repository/organization
   secret. Drain affected queued/running jobs, remove repository `CRATES_IO_TOKEN` and revoke its
   old value at crates.io under the exact cutover plan. Preserve unrelated credentials. Do not copy
   token values into chat or logs.

3. **Usage**:

   Crates.io publishing is part of `release.yml` but requires environment approval. Prefer **Re-run
   failed jobs** on an environment-enabled original release run for recovery; old controllers need
   the modern-controller recovery path after credential cutover. If this standalone workflow is used
   for crates-only recovery, still rerun the failed jobs afterward to publish the GitHub draft.
   Beyond GitHub's 30-day rerun window, manual draft publication requires separate user approval
   after verifying all four expected assets, every crate and their source provenance, as described
   in [Recovery](../../docs/release-identity.md#recovery).

   **Manual re-publish**:
   - Go to Actions → Publish to crates.io → Run workflow
   - Release tag: the tag to publish (e.g., `v0.28.0`)
   - Dry run: `false` to actually publish, `true` (default) to test
   - The workflow resolves the specified tag, checks out its commit SHA, verifies the Cargo.toml
     version matches, validates, and publishes from that commit

#### How It Works

The workflow uses [`cargo-workspaces`](https://crates.io/crates/cargo-workspaces) with the
`--publish-as-is` flag to:

- Publish crates from the current commit without versioning changes
- Automatically discover all workspace members
- Determine correct publishing order based on dependencies
- Handle already-published versions gracefully
- Publish crates in the correct sequence

This approach is much simpler than manually listing crates and eliminates the need to update the
workflow when adding or removing workspace members.

#### Safety Features

- **Version verification**: Ensures release tag matches Cargo.toml version
- **Quality checks**: Runs formatting, clippy, and documentation checks before publishing
- **Automatic dependency ordering**: cargo-workspaces handles dependency resolution
- **Full test suite**: Runs all tests before publishing
- **Dry-run mode**: Can test the workflow without actually publishing
- **Idempotent**: Safely handles already-published versions

#### Troubleshooting

**"already published" error**:

- This means the version already exists on crates.io
- Bump the version in Cargo.toml (workspace.package.version)
- Create a new release with the updated version tag

**Permission denied**:

- Verify the approved `crates-io` environment policy and environment-only `CRATES_IO_PUBLISH_TOKEN`
  metadata. Do not restore the old repository secret to recover an old run.
- Verify the actual token scope covers the intended crates and that it has not expired.
- Dry runs deliberately have no publishing credential and cannot prove real publishing permission.

**Crates.io index delays**:

- cargo-workspaces automatically waits for crates.io to update between dependent crates
- If issues persist, wait a few minutes and re-run the workflow

### validate.yml

Reusable workflow that runs all validation checks (format, lint, tests, documentation). Called by
other workflows to ensure quality gates pass before proceeding. Ordinary pull requests may use the
lightweight validation described above; release consumers always validate their pinned source fully.
