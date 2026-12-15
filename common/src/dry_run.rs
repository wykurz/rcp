//! Dry-run reporting helpers shared by copy, link, and rm operations.

use crate::config::DryRunMode;
use crate::filter::{FilterResult, TimeSkipReason};

/// Dedicated tracing target for remote dry-run preview lines.
///
/// Allowed at `INFO` in every verbosity level so `rcpd` forwards preview lines to the master even
/// without `-v`, matching local dry-run output on stdout.
pub const DRY_RUN_TARGET: &str = "dry_run";

fn emit_line(args: std::fmt::Arguments<'_>) {
    if crate::task_scope::dry_run_uses_tracing() {
        tracing::info!(target: DRY_RUN_TARGET, "{args}");
    } else {
        println!("{args}");
    }
}

/// Reports a dry-run action (would copy/link/remove) to stdout (or `DRY_RUN_TARGET` tracing when
/// running inside a remote daemon).
/// When `dst` is `None`, prints only the source path (used by rm).
pub fn report_action(
    verb: &str,
    src: &std::path::Path,
    dst: Option<&std::path::Path>,
    entry_type: &str,
) {
    match dst {
        Some(dst) => emit_line(format_args!("would {verb} {entry_type} {src:?} -> {dst:?}")),
        None => emit_line(format_args!("would {verb} {entry_type} {src:?}")),
    }
}

/// Reports a skipped entry during dry-run to stdout (or `DRY_RUN_TARGET` tracing inside `rcpd`).
/// Respects dry-run mode: Brief suppresses, All shows path, Explain shows reason.
pub fn report_skip(
    path: &std::path::Path,
    result: &FilterResult,
    mode: DryRunMode,
    entry_type: &str,
) {
    match mode {
        DryRunMode::Brief => { /* brief mode doesn't show skipped files */ }
        DryRunMode::All => {
            emit_line(format_args!("skip {entry_type} {path:?}"));
        }
        DryRunMode::Explain => match result {
            FilterResult::ExcludedByDefault => {
                emit_line(format_args!(
                    "skip {entry_type} {path:?} (no include pattern matched)"
                ));
            }
            FilterResult::ExcludedByPattern(pattern) => {
                emit_line(format_args!(
                    "skip {entry_type} {path:?} (excluded by '{pattern}')"
                ));
            }
            FilterResult::Included => { /* shouldn't happen */ }
        },
    }
}

/// Returns a human-readable skip reason for a [`FilterResult`].
///
/// Returns `None` for [`FilterResult::Included`] (which is not a skip).
/// Used by the remote dry-run path to format structured log messages.
#[must_use]
pub fn format_skip_reason(result: &FilterResult) -> Option<String> {
    match result {
        FilterResult::Included => None,
        FilterResult::ExcludedByDefault => Some("no include pattern matched".to_string()),
        FilterResult::ExcludedByPattern(p) => Some(format!("excluded by '{p}'")),
    }
}

/// Reports an entry skipped by a time filter during dry-run to stdout (or `DRY_RUN_TARGET` tracing
/// inside `rcpd`).
/// Respects dry-run mode: Brief suppresses, All shows path, Explain shows reason.
pub fn report_time_skip(
    path: &std::path::Path,
    reason: TimeSkipReason,
    mode: DryRunMode,
    entry_type: &str,
) {
    match mode {
        DryRunMode::Brief => { /* brief mode doesn't show skipped entries */ }
        DryRunMode::All => {
            emit_line(format_args!("skip {entry_type} {path:?}"));
        }
        DryRunMode::Explain => {
            let reason_str = match reason {
                TimeSkipReason::TooNewModified => "mtime is too recent",
                TimeSkipReason::TooNewCreated => "btime is too recent",
                TimeSkipReason::TooNewBoth => "mtime and btime are too recent",
            };
            emit_line(format_args!("skip {entry_type} {path:?} ({reason_str})"));
        }
    }
}
