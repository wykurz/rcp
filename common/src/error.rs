//! Generic error type for tree-walking operations that preserves the partial
//! summary (work that completed before the error) alongside the error chain.
//!
//! Each operation (copy, link, rm, filegen) wraps this with a per-operation
//! `Summary` via a type alias.
//!
//! [`RunError`] is what a tool's top level hands to [`crate::run`] when its run failed: the error
//! to report with any hint, and the summary to print if one was asked for.
//!
//! # Logging Convention
//! When logging this error, use `{:#}` or `{:?}` format to preserve the error chain:
//! ```ignore
//! tracing::error!("operation failed: {:#}", &error); // ✅ Shows full chain
//! tracing::error!("operation failed: {:?}", &error); // ✅ Shows full chain
//! ```
//! The Display implementation also shows the full chain, but workspace linting enforces `{:#}`
//! for consistency.

/// Error returned by a tree-walking operation alongside its partial summary.
#[derive(Debug, thiserror::Error)]
#[error("{source:#}")]
pub struct OperationError<S> {
    /// Underlying error chain that caused the operation to fail.
    #[source]
    pub source: anyhow::Error,
    /// Partial counts of work completed before the failure.
    pub summary: S,
}

impl<S> OperationError<S> {
    /// Creates an [`OperationError`] pairing an underlying error with a partial summary.
    #[must_use]
    pub fn new(source: anyhow::Error, summary: S) -> Self {
        Self { source, summary }
    }
}

/// How a tool's run failed, for [`crate::run`] to report.
///
/// The error and the summary of the work done before it are kept apart, so that `--quiet`, which
/// hides the error, does not hide a summary that was asked for. `summary` is `None` for a run
/// that failed before it did any work, and for one whose summary nobody asked for.
///
/// Anything that converts into [`anyhow::Error`] converts into a `RunError` without a summary,
/// so `?` works in a function that returns one.
#[derive(Debug)]
pub struct RunError<S> {
    /// Underlying error to report for the failed run.
    pub error: anyhow::Error,
    /// Optional advice printed once after the error and its backtrace.
    pub hint: Option<String>,
    /// Optional summary of completed work to print even when `--quiet` hides the error.
    pub summary: Option<S>,
}

impl<S> RunError<S> {
    /// Creates a [`RunError`] with an error and an optional summary.
    #[must_use]
    pub fn new(error: anyhow::Error, summary: Option<S>) -> Self {
        Self {
            error,
            hint: None,
            summary,
        }
    }
}

impl<S> std::fmt::Display for RunError<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:?}", self.error)?;
        if let Some(hint) = &self.hint {
            write!(f, "\n{hint}")?;
        }
        Ok(())
    }
}

impl<S, E> From<E> for RunError<S>
where
    E: Into<anyhow::Error>,
{
    fn from(error: E) -> Self {
        Self::new(error.into(), None)
    }
}
