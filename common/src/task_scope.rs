//! Task-scoped cancellation accounting for spawned asynchronous descendants.

use std::sync::{Arc, atomic};
use tokio as runtime;

mod tracked;
pub(crate) use tracked::dry_run_uses_tracing;
use tracked::{DRY_RUN_TRACING, PROGRESS_SCOPE};
pub use tracked::{scope_tasks, spawn_tracked};

/// Runs an operation with a task-scoped [`crate::progress::Progress`] instance that propagates
/// across [`spawn_tracked`] descendants without touching the process-global counters.
pub async fn scope_progress<F>(progress: Arc<crate::progress::Progress>, future: F) -> F::Output
where
    F: std::future::Future,
{
    PROGRESS_SCOPE.scope(progress, future).await
}

pub(crate) fn scoped_progress() -> Option<Arc<crate::progress::Progress>> {
    PROGRESS_SCOPE.try_with(Arc::clone).ok()
}

/// Routes [`crate::dry_run`] output through `tracing::info!(target: DRY_RUN_TARGET, ...)` instead
/// of raw `println!` for this task and all [`spawn_tracked`] descendants.
///
/// Remote `rcpd` daemons redirect process fd 1 to stderr once binary stdio framing starts, so
/// dry-run preview lines must travel through the tracing channel to reach the master's stdout.
pub async fn scope_dry_run_tracing<F>(future: F) -> F::Output
where
    F: std::future::Future,
{
    DRY_RUN_TRACING.scope(true, future).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn scope_progress_isolates_counters_across_spawn_tracked() {
        assert!(std::ptr::eq(
            &raw const *crate::current_progress(),
            crate::get_progress()
        ));
        let a = Arc::new(crate::progress::Progress::new());
        let b = Arc::new(crate::progress::Progress::new());
        let run_endpoint = async |prog: Arc<crate::progress::Progress>, count: u64| {
            scope_progress(Arc::clone(&prog), async move {
                scope_tasks(async move {
                    let mut set = tokio::task::JoinSet::new();
                    for _ in 0..count {
                        let expected = Arc::clone(&prog);
                        spawn_tracked(&mut set, async move {
                            let current = crate::current_progress();
                            assert!(std::ptr::eq(&raw const *current, Arc::as_ptr(&expected)));
                            current.files_copied.inc();
                        });
                    }
                    while let Some(res) = set.join_next().await {
                        res.unwrap();
                    }
                })
                .await;
            })
            .await;
        };
        tokio::join!(
            run_endpoint(Arc::clone(&a), 3),
            run_endpoint(Arc::clone(&b), 5)
        );
        assert_eq!(a.files_copied.get(), 3);
        assert_eq!(b.files_copied.get(), 5);
        assert!(std::ptr::eq(
            &raw const *crate::current_progress(),
            crate::get_progress()
        ));
    }
}
