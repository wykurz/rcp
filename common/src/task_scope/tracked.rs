//! Task accounting shared by Tokio and the Shuttle cancellation test.

use super::{atomic, runtime};
use std::sync::Arc;
use std::sync::atomic::Ordering;

#[derive(Clone)]
struct TaskTracker {
    state: Arc<TaskTrackerState>,
}

struct TaskTrackerState {
    active: atomic::AtomicUsize,
    idle: runtime::sync::Notify,
}

struct TrackedTask(TaskTracker);

pin_project_lite::pin_project! {
    /// One child future paired with the task-scope guard that accounts for it.
    ///
    /// Field order is load-bearing: cancelling even an unpolled Tokio task must destroy the child
    /// future and all of its captures before [`TrackedTask`] decrements the scope's active count.
    struct TrackedFuture<F> {
        #[pin]
        future: F,
        _tracked: TrackedTask,
    }
}

impl<F> std::future::Future for TrackedFuture<F>
where
    F: std::future::Future,
{
    type Output = F::Output;

    fn poll(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        self.project().future.poll(cx)
    }
}

impl TaskTracker {
    fn new() -> Self {
        Self {
            state: Arc::new(TaskTrackerState {
                active: atomic::AtomicUsize::new(0),
                idle: runtime::sync::Notify::new(),
            }),
        }
    }

    fn enter(&self) -> TrackedTask {
        self.state.active.fetch_add(1, Ordering::AcqRel);
        TrackedTask(self.clone())
    }

    async fn wait_idle(&self) {
        loop {
            let idle = self.state.idle.notified();
            if self.state.active.load(Ordering::Acquire) == 0 {
                return;
            }
            idle.await;
        }
    }
}

impl Drop for TrackedTask {
    fn drop(&mut self) {
        if self.0.state.active.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.0.state.idle.notify_one();
        }
    }
}

runtime::task_local! {
    static TASK_TRACKER: TaskTracker;
    pub(super) static PROGRESS_SCOPE: Arc<crate::progress::Progress>;
    pub(super) static DRY_RUN_TRACING: bool;
}

pub(crate) fn dry_run_uses_tracing() -> bool {
    DRY_RUN_TRACING
        .try_with(|&enabled| enabled)
        .unwrap_or(false)
}

/// Runs an operation in a task scope and waits for cancelled descendants to finish dropping.
pub async fn scope_tasks<F>(future: F) -> F::Output
where
    F: std::future::Future,
{
    let (tracker, owned) = match TASK_TRACKER.try_with(Clone::clone) {
        Ok(existing) => (existing, false),
        Err(_) => (TaskTracker::new(), true),
    };
    let output = TASK_TRACKER.scope(tracker.clone(), future).await;
    if owned {
        tracker.wait_idle().await;
    }
    output
}

/// Spawns work tracked by the current task scope.
///
/// # Panics
///
/// Panics if called outside an active task scope established by [`scope_tasks`].
pub fn spawn_tracked<T, F>(join_set: &mut runtime::task::JoinSet<T>, future: F)
where
    T: Send + 'static,
    F: std::future::Future<Output = T> + Send + 'static,
{
    let tracker = TASK_TRACKER
        .try_with(Clone::clone)
        .expect("tracked work must run inside a task scope");
    let task_guard = tracker.enter();
    let scoped = TASK_TRACKER.scope(
        tracker,
        TrackedFuture {
            future,
            _tracked: task_guard,
        },
    );
    let use_dry_run_tracing = dry_run_uses_tracing();
    match (
        PROGRESS_SCOPE.try_with(Arc::clone).ok(),
        use_dry_run_tracing,
    ) {
        (Some(progress), true) => {
            join_set.spawn(PROGRESS_SCOPE.scope(progress, DRY_RUN_TRACING.scope(true, scoped)));
        }
        (Some(progress), false) => {
            join_set.spawn(PROGRESS_SCOPE.scope(progress, scoped));
        }
        (None, true) => {
            join_set.spawn(DRY_RUN_TRACING.scope(true, scoped));
        }
        (None, false) => {
            join_set.spawn(scoped);
        }
    }
}
