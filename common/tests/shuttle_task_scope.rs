//! Schedule cancellation of the same tracked futures used by the daemon watchdog.

use common::progress;
use shuttle::rand::Rng;
use shuttle::sync::atomic;
use shuttle_tokio as runtime;
use std::future::pending;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};

#[path = "support/shuttle_schedules.rs"]
mod shuttle_schedules;
#[expect(
    unreachable_pub,
    reason = "tracked.rs re-exports these items as public from common::task_scope"
)]
#[path = "../src/task_scope/tracked.rs"]
mod tracked;

#[derive(Default)]
struct Polls {
    parent: AtomicBool,
    sibling: AtomicBool,
    grandchild: AtomicBool,
}

struct Cancellation {
    previously_idle: bool,
    child_live_at_shutdown: bool,
    sibling_polled: bool,
    grandchild_polled: Option<bool>,
}

struct Capture(Arc<Polls>);

impl Drop for Capture {
    fn drop(&mut self) {
        // allow the scope to resume while destruction is in progress, before the Arc is released
        shuttle::thread::yield_now();
    }
}

async fn cancel_descendants() -> Cancellation {
    let polls = Arc::new(Polls::default());
    let previously_idle = shuttle::rand::thread_rng().gen_bool(0.5);
    let child_live_at_shutdown = tracked::scope_tasks(async {
        let mut children = runtime::task::JoinSet::new();
        if previously_idle {
            // joining the only child leaves its idle notification stored when the next wave starts
            tracked::spawn_tracked(&mut children, std::future::ready(()));
            children.join_next().await.unwrap().unwrap();
        }
        let parent = Capture(Arc::clone(&polls));
        tracked::spawn_tracked(&mut children, async move {
            parent.0.parent.store(true, Relaxed);
            let mut descendants = runtime::task::JoinSet::new();
            let grandchild = Capture(Arc::clone(&parent.0));
            tracked::spawn_tracked(&mut descendants, async move {
                grandchild.0.grandchild.store(true, Relaxed);
                pending::<()>().await;
                drop(grandchild);
            });
            pending::<()>().await;
            drop(parent);
        });
        let sibling = Capture(Arc::clone(&polls));
        tracked::spawn_tracked(&mut children, async move {
            sibling.0.sibling.store(true, Relaxed);
            pending::<()>().await;
            drop(sibling);
        });
        runtime::task::yield_now().await;
        // watchdog cancellation drops the operation's JoinSet inside the surviving scope
        drop(children);
        Arc::strong_count(&polls) > 1
    })
    .await;

    // take the observation before any join or scheduler-visible operation can finish cleanup
    let polls = Arc::into_inner(polls).unwrap_or_else(|| {
        panic!("scope returned while a descendant still owned its capture (previously_idle={previously_idle})")
    });
    Cancellation {
        previously_idle,
        child_live_at_shutdown,
        sibling_polled: polls.sibling.into_inner(),
        grandchild_polled: polls
            .parent
            .into_inner()
            .then(|| polls.grandchild.into_inner()),
    }
}

#[test]
fn cancelled_descendants_release_captures_before_scope_returns() {
    shuttle_schedules::check(cancel_descendants, |outcomes| {
        for polled in [false, true] {
            assert!(
                outcomes.iter().any(|run| run.sibling_polled == polled),
                "missing sibling first-poll coverage for {polled}"
            );
        }
        for idle in [false, true] {
            assert!(
                outcomes
                    .iter()
                    .any(|run| run.previously_idle == idle && run.child_live_at_shutdown),
                "no live child at shutdown with previously_idle={idle}"
            );
        }
        for expected in [None, Some(false), Some(true)] {
            assert!(
                outcomes.iter().any(|run| run.grandchild_polled == expected),
                "missing grandchild first-poll coverage for {expected:?}"
            );
        }
    });
}
