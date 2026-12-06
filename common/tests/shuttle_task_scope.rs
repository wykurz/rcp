//! Schedule cancellation of the same tracked futures used by the daemon watchdog.

use common::progress;
use shuttle::sync::atomic;
use shuttle_tokio as runtime;
use std::future::pending;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::{Arc, Mutex};

#[path = "../src/task_scope/tracked.rs"]
mod tracked;

#[derive(Default)]
struct Polls {
    parent: AtomicBool,
    sibling: AtomicBool,
    grandchild: AtomicBool,
}

struct Capture(Arc<Polls>);

impl Drop for Capture {
    fn drop(&mut self) {
        // allow the scope to resume while destruction is in progress, before the Arc is released
        shuttle::thread::yield_now();
    }
}

async fn cancel_descendants() -> (bool, Option<bool>) {
    let polls = Arc::new(Polls::default());
    tracked::scope_tasks(async {
        let mut children = runtime::task::JoinSet::new();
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
    })
    .await;

    // take the observation before any join or scheduler-visible operation can finish cleanup
    assert_eq!(
        Arc::strong_count(&polls),
        1,
        "scope returned while a descendant still owned its capture"
    );
    (
        polls.sibling.load(Relaxed),
        polls
            .parent
            .load(Relaxed)
            .then(|| polls.grandchild.load(Relaxed)),
    )
}

#[test]
fn cancelled_descendants_release_captures_before_scope_returns() {
    if let Ok(schedule) = std::env::var("RCP_SHUTTLE_SCHEDULE") {
        shuttle::replay(
            || {
                shuttle::future::block_on(cancel_descendants());
            },
            &schedule,
        );
        return;
    }

    let observations = Arc::new(Mutex::new(Vec::new()));
    let record = Arc::clone(&observations);
    shuttle::check_random_with_seed(
        move || {
            let outcome = shuttle::future::block_on(cancel_descendants());
            record.lock().unwrap().push(outcome);
        },
        1,
        128,
    );
    let outcomes = observations.lock().unwrap();
    for polled in [false, true] {
        assert!(
            outcomes.iter().any(|&(sibling, _)| sibling == polled),
            "missing sibling first-poll coverage for {polled}"
        );
    }
    for expected in [None, Some(false), Some(true)] {
        assert!(
            outcomes
                .iter()
                .any(|&(_, grandchild)| grandchild == expected),
            "missing grandchild first-poll coverage for {expected:?}"
        );
    }
}
