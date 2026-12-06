//! Fixed-seed Shuttle runs and single-schedule replay for the cancellation workloads.

use std::sync::{Arc, Mutex};

pub(super) fn check<F: Future + 'static>(workload: fn() -> F, coverage: impl FnOnce(&[F::Output]))
where
    F::Output: Send + 'static,
{
    let run = move || shuttle::future::block_on(workload());
    if let Ok(schedule) = std::env::var("RCP_SHUTTLE_SCHEDULE") {
        shuttle::replay(
            move || {
                run();
            },
            &schedule,
        );
        return;
    }
    let outcomes = Arc::new(Mutex::new(Vec::new()));
    let record = Arc::clone(&outcomes);
    shuttle::check_random_with_seed(
        move || {
            let outcome = run();
            record.lock().unwrap().push(outcome);
        },
        1,
        128,
    );
    coverage(&outcomes.lock().unwrap());
}
