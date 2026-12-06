//! A worker and its cancelling waiter compete to take one queued job. Its file-admission lease
//! stays with the closure and then its result so cleanup runs under admission.

use super::{Mutex, task};
use std::sync::Arc;

/// One blocking job whose queued resources have a defined destruction order.
///
/// Field order is load-bearing: queued user work may own fds, so it must be dropped before the
/// strong admission lease that accounts for them.
struct BlockingJob<F> {
    work: F,
    admission: Option<throttle::BlockingFdAdmissionLease>,
}

type BlockingJobOutput<R> = (R, Option<throttle::BlockingFdAdmissionLease>);

impl<F> BlockingJob<F> {
    fn run<R>(self) -> BlockingJobOutput<R>
    where
        F: FnOnce() -> R,
    {
        let Self { work, admission } = self;
        (work(), admission)
    }
}

fn take_blocking_job<F>(shared_job: &Mutex<Option<BlockingJob<F>>>) -> Option<BlockingJob<F>> {
    shared_job
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .take()
}

/// Wait for a blocking job while retaining control of work that has not started.
struct BlockingJobWaiter<F, R> {
    shared_job: Arc<Mutex<Option<BlockingJob<F>>>>,
    handle: task::JoinHandle<Option<BlockingJobOutput<R>>>,
}

impl<F, R> Drop for BlockingJobWaiter<F, R> {
    fn drop(&mut self) {
        let queued_job = take_blocking_job(&self.shared_job);
        drop(queued_job);
        self.handle.abort();
    }
}

/// Runs work whose queued captures or abandoned result must drop before the admission lease.
pub(super) async fn run<F, R>(
    work: F,
    admission: Option<throttle::BlockingFdAdmissionLease>,
) -> Result<R, task::JoinError>
where
    F: FnOnce() -> R + Send + 'static,
    R: Send + 'static,
{
    let shared_job = Arc::new(Mutex::new(Some(BlockingJob { work, admission })));
    let worker_job = Arc::clone(&shared_job);
    let handle = task::spawn_blocking(move || take_blocking_job(&worker_job).map(BlockingJob::run));
    let output = {
        let mut waiter = BlockingJobWaiter { shared_job, handle };
        (&mut waiter.handle).await?
    };
    let (result, _admission) = output.expect("blocking job disappeared while its waiter was alive");
    Ok(result)
}
