//! Exercise the blocking worker's submission and cancellation with one real file-admission slot.

use shuttle::sync::Mutex;
use shuttle_tokio::task;
use std::os::fd::OwnedFd;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::task::{Context, Wake, Waker};

#[path = "../src/safedir/blocking_job.rs"]
mod blocking_job;
#[path = "support/shuttle_schedules.rs"]
mod shuttle_schedules;

#[derive(Default)]
struct Worker {
    started: AtomicBool,
    finished_io: AtomicBool,
    output_ready: AtomicBool,
}

impl Wake for Worker {
    fn wake(self: Arc<Self>) {
        self.output_ready.store(true, Relaxed);
    }
}

struct Cancellation {
    cancelled_queued: bool,
    running_after_cancel: bool,
    output_before_cancel: bool,
}

struct JobFile {
    _writer: OwnedFd,
}

impl Drop for JobFile {
    fn drop(&mut self) {
        // give the waiting job a turn while the writer is still open
        shuttle::thread::yield_now();
    }
}

async fn cancel_file_job() -> Cancellation {
    let first = throttle::open_file_permit().await;
    let (reader, writer) = nix::unistd::pipe2(nix::fcntl::OFlag::O_NONBLOCK).unwrap();
    let reader = Arc::new(reader);
    let second_reader = Arc::clone(&reader);
    let (parked, waiting) = shuttle_tokio::sync::oneshot::channel();
    let second = task::spawn(async move {
        let mut slot = std::pin::pin!(throttle::open_file_permit());
        assert!(futures::poll!(&mut slot).is_pending());
        parked.send(()).unwrap();
        let _slot = slot.await;
        // EOF proves the original writer closed, including an abandoned worker output
        assert_eq!(
            nix::unistd::read(&*second_reader, &mut [0u8]),
            Ok(0),
            "second job admitted while the first job still owned its file"
        );
    });
    waiting.await.unwrap();
    let worker = Arc::new(Worker::default());
    let in_worker = Arc::clone(&worker);
    let file = JobFile { _writer: writer };
    let (finish_io, io) = shuttle::sync::mpsc::channel();
    let mut waiter = Box::pin(blocking_job::run(
        move || {
            in_worker.started.store(true, Relaxed);
            io.recv().unwrap();
            in_worker.finished_io.store(true, Relaxed);
            file
        },
        Some(first.admission().blocking_lease()),
    ));
    // only the worker's join handle can wake this caller once the result is available
    let waker = Waker::from(Arc::clone(&worker));
    assert!(
        waiter
            .as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );
    drop(first);
    let io_completion = task::spawn(async move {
        // cancellation may already have destroyed the queued closure and its receiver
        let _ = finish_io.send(());
    });
    task::yield_now().await;
    let output_before_cancel = worker.output_ready.load(Relaxed);
    drop(waiter);
    let running_after_cancel = worker.started.load(Relaxed) && !worker.finished_io.load(Relaxed);
    let closed_at_cancel = nix::unistd::read(&*reader, &mut [0u8]) == Ok(0);
    io_completion.await.unwrap();
    second.await.unwrap();
    let cancelled_queued = !worker.started.load(Relaxed);
    if cancelled_queued {
        assert!(
            closed_at_cancel,
            "queued cancellation returned before its file closed"
        );
    }
    Cancellation {
        cancelled_queued,
        running_after_cancel,
        output_before_cancel,
    }
}

#[test]
fn waiting_file_job_gets_the_slot_after_the_cancelled_job_closes_its_file() {
    throttle::set_admission_limits(std::num::NonZeroUsize::new(1));
    shuttle_schedules::check(cancel_file_job, |outcomes| {
        assert!(
            outcomes.iter().any(|outcome| outcome.cancelled_queued),
            "never cancelled a queued job"
        );
        assert!(
            outcomes.iter().any(|outcome| outcome.running_after_cancel),
            "no worker remained active after cancellation"
        );
        assert!(
            outcomes.iter().any(|outcome| outcome.output_before_cancel),
            "never abandoned a produced result"
        );
    });
}
