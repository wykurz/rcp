//! Observes the first paced write in the single-file, single-stream crash workload. The
//! instrumented sleep is owned by the source sender. A poll that leaves the span open across a
//! simulation step identifies a pending grant. Its final drop is timed on the source's clock.

use std::os::unix::fs::MetadataExt as _;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use tokio::time::Instant;
use tracing::{Id, field, span};

use super::tla_trace::SessionTraceRecorder;

pub(super) const SPAN_NAME: &str = "bandwidth.wait";

struct Reservation {
    span: Id,
    start: Instant,
    delay: Duration,
}

pub(super) struct BandwidthWait {
    payload: std::fs::Metadata,
    reservation: OnceLock<Reservation>,
    polled: AtomicBool,
    cancelled: OnceLock<bool>,
}

impl BandwidthWait {
    pub(super) fn new(payload: &std::path::Path) -> Self {
        Self {
            payload: std::fs::metadata(payload).unwrap(),
            reservation: OnceLock::new(),
            polled: AtomicBool::new(false),
            cancelled: OnceLock::new(),
        }
    }

    pub(super) fn schedule(&self, id: &Id, span: &span::Attributes<'_>) {
        if span.metadata().name() == SPAN_NAME {
            self.reservation.get_or_init(|| {
                let mut wait_ms = WaitMillis::default();
                span.record(&mut wait_ms);
                Reservation {
                    span: id.clone(),
                    start: Instant::now(),
                    delay: Duration::from_millis(wait_ms.0.expect("bandwidth wait has a duration")),
                }
            });
        }
    }

    pub(super) fn enter(&self, id: &Id, trace: &SessionTraceRecorder) {
        if self.reservation.get().is_some_and(|wait| wait.span == *id)
            && !self.polled.swap(true, Ordering::Relaxed)
        {
            trace.record("SourceWaitBandwidth");
        }
    }

    pub(super) fn close(&self, id: &Id, trace: &SessionTraceRecorder) {
        if let Some(wait) = self.reservation.get()
            && wait.span == *id
        {
            let cancelled = wait.start.elapsed() < wait.delay;
            self.cancelled.set(cancelled).expect("wait closed once");
            if cancelled {
                trace.record("SourceCancelBandwidthWait");
            }
        }
    }

    pub(super) fn pending(&self) -> bool {
        self.polled.load(Ordering::Relaxed) && self.cancelled.get().is_none()
    }

    pub(super) fn payload_is_open(&self) -> bool {
        std::fs::read_dir("/proc/self/fd").unwrap().any(|entry| {
            std::fs::metadata(entry.unwrap().path())
                .is_ok_and(|fd| fd.dev() == self.payload.dev() && fd.ino() == self.payload.ino())
        })
    }

    pub(super) fn assert_released(&self) {
        assert!(
            self.cancelled.get() == Some(&true),
            "source did not drop its pacing sleep before the grant and runtime teardown"
        );
        assert!(
            !self.payload_is_open(),
            "source payload descriptor survived session cleanup"
        );
    }

    pub(super) fn grant_delay(&self) -> Duration {
        self.reservation
            .get()
            .expect("observed a reservation")
            .delay
    }
}

#[derive(Default)]
struct WaitMillis(Option<u64>);

impl field::Visit for WaitMillis {
    fn record_u128(&mut self, field: &field::Field, value: u128) {
        if field.name() == "wait_ms" {
            self.0 = Some(value.try_into().expect("simulated wait fits in u64"));
        }
    }

    fn record_debug(&mut self, _: &field::Field, _: &dyn std::fmt::Debug) {}
}
