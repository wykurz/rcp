//! Session-scoped GCRA bandwidth pacer shared across concurrent streams.
//!
//! [`BandwidthLimiter`] paces writes using a virtual-schedule leaky bucket (`next_available`) with
//! exact integer nanosecond accounting and no background task. Concurrent tasks calling
//! [`BandwidthLimiter::acquire`] receive evenly spaced wakeups rather than periodic batch bursts.

use std::num::{NonZeroU64, NonZeroU128};
use std::sync::Mutex;
use std::time::Duration;
use tokio::time::Instant;
use tracing::Instrument as _;

/// Target number of pacing slices per second (~50 ms per slice).
const PACING_SLICES_PER_SEC: u64 = 20;
/// Floor on pacing slice size when the configured rate is at least this large (1 KiB).
const MIN_PACING_CHUNK: usize = 1024;
/// Ceiling on pacing slice size so multi-GiB/s rates keep lock overhead minimal (1 MiB).
const MAX_PACING_CHUNK: usize = 1024 * 1024;
/// Maximum idle credit retained across pauses so an idle link cannot build up multi-second bursts.
const MAX_BURST_DURATION: Duration = Duration::from_millis(50);
/// Cap on a single reservation's time cost (~136 years) so `Instant::checked_add` never overflows
/// into a fail-open free reservation.
const MAX_RESERVATION_DURATION: Duration = Duration::from_secs(u32::MAX as u64);

/// Computes the exact time cost of transmitting `bytes` at `bytes_per_sec`, rounding up to the
/// nearest nanosecond so tiny writes at high rates never truncate to zero.
fn duration_for_bytes(bytes: u64, bytes_per_sec: NonZeroU64) -> Duration {
    let rate = NonZeroU128::from(bytes_per_sec);
    let nanos = (u128::from(bytes) * 1_000_000_000).div_ceil(rate.get());
    let secs = u64::try_from(nanos / 1_000_000_000).unwrap_or(u64::MAX);
    let subsec_nanos = (nanos % 1_000_000_000) as u32;
    Duration::new(secs, subsec_nanos)
}

/// Computes the slice size used to break large writes into smooth pacing intervals.
fn compute_pacing_chunk(bytes_per_sec: NonZeroU64) -> usize {
    let rate = bytes_per_sec.get();
    if rate < MIN_PACING_CHUNK as u64 {
        usize::try_from(rate).unwrap_or(MIN_PACING_CHUNK)
    } else {
        let target = rate / PACING_SLICES_PER_SEC;
        usize::try_from(target.clamp(MIN_PACING_CHUNK as u64, MAX_PACING_CHUNK as u64))
            .unwrap_or(MAX_PACING_CHUNK)
    }
}

/// Shared, session-scoped aggregate throughput limiter using a GCRA virtual schedule.
///
/// Intended to be wrapped in an [`std::sync::Arc`] and shared across every pooled data stream of
/// a single remote transfer session. Carries no global state and spawns no background task.
#[derive(Debug)]
pub struct BandwidthLimiter {
    bytes_per_sec: NonZeroU64,
    pacing_chunk: usize,
    created_at: Instant,
    next_available: Mutex<Instant>,
}

impl BandwidthLimiter {
    /// Create a new limiter targeting at most `bytes_per_sec` aggregate bytes per second.
    #[must_use]
    pub fn new(bytes_per_sec: NonZeroU64) -> Self {
        let now = Instant::now();
        Self {
            bytes_per_sec,
            pacing_chunk: compute_pacing_chunk(bytes_per_sec),
            created_at: now,
            next_available: Mutex::new(now),
        }
    }

    /// Target rate in bytes per second.
    #[must_use]
    pub fn bytes_per_sec(&self) -> NonZeroU64 {
        self.bytes_per_sec
    }

    /// Recommended maximum byte slice size per [`Self::acquire`] call to keep wire bursts smooth.
    #[must_use]
    pub fn pacing_chunk(&self) -> usize {
        self.pacing_chunk
    }

    /// Reserve bandwidth for `bytes` and wait until its scheduled transmission time.
    ///
    /// Returns immediately when `bytes == 0`. Cancellation-safe: dropping the returned future
    /// simply cancels the timer wait without leaking permits or blocking other tasks.
    pub async fn acquire(&self, bytes: u64) {
        if bytes == 0 {
            return;
        }
        let cost = duration_for_bytes(bytes, self.bytes_per_sec).min(MAX_RESERVATION_DURATION);
        let wait_until = {
            let mut next = self
                .next_available
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let now = Instant::now();
            // bound retained idle credit to MAX_BURST_DURATION without moving before created_at
            let earliest = now
                .checked_sub(MAX_BURST_DURATION)
                .unwrap_or(self.created_at)
                .max(self.created_at);
            let start = (*next).max(earliest);
            *next = start
                .checked_add(cost)
                .or_else(|| now.checked_add(MAX_RESERVATION_DURATION))
                .unwrap_or(start);
            (start > now).then_some(start)
        };
        if let Some(deadline) = wait_until {
            let span = tracing::trace_span!(
                "bandwidth.wait",
                bytes,
                wait_ms = deadline
                    .saturating_duration_since(Instant::now())
                    .as_millis(),
            );
            tokio::time::sleep_until(deadline).instrument(span).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    fn nz(value: u64) -> NonZeroU64 {
        NonZeroU64::new(value).expect("non-zero rate")
    }

    #[test]
    fn pacing_chunk_scales_within_bounds() {
        assert_eq!(compute_pacing_chunk(nz(1)), 1);
        assert_eq!(compute_pacing_chunk(nz(500)), 500);
        assert_eq!(compute_pacing_chunk(nz(1024)), 1024);
        assert_eq!(compute_pacing_chunk(nz(10 * 1024)), 1024);
        assert_eq!(compute_pacing_chunk(nz(100 * 1024)), 5120);
        assert_eq!(compute_pacing_chunk(nz(1024 * 1024)), 52_428);
        assert_eq!(
            compute_pacing_chunk(nz(100 * 1024 * 1024)),
            MAX_PACING_CHUNK
        );
        assert_eq!(compute_pacing_chunk(nz(10_000_000_000)), MAX_PACING_CHUNK);
    }

    #[test]
    fn duration_for_bytes_rounds_up_and_handles_large_rates() {
        assert_eq!(duration_for_bytes(1000, nz(1000)), Duration::from_secs(1));
        assert_eq!(
            duration_for_bytes(500, nz(1000)),
            Duration::from_millis(500)
        );
        // tiny write at 10 GB/s still costs at least 1 ns instead of truncating to 0
        assert_eq!(
            duration_for_bytes(1, nz(10_000_000_000)),
            Duration::from_nanos(1)
        );
        // 1 GiB at 1 GiB/s is exactly 1 second
        assert_eq!(
            duration_for_bytes(1 << 30, nz(1 << 30)),
            Duration::from_secs(1)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn single_stream_paces_at_target_rate() {
        let rate = nz(1_000_000); // 1 MB/s
        let limiter = BandwidthLimiter::new(rate);
        let chunk = limiter.pacing_chunk() as u64; // 50_000 bytes = 50 ms each
        assert_eq!(chunk, 50_000);
        let start = Instant::now();
        // send 21 chunks: chunk 0 starts at t=0, chunk 20 starts at t=1000ms
        for _ in 0..21 {
            limiter.acquire(chunk).await;
        }
        assert_eq!(start.elapsed(), Duration::from_secs(1));
    }

    #[tokio::test(start_paused = true)]
    async fn concurrent_streams_interleave_evenly_within_aggregate_cap() {
        let rate = nz(1_000_000); // 1 MB/s aggregate across 4 concurrent streams
        let limiter = Arc::new(BandwidthLimiter::new(rate));
        let start = Instant::now();
        let mut set = tokio::task::JoinSet::new();
        for _ in 0..4 {
            let limiter = Arc::clone(&limiter);
            set.spawn(async move {
                // 5 × 100 KB = 500 KB per stream, 2 MB total across 4 streams
                for _ in 0..5 {
                    limiter.acquire(100_000).await;
                }
            });
        }
        while let Some(res) = set.join_next().await {
            res.expect("task succeeded");
        }
        // 20 × 100 KB = 2 MB total; last chunk begins at 19 × 100 ms = 1.9 s
        assert_eq!(start.elapsed(), Duration::from_millis(1900));
    }

    #[tokio::test(start_paused = true)]
    async fn idle_gap_does_not_accumulate_unbounded_burst() {
        let rate = nz(1_000_000); // 1 MB/s
        let limiter = BandwidthLimiter::new(rate);
        // simulate a 10-second idle pause before sending
        tokio::time::sleep(Duration::from_secs(10)).await;
        let resume = Instant::now();
        // send 5 × 50 KB chunks (250 KB total); at most MAX_BURST_DURATION (50 ms) of idle credit
        // may be used, so chunks start at t-50ms, t, t+50ms, t+100ms, t+150ms
        for _ in 0..5 {
            limiter.acquire(50_000).await;
        }
        assert_eq!(resume.elapsed(), Duration::from_millis(150));
    }

    #[tokio::test(start_paused = true)]
    async fn zero_byte_acquire_is_immediate_and_advances_no_time() {
        let limiter = BandwidthLimiter::new(nz(10));
        let start = Instant::now();
        limiter.acquire(0).await;
        limiter.acquire(0).await;
        assert_eq!(start.elapsed(), Duration::ZERO);
    }

    #[tokio::test(start_paused = true)]
    async fn cancelled_waiter_does_not_block_subsequent_acquires() {
        let limiter = BandwidthLimiter::new(nz(1_000_000)); // 1 MB/s
        let start = Instant::now();
        // chunk 0 starts at t=0, pushes schedule to t=100ms
        limiter.acquire(100_000).await;
        // chunk 1 schedules at t=100ms (pushing schedule to t=200ms) and is cancelled at t=10ms
        let cancelled =
            tokio::time::timeout(Duration::from_millis(10), limiter.acquire(100_000)).await;
        assert!(cancelled.is_err());
        // chunk 2 proceeds cleanly at t=200ms without deadlock or permit leak
        limiter.acquire(100_000).await;
        assert_eq!(start.elapsed(), Duration::from_millis(200));
    }

    #[tokio::test(start_paused = true)]
    async fn extreme_rates_and_oversized_acquire_fail_closed() {
        let max_limiter = BandwidthLimiter::new(NonZeroU64::MAX);
        assert_eq!(max_limiter.pacing_chunk(), MAX_PACING_CHUNK);
        assert_eq!(
            duration_for_bytes(1, NonZeroU64::MAX),
            Duration::from_nanos(1)
        );
        let start = Instant::now();
        max_limiter.acquire(1).await;
        assert_eq!(start.elapsed(), Duration::ZERO);

        let slow_limiter = BandwidthLimiter::new(nz(1));
        assert_eq!(slow_limiter.pacing_chunk(), 1);
        // an oversized reservation must cap its cost rather than failing open to zero
        slow_limiter.acquire(u64::MAX).await;
        let followup = tokio::time::timeout(Duration::from_secs(10), slow_limiter.acquire(1)).await;
        assert!(
            followup.is_err(),
            "oversized acquire must advance schedule fail-closed rather than leaving next free"
        );
    }
}
