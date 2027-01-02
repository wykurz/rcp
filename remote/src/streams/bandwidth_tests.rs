use super::*;
use std::io::Write as _;
use std::num::NonZeroU64;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::time::Instant;

/// Records each write call's byte length while capturing all written bytes.
#[derive(Clone, Default)]
struct RecordingWriter {
    state: Arc<Mutex<(Vec<u8>, Vec<usize>)>>,
}

impl RecordingWriter {
    fn snapshot(&self) -> (Vec<u8>, Vec<usize>) {
        let guard = self.state.lock().expect("recording writer lock");
        (guard.0.clone(), guard.1.clone())
    }
}

impl AsyncWrite for RecordingWriter {
    fn poll_write(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        let mut guard = self.state.lock().expect("recording writer lock");
        guard.0.extend_from_slice(buf);
        guard.1.push(buf.len());
        Poll::Ready(Ok(buf.len()))
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

fn nz(rate: u64) -> NonZeroU64 {
    NonZeroU64::new(rate).expect("non-zero rate")
}

#[tokio::test(start_paused = true)]
async fn unthrottled_send_writes_full_buffer_without_slicing() -> anyhow::Result<()> {
    let writer = RecordingWriter::default();
    let mut stream = SendStream::new(writer.clone());
    let payload = vec![0x5au8; 256 * 1024];
    let guard = throttle::open_file_permit().await;
    let start = Instant::now();
    let sent = stream
        .send_message_with_file(
            &"hdr".to_string(),
            std::io::Cursor::new(payload.clone()),
            payload.len() as u64,
            payload.len(),
            &guard,
        )
        .await?;
    assert_eq!(sent, payload.len() as u64);
    assert_eq!(start.elapsed(), Duration::ZERO);
    let (_, write_sizes) = writer.snapshot();
    // frame write (header) + single unsliced payload write
    assert!(
        write_sizes.contains(&payload.len()),
        "expected unsliced write of {}, got {write_sizes:?}",
        payload.len()
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn throttled_raw_send_slices_writes_and_paces_accurately() -> anyhow::Result<()> {
    let rate = nz(1_000_000); // 1 MB/s -> 50_000 B pacing chunks (50 ms each)
    let limiter = Arc::new(throttle::BandwidthLimiter::new(rate));
    let expected_chunk = limiter.pacing_chunk();
    assert_eq!(expected_chunk, 50_000);
    let writer = RecordingWriter::default();
    let mut stream = SendStream::new(writer.clone()).with_bandwidth_limiter(Some(limiter));
    // 500_000 bytes in a single large read buffer -> 10 pacing chunks of 50_000 B each
    let payload: Vec<u8> = (0u32..500_000).map(|i| (i % 251) as u8).collect();
    let guard = throttle::open_file_permit().await;
    let start = Instant::now();
    let sent = stream
        .send_message_with_file(
            &"raw-file".to_string(),
            std::io::Cursor::new(payload.clone()),
            payload.len() as u64,
            16 * 1024 * 1024,
            &guard,
        )
        .await?;
    let elapsed = start.elapsed();
    assert_eq!(sent, payload.len() as u64);
    let (wire_bytes, write_sizes) = writer.snapshot();
    // every payload write must be bounded by pacing_chunk
    for &sz in &write_sizes {
        assert!(
            sz <= expected_chunk,
            "write slice {sz} exceeded pacing chunk {expected_chunk}: {write_sizes:?}"
        );
    }
    // 10 chunks of 50 ms each after the header: last chunk starts around 450 ms
    assert!(
        elapsed >= Duration::from_millis(450) && elapsed <= Duration::from_millis(550),
        "expected ~450-500 ms for 500 KB at 1 MB/s, got {elapsed:?}"
    );
    // verify the framed header and exact payload decode cleanly on the receive side
    let mut recv = RecvStream::new(std::io::Cursor::new(wire_bytes));
    let header: Option<String> = recv.recv_object().await?;
    assert_eq!(header.as_deref(), Some("raw-file"));
    let mut received = Vec::new();
    let copied = recv
        .copy_exact_to_buffered(&mut received, payload.len() as u64, 16 * 1024)
        .await?;
    assert_eq!(copied, payload.len() as u64);
    assert_eq!(received, payload);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn throttled_sparse_send_paces_only_transmitted_extents_not_holes() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let src_path = dir.path().join("sparse.bin");
    // 10 MiB logical file with only 200_000 bytes of actual data at offset 8 MiB
    let logical_size: u64 = 10 * 1024 * 1024;
    let data_offset_len: usize = 8 * 1024 * 1024;
    let data_offset: u64 = data_offset_len as u64;
    let data = vec![0xabu8; 200_000];
    {
        use std::io::Seek as _;
        let mut f = std::fs::File::create(&src_path)?;
        f.set_len(logical_size)?;
        f.seek(std::io::SeekFrom::Start(data_offset))?;
        f.write_all(&data)?;
    }
    let file = std::fs::File::open(&src_path)?;
    let rate = nz(1_000_000); // 1 MB/s (would take ~10.5s if the 10 MiB logical size were charged)
    let limiter = Arc::new(throttle::BandwidthLimiter::new(rate));
    let writer = RecordingWriter::default();
    let mut stream = SendStream::new(writer.clone()).with_bandwidth_limiter(Some(limiter));
    let guard = throttle::open_file_permit().await;
    let start = Instant::now();
    stream
        .send_message_with_sparse_file(
            &"sparse-file".to_string(),
            common::copy_data::NoCache::Read.hints().read.attach(file),
            logical_size,
            16 * 1024 * 1024,
            SparseReadPlan::Extents {
                current: data_offset..(data_offset + data.len() as u64),
            },
            SparseZeroScan::Disabled,
            &guard,
        )
        .await?;
    let elapsed = start.elapsed();
    // ~200 KB of wire data at 1 MB/s takes ~200 ms, NOT ~10.5 s for the 10 MiB logical size
    assert!(
        elapsed >= Duration::from_millis(180) && elapsed <= Duration::from_millis(350),
        "expected ~200 ms for 200 KB sparse extent at 1 MB/s, got {elapsed:?}"
    );
    // verify destination decodes the exact sparse file
    let (wire_bytes, _) = writer.snapshot();
    let mut recv = RecvStream::new(std::io::Cursor::new(wire_bytes));
    let header: Option<String> = recv.recv_object().await?;
    assert_eq!(header.as_deref(), Some("sparse-file"));
    let dst_path = dir.path().join("reconstructed.bin");
    let dst_file = std::fs::File::create(&dst_path)?;
    let dst_file = recv
        .copy_sparse_extents_to_blocking_file(dst_file, logical_size, 64 * 1024, &guard)
        .await?;
    drop(dst_file);
    let reconstructed = std::fs::read(&dst_path)?;
    assert_eq!(reconstructed.len() as u64, logical_size);
    assert!(reconstructed[..data_offset_len].iter().all(|&b| b == 0));
    assert_eq!(
        &reconstructed[data_offset_len..data_offset_len + data.len()],
        data.as_slice()
    );
    assert!(
        reconstructed[data_offset_len + data.len()..]
            .iter()
            .all(|&b| b == 0)
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn shared_limiter_caps_aggregate_throughput_across_multiple_streams() -> anyhow::Result<()> {
    let rate = nz(1_000_000); // 1 MB/s aggregate across 4 concurrent SendStreams
    let limiter = Arc::new(throttle::BandwidthLimiter::new(rate));
    let guard = Arc::new(throttle::open_file_permit().await);
    let start = Instant::now();
    let mut set = tokio::task::JoinSet::new();
    for idx in 0u8..4 {
        let limiter = Arc::clone(&limiter);
        let guard = Arc::clone(&guard);
        set.spawn(async move {
            let mut stream =
                SendStream::new(tokio::io::sink()).with_bandwidth_limiter(Some(limiter));
            let payload = vec![idx; 250_000]; // 4 × 250 KB = 1 MB total
            stream
                .send_message_with_file(
                    &format!("f{idx}"),
                    std::io::Cursor::new(payload),
                    250_000,
                    250_000,
                    &guard,
                )
                .await
        });
    }
    while let Some(res) = set.join_next().await {
        assert_eq!(res??, 250_000);
    }
    let elapsed = start.elapsed();
    // 1 MB aggregate across 4 streams at 1 MB/s -> last 50 KB chunk starts around 950 ms
    assert!(
        elapsed >= Duration::from_millis(900) && elapsed <= Duration::from_millis(1100),
        "expected ~950-1000 ms for 1 MB aggregate at 1 MB/s, got {elapsed:?}"
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn throttled_sparse_zero_scan_omits_zero_runs_and_decodes_cleanly() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let src_path = dir.path().join("zero_heavy.bin");
    // 1 MiB dense file containing two 100 KiB non-zero runs separated by zero blocks
    let mut dense = vec![0u8; 1024 * 1024];
    dense[64 * 1024..64 * 1024 + 100 * 1024].fill(0x33);
    dense[768 * 1024..768 * 1024 + 100 * 1024].fill(0x77);
    std::fs::write(&src_path, &dense)?;
    let file = std::fs::File::open(&src_path)?;
    let rate = nz(1_000_000); // 1 MB/s: 1 MiB dense would take ~1.05 s, 200 KiB takes ~200 ms
    let limiter = Arc::new(throttle::BandwidthLimiter::new(rate));
    let writer = RecordingWriter::default();
    let mut stream = SendStream::new(writer.clone()).with_bandwidth_limiter(Some(limiter));
    let guard = throttle::open_file_permit().await;
    let start = Instant::now();
    stream
        .send_message_with_sparse_file(
            &"zero-scan".to_string(),
            common::copy_data::NoCache::Read.hints().read.attach(file),
            dense.len() as u64,
            1024 * 1024,
            SparseReadPlan::Dense,
            SparseZeroScan::Blocks(common::copy_data::SparseZeroBlockSize::default()),
            &guard,
        )
        .await?;
    let elapsed = start.elapsed();
    assert!(
        elapsed >= Duration::from_millis(180) && elapsed <= Duration::from_millis(350),
        "expected ~200 ms for two 100 KiB non-zero runs at 1 MB/s, got {elapsed:?}"
    );
    let (wire_bytes, _) = writer.snapshot();
    let mut recv = RecvStream::new(std::io::Cursor::new(wire_bytes));
    let header: Option<String> = recv.recv_object().await?;
    assert_eq!(header.as_deref(), Some("zero-scan"));
    let dst_path = dir.path().join("zero_heavy_out.bin");
    let dst_file = std::fs::File::create(&dst_path)?;
    let dst_file = recv
        .copy_sparse_extents_to_blocking_file(dst_file, dense.len() as u64, 64 * 1024, &guard)
        .await?;
    drop(dst_file);
    assert_eq!(std::fs::read(&dst_path)?, dense);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn throttled_sparse_hole_only_sends_terminator_without_charging_logical_size()
-> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let src_path = dir.path().join("all_hole.bin");
    let logical_size: u64 = 10 * 1024 * 1024;
    {
        let f = std::fs::File::create(&src_path)?;
        f.set_len(logical_size)?;
    }
    let file = std::fs::File::open(&src_path)?;
    // 100 KiB/s: charging 10 MiB logical size would take ~100 s; header + 16 B terminator is < 5 ms
    let limiter = Arc::new(throttle::BandwidthLimiter::new(nz(100 * 1024)));
    let writer = RecordingWriter::default();
    let mut stream = SendStream::new(writer.clone()).with_bandwidth_limiter(Some(limiter));
    let guard = throttle::open_file_permit().await;
    let start = Instant::now();
    stream
        .send_message_with_sparse_file(
            &"hole-only".to_string(),
            common::copy_data::NoCache::Read.hints().read.attach(file),
            logical_size,
            64 * 1024,
            SparseReadPlan::HoleOnly,
            SparseZeroScan::Disabled,
            &guard,
        )
        .await?;
    let elapsed = start.elapsed();
    assert!(
        elapsed < Duration::from_millis(50),
        "all-hole sparse file should not charge logical size, elapsed={elapsed:?}"
    );
    let (wire_bytes, _) = writer.snapshot();
    let mut recv = RecvStream::new(std::io::Cursor::new(wire_bytes));
    let header: Option<String> = recv.recv_object().await?;
    assert_eq!(header.as_deref(), Some("hole-only"));
    let dst_path = dir.path().join("all_hole_out.bin");
    let dst_file = std::fs::File::create(&dst_path)?;
    let dst_file = recv
        .copy_sparse_extents_to_blocking_file(dst_file, logical_size, 64 * 1024, &guard)
        .await?;
    drop(dst_file);
    assert_eq!(std::fs::metadata(&dst_path)?.len(), logical_size);
    Ok(())
}

/// Writer that fails with `BrokenPipe` once `remaining` bytes have been accepted.
struct FailAfterWriter {
    remaining: usize,
}

impl AsyncWrite for FailAfterWriter {
    fn poll_write(
        mut self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        if self.remaining == 0 {
            return Poll::Ready(Err(std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                "injected write failure",
            )));
        }
        let n = buf.len().min(self.remaining);
        self.remaining -= n;
        Poll::Ready(Ok(n))
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

#[tokio::test(start_paused = true)]
async fn throttled_write_error_discards_payload_buffer_without_retaining() -> anyhow::Result<()> {
    let limiter = Arc::new(throttle::BandwidthLimiter::new(nz(1_000_000)));
    let guard = throttle::open_file_permit().await;
    // raw send fails mid-payload -> stream must not retain payload storage
    let mut raw_stream = SendStream::new(FailAfterWriter { remaining: 80_000 })
        .with_payload_buffer_retention_limit(512 * 1024)
        .with_bandwidth_limiter(Some(Arc::clone(&limiter)));
    let raw_err = raw_stream
        .send_message_with_file(
            &"fail-raw".to_string(),
            std::io::Cursor::new(vec![0x11u8; 256 * 1024]),
            256 * 1024,
            256 * 1024,
            &guard,
        )
        .await;
    assert!(raw_err.is_err());
    assert!(
        raw_stream.payload_buffer.is_empty(),
        "failed throttled raw send must not retain payload buffer"
    );
    // sparse send fails mid-extent -> stream must not retain payload storage
    let dir = tempfile::tempdir()?;
    let src_path = dir.path().join("fail_sparse.bin");
    std::fs::write(&src_path, vec![0x22u8; 256 * 1024])?;
    let file = std::fs::File::open(&src_path)?;
    let mut sparse_stream = SendStream::new(FailAfterWriter { remaining: 80_000 })
        .with_payload_buffer_retention_limit(512 * 1024)
        .with_bandwidth_limiter(Some(limiter));
    let sparse_err = sparse_stream
        .send_message_with_sparse_file(
            &"fail-sparse".to_string(),
            common::copy_data::NoCache::Read.hints().read.attach(file),
            256 * 1024,
            256 * 1024,
            SparseReadPlan::Dense,
            SparseZeroScan::Disabled,
            &guard,
        )
        .await;
    assert!(sparse_err.is_err());
    assert!(
        sparse_stream.payload_buffer.is_empty(),
        "failed throttled sparse send must not retain payload buffer"
    );
    Ok(())
}
