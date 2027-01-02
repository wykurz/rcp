use super::copy_buffer_tests::{Reader, append_frame, recv_stream};
use super::*;
use std::io::Write as _;
use std::os::unix::fs::{FileExt as _, MetadataExt as _};

fn make_rw_file(dir: &std::path::Path, name: &str) -> std::fs::File {
    std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(true)
        .open(dir.join(name))
        .expect("open temp file")
}

fn append_extent_header(wire: &mut Vec<u8>, offset: u64, len: u64) {
    wire.extend_from_slice(&offset.to_le_bytes());
    wire.extend_from_slice(&len.to_le_bytes());
}

#[tokio::test]
async fn round_trip_sparse_all_hole_and_multi_extent_preserves_holes_and_framing()
-> anyhow::Result<()> {
    let tmp = tempfile::tempdir()?;
    let admission = throttle::open_file_permit().await;
    // file 1: 4 MiB all-hole file
    let hole_size: u64 = 4 * 1024 * 1024;
    let src_hole = make_rw_file(tmp.path(), "src_hole");
    src_hole.set_len(hole_size)?;
    src_hole.sync_all()?;
    // file 2: 8 MiB sparse file with leading hole, multi-chunk interior extent, trailing hole
    let mixed_size: u64 = 8 * 1024 * 1024;
    let src_mixed = make_rw_file(tmp.path(), "src_mixed");
    src_mixed.set_len(mixed_size)?;
    let mid_data: Vec<u8> = (0u32..(20 * 1024))
        .map(|i| u8::try_from((i % 251) + 1).unwrap())
        .collect();
    src_mixed.write_all_at(&mid_data, 2 * 1024 * 1024)?;
    src_mixed.write_all_at(b"SECOND-EXTENT", 6 * 1024 * 1024)?;
    src_mixed.sync_all()?;
    let mut wire = Vec::new();
    {
        let mut send = SendStream::new(&mut wire).with_payload_buffer_retention_limit(64 * 1024);
        // send all-hole file: must allocate zero payload buffer
        send.send_message_with_sparse_file(
            &(1u32, hole_size),
            common::copy_data::NoCache::Read
                .hints()
                .read
                .attach(src_hole),
            hole_size,
            8 * 1024,
            SparseReadPlan::HoleOnly,
            SparseZeroScan::Disabled,
            &admission,
        )
        .await?;
        assert!(
            send.payload_buffer.is_empty(),
            "all-hole send must not allocate payload buffer"
        );
        // send multi-extent file with 8 KiB chunk size so the 20 KiB extent spans multiple chunks
        let initial = match common::copy_data::probe_initial_sparse_extent(&src_mixed, mixed_size)?
        {
            common::copy_data::InitialSparseProbe::Sparse(Some(range)) => range,
            other => panic!("expected sparse initial extent, got {other:?}"),
        };
        send.send_message_with_sparse_file(
            &(2u32, mixed_size),
            common::copy_data::NoCache::Read
                .hints()
                .read
                .attach(src_mixed),
            mixed_size,
            8 * 1024,
            SparseReadPlan::Extents { current: initial },
            SparseZeroScan::Disabled,
            &admission,
        )
        .await?;
        assert!(!send.payload_buffer.is_empty());
        assert!(send.payload_buffer.capacity() <= 64 * 1024);
        // follow with a normal sentinel header to verify framing boundary
        send.send_batch_message(&99u32).await?;
    }
    // total wire bytes must be dramatically smaller than logical 12 MiB
    assert!(
        wire.len() < 128 * 1024,
        "sparse wire representation should skip holes, got {} bytes",
        wire.len()
    );
    // receive through chunked reads (7-byte short reads exercise read_exact_bytes across boundaries)
    for max_read in [7usize, 4096, usize::MAX] {
        let mut recv = RecvStream::new(Reader::new(wire.clone(), max_read))
            .with_copy_buffer_retention_limit(64 * 1024);
        let (id1, size1) = recv.recv_object::<(u32, u64)>().await?.unwrap();
        assert_eq!((id1, size1), (1, hole_size));
        let dst_hole = make_rw_file(tmp.path(), &format!("dst_hole_{max_read}"));
        let dst_hole = recv
            .copy_sparse_extents_to_blocking_file(dst_hole, size1, 8 * 1024, &admission)
            .await?;
        assert!(
            recv.copy_buffer.is_empty(),
            "all-hole receive must not allocate scratch buffer"
        );
        assert_eq!(dst_hole.metadata()?.len(), hole_size);
        assert!(
            dst_hole.metadata()?.blocks() * 512 < hole_size,
            "received all-hole file must stay sparse"
        );
        let (id2, size2) = recv.recv_object::<(u32, u64)>().await?.unwrap();
        assert_eq!((id2, size2), (2, mixed_size));
        let dst_mixed = make_rw_file(tmp.path(), &format!("dst_mixed_{max_read}"));
        let dst_mixed = recv
            .copy_sparse_extents_to_blocking_file(dst_mixed, size2, 8 * 1024, &admission)
            .await?;
        assert_eq!(dst_mixed.metadata()?.len(), mixed_size);
        assert!(
            dst_mixed.metadata()?.blocks() * 512 < mixed_size / 2,
            "received multi-extent file must preserve holes"
        );
        assert_eq!(
            std::fs::read(tmp.path().join(format!("dst_mixed_{max_read}")))?,
            std::fs::read(tmp.path().join("src_mixed"))?
        );
        assert_eq!(recv.recv_object::<u32>().await?, Some(99));
        assert!(recv.recv_object::<u32>().await?.is_none());
    }
    Ok(())
}

#[tokio::test]
async fn zero_block_scan_makes_dense_zero_file_sparse_over_the_wire() -> anyhow::Result<()> {
    let tmp = tempfile::tempdir()?;
    let admission = throttle::open_file_permit().await;
    let logical: usize = 8 * 1024 * 1024;
    let mut data = vec![0u8; logical];
    data[..32].copy_from_slice(&[0xAB; 32]);
    data[4 * 1024 * 1024..4 * 1024 * 1024 + 16].copy_from_slice(&[0xCD; 16]);
    let mut src = make_rw_file(tmp.path(), "src_dense_zeros");
    src.write_all(&data)?;
    src.sync_all()?;
    for plan in [
        SparseReadPlan::Extents {
            current: 0..logical as u64,
        },
        SparseReadPlan::Dense,
    ] {
        let src_handle = std::fs::File::open(tmp.path().join("src_dense_zeros"))?;
        let mut wire = Vec::new();
        {
            let mut send = SendStream::new(&mut wire);
            send.send_message_with_sparse_file(
                &(logical as u64),
                common::copy_data::NoCache::Read
                    .hints()
                    .read
                    .attach(src_handle),
                logical as u64,
                64 * 1024,
                plan,
                SparseZeroScan::Blocks(common::copy_data::SparseZeroBlockSize::default()),
                &admission,
            )
            .await?;
        }
        assert!(
            wire.len() < 32 * 1024,
            "zero-block scanning should omit zero runs on wire, got {} bytes",
            wire.len()
        );
        let mut recv = recv_stream(wire.as_slice());
        let declared = recv.recv_object::<u64>().await?.unwrap();
        let dst = make_rw_file(tmp.path(), "dst_scanned");
        let dst = recv
            .copy_sparse_extents_to_blocking_file(dst, declared, 64 * 1024, &admission)
            .await?;
        assert_eq!(dst.metadata()?.len(), logical as u64);
        assert!(
            dst.metadata()?.blocks() * 512 < 6 * 1024 * 1024,
            "destination must become sparse when source zeros are scanned"
        );
        assert_eq!(std::fs::read(tmp.path().join("dst_scanned"))?, data);
    }
    Ok(())
}

#[tokio::test]
async fn zero_block_scan_granularity_controls_wire_extent_fragmentation() -> anyhow::Result<()> {
    let tmp = tempfile::tempdir()?;
    let admission = throttle::open_file_permit().await;
    // 80 KiB file: [0..4K) data, [4K..8K) zero gap, [8K..12K) data, [12K..76K) 64 KiB zeros,
    // [76K..80K) data. Sent with one 128 KiB I/O chunk so only zero-scan granularity varies.
    let logical: usize = 80 * 1024;
    let mut data = vec![0u8; logical];
    data[..4096].fill(0x11);
    data[8 * 1024..12 * 1024].fill(0x22);
    data[76 * 1024..80 * 1024].fill(0x33);
    let mut src = make_rw_file(tmp.path(), "src_interspersed");
    src.write_all(&data)?;
    src.sync_all()?;
    let parse_extents = |wire: &[u8]| -> anyhow::Result<Vec<(u64, u64)>> {
        // skip the 4-byte length-delimited header frame carrying `logical`
        let frame_len = u32::from_be_bytes(wire[..4].try_into().unwrap()) as usize;
        let mut rest = &wire[4 + frame_len..];
        let mut extents = Vec::new();
        loop {
            let offset = u64::from_le_bytes(rest[..8].try_into().unwrap());
            let len = u64::from_le_bytes(rest[8..16].try_into().unwrap());
            rest = &rest[16..];
            if offset == 0 && len == 0 {
                assert!(rest.is_empty(), "terminator must end wire payload");
                break;
            }
            extents.push((offset, len));
            rest = &rest[usize::try_from(len)?..];
        }
        Ok(extents)
    };
    for (block_size, expected_extents) in [
        (
            4096usize,
            vec![(0, 4096), (8 * 1024, 4096), (76 * 1024, 4096)],
        ),
        (16 * 1024, vec![(0, 16 * 1024), (64 * 1024, 16 * 1024)]),
        (64 * 1024, vec![(0, 80 * 1024)]),
    ] {
        let src_handle = std::fs::File::open(tmp.path().join("src_interspersed"))?;
        let mut wire = Vec::new();
        {
            let mut send = SendStream::new(&mut wire);
            send.send_message_with_sparse_file(
                &(logical as u64),
                common::copy_data::NoCache::Read
                    .hints()
                    .read
                    .attach(src_handle),
                logical as u64,
                128 * 1024,
                SparseReadPlan::Dense,
                SparseZeroScan::Blocks(
                    common::copy_data::SparseZeroBlockSize::new(block_size).unwrap(),
                ),
                &admission,
            )
            .await?;
        }
        assert_eq!(
            parse_extents(&wire)?,
            expected_extents,
            "block_size={block_size}"
        );
        let mut recv = recv_stream(wire.as_slice());
        let declared = recv.recv_object::<u64>().await?.unwrap();
        let dst_name = format!("dst_{block_size}");
        let dst = make_rw_file(tmp.path(), &dst_name);
        let dst = recv
            .copy_sparse_extents_to_blocking_file(dst, declared, 64 * 1024, &admission)
            .await?;
        assert_eq!(dst.metadata()?.len(), logical as u64);
        assert_eq!(std::fs::read(tmp.path().join(&dst_name))?, data);
    }
    Ok(())
}

#[tokio::test]
async fn sparse_buffer_retention_respects_configured_limits() -> anyhow::Result<()> {
    let tmp = tempfile::tempdir()?;
    let admission = throttle::open_file_permit().await;
    let limit = 16 * 1024;
    let logical: u64 = 128 * 1024;
    let src = make_rw_file(tmp.path(), "src");
    src.set_len(logical)?;
    src.write_all_at(&vec![0x5A; 32 * 1024], 0)?;
    src.sync_all()?;
    let mut wire = Vec::new();
    {
        let mut send = SendStream::new(&mut wire).with_payload_buffer_retention_limit(limit);
        send.send_message_with_sparse_file(
            &logical,
            common::copy_data::NoCache::Read.hints().read.attach(src),
            logical,
            32 * 1024,
            SparseReadPlan::Extents {
                current: 0..(32 * 1024),
            },
            SparseZeroScan::Disabled,
            &admission,
        )
        .await?;
        // 32 KiB extent exceeded the 16 KiB retention limit, so sender must not keep it
        assert!(send.payload_buffer.is_empty());
    }
    let mut recv = RecvStream::new(wire.as_slice()).with_copy_buffer_retention_limit(limit);
    let size = recv.recv_object::<u64>().await?.unwrap();
    let dst = make_rw_file(tmp.path(), "dst");
    let _ = recv
        .copy_sparse_extents_to_blocking_file(dst, size, 32 * 1024, &admission)
        .await?;
    // 32 KiB write chunk exceeded the 16 KiB retention limit, so receiver must not keep it
    assert!(recv.copy_buffer.is_empty());
    Ok(())
}

#[tokio::test]
async fn drain_sparse_extents_leaves_clean_frame_boundary() -> anyhow::Result<()> {
    let mut wire = Vec::new();
    // file 1: sparse with two extents and trailing hole
    append_frame(&mut wire, 100_000u64)?;
    append_extent_header(&mut wire, 4096, 5);
    wire.extend_from_slice(b"hello");
    append_extent_header(&mut wire, 50_000, 6);
    wire.extend_from_slice(b"world!");
    append_extent_header(&mut wire, 0, 0);
    // file 2: all-hole
    append_frame(&mut wire, 1_000_000u64)?;
    append_extent_header(&mut wire, 0, 0);
    // sentinel following both drained sparse files
    append_frame(&mut wire, 777u64)?;
    let mut recv = recv_stream(Reader::new(wire, 11));
    let size1 = recv.recv_object::<u64>().await?.unwrap();
    recv.drain_sparse_extents(size1).await?;
    let size2 = recv.recv_object::<u64>().await?.unwrap();
    recv.drain_sparse_extents(size2).await?;
    assert_eq!(recv.recv_object::<u64>().await?, Some(777));
    Ok(())
}

#[tokio::test]
async fn sender_detects_concurrent_truncation_in_all_hole_and_trailing_hole_files()
-> anyhow::Result<()> {
    let tmp = tempfile::tempdir()?;
    let admission = throttle::open_file_permit().await;
    // case 1: all-hole file shrunk below declared size
    let src_hole = make_rw_file(tmp.path(), "hole_truncated");
    src_hole.set_len(4096)?;
    let mut wire = Vec::new();
    let mut send = SendStream::new(&mut wire);
    let err = send
        .send_message_with_sparse_file(
            &8192u64,
            common::copy_data::NoCache::Read
                .hints()
                .read
                .attach(src_hole),
            8192,
            4096,
            SparseReadPlan::HoleOnly,
            SparseZeroScan::Disabled,
            &admission,
        )
        .await
        .unwrap_err();
    assert!(
        format!("{err:#}").contains("truncated"),
        "expected truncation error, got: {err:#}"
    );
    // case 2: data extent + trailing hole shrunk below declared size
    let src_trailing = make_rw_file(tmp.path(), "trailing_truncated");
    src_trailing.set_len(64 * 1024)?;
    src_trailing.write_all_at(b"data", 0)?;
    src_trailing.sync_all()?;
    let initial = match common::copy_data::probe_initial_sparse_extent(&src_trailing, 64 * 1024)? {
        common::copy_data::InitialSparseProbe::Sparse(Some(range)) => range,
        other => panic!("expected sparse initial extent, got {other:?}"),
    };
    // shrink trailing hole after probing but before sending
    src_trailing.set_len(initial.end)?;
    let mut wire2 = Vec::new();
    let mut send2 = SendStream::new(&mut wire2);
    let err2 = send2
        .send_message_with_sparse_file(
            &(64 * 1024u64),
            common::copy_data::NoCache::Read
                .hints()
                .read
                .attach(src_trailing),
            64 * 1024,
            4096,
            SparseReadPlan::Extents { current: initial },
            SparseZeroScan::Disabled,
            &admission,
        )
        .await
        .unwrap_err();
    assert!(
        format!("{err2:#}").contains("truncated"),
        "expected truncation error, got: {err2:#}"
    );
    Ok(())
}

#[tokio::test]
async fn receiver_and_drain_reject_malformed_or_truncated_sparse_extents() -> anyhow::Result<()> {
    let tmp = tempfile::tempdir()?;
    let admission = throttle::open_file_permit().await;
    let logical: u64 = 8192;
    let bad_streams: Vec<(&str, Vec<u8>)> = vec![
        ("zero len at nonzero offset", {
            let mut w = Vec::new();
            append_extent_header(&mut w, 4096, 0);
            w
        }),
        ("overlapping extent", {
            let mut w = Vec::new();
            append_extent_header(&mut w, 4096, 4);
            w.extend_from_slice(b"abcd");
            append_extent_header(&mut w, 4098, 4);
            w.extend_from_slice(b"efgh");
            append_extent_header(&mut w, 0, 0);
            w
        }),
        ("out-of-order extent", {
            let mut w = Vec::new();
            append_extent_header(&mut w, 4096, 4);
            w.extend_from_slice(b"abcd");
            append_extent_header(&mut w, 0, 4);
            w.extend_from_slice(b"efgh");
            append_extent_header(&mut w, 0, 0);
            w
        }),
        ("offset plus len overflow", {
            let mut w = Vec::new();
            append_extent_header(&mut w, u64::MAX, 1);
            w
        }),
        ("extent past logical size", {
            let mut w = Vec::new();
            append_extent_header(&mut w, 4096, 4097);
            w.resize(w.len() + 4097, 1);
            w
        }),
        ("missing terminator EOF", {
            let mut w = Vec::new();
            append_extent_header(&mut w, 0, 4);
            w.extend_from_slice(b"abcd");
            w
        }),
        ("truncated extent payload", {
            let mut w = Vec::new();
            append_extent_header(&mut w, 0, 8);
            w.extend_from_slice(b"abcd");
            w
        }),
    ];
    for (label, wire) in bad_streams {
        let mut recv_copy = recv_stream(wire.as_slice());
        let dst = make_rw_file(tmp.path(), "dst_bad");
        let err = recv_copy
            .copy_sparse_extents_to_blocking_file(dst, logical, 4096, &admission)
            .await
            .expect_err(label);
        assert!(
            !err.is::<PayloadConsumedOnWriteError>(),
            "{label}: malformed/truncated stream must not be marked DataConsumed"
        );
        let mut recv_drain = recv_stream(wire.as_slice());
        recv_drain
            .drain_sparse_extents(logical)
            .await
            .expect_err(label);
    }
    Ok(())
}

#[tokio::test]
async fn post_terminator_ftruncate_failure_preserves_stream_boundary_while_mid_write_corrupts()
-> anyhow::Result<()> {
    let tmp = tempfile::tempdir()?;
    let admission = throttle::open_file_permit().await;
    let ro_path = tmp.path().join("readonly_target");
    std::fs::write(&ro_path, b"")?;
    // case 1: all-hole file fails on post-terminator ftruncate -> PayloadConsumedOnWriteError
    let mut wire = Vec::new();
    append_extent_header(&mut wire, 0, 0);
    append_frame(&mut wire, 12345u64)?;
    let mut recv = recv_stream(wire.as_slice());
    let ro_file = std::fs::File::open(&ro_path)?;
    let err = recv
        .copy_sparse_extents_to_blocking_file(ro_file, 4096, 4096, &admission)
        .await
        .unwrap_err();
    assert!(
        err.is::<PayloadConsumedOnWriteError>(),
        "post-terminator ftruncate error must mark PayloadConsumedOnWriteError: {err:#}"
    );
    // next header must still decode cleanly
    assert_eq!(recv.recv_object::<u64>().await?, Some(12345));
    // case 2: extent write fails BEFORE (0, 0) terminator -> NOT PayloadConsumedOnWriteError
    let mut wire2 = Vec::new();
    append_extent_header(&mut wire2, 0, 4);
    wire2.extend_from_slice(b"data");
    append_extent_header(&mut wire2, 0, 0);
    let mut recv2 = recv_stream(wire2.as_slice());
    let ro_file2 = std::fs::File::open(&ro_path)?;
    let err2 = recv2
        .copy_sparse_extents_to_blocking_file(ro_file2, 4096, 4096, &admission)
        .await
        .unwrap_err();
    assert!(
        !err2.is::<PayloadConsumedOnWriteError>(),
        "mid-extent write failure before terminator must be Corrupted, not DataConsumed: {err2:#}"
    );
    // case 3: even a final extent reaching offset+len == logical_size fails BEFORE (0, 0) is read
    let mut wire3 = Vec::new();
    append_extent_header(&mut wire3, 4092, 4);
    wire3.extend_from_slice(b"tail");
    append_extent_header(&mut wire3, 0, 0);
    let mut recv3 = recv_stream(wire3.as_slice());
    let ro_file3 = std::fs::File::open(&ro_path)?;
    let err3 = recv3
        .copy_sparse_extents_to_blocking_file(ro_file3, 4096, 4096, &admission)
        .await
        .unwrap_err();
    assert!(
        !err3.is::<PayloadConsumedOnWriteError>(),
        "final-extent write failure before terminator must still be Corrupted: {err3:#}"
    );
    Ok(())
}

#[tokio::test]
async fn retained_buffer_larger_than_configured_still_bounds_sparse_chunks() -> anyhow::Result<()> {
    let tmp = tempfile::tempdir()?;
    let admission = throttle::open_file_permit().await;
    // prime SendStream with a 64 KiB retained buffer
    let mut wire = Vec::new();
    let mut send = SendStream::new(&mut wire).with_payload_buffer_retention_limit(64 * 1024);
    let primer = make_rw_file(tmp.path(), "primer");
    primer.write_all_at(&vec![0x11; 64 * 1024], 0)?;
    send.send_message_with_file(&0u32, primer, 64 * 1024, 64 * 1024, &admission)
        .await?;
    assert_eq!(send.payload_buffer.len(), 64 * 1024);
    send.framed.get_mut().clear();
    // now send a 20 KiB extent with configured = 8 KiB: emitted extent records must be <= 8 KiB
    let sparse_src = make_rw_file(tmp.path(), "sparse_chunked");
    sparse_src.write_all_at(&vec![0x22; 20 * 1024], 0)?;
    send.send_message_with_sparse_file(
        &1u32,
        common::copy_data::NoCache::Read
            .hints()
            .read
            .attach(sparse_src),
        20 * 1024,
        8 * 1024,
        SparseReadPlan::Extents {
            current: 0..(20 * 1024),
        },
        SparseZeroScan::Disabled,
        &admission,
    )
    .await?;
    let mut recv = recv_stream(wire.as_slice());
    assert_eq!(recv.recv_object::<u32>().await?, Some(1));
    let mut lengths = Vec::new();
    let mut prev_end = 0;
    while let WireSparseExtent::Data { offset, len } =
        recv.recv_sparse_extent_header(prev_end, 20 * 1024).await?
    {
        assert!(
            len <= 8 * 1024,
            "extent len {len} exceeded configured 8 KiB"
        );
        lengths.push(len);
        prev_end = offset + len;
        let mut skip = vec![0u8; usize::try_from(len)?];
        recv.read_exact_bytes(&mut skip).await?;
    }
    assert_eq!(lengths, vec![8 * 1024, 8 * 1024, 4 * 1024]);
    Ok(())
}

#[tokio::test]
async fn mixed_size_sparse_extents_preserve_prior_retained_buffers() -> anyhow::Result<()> {
    let tmp = tempfile::tempdir()?;
    let admission = throttle::open_file_permit().await;
    let limit = 16 * 1024;
    let logical: u64 = 128 * 1024;
    // file with small extent (4 KiB <= limit) followed by large extent (32 KiB > limit)
    let src = make_rw_file(tmp.path(), "mixed_ret");
    src.set_len(logical)?;
    src.write_all_at(&vec![0x33; 4 * 1024], 0)?;
    src.write_all_at(&vec![0x44; 32 * 1024], 64 * 1024)?;
    src.sync_all()?;
    let mut wire = Vec::new();
    {
        let mut send = SendStream::new(&mut wire).with_payload_buffer_retention_limit(limit);
        // pre-seed a 16 KiB retained buffer
        let seed_file = make_rw_file(tmp.path(), "seed");
        seed_file.write_all_at(&vec![0x11; limit], 0)?;
        send.send_message_with_file(&0u32, seed_file, limit as u64, limit, &admission)
            .await?;
        let kept_ptr = send.payload_buffer.as_ptr();
        send.framed.get_mut().clear();
        send.send_message_with_sparse_file(
            &logical,
            common::copy_data::NoCache::Read.hints().read.attach(src),
            logical,
            32 * 1024,
            SparseReadPlan::Extents {
                current: 0..(4 * 1024),
            },
            SparseZeroScan::Disabled,
            &admission,
        )
        .await?;
        assert_eq!(
            send.payload_buffer.len(),
            limit,
            "sender must preserve prior retained buffer after small+large sparse extents"
        );
        assert_eq!(send.payload_buffer.as_ptr(), kept_ptr);
    }
    let mut recv = RecvStream::new(wire.as_slice()).with_copy_buffer_retention_limit(limit);
    recv.copy_buffer = vec![0; limit].into_boxed_slice();
    let recv_ptr = recv.copy_buffer.as_ptr();
    let size = recv.recv_object::<u64>().await?.unwrap();
    let dst = make_rw_file(tmp.path(), "mixed_ret_dst");
    let _ = recv
        .copy_sparse_extents_to_blocking_file(dst, size, 32 * 1024, &admission)
        .await?;
    assert_eq!(
        recv.copy_buffer.len(),
        limit,
        "receiver must preserve prior retained scratch after small+large sparse extents"
    );
    assert_eq!(recv.copy_buffer.as_ptr(), recv_ptr);
    Ok(())
}

#[tokio::test]
async fn invalid_initial_sparse_extent_is_rejected_before_sending_header() -> anyhow::Result<()> {
    let tmp = tempfile::tempdir()?;
    let admission = throttle::open_file_permit().await;
    for bad_range in [
        4096..4096,
        std::ops::Range {
            start: 8192,
            end: 4096,
        },
        0..16384,
    ] {
        let src = make_rw_file(tmp.path(), "bad_plan");
        src.set_len(8192)?;
        let mut wire = Vec::new();
        let mut send = SendStream::new(&mut wire);
        let err = send
            .send_message_with_sparse_file(
                &8192u64,
                common::copy_data::NoCache::Read.hints().read.attach(src),
                8192,
                4096,
                SparseReadPlan::Extents { current: bad_range },
                SparseZeroScan::Disabled,
                &admission,
            )
            .await
            .unwrap_err();
        assert!(format!("{err:#}").contains("invalid initial sparse extent"));
        assert!(
            wire.is_empty(),
            "invalid initial extent must fail before writing header to wire"
        );
    }
    Ok(())
}

#[tokio::test]
async fn write_all_pair_handles_partial_vectored_writes_and_write_zero() -> anyhow::Result<()> {
    struct PartialWriter {
        out: Vec<u8>,
        max_per_call: usize,
        zero_after: Option<usize>,
    }
    impl AsyncWrite for PartialWriter {
        fn poll_write(
            mut self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
            buf: &[u8],
        ) -> std::task::Poll<std::io::Result<usize>> {
            if self.zero_after == Some(self.out.len()) {
                return std::task::Poll::Ready(Ok(0));
            }
            let take = buf.len().min(self.max_per_call);
            self.out.extend_from_slice(&buf[..take]);
            std::task::Poll::Ready(Ok(take))
        }
        fn poll_write_vectored(
            mut self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
            bufs: &[std::io::IoSlice<'_>],
        ) -> std::task::Poll<std::io::Result<usize>> {
            if self.zero_after == Some(self.out.len()) {
                return std::task::Poll::Ready(Ok(0));
            }
            let mut remaining = self.max_per_call;
            let mut written = 0;
            for slice in bufs {
                let take = slice.len().min(remaining);
                self.out.extend_from_slice(&slice[..take]);
                written += take;
                remaining -= take;
                if remaining == 0 {
                    break;
                }
            }
            std::task::Poll::Ready(Ok(written))
        }
        fn is_write_vectored(&self) -> bool {
            true
        }
        fn poll_flush(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            std::task::Poll::Ready(Ok(()))
        }
        fn poll_shutdown(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            std::task::Poll::Ready(Ok(()))
        }
    }
    let first = b"0123456789abcdef";
    let second = b"payload-bytes-xyz";
    let mut expected = Vec::new();
    expected.extend_from_slice(first);
    expected.extend_from_slice(second);
    // step sizes covering mid-header (3), exact header boundary (16), spanning header+body (20), full (100)
    for max_per_call in [3, 16, 20, 100] {
        let mut writer = PartialWriter {
            out: Vec::new(),
            max_per_call,
            zero_after: None,
        };
        write_all_pair(&mut writer, first, second).await?;
        assert_eq!(writer.out, expected, "max_per_call={max_per_call}");
    }
    let mut failing = PartialWriter {
        out: Vec::new(),
        max_per_call: 5,
        zero_after: Some(5),
    };
    let err = write_all_pair(&mut failing, first, second)
        .await
        .unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::WriteZero);
    Ok(())
}
