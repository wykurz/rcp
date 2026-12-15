//! File metadata and content comparison utilities.

use std::io::Read;
use std::os::unix::prelude::PermissionsExt;
use std::sync::atomic::{AtomicBool, Ordering};
use tracing::instrument;

/// Chunk size used for streaming local byte-for-byte comparison and remote BLAKE3 hashing.
const CONTENT_COMPARE_BUF_SIZE: usize = 64 * 1024;

/// Selects which metadata attributes (and optionally contents) are compared between two entries.
#[expect(
    clippy::struct_excessive_bools,
    reason = "flat metadata-comparison flags struct matching --overwrite-compare / --update-compare"
)]
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub struct MetadataCmpSettings {
    /// Compare owner user ID (`uid`).
    pub uid: bool,
    /// Compare owner group ID (`gid`).
    pub gid: bool,
    /// Compare file mode / permission bits.
    pub mode: bool,
    /// Compare logical file size in bytes.
    pub size: bool,
    /// Compare modification time (`mtime`), comparing nanoseconds only when both sides provide them.
    pub mtime: bool,
    /// Compare status-change time (`ctime`) when both sides provide non-zero values.
    pub ctime: bool,
    /// Compare file contents byte-for-byte (or via BLAKE3 digest for remote copies).
    pub content: bool,
}

/// Returns true when the metadata fields requested by `settings` match for two regular files,
/// including the implied `size` pre-check whenever `settings.content` is enabled.
///
/// This checks metadata only and never reads file contents. Callers must still verify content
/// equality whenever `settings.content` is true and this returns true.
#[inline]
#[expect(
    clippy::trivially_copy_pass_by_ref,
    reason = "matches sibling metadata_equal(&MetadataCmpSettings) signature and copy.rs/link.rs callers"
)]
pub(crate) fn regular_file_metadata_equal<
    M1: crate::preserve::Metadata + std::fmt::Debug,
    M2: crate::preserve::Metadata + std::fmt::Debug,
>(
    settings: &MetadataCmpSettings,
    metadata1: &M1,
    metadata2: &M2,
) -> bool {
    if settings.content && metadata1.size() != metadata2.size() {
        return false;
    }
    metadata_equal(settings, metadata1, metadata2)
}

/// Returns `true` when all metadata attributes enabled in `settings` match between `metadata1`
/// and `metadata2`.
///
/// Only checks metadata fields (`uid`, `gid`, `mode`, `size`, `mtime`, `ctime`); `settings.content`
/// is not checked here.
#[instrument]
pub fn metadata_equal<
    M1: crate::preserve::Metadata + std::fmt::Debug,
    M2: crate::preserve::Metadata + std::fmt::Debug,
>(
    settings: &MetadataCmpSettings,
    metadata1: &M1,
    metadata2: &M2,
) -> bool {
    if settings.uid && metadata1.uid() != metadata2.uid() {
        return false;
    }
    if settings.gid && metadata1.gid() != metadata2.gid() {
        return false;
    }
    if settings.mode && metadata1.permissions().mode() != metadata2.permissions().mode() {
        return false;
    }
    if settings.size && metadata1.size() != metadata2.size() {
        return false;
    }
    if settings.mtime {
        if metadata1.mtime() != metadata2.mtime() {
            return false;
        }
        // some filesystems do not support nanosecond precision, so we only compare nanoseconds if both files have them
        if metadata1.mtime_nsec() != 0
            && metadata2.mtime_nsec() != 0
            && metadata1.mtime_nsec() != metadata2.mtime_nsec()
        {
            return false;
        }
    }
    if settings.ctime {
        // ctime() returns 0 if not available (e.g., in protocol::Metadata)
        // only compare if both have ctime available
        if metadata1.ctime() != 0 && metadata2.ctime() != 0 {
            if metadata1.ctime() != metadata2.ctime() {
                return false;
            }
            if metadata1.ctime_nsec() != 0
                && metadata2.ctime_nsec() != 0
                && metadata1.ctime_nsec() != metadata2.ctime_nsec()
            {
                return false;
            }
        }
    }
    true
}

/// Returns true if dest mtime is strictly greater than src mtime (including nanoseconds).
///
/// Unlike [`metadata_equal`], this does not special-case zero nanoseconds for filesystems
/// without nanosecond precision. Zero nsec is compared literally, which is the safest
/// default for a directional check: when in doubt, we overwrite rather than skip.
#[instrument]
pub fn dest_is_newer<
    M1: crate::preserve::Metadata + std::fmt::Debug,
    M2: crate::preserve::Metadata + std::fmt::Debug,
>(
    src: &M1,
    dest: &M2,
) -> bool {
    (dest.mtime(), dest.mtime_nsec()) > (src.mtime(), src.mtime_nsec())
}

/// Read into `buf` until it is completely filled or `reader` reaches EOF (`Ok(0)`).
///
/// Retries `ErrorKind::Interrupted` and accumulates partial reads (which NFS, FUSE, and
/// non-local filesystems can return before EOF) so callers comparing two streams never mistake
/// mismatched chunk boundaries for a content difference.
fn read_full_or_eof(reader: &mut impl Read, buf: &mut [u8]) -> std::io::Result<usize> {
    let mut filled = 0;
    while filled < buf.len() {
        match reader.read(&mut buf[filled..]) {
            Ok(0) => break,
            Ok(n) => filled += n,
            Err(err) if err.kind() == std::io::ErrorKind::Interrupted => {}
            Err(err) => return Err(err),
        }
    }
    Ok(filled)
}

/// Stream-compare two open readers byte-for-byte in fixed chunks, short-circuiting on the first
/// differing chunk or length mismatch.
pub(crate) fn files_content_equal_sync(
    file1: &mut impl Read,
    file2: &mut impl Read,
) -> std::io::Result<bool> {
    let mut buf1 = vec![0u8; CONTENT_COMPARE_BUF_SIZE];
    let mut buf2 = vec![0u8; CONTENT_COMPARE_BUF_SIZE];
    loop {
        let n1 = read_full_or_eof(file1, &mut buf1)?;
        let n2 = read_full_or_eof(file2, &mut buf2)?;
        if n1 != n2 || buf1[..n1] != buf2[..n2] {
            return Ok(false);
        }
        // `read_full_or_eof` only returns a short count after observing EOF
        if n1 < buf1.len() {
            return Ok(true);
        }
    }
}

/// Return the BLAKE3 digest of an empty byte slice.
#[must_use]
pub fn blake3_empty_digest() -> [u8; 32] {
    *blake3::hash(&[]).as_bytes()
}

/// Compute the BLAKE3 digest of `reader`, verifying that the stream yields exactly `expected_size`
/// bytes before EOF.
///
/// Returns `Ok(Some(digest))` if the stream reached EOF after exactly `expected_size` bytes, or
/// `Ok(None)` if `cancel` became true, if the stream exceeded `expected_size` (aborted
/// immediately without reading unbounded growth), or if EOF arrived before `expected_size`.
///
/// # Errors
///
/// Returns an [`std::io::Error`] if reading from `reader` fails (other than `EINTR`, which is
/// retried).
pub fn blake3_file_sync(
    reader: &mut impl Read,
    expected_size: u64,
    cancel: Option<&AtomicBool>,
) -> std::io::Result<Option<[u8; 32]>> {
    let mut hasher = blake3::Hasher::new();
    let mut buf = vec![0u8; CONTENT_COMPARE_BUF_SIZE];
    let mut total_read: u64 = 0;
    loop {
        if cancel.is_some_and(|flag| flag.load(Ordering::Relaxed)) {
            return Ok(None);
        }
        let n = match reader.read(&mut buf) {
            Ok(0) => {
                return Ok((total_read == expected_size).then(|| *hasher.finalize().as_bytes()));
            }
            Ok(n) => n,
            Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(err) => return Err(err),
        };
        let Some(next_total) = total_read.checked_add(n as u64) else {
            return Ok(None);
        };
        if next_total > expected_size {
            return Ok(None);
        }
        total_read = next_total;
        hasher.update(&buf[..n]);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[derive(Debug)]
    struct FakeMeta {
        size: u64,
        mtime: i64,
        mtime_nsec: i64,
    }
    impl FakeMeta {
        fn with_mtime(mtime: i64, mtime_nsec: i64) -> Self {
            Self {
                size: 0,
                mtime,
                mtime_nsec,
            }
        }
    }
    impl crate::preserve::Metadata for FakeMeta {
        fn uid(&self) -> u32 {
            0
        }
        fn gid(&self) -> u32 {
            0
        }
        fn atime(&self) -> i64 {
            0
        }
        fn atime_nsec(&self) -> i64 {
            0
        }
        fn mtime(&self) -> i64 {
            self.mtime
        }
        fn mtime_nsec(&self) -> i64 {
            self.mtime_nsec
        }
        fn permissions(&self) -> std::fs::Permissions {
            std::os::unix::fs::PermissionsExt::from_mode(0o644)
        }
        fn size(&self) -> u64 {
            self.size
        }
    }
    #[test]
    fn dest_newer_by_seconds() {
        let src = FakeMeta::with_mtime(100, 0);
        let dest = FakeMeta::with_mtime(200, 0);
        assert!(dest_is_newer(&src, &dest));
    }
    #[test]
    fn dest_older_by_seconds() {
        let src = FakeMeta::with_mtime(200, 0);
        let dest = FakeMeta::with_mtime(100, 0);
        assert!(!dest_is_newer(&src, &dest));
    }
    #[test]
    fn same_mtime_not_newer() {
        let src = FakeMeta::with_mtime(100, 500);
        let dest = FakeMeta::with_mtime(100, 500);
        assert!(!dest_is_newer(&src, &dest));
    }
    #[test]
    fn dest_newer_by_nsec() {
        let src = FakeMeta::with_mtime(100, 500);
        let dest = FakeMeta::with_mtime(100, 600);
        assert!(dest_is_newer(&src, &dest));
    }
    #[test]
    fn dest_older_by_nsec() {
        let src = FakeMeta::with_mtime(100, 600);
        let dest = FakeMeta::with_mtime(100, 500);
        assert!(!dest_is_newer(&src, &dest));
    }

    #[test]
    fn regular_file_metadata_equal_implies_size_check_for_content() {
        let settings = MetadataCmpSettings {
            content: true,
            ..Default::default()
        };
        let a = FakeMeta {
            size: 10,
            mtime: 100,
            mtime_nsec: 0,
        };
        let b = FakeMeta {
            size: 20,
            mtime: 100,
            mtime_nsec: 0,
        };
        // metadata_equal ignores size when size == false, while regular_file_metadata_equal
        // enforces the implied size pre-check whenever content is enabled
        assert!(metadata_equal(&settings, &a, &b));
        assert!(!regular_file_metadata_equal(&settings, &a, &b));
        let c = FakeMeta {
            size: 10,
            mtime: 999,
            mtime_nsec: 0,
        };
        assert!(regular_file_metadata_equal(&settings, &a, &c));
    }

    /// Test reader that yields small uneven slices and injects EINTR between reads.
    struct ChunkyReader<'a> {
        data: &'a [u8],
        pos: usize,
        step: usize,
        inject_eintr: bool,
    }

    impl Read for ChunkyReader<'_> {
        fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
            if self.inject_eintr {
                self.inject_eintr = false;
                return Err(std::io::Error::new(
                    std::io::ErrorKind::Interrupted,
                    "simulated EINTR",
                ));
            }
            self.inject_eintr = true;
            if self.pos >= self.data.len() {
                return Ok(0);
            }
            let n = self.step.min(buf.len()).min(self.data.len() - self.pos);
            buf[..n].copy_from_slice(&self.data[self.pos..self.pos + n]);
            self.pos += n;
            Ok(n)
        }
    }

    #[test]
    fn files_content_equal_handles_short_reads_and_eintr() {
        let payload: Vec<u8> = (0..(CONTENT_COMPARE_BUF_SIZE * 2 + 123))
            .map(|i| u8::try_from(i % 251).expect("remainder < 251 fits in u8"))
            .collect();
        let mut r1 = ChunkyReader {
            data: &payload,
            pos: 0,
            step: 37,
            inject_eintr: true,
        };
        let mut r2 = ChunkyReader {
            data: &payload,
            pos: 0,
            step: 4099,
            inject_eintr: false,
        };
        assert!(files_content_equal_sync(&mut r1, &mut r2).unwrap());
    }

    #[test]
    fn files_content_equal_detects_first_middle_last_and_length_diffs() {
        let base: Vec<u8> = (0..(CONTENT_COMPARE_BUF_SIZE * 2 + 17))
            .map(|i| u8::try_from(i % 239).expect("remainder < 239 fits in u8"))
            .collect();
        assert!(
            files_content_equal_sync(
                &mut std::io::Cursor::new(&[]),
                &mut std::io::Cursor::new(&[])
            )
            .unwrap()
        );
        for diff_idx in [0, CONTENT_COMPARE_BUF_SIZE, base.len() - 1] {
            let mut other = base.clone();
            other[diff_idx] ^= 0xff;
            assert!(
                !files_content_equal_sync(
                    &mut std::io::Cursor::new(&base),
                    &mut std::io::Cursor::new(&other)
                )
                .unwrap(),
                "must detect difference at byte {diff_idx}"
            );
        }
        let shorter = &base[..base.len() - 1];
        assert!(
            !files_content_equal_sync(
                &mut std::io::Cursor::new(&base),
                &mut std::io::Cursor::new(shorter)
            )
            .unwrap()
        );
    }

    #[test]
    fn blake3_file_sync_matches_reference_and_detects_size_drift_and_cancel() {
        let data: Vec<u8> = (0..(CONTENT_COMPARE_BUF_SIZE * 2 + 53))
            .map(|i| u8::try_from(i % 251).expect("remainder < 251 fits in u8"))
            .collect();
        let expected = *blake3::hash(&data).as_bytes();
        // exact size with short reads + EINTR
        let mut reader = ChunkyReader {
            data: &data,
            pos: 0,
            step: 1021,
            inject_eintr: true,
        };
        assert_eq!(
            blake3_file_sync(&mut reader, data.len() as u64, None).unwrap(),
            Some(expected)
        );
        // empty file
        assert_eq!(
            blake3_file_sync(&mut std::io::Cursor::new(&[]), 0, None).unwrap(),
            Some(*blake3::hash(&[]).as_bytes())
        );
        // concurrently shrank
        assert_eq!(
            blake3_file_sync(
                &mut std::io::Cursor::new(&data),
                (data.len() + 1) as u64,
                None
            )
            .unwrap(),
            None
        );
        // concurrently grew (must abort without reading entire oversized stream)
        let mut reader = ChunkyReader {
            data: &data,
            pos: 0,
            step: 4096,
            inject_eintr: false,
        };
        assert_eq!(blake3_file_sync(&mut reader, 100, None).unwrap(), None);
        assert!(reader.pos < data.len(), "should stop early on growth");
        // cancelled before reading
        let cancel = AtomicBool::new(true);
        let mut reader = ChunkyReader {
            data: &data,
            pos: 0,
            step: 4096,
            inject_eintr: false,
        };
        assert_eq!(
            blake3_file_sync(&mut reader, data.len() as u64, Some(&cancel)).unwrap(),
            None
        );
        assert_eq!(reader.pos, 0);
    }
}
