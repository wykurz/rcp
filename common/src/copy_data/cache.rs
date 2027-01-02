//! Page cache hints for file payloads.
//!
//! [`PayloadFile`] adds `RWF_DONTCACHE` to the I/O itself, without a probe, a second
//! descriptor or a separate eviction request. Linux can still use existing cached data.
//! Only newly cached pages are candidates for eviction, after writeback for writes.
//!
//! Clones of [`CacheHints`] share one flag per requested side of a tree. A rejected
//! hint disables that side even across mount points. This avoids probing every file
//! on unsupported filesystems. The flags only ever turn off and publish no other
//! data, so relaxed ordering suffices. Concurrent calls can race to reject the hint.
//! Only an initial `EPERM` on the open file can indicate a blocked syscall.

use std::fs::File;
use std::io::{Read, Write};
use std::os::fd::AsFd;
use std::os::unix::fs::FileExt;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

/// Select which side of a copy asks Linux to drop newly cached file data.
#[derive(
    Clone,
    Copy,
    Debug,
    Default,
    PartialEq,
    Eq,
    clap::ValueEnum,
    serde::Serialize,
    serde::Deserialize,
)]
pub enum NoCache {
    /// Use normal caching on both sides.
    #[default]
    None,
    /// Avoid caching newly read source data.
    Read,
    /// Avoid retaining destination data after writeback.
    Write,
    /// Request both read and write hints.
    Both,
}

impl std::fmt::Display for NoCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::None => "none",
            Self::Read => "read",
            Self::Write => "write",
            Self::Both => "both",
        })
    }
}

impl NoCache {
    /// Start independent read and write hints for one tree.
    #[must_use]
    pub fn hints(self) -> CacheHints {
        CacheHints {
            read: CacheHint::new(matches!(self, Self::Read | Self::Both)),
            write: CacheHint::new(matches!(self, Self::Write | Self::Both)),
        }
    }
}

/// Page cache hints shared by all workers copying one tree.
#[derive(Clone, Debug, Default)]
pub struct CacheHints {
    /// Source reads.
    pub read: CacheHint,
    /// Destination writes.
    pub write: CacheHint,
}

impl CacheHints {
    /// Give a separate source operand its own support decisions.
    pub(crate) fn for_new_tree(&self) -> Self {
        Self {
            read: CacheHint::new(self.read.enabled.is_some()),
            write: CacheHint::new(self.write.enabled.is_some()),
        }
    }
}

/// A hint for one side of a tree. Unrequested hints need no shared allocation.
#[derive(Clone, Debug, Default)]
pub struct CacheHint {
    enabled: Option<Arc<AtomicBool>>,
}

impl CacheHint {
    fn new(requested: bool) -> Self {
        Self {
            enabled: requested.then(|| Arc::new(AtomicBool::new(true))),
        }
    }

    /// Attach this side's hint to a borrowed local file or an owned remote file.
    pub fn attach<F>(self, file: F) -> PayloadFile<F> {
        PayloadFile {
            file,
            enabled: self.enabled,
            accepted: std::cell::Cell::new(false),
        }
    }
}

/// A file and its remaining cache hint, reused across chunks and sparse extents.
#[derive(Debug)]
pub struct PayloadFile<F = File> {
    file: F,
    enabled: Option<Arc<AtomicBool>>,
    accepted: std::cell::Cell<bool>,
}

// rustix accepts kernel flags it does not yet name.
const DONT_CACHE: rustix::io::ReadWriteFlags =
    rustix::io::ReadWriteFlags::from_bits_retain(libc::RWF_DONTCACHE as u32);

impl<F: AsFd> AsFd for PayloadFile<F> {
    fn as_fd(&self) -> std::os::fd::BorrowedFd<'_> {
        self.file.as_fd()
    }
}

impl<F> PayloadFile<F> {
    /// Return the same descriptor for metadata and checked close.
    pub fn into_inner(self) -> F {
        self.file
    }

    fn attempt(
        &self,
        op: impl FnOnce() -> rustix::io::Result<usize>,
    ) -> Option<std::io::Result<usize>> {
        use rustix::io::Errno;
        let enabled = self.enabled.as_ref()?;
        if !enabled.load(Ordering::Relaxed) {
            return None;
        }
        match op() {
            Ok(n) => {
                self.accepted.set(true);
                return Some(Ok(n));
            }
            Err(Errno::OPNOTSUPP | Errno::NOSYS) => {}
            Err(Errno::PERM) if !self.accepted.get() => {}
            Err(error) => return Some(Err(error.into())),
        }
        enabled.store(false, Ordering::Relaxed);
        None
    }
}

impl<F: std::borrow::Borrow<File> + AsFd> PayloadFile<F> {
    // preadv2 and pwritev2 use offset -1 to advance the file cursor like read and write.
    fn read_chunk(&self, buf: &mut [u8], offset: Option<u64>) -> std::io::Result<usize> {
        if let Some(result) = self.attempt(|| {
            rustix::io::preadv2(
                self,
                &mut [std::io::IoSliceMut::new(buf)],
                offset.unwrap_or(u64::MAX),
                DONT_CACHE,
            )
        }) {
            return result;
        }
        match offset {
            Some(pos) => self.file.borrow().read_at(buf, pos),
            None => self.file.borrow().read(buf),
        }
    }

    fn write_chunk(&self, buf: &[u8], offset: Option<u64>) -> std::io::Result<usize> {
        if let Some(result) = self.attempt(|| {
            rustix::io::pwritev2(
                self,
                &[std::io::IoSlice::new(buf)],
                offset.unwrap_or(u64::MAX),
                DONT_CACHE,
            )
        }) {
            return result;
        }
        match offset {
            Some(pos) => self.file.borrow().write_at(buf, pos),
            None => self.file.borrow().write(buf),
        }
    }
}

impl<F: std::borrow::Borrow<File> + AsFd> FileExt for PayloadFile<F> {
    fn read_at(&self, buf: &mut [u8], offset: u64) -> std::io::Result<usize> {
        self.read_chunk(buf, Some(offset))
    }

    fn write_at(&self, buf: &[u8], offset: u64) -> std::io::Result<usize> {
        self.write_chunk(buf, Some(offset))
    }
}

impl Read for PayloadFile {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        self.read_chunk(buf, None)
    }
}

impl Write for PayloadFile {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.write_chunk(buf, None)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.file.flush()
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn a_rejected_hint_only_disables_that_side_of_this_tree() {
        let hints = super::NoCache::Both.hints();
        let other_worker = hints.clone();
        let reader = other_worker.read.clone().attach(());
        let writer = other_worker.write.clone().attach(());
        let rejected = hints
            .read
            .attach(())
            .attempt(|| Err(rustix::io::Errno::OPNOTSUPP));
        assert!(rejected.is_none());
        assert!(reader.attempt(|| Ok(1)).is_none());
        assert_eq!(writer.attempt(|| Ok(2)).unwrap().unwrap(), 2);
        let rejected = hints
            .write
            .attach(())
            .attempt(|| Err(rustix::io::Errno::NOSYS));
        assert!(rejected.is_none());
        assert!(writer.attempt(|| Ok(1)).is_none());
        let fresh = other_worker.for_new_tree();
        assert_eq!(fresh.read.attach(()).attempt(|| Ok(3)).unwrap().unwrap(), 3);
        assert_eq!(
            fresh.write.attach(()).attempt(|| Ok(4)).unwrap().unwrap(),
            4
        );
    }

    #[test]
    fn a_real_io_error_leaves_hints_enabled_for_other_files() {
        let hints = super::NoCache::Both.hints();
        let writer = hints.write.clone().attach(());
        let error = writer
            .attempt(|| Err(rustix::io::Errno::NOSPC))
            .unwrap()
            .unwrap_err();
        assert_eq!(error.raw_os_error(), Some(libc::ENOSPC));
        let next = hints.write.attach(());
        assert_eq!(next.attempt(|| Ok(1)).unwrap().unwrap(), 1);
    }

    #[test]
    fn permission_error_after_a_successful_hint_is_fatal() {
        let file = super::NoCache::Read.hints().read.attach(());
        assert_eq!(file.attempt(|| Ok(1)).unwrap().unwrap(), 1);
        let error = file
            .attempt(|| Err(rustix::io::Errno::PERM))
            .unwrap()
            .unwrap_err();
        assert_eq!(error.raw_os_error(), Some(libc::EPERM));
    }
}
