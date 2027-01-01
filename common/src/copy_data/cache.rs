//! Page cache hints for file payloads.
//!
//! [`PayloadFile`] adds `RWF_DONTCACHE` to the I/O itself, without a probe, a second
//! descriptor or a separate eviction request. Linux can still use existing cached data.
//! Only newly cached pages are candidates for eviction, after writeback for writes.
//! Support varies between filesystems in the same walk, so a rejected hint disables
//! further attempts for this open file alone. As with `copy_file_range`, only an
//! initial `EPERM` can indicate a blocked syscall. The file travels with its blocking job.

use std::fs::File;
use std::io::{Read, Write};
use std::os::fd::AsFd;
use std::os::unix::fs::FileExt;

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
    /// Apply the source policy to a borrowed local file or an owned remote file.
    pub fn reader<F>(self, file: F) -> PayloadFile<F> {
        PayloadFile::new(file, matches!(self, Self::Read | Self::Both))
    }

    /// Apply the destination policy to a borrowed local file or an owned remote file.
    pub fn writer<F>(self, file: F) -> PayloadFile<F> {
        PayloadFile::new(file, matches!(self, Self::Write | Self::Both))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Hint {
    Off,
    Requested,
    Accepted,
}

/// A file and its remaining cache hint, reused across chunks and sparse extents.
#[derive(Debug)]
pub struct PayloadFile<F = File> {
    file: F,
    hint: std::cell::Cell<Hint>,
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
    fn new(file: F, requested: bool) -> Self {
        let hint = if requested {
            Hint::Requested
        } else {
            Hint::Off
        };
        Self {
            file,
            hint: std::cell::Cell::new(hint),
        }
    }

    /// Return the same descriptor for metadata and checked close.
    pub fn into_inner(self) -> F {
        self.file
    }

    fn attempt(
        &self,
        op: impl FnOnce() -> rustix::io::Result<usize>,
    ) -> Option<std::io::Result<usize>> {
        use rustix::io::Errno;
        let hint = self.hint.get();
        if hint == Hint::Off {
            return None;
        }
        match op() {
            Ok(n) => {
                self.hint.set(Hint::Accepted);
                return Some(Ok(n));
            }
            Err(Errno::OPNOTSUPP | Errno::NOSYS) => {}
            Err(Errno::PERM) if hint == Hint::Requested => {}
            Err(error) => return Some(Err(error.into())),
        }
        self.hint.set(Hint::Off);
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
    fn permission_error_after_a_successful_hint_is_fatal() {
        let file = super::NoCache::Read.reader(());
        assert_eq!(file.attempt(|| Ok(1)).unwrap().unwrap(), 1);
        let error = file
            .attempt(|| Err(rustix::io::Errno::PERM))
            .unwrap()
            .unwrap_err();
        assert_eq!(error.raw_os_error(), Some(libc::EPERM));
    }
}
