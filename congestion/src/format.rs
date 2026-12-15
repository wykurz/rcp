//! Binary log file format for auto-meta recordings.
//!
//! See `docs/congestion_control.md` for the canonical format reference.
//! The short version:
//!
//! ```text
//!   "RCP-AUTOMETA-HIST-V2\n"  // 21 ASCII bytes (magic, includes \n)
//!   <hdr_len: u32 LE>
//!   <hdr_bytes: JSON, hdr_len bytes>
//!   loop {
//!       <rec_len: u32 LE>
//!       <kind: u8>                // 0 = Histogram, 1 = Progress
//!       if kind == Histogram:
//!         <unix_micros: u64 LE>
//!         <side: u8>              // 0 = Source, 1 = Destination
//!         <op: u8>                // MetadataOp discriminant
//!         <samples_count: u64 LE>
//!         <hdr_v2_blob: remaining bytes>
//!       if kind == Progress:
//!         <unix_micros: u64 LE>
//!         <json_bytes: remaining bytes>   // SerializableProgress as JSON
//!   }
//! ```
//!
//! Multi-byte integers are little-endian. Records are length-prefixed so
//! readers can detect partial writes (process killed mid-record) and stop
//! cleanly at the last full record. The single `kind` byte after the
//! length prefix lets one file carry multiple record types in
//! time-ordered interleave.

use crate::measurement::{MetadataOp, Side};

/// Magic bytes at the start of every log file. Includes a trailing
/// newline so `head -1 file.hdr` shows the version on a clean line.
pub const MAGIC: &[u8; 21] = b"RCP-AUTOMETA-HIST-V2\n";

/// On-disk format version. Bumped from 1 → 2 when the per-record
/// `kind` byte and the `Progress` record variant were introduced.
pub const FORMAT_VERSION: u32 = 2;

/// Discriminant byte used as the first byte of every record body.
/// Stable; new variants append. Readers reject unknown values.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum RecordKind {
    /// Latency histogram snapshot for one `(Side, MetadataOp)` resource.
    Histogram = 0,
    /// Opaque JSON progress snapshot.
    Progress = 1,
}

/// Fixed-prefix size of a Histogram record body, *including* the kind byte:
/// `kind(1) + unix_micros(8) + side(1) + op(1) + samples_count(8)`.
pub const HISTOGRAM_RECORD_FIXED_BYTES: usize = 1 + 8 + 1 + 1 + 8;

/// Fixed-prefix size of a Progress record body, *including* the kind byte:
/// `kind(1) + unix_micros(8)`. The JSON payload occupies the rest.
pub const PROGRESS_RECORD_FIXED_BYTES: usize = 1 + 8;

/// Maximum accepted size of the JSON header in bytes.
///
/// Real headers are a few hundred bytes; this cap is generous enough that any
/// realistic configuration fits, but tight enough to refuse a malicious or
/// corrupt file that claims a multi-GiB header.
pub const MAX_HEADER_BYTES: u32 = 1 << 20; // 1 MiB

/// Maximum accepted size of a single record in bytes.
///
/// HDR v2 blobs at the configured range and precision are a few KiB and progress
/// JSON payloads are a few hundred bytes; this cap catches obvious corruption
/// while leaving generous headroom.
pub const MAX_RECORD_BYTES: u32 = 1 << 20; // 1 MiB

/// Top-level header captured at file start.
///
/// Mirrors the fields a reader needs to interpret records; `auto_meta` carries a
/// snapshot of the `AutoMetaThrottleConfig` that drove the run.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq)]
pub struct LogHeader {
    /// On-disk format version (must match [`FORMAT_VERSION`]).
    pub format_version: u32,
    /// Name of the RCP tool that produced the recording (for example `"rcp"`).
    pub tool: String,
    /// Version string of the tool that produced the recording.
    pub tool_version: String,
    /// Hostname of the machine where the recording was captured.
    pub hostname: String,
    /// Process ID of the recording process.
    pub pid: u32,
    /// Run start timestamp in microseconds since the Unix epoch.
    pub start_unix_micros: u64,
    /// Interval between periodic histogram snapshots, in microseconds.
    pub snapshot_interval_micros: u64,
    /// Snapshot of the auto-meta controller configuration used for the run.
    pub auto_meta: AutoMetaSnapshot,
    /// Bounds and precision of the encoded HDR histograms.
    pub hdr: HdrSnapshot,
    /// Mapping from `(side, op)` discriminants to human-readable unit labels.
    pub unit_labels: Vec<UnitLabel>,
}

/// Serializable snapshot of the auto-meta ratio controller parameters.
#[derive(Debug, Clone, Copy, serde::Serialize, serde::Deserialize, PartialEq)]
pub struct AutoMetaSnapshot {
    /// Starting concurrency window before any samples arrive.
    pub initial_cwnd: u32,
    /// Minimum allowed concurrency window.
    pub min_cwnd: u32,
    /// Maximum allowed concurrency window.
    pub max_cwnd: u32,
    /// Latency ratio threshold below which concurrency grows.
    pub alpha: f64,
    /// Latency ratio threshold above which concurrency shrinks.
    pub beta: f64,
    /// Concurrency increment applied on each growth tick.
    pub increase_step: u32,
    /// Concurrency decrement applied on each shrink tick.
    pub decrease_step: u32,
    /// Percentile in `(0.0, 1.0)` computed over the long window.
    pub baseline_percentile: f64,
    /// Percentile in `(0.0, 1.0)` computed over the short window.
    pub current_percentile: f64,
    /// Long-horizon baseline window duration, in microseconds.
    pub long_window_micros: u64,
    /// Short-horizon current window duration, in microseconds.
    pub short_window_micros: u64,
    /// Control-loop tick interval, in microseconds.
    pub tick_interval_micros: u64,
}

/// Serializable snapshot of the HDR histogram configuration.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub struct HdrSnapshot {
    /// Lowest discernible latency value tracked by the histogram, in microseconds.
    pub lowest_discernible_micros: u64,
    /// Highest trackable latency value in the histogram, in microseconds.
    pub highest_trackable_micros: u64,
    /// Number of significant decimal digits preserved in histogram buckets.
    pub significant_figures: u8,
    /// Human-readable unit name for recorded histogram values (for example `"microseconds"`).
    pub unit: String,
}

/// Mapping from numeric `(side, op)` discriminants to a display label.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub struct UnitLabel {
    /// Numeric [`Side`] discriminant.
    pub side: u8,
    /// Numeric [`MetadataOp`] discriminant.
    pub op: u8,
    /// Human-readable control-unit label (for example `"src-stat"`).
    pub label: String,
}

/// One decoded histogram record.
#[derive(Debug)]
pub struct HistogramRecord {
    /// Snapshot timestamp in microseconds since the Unix epoch.
    pub unix_micros: u64,
    /// Filesystem side the recorded operations targeted.
    pub side: Side,
    /// Metadata operation kind represented by the histogram.
    pub op: MetadataOp,
    /// What the writer recorded in the fixed prefix; equals
    /// `histogram.len()` for valid records and is exposed redundantly
    /// for tools that want to scan a log without parsing each blob.
    pub samples_count: u64,
    /// Decoded HDR latency histogram in microseconds.
    pub histogram: hdrhistogram::Histogram<u64>,
}

/// One decoded progress record.
///
/// `json` is the raw `SerializableProgress` payload bytes — the format crate
/// does not depend on the snapshot type, so the caller deserializes with the
/// structure it expects.
#[derive(Debug)]
pub struct ProgressRecord {
    /// Snapshot timestamp in microseconds since the Unix epoch.
    pub unix_micros: u64,
    /// Raw JSON payload bytes for the progress snapshot.
    pub json: Vec<u8>,
}

/// One record's worth of decoded data after parsing the binary frame.
#[derive(Debug)]
pub enum Record {
    /// Decoded per-resource latency histogram snapshot.
    Histogram(HistogramRecord),
    /// Decoded progress snapshot carrying raw JSON bytes.
    Progress(ProgressRecord),
}

impl Record {
    /// Convenience accessor: the timestamp on the record, regardless of variant.
    #[must_use]
    pub fn unix_micros(&self) -> u64 {
        match self {
            Self::Histogram(h) => h.unix_micros,
            Self::Progress(p) => p.unix_micros,
        }
    }
}

/// Errors returned by the binary format reader.
#[derive(Debug, thiserror::Error)]
pub enum ReadError {
    /// Underlying I/O error while reading the stream.
    #[error("io: {0:#}")]
    Io(#[from] std::io::Error),
    /// File did not begin with [`MAGIC`].
    #[error("bad magic: expected {MAGIC:?}, found {0:?}")]
    BadMagic([u8; 21]),
    /// Header reported a format version other than [`FORMAT_VERSION`].
    #[error("unsupported format version {0}")]
    UnsupportedVersion(u32),
    /// Record contained an unrecognized [`Side`] discriminant.
    #[error("invalid Side discriminant {0}")]
    BadSide(u8),
    /// Record contained an unrecognized [`MetadataOp`] discriminant.
    #[error("invalid MetadataOp discriminant {0}")]
    BadOp(u8),
    /// Record began with an unrecognized [`RecordKind`] discriminant.
    #[error("invalid record kind {0}")]
    BadRecordKind(u8),
    /// HDR v2 histogram blob failed to deserialize.
    #[error("hdr deserialization failed: {0}")]
    Hdr(String),
    /// JSON header failed to deserialize.
    #[error("json: {0:#}")]
    Json(#[from] serde_json::Error),
    /// Declared header length exceeded [`MAX_HEADER_BYTES`].
    #[error("header length {0} exceeds max {MAX_HEADER_BYTES}")]
    HeaderTooLarge(u32),
    /// Declared record length exceeded [`MAX_RECORD_BYTES`].
    #[error("record length {0} exceeds max {MAX_RECORD_BYTES}")]
    RecordTooLarge(u32),
}

/// Errors returned by the binary format writer.
#[derive(Debug, thiserror::Error)]
pub enum WriteError {
    /// Underlying I/O error while writing the stream.
    #[error("io: {0:#}")]
    Io(#[from] std::io::Error),
    /// HDR v2 histogram serialization failed.
    #[error("hdr serialization failed: {0}")]
    Hdr(String),
    /// JSON header serialization failed.
    #[error("json: {0:#}")]
    Json(#[from] serde_json::Error),
}

/// Write the file header (magic + length + JSON header) to `out`.
///
/// # Errors
///
/// Returns [`WriteError::Json`] if serializing `header` fails, or [`WriteError::Io`]
/// if writing to `out` fails.
///
/// # Panics
///
/// Panics if the serialized JSON header exceeds `u32::MAX` bytes.
pub fn write_file_header<W: std::io::Write>(
    out: &mut W,
    header: &LogHeader,
) -> Result<(), WriteError> {
    out.write_all(MAGIC)?;
    let json = serde_json::to_vec_pretty(header)?;
    let len = u32::try_from(json.len()).expect("header < 4GB");
    out.write_all(&len.to_le_bytes())?;
    out.write_all(&json)?;
    Ok(())
}

/// Read and validate the file header, returning the deserialized struct.
///
/// # Errors
///
/// Returns [`ReadError`] if reading fails ([`ReadError::Io`]), the magic bytes do not
/// match [`MAGIC`] ([`ReadError::BadMagic`]), the declared length exceeds
/// [`MAX_HEADER_BYTES`] ([`ReadError::HeaderTooLarge`]), JSON deserialization fails
/// ([`ReadError::Json`]), or `format_version` differs from [`FORMAT_VERSION`]
/// ([`ReadError::UnsupportedVersion`]).
pub fn read_file_header<R: std::io::Read>(input: &mut R) -> Result<LogHeader, ReadError> {
    let mut magic = [0u8; 21];
    input.read_exact(&mut magic)?;
    if &magic != MAGIC {
        return Err(ReadError::BadMagic(magic));
    }
    let mut len_bytes = [0u8; 4];
    input.read_exact(&mut len_bytes)?;
    let len = u32::from_le_bytes(len_bytes);
    if len > MAX_HEADER_BYTES {
        return Err(ReadError::HeaderTooLarge(len));
    }
    let len = len as usize;
    let mut json = vec![0u8; len];
    input.read_exact(&mut json)?;
    let header: LogHeader = serde_json::from_slice(&json)?;
    if header.format_version != FORMAT_VERSION {
        return Err(ReadError::UnsupportedVersion(header.format_version));
    }
    Ok(header)
}

/// Append one histogram record to `out`, encoding `histogram` as HDR v2 binary.
///
/// The record body's fixed prefix (`kind + unix_micros + side + op + samples_count`)
/// occupies [`HISTOGRAM_RECORD_FIXED_BYTES`] bytes; the rest is the HDR blob.
///
/// # Errors
///
/// Returns [`WriteError::Hdr`] if HDR v2 serialization fails, or [`WriteError::Io`]
/// if writing to `out` fails.
///
/// # Panics
///
/// Panics if the encoded record body exceeds `u32::MAX` bytes.
pub fn write_histogram_record<W: std::io::Write>(
    out: &mut W,
    unix_micros: u64,
    side: Side,
    op: MetadataOp,
    histogram: &hdrhistogram::Histogram<u64>,
) -> Result<(), WriteError> {
    use hdrhistogram::serialization::{Serializer, V2Serializer};
    let mut blob: Vec<u8> = Vec::new();
    let mut serializer = V2Serializer::new();
    serializer
        .serialize(histogram, &mut blob)
        .map_err(|e| WriteError::Hdr(format!("{e:?}")))?;
    let rec_len = u32::try_from(HISTOGRAM_RECORD_FIXED_BYTES + blob.len()).expect("record < 4GB");
    out.write_all(&rec_len.to_le_bytes())?;
    out.write_all(&[RecordKind::Histogram as u8])?;
    out.write_all(&unix_micros.to_le_bytes())?;
    out.write_all(&[side as u8])?;
    out.write_all(&[op as u8])?;
    out.write_all(&histogram.len().to_le_bytes())?;
    out.write_all(&blob)?;
    Ok(())
}

/// Append one progress record to `out`.
///
/// The body is the kind byte plus an 8-byte timestamp followed by an opaque JSON
/// payload — readers pass `json` through to a `serde_json::from_slice` of their choice.
///
/// # Errors
///
/// Returns [`WriteError::Io`] if writing to `out` fails.
///
/// # Panics
///
/// Panics if the encoded record body exceeds `u32::MAX` bytes.
pub fn write_progress_record<W: std::io::Write>(
    out: &mut W,
    unix_micros: u64,
    json: &[u8],
) -> Result<(), WriteError> {
    let rec_len = u32::try_from(PROGRESS_RECORD_FIXED_BYTES + json.len()).expect("record < 4GB");
    out.write_all(&rec_len.to_le_bytes())?;
    out.write_all(&[RecordKind::Progress as u8])?;
    out.write_all(&unix_micros.to_le_bytes())?;
    out.write_all(json)?;
    Ok(())
}

/// Read one record from `input`.
///
/// Returns `Ok(None)` at EOF *or* on truncation (partial-record tail): the caller
/// treats this as "stop cleanly, every prior record is valid".
///
/// # Errors
///
/// Returns [`ReadError`] on a non-EOF I/O failure ([`ReadError::Io`]), a record
/// length exceeding [`MAX_RECORD_BYTES`] ([`ReadError::RecordTooLarge`]), an invalid
/// discriminant ([`ReadError::BadRecordKind`], [`ReadError::BadSide`],
/// [`ReadError::BadOp`]), or HDR v2 deserialization failure ([`ReadError::Hdr`]).
pub fn read_record<R: std::io::Read>(input: &mut R) -> Result<Option<Record>, ReadError> {
    let mut len_bytes = [0u8; 4];
    match input.read_exact(&mut len_bytes) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(e) => return Err(ReadError::Io(e)),
    }
    let rec_len = u32::from_le_bytes(len_bytes);
    if rec_len > MAX_RECORD_BYTES {
        return Err(ReadError::RecordTooLarge(rec_len));
    }
    let rec_len = rec_len as usize;
    // every record body starts with at least kind(1) + unix_micros(8); a
    // shorter prefix is either truncation or corruption — bail without
    // erroring so callers preserve any earlier good records.
    if rec_len < PROGRESS_RECORD_FIXED_BYTES {
        return Ok(None);
    }
    let mut body = vec![0u8; rec_len];
    if let Err(e) = input.read_exact(&mut body) {
        if e.kind() == std::io::ErrorKind::UnexpectedEof {
            return Ok(None);
        }
        return Err(ReadError::Io(e));
    }
    let &[kind, ts0, ts1, ts2, ts3, ts4, ts5, ts6, ts7, ref rest @ ..] = body.as_slice() else {
        return Ok(None);
    };
    let unix_micros = u64::from_le_bytes([ts0, ts1, ts2, ts3, ts4, ts5, ts6, ts7]);
    match kind {
        k if k == RecordKind::Histogram as u8 => {
            let &[
                side_byte,
                op_byte,
                s0,
                s1,
                s2,
                s3,
                s4,
                s5,
                s6,
                s7,
                ref blob @ ..,
            ] = rest
            else {
                return Ok(None);
            };
            let side = match side_byte {
                0 => Side::Source,
                1 => Side::Destination,
                x => return Err(ReadError::BadSide(x)),
            };
            let op = match op_byte {
                0 => MetadataOp::Stat,
                1 => MetadataOp::ReadLink,
                2 => MetadataOp::MkDir,
                3 => MetadataOp::RmDir,
                4 => MetadataOp::Unlink,
                5 => MetadataOp::HardLink,
                6 => MetadataOp::Symlink,
                7 => MetadataOp::Chmod,
                8 => MetadataOp::OpenCreate,
                x => return Err(ReadError::BadOp(x)),
            };
            let samples_count = u64::from_le_bytes([s0, s1, s2, s3, s4, s5, s6, s7]);
            let mut deserializer = hdrhistogram::serialization::Deserializer::new();
            let mut blob_cursor = std::io::Cursor::new(blob);
            let histogram: hdrhistogram::Histogram<u64> = deserializer
                .deserialize(&mut blob_cursor)
                .map_err(|e| ReadError::Hdr(format!("{e:?}")))?;
            Ok(Some(Record::Histogram(HistogramRecord {
                unix_micros,
                side,
                op,
                samples_count,
                histogram,
            })))
        }
        k if k == RecordKind::Progress as u8 => {
            let json = rest.to_vec();
            Ok(Some(Record::Progress(ProgressRecord { unix_micros, json })))
        }
        x => Err(ReadError::BadRecordKind(x)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_header() -> LogHeader {
        LogHeader {
            format_version: FORMAT_VERSION,
            tool: "rcp".to_string(),
            tool_version: "0.32.0".to_string(),
            hostname: "test-host".to_string(),
            pid: 12345,
            start_unix_micros: 1_700_000_000_000_000,
            snapshot_interval_micros: 1_000_000,
            auto_meta: AutoMetaSnapshot {
                initial_cwnd: 1,
                min_cwnd: 1,
                max_cwnd: 4096,
                alpha: 1.3,
                beta: 1.8,
                increase_step: 1,
                decrease_step: 1,
                baseline_percentile: 0.1,
                current_percentile: 0.5,
                long_window_micros: 10_000_000,
                short_window_micros: 1_000_000,
                tick_interval_micros: 50_000,
            },
            hdr: HdrSnapshot {
                lowest_discernible_micros: 1,
                highest_trackable_micros: 3_600_000_000,
                significant_figures: 3,
                unit: "microseconds".to_string(),
            },
            unit_labels: vec![
                UnitLabel {
                    side: 0,
                    op: 0,
                    label: "src-stat".into(),
                },
                UnitLabel {
                    side: 1,
                    op: 0,
                    label: "dst-stat".into(),
                },
            ],
        }
    }

    fn unwrap_histogram(record: Record) -> HistogramRecord {
        match record {
            Record::Histogram(h) => h,
            Record::Progress(_) => panic!("expected Histogram, got Progress"),
        }
    }

    fn unwrap_progress(record: Record) -> ProgressRecord {
        match record {
            Record::Histogram(_) => panic!("expected Progress, got Histogram"),
            Record::Progress(p) => p,
        }
    }

    #[test]
    fn header_serde_roundtrip() {
        let h = sample_header();
        let bytes = serde_json::to_vec(&h).unwrap();
        let h2: LogHeader = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(h, h2);
    }

    #[test]
    fn header_tolerates_unknown_top_level_keys() {
        // Forward-compat: a future writer adding `extra: { ... }` must not
        // break older readers. serde's default is to error on unknown
        // fields; we explicitly need the lenient behavior.
        let json = r#"{
            "format_version": 2,
            "tool": "rcp",
            "tool_version": "0.32.0",
            "hostname": "h",
            "pid": 1,
            "start_unix_micros": 0,
            "snapshot_interval_micros": 1000000,
            "auto_meta": {
                "initial_cwnd": 1, "min_cwnd": 1, "max_cwnd": 4096,
                "alpha": 1.3, "beta": 1.8,
                "increase_step": 1, "decrease_step": 1,
                "baseline_percentile": 0.1, "current_percentile": 0.5,
                "long_window_micros": 10000000, "short_window_micros": 1000000,
                "tick_interval_micros": 50000
            },
            "hdr": {
                "lowest_discernible_micros": 1,
                "highest_trackable_micros": 3600000000,
                "significant_figures": 3, "unit": "microseconds"
            },
            "unit_labels": [],
            "extra": { "future_key": 42 }
        }"#;
        let parsed: LogHeader = serde_json::from_str(json).expect("must tolerate unknown keys");
        assert_eq!(parsed.format_version, FORMAT_VERSION);
    }

    #[test]
    fn write_and_read_file_with_two_histogram_records_roundtrips() {
        let mut buf: Vec<u8> = Vec::new();
        let header = sample_header();
        write_file_header(&mut buf, &header).unwrap();
        let mut h1 = hdrhistogram::Histogram::<u64>::new_with_bounds(1, 1_000_000, 3).unwrap();
        h1.record(100).unwrap();
        h1.record(200).unwrap();
        write_histogram_record(
            &mut buf,
            1_700_000_000_500_000,
            Side::Source,
            MetadataOp::Stat,
            &h1,
        )
        .unwrap();
        let mut h2 = hdrhistogram::Histogram::<u64>::new_with_bounds(1, 1_000_000, 3).unwrap();
        h2.record(300).unwrap();
        write_histogram_record(
            &mut buf,
            1_700_000_001_500_000,
            Side::Destination,
            MetadataOp::MkDir,
            &h2,
        )
        .unwrap();

        let mut cursor = std::io::Cursor::new(&buf);
        let parsed_header = read_file_header(&mut cursor).unwrap();
        assert_eq!(parsed_header, header);
        let r1 = unwrap_histogram(read_record(&mut cursor).unwrap().expect("first record"));
        assert_eq!(r1.unix_micros, 1_700_000_000_500_000);
        assert_eq!(r1.side, Side::Source);
        assert_eq!(r1.op, MetadataOp::Stat);
        assert_eq!(r1.samples_count, 2);
        let r2 = unwrap_histogram(read_record(&mut cursor).unwrap().expect("second record"));
        assert_eq!(r2.side, Side::Destination);
        assert_eq!(r2.op, MetadataOp::MkDir);
        assert_eq!(r2.samples_count, 1);
        // EOF after last record returns Ok(None).
        assert!(read_record(&mut cursor).unwrap().is_none());
    }

    #[test]
    fn write_and_read_progress_record_roundtrips() {
        let mut buf: Vec<u8> = Vec::new();
        write_file_header(&mut buf, &sample_header()).unwrap();
        let payload = br#"{"ops_started":3,"ops_finished":2,"bytes_copied":1024}"#;
        write_progress_record(&mut buf, 1_700_000_002_000_000, payload).unwrap();

        let mut cursor = std::io::Cursor::new(&buf);
        let _ = read_file_header(&mut cursor).unwrap();
        let rec = unwrap_progress(read_record(&mut cursor).unwrap().expect("progress record"));
        assert_eq!(rec.unix_micros, 1_700_000_002_000_000);
        assert_eq!(rec.json, payload);
        assert!(read_record(&mut cursor).unwrap().is_none());
    }

    #[test]
    fn mixed_record_stream_preserves_order() {
        // Interleave histogram + progress + histogram records and verify
        // that read_record returns them in write order with the right
        // variants. This is the offline-correlation contract: each
        // record's timestamp + variant lets a reader reconstruct what
        // was happening at any point in the run.
        let mut buf: Vec<u8> = Vec::new();
        write_file_header(&mut buf, &sample_header()).unwrap();
        let mut h = hdrhistogram::Histogram::<u64>::new_with_bounds(1, 1_000_000, 3).unwrap();
        h.record(50).unwrap();
        write_histogram_record(&mut buf, 10, Side::Source, MetadataOp::Stat, &h).unwrap();
        write_progress_record(&mut buf, 20, br#"{"files_copied":7}"#).unwrap();
        write_histogram_record(&mut buf, 30, Side::Destination, MetadataOp::MkDir, &h).unwrap();

        let mut cursor = std::io::Cursor::new(&buf);
        let _ = read_file_header(&mut cursor).unwrap();
        let r1 = unwrap_histogram(read_record(&mut cursor).unwrap().unwrap());
        assert_eq!(r1.unix_micros, 10);
        assert_eq!(r1.side, Side::Source);
        let r2 = unwrap_progress(read_record(&mut cursor).unwrap().unwrap());
        assert_eq!(r2.unix_micros, 20);
        assert_eq!(r2.json, br#"{"files_copied":7}"#);
        let r3 = unwrap_histogram(read_record(&mut cursor).unwrap().unwrap());
        assert_eq!(r3.unix_micros, 30);
        assert_eq!(r3.side, Side::Destination);
        assert!(read_record(&mut cursor).unwrap().is_none());
    }

    #[test]
    fn read_record_rejects_unknown_kind() {
        let mut buf: Vec<u8> = Vec::new();
        write_file_header(&mut buf, &sample_header()).unwrap();
        // hand-craft a record with kind byte 99
        let body: [u8; 9] = [99, 1, 0, 0, 0, 0, 0, 0, 0]; // kind=99, ts=1
        let rec_len = u32::try_from(body.len()).unwrap();
        buf.extend_from_slice(&rec_len.to_le_bytes());
        buf.extend_from_slice(&body);
        let mut cursor = std::io::Cursor::new(&buf);
        let _ = read_file_header(&mut cursor).unwrap();
        let err = read_record(&mut cursor).unwrap_err();
        assert!(
            matches!(err, ReadError::BadRecordKind(99)),
            "expected BadRecordKind(99), got: {err:?}",
        );
    }

    #[test]
    fn read_record_returns_none_on_truncated_tail() {
        // Process killed mid-write: file ends inside a record. The reader
        // must detect the truncation via the length prefix and return
        // Ok(None) so callers can recover all complete records.
        let mut buf: Vec<u8> = Vec::new();
        let header = sample_header();
        write_file_header(&mut buf, &header).unwrap();
        let mut h = hdrhistogram::Histogram::<u64>::new_with_bounds(1, 1_000_000, 3).unwrap();
        h.record(100).unwrap();
        write_histogram_record(&mut buf, 0, Side::Source, MetadataOp::Stat, &h).unwrap();
        // Truncate: drop the last 5 bytes.
        buf.truncate(buf.len() - 5);
        let mut cursor = std::io::Cursor::new(&buf);
        let _ = read_file_header(&mut cursor).unwrap();
        // Truncation manifests on read_record: it must return Ok(None),
        // not an error.
        assert!(read_record(&mut cursor).unwrap().is_none());
    }

    #[test]
    fn read_file_header_rejects_bad_magic() {
        let mut buf: Vec<u8> = Vec::new();
        buf.extend_from_slice(b"NOT-THE-RIGHT-MAGIC!!"); // 21 bytes
        let mut cursor = std::io::Cursor::new(&buf);
        assert!(read_file_header(&mut cursor).is_err());
    }

    #[test]
    fn read_file_header_rejects_v1_magic() {
        // Regression: the V1 magic must not be silently accepted now
        // that we've bumped to V2 — record layouts differ.
        let mut buf: Vec<u8> = Vec::new();
        buf.extend_from_slice(b"RCP-AUTOMETA-HIST-V1\n");
        let mut cursor = std::io::Cursor::new(&buf);
        let err = read_file_header(&mut cursor).unwrap_err();
        assert!(matches!(err, ReadError::BadMagic(_)), "got: {err:?}");
    }

    #[test]
    fn read_file_header_rejects_excessive_length() {
        let mut buf: Vec<u8> = Vec::new();
        buf.extend_from_slice(MAGIC);
        // pretend the header is 100 MiB
        buf.extend_from_slice(&(100u32 * 1024 * 1024).to_le_bytes());
        // append a few bytes of "header" so the read doesn't simply EOF
        buf.extend_from_slice(b"{ \"format_version\": 2 }");
        let mut cursor = std::io::Cursor::new(&buf);
        let err = read_file_header(&mut cursor).unwrap_err();
        assert!(
            matches!(err, ReadError::HeaderTooLarge(_)),
            "expected HeaderTooLarge, got: {err:?}",
        );
    }

    #[test]
    fn read_record_rejects_excessive_length() {
        let mut buf: Vec<u8> = Vec::new();
        write_file_header(&mut buf, &sample_header()).unwrap();
        // append a record with claimed length 100 MiB
        buf.extend_from_slice(&(100u32 * 1024 * 1024).to_le_bytes());
        // some bytes; the read will hit the cap before allocating
        buf.extend_from_slice(&[0u8; 32]);
        let mut cursor = std::io::Cursor::new(&buf);
        let _ = read_file_header(&mut cursor).unwrap();
        let err = read_record(&mut cursor).unwrap_err();
        assert!(
            matches!(err, ReadError::RecordTooLarge(_)),
            "expected RecordTooLarge, got: {err:?}",
        );
    }
}
