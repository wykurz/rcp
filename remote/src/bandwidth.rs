//! Parsing and representation for `--remote-bandwidth-limit`.
//!
//! Accepts byte rates using SI/IEC units with an optional trailing `/s` (`100MiB`, `100MiB/s`,
//! `50MB/s`, `500KiB`, or plain bytes/sec) as well as unambiguous bit-rate suffixes (`1Gbps`,
//! `500Mbps`, `100Mbit/s`, `1Gibps`, `500kbps`), dividing bit rates by 8. Bare `b` vs `B` byte
//! units (such as `100mb` or `100MB/s`) are always treated as bytes per second for consistency
//! with other size flags; bit rates require `bps`, `bit`, or `bit/s`. Ambiguous `*Bps`/`*BPS`
//! suffixes (such as `100MBps`) are rejected with guidance. Passing `0` disables throttling.

use std::fmt;
use std::num::NonZeroU64;
use std::str::FromStr;

/// Aggregate source-to-destination throughput limit configured by `--remote-bandwidth-limit`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum BandwidthLimit {
    /// No throughput limit (`0` or omitted).
    #[default]
    Unlimited,
    /// Maximum aggregate bytes per second across source data streams.
    BytesPerSec(NonZeroU64),
}

impl BandwidthLimit {
    /// Returns the configured limit in bytes per second, or `None` when unlimited.
    #[must_use]
    pub const fn bytes_per_sec(self) -> Option<NonZeroU64> {
        match self {
            Self::Unlimited => None,
            Self::BytesPerSec(rate) => Some(rate),
        }
    }
}

impl fmt::Display for BandwidthLimit {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unlimited => f.write_str("0"),
            Self::BytesPerSec(rate) => write!(f, "{rate}"),
        }
    }
}

/// Recognized SI/IEC unit prefixes (case-insensitive) for both byte and bit rate suffixes.
fn prefix_multiplier(prefix_lower: &str) -> Option<u128> {
    match prefix_lower {
        "" => Some(1),
        "k" => Some(1_000),
        "ki" => Some(1_024),
        "m" => Some(1_000_000),
        "mi" => Some(1_024u128.pow(2)),
        "g" => Some(1_000_000_000),
        "gi" => Some(1_024u128.pow(3)),
        "t" => Some(1_000_000_000_000),
        "ti" => Some(1_024u128.pow(4)),
        "p" => Some(1_000_000_000_000_000),
        "pi" => Some(1_024u128.pow(5)),
        "e" => Some(1_000_000_000_000_000_000),
        "ei" => Some(1_024u128.pow(6)),
        _ => None,
    }
}

enum RateUnit {
    /// Byte-rate unit (`""`, `B`, `KiB`, `MB`, `GiB`, etc., with optional trailing `/s`).
    Bytes(u128),
    /// Unambiguous bit-rate unit (`*bps` with lowercase `b`, or `*bit`/`*bits`/`*bit/s`/`*bits/s`).
    Bits(u128),
    /// Ambiguous `*Bps`/`*BPS` unit (uppercase `B` could mean bytes or bits).
    Ambiguous,
}

/// Classify a trimmed unit suffix into byte rate, bit rate, or ambiguous `*Bps`.
///
/// Unambiguous `bit`/`bits`/`bit/s`/`bits/s` suffixes match case-insensitively. For `*bps`,
/// lowercase `bps` (`Mbps`, `1Gbps`, `500kbps`) is parsed as bits per second, while uppercase
/// forms (`MBps`, `GBps`, `Bps`, `MBPS`) are rejected as ambiguous so a user intending bytes/sec
/// is never silently throttled to 1/8th the requested rate. Byte-rate units accept a single
/// optional trailing `/s` (case-insensitive) and match SI/IEC prefixes with or without `B`.
fn classify_unit(unit: &str) -> Option<RateUnit> {
    let lower = unit.to_ascii_lowercase();
    for suffix in ["bits/s", "bit/s", "bits", "bit"] {
        if let Some(prefix) = lower.strip_suffix(suffix)
            && let Some(mult) = prefix_multiplier(prefix)
        {
            return Some(RateUnit::Bits(mult));
        }
    }
    if let Some(prefix) = lower.strip_suffix("bps")
        && let Some(mult) = prefix_multiplier(prefix)
    {
        if unit.ends_with("bps") {
            return Some(RateUnit::Bits(mult));
        }
        return Some(RateUnit::Ambiguous);
    }
    let byte_base = lower
        .strip_suffix("/s")
        .map_or(lower.as_str(), str::trim_end);
    if byte_base.is_empty() {
        return Some(RateUnit::Bytes(1));
    }
    if let Some(prefix) = byte_base.strip_suffix('b')
        && let Some(mult) = prefix_multiplier(prefix)
    {
        return Some(RateUnit::Bytes(mult));
    }
    prefix_multiplier(byte_base).map(RateUnit::Bytes)
}

/// Split a trimmed string into a leading unsigned decimal token (digits with at most one `.`) and
/// the trimmed unit suffix.
fn split_number_and_unit(input: &str) -> Option<(&str, &str)> {
    let num_end = input
        .bytes()
        .take_while(|b| b.is_ascii_digit() || *b == b'.')
        .count();
    if num_end == 0 {
        return None;
    }
    let num = &input[..num_end];
    let unit = input[num_end..].trim();
    Some((num, unit))
}

/// Parse an unsigned decimal string (`123` or `12.34`) multiplied by `multiplier` using exact
/// integer arithmetic, returning `(scaled_value, is_nonzero_input)`.
fn parse_scaled_decimal(num: &str, multiplier: u128) -> Result<(u128, bool), String> {
    let (int_str, frac_str) = match num.split_once('.') {
        Some((i, f)) => {
            if i.is_empty() || f.is_empty() || f.contains('.') {
                return Err(format!("invalid numeric value '{num}'"));
            }
            (i, f)
        }
        None => (num, ""),
    };
    if !int_str.bytes().all(|b| b.is_ascii_digit()) || !frac_str.bytes().all(|b| b.is_ascii_digit())
    {
        return Err(format!("invalid numeric value '{num}'"));
    }
    let is_nonzero_input =
        int_str.bytes().any(|b| b != b'0') || frac_str.bytes().any(|b| b != b'0');
    let int_part: u128 = int_str
        .parse()
        // `int_str` is validated non-empty ASCII digits, so `parse::<u128>()` can only overflow
        .map_err(|_overflow| format!("bandwidth limit '{num}' overflows maximum supported rate"))?;
    let int_scaled = int_part
        .checked_mul(multiplier)
        .ok_or_else(|| format!("bandwidth limit '{num}' overflows maximum supported rate"))?;
    // trim trailing fractional zeros and cap precision at 18 digits (10^18 * EiB < u128::MAX) so
    // `10u128.pow(digits)` and `frac_part * multiplier` never overflow
    let frac_trimmed = frac_str.trim_end_matches('0');
    let frac_scaled = if frac_trimmed.is_empty() {
        0
    } else {
        let capped = &frac_trimmed[..frac_trimmed.len().min(18)];
        let frac_part: u128 = capped
            .parse()
            .map_err(|err| format!("invalid fractional value in '{num}': {err}"))?;
        let scale = 10u128.pow(u32::try_from(capped.len()).unwrap_or(18));
        frac_part
            .checked_mul(multiplier)
            .map(|v| v / scale)
            .ok_or_else(|| format!("bandwidth limit '{num}' overflows maximum supported rate"))?
    };
    let total = int_scaled
        .checked_add(frac_scaled)
        .ok_or_else(|| format!("bandwidth limit '{num}' overflows maximum supported rate"))?;
    Ok((total, is_nonzero_input))
}

impl FromStr for BandwidthLimit {
    type Err = String;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Err("bandwidth limit cannot be empty".to_string());
        }
        if trimmed.starts_with('-') {
            return Err(format!(
                "invalid bandwidth limit '{raw}': must be non-negative (or 0 to disable)"
            ));
        }
        if trimmed.starts_with('+') {
            return Err(format!(
                "invalid bandwidth limit '{raw}': unexpected leading '+' \
                 (expected e.g. '100MiB/s', '50MB', '500Mbps', '1Gbps', or '0' to disable)"
            ));
        }
        let Some((num, unit)) = split_number_and_unit(trimmed) else {
            return Err(format!(
                "invalid bandwidth limit '{raw}': expected a numeric rate \
                 (e.g. '100MiB/s', '50MB', '500Mbps', '1Gbps', or '0' to disable)"
            ));
        };
        let (is_nonzero_input, bytes_per_sec) = match classify_unit(unit) {
            Some(RateUnit::Bytes(mult)) => {
                let (bytes, nonzero) = parse_scaled_decimal(num, mult)?;
                (nonzero, bytes)
            }
            Some(RateUnit::Bits(mult)) => {
                let (bits, nonzero) = parse_scaled_decimal(num, mult)?;
                (nonzero, bits / 8)
            }
            Some(RateUnit::Ambiguous) => {
                return Err(format!(
                    "invalid bandwidth limit '{raw}': ambiguous unit '{unit}' \
                     (use e.g. '100MB/s' for bytes per second or '100Mbps' for bits per second)"
                ));
            }
            None => {
                return Err(format!(
                    "invalid bandwidth limit '{raw}': unrecognized unit '{unit}' \
                     (expected e.g. '100MiB/s', '50MB', '500Mbps', '1Gbps', or '0' to disable)"
                ));
            }
        };
        if !is_nonzero_input {
            return Ok(Self::Unlimited);
        }
        let bytes_u64 = u64::try_from(bytes_per_sec)
            // `TryFromIntError` on unsigned `u128 -> u64` carries no info beyond overflow
            .map_err(|_overflow| {
                format!("bandwidth limit '{raw}' overflows maximum supported rate")
            })?;
        match NonZeroU64::new(bytes_u64) {
            Some(rate) => Ok(Self::BytesPerSec(rate)),
            None => Err(format!(
                "invalid bandwidth limit '{raw}': must be at least 1 B/s (8 bps), or 0 to disable"
            )),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(s: &str) -> Result<Option<u64>, String> {
        s.parse::<BandwidthLimit>()
            .map(|limit| limit.bytes_per_sec().map(NonZeroU64::get))
    }

    #[test]
    fn parses_zero_as_unlimited() {
        for input in [
            "0", "0.0", "0B", "0B/s", "0.0B/s", "0MiB", "0MiB/s", "0bps", "0Mbps", "0.0Gbps",
            "0Mbit/s",
        ] {
            assert_eq!(parse(input), Ok(None), "input={input:?}");
        }
    }

    #[test]
    fn parses_byte_rates_with_and_without_per_second_suffix() {
        assert_eq!(parse("1"), Ok(Some(1)));
        assert_eq!(parse("10485760"), Ok(Some(10_485_760)));
        assert_eq!(parse("10485760/s"), Ok(Some(10_485_760)));
        assert_eq!(parse("500KiB"), Ok(Some(500 * 1024)));
        assert_eq!(parse("500KiB/s"), Ok(Some(500 * 1024)));
        assert_eq!(parse("100MiB"), Ok(Some(100 * 1024 * 1024)));
        assert_eq!(parse("100MiB/s"), Ok(Some(100 * 1024 * 1024)));
        assert_eq!(parse("100 MiB/s"), Ok(Some(100 * 1024 * 1024)));
        assert_eq!(parse("100MB"), Ok(Some(100_000_000)));
        assert_eq!(parse("100MB/s"), Ok(Some(100_000_000)));
        assert_eq!(parse("100MB/S"), Ok(Some(100_000_000)));
        assert_eq!(parse("100M"), Ok(Some(100_000_000)));
        assert_eq!(parse("100mb"), Ok(Some(100_000_000)));
        assert_eq!(parse("1.15GB/s"), Ok(Some(1_150_000_000)));
        assert_eq!(parse("1.5GiB/s"), Ok(Some(1_610_612_736)));
        assert_eq!(parse("15EiB/s"), Ok(Some(15 * 1024u64.pow(6))));
        assert_eq!(parse(&u64::MAX.to_string()), Ok(Some(u64::MAX)));
    }

    #[test]
    fn parses_unambiguous_bit_rates_divided_by_eight() {
        assert_eq!(parse("8bps"), Ok(Some(1)));
        assert_eq!(parse("8bit/s"), Ok(Some(1)));
        assert_eq!(parse("800bps"), Ok(Some(100)));
        assert_eq!(parse("800kbps"), Ok(Some(100_000)));
        assert_eq!(parse("800Kbps"), Ok(Some(100_000)));
        assert_eq!(parse("100Mbps"), Ok(Some(12_500_000)));
        assert_eq!(parse("100mbps"), Ok(Some(12_500_000)));
        assert_eq!(parse("100Mbit/s"), Ok(Some(12_500_000)));
        assert_eq!(parse("100MBIT/S"), Ok(Some(12_500_000)));
        assert_eq!(parse("100 Mbit/s"), Ok(Some(12_500_000)));
        assert_eq!(parse("1Gbps"), Ok(Some(125_000_000)));
        assert_eq!(parse("2.5Gbps"), Ok(Some(312_500_000)));
        assert_eq!(parse("1Gibps"), Ok(Some(128 * 1024 * 1024)));
        assert_eq!(parse("1Gibit/s"), Ok(Some(128 * 1024 * 1024)));
        assert_eq!(parse("8Tbps"), Ok(Some(1_000_000_000_000)));
        assert_eq!(parse("8Tibps"), Ok(Some(1024u64.pow(4))));
    }

    #[test]
    fn rejects_invalid_overflow_and_sub_byte_nonzero_rates() {
        for input in [
            "",
            "   ",
            "/s",
            "-10MB/s",
            "-10Mbps",
            "abc",
            "100 000",
            "100Mbps/s",
            "100MB/s/s",
            "100MB/min",
            "0MBps",
            "100MBps",
            "100MiBps",
            "1GBps",
            "100Bps",
            "100MBPS",
            "+10MB/s",
            "+0.5B/s",
            "1bps",
            "7bps",
            "4bit/s",
            "0.001kbps",
            "0.5B",
            "0.5B/s",
            ".5GB/s",
            "1.GB/s",
            ".5Gbps",
            "1.Gbps",
            "1.2.3Mbps",
            "16EiB/s",
            "20EB/s",
            "18446744073709551616",
            "18446744073709551616B/s",
            "100000000000000000000000GB/s",
            "100000000000000000000000Gbps",
        ] {
            assert!(parse(input).is_err(), "expected error for {input:?}");
        }
        let err = parse("100MBps").unwrap_err();
        assert!(
            err.contains("ambiguous"),
            "expected ambiguity guidance for '100MBps', got: {err}"
        );
        let err = parse("0MBps").unwrap_err();
        assert!(
            err.contains("ambiguous"),
            "expected ambiguity guidance for '0MBps', got: {err}"
        );
        let err = parse("16EiB/s").unwrap_err();
        assert!(
            err.contains("overflow"),
            "expected overflow error for '16EiB/s', got: {err}"
        );
    }

    #[test]
    fn display_emits_canonical_bytes_per_sec() {
        assert_eq!(BandwidthLimit::Unlimited.to_string(), "0");
        let rate = "100Mbps".parse::<BandwidthLimit>().unwrap();
        assert_eq!(rate.to_string(), "12500000");
        assert_eq!(rate.to_string().parse::<BandwidthLimit>(), Ok(rate));
        let max_rate = BandwidthLimit::BytesPerSec(NonZeroU64::MAX);
        assert_eq!(max_rate.to_string(), u64::MAX.to_string());
        assert_eq!(max_rate.to_string().parse::<BandwidthLimit>(), Ok(max_rate));
    }
}
