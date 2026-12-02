//! Writes per-test TLA+ trace files for the replay suite.

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

use serde_json::Value;

static NEXT_TRACE_SEQ: AtomicU64 = AtomicU64::new(1);

/// Return the output directory when `RCP_TLA_TRACE_DIR` is configured.
pub(crate) fn trace_output_dir() -> Option<PathBuf> {
    std::env::var_os("RCP_TLA_TRACE_DIR")
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
}

/// Write a serialized TLA+ trace JSON payload atomically into `RCP_TLA_TRACE_DIR` if enabled.
pub(crate) fn write_trace_if_enabled(prefix: &str, scenario: &str, payload: &Value) {
    let Some(dir) = trace_output_dir() else {
        return;
    };
    std::fs::create_dir_all(&dir).unwrap_or_else(|err| {
        panic!(
            "failed creating RCP_TLA_TRACE_DIR {}: {err:#}",
            dir.display()
        )
    });
    let pid = std::process::id();
    let seq = NEXT_TRACE_SEQ.fetch_add(1, Ordering::Relaxed);
    let sanitized: String = scenario
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '_' || c == '-' {
                c
            } else {
                '_'
            }
        })
        .collect();
    let final_path = dir.join(format!("{prefix}-{sanitized}-{pid}-{seq}.json"));
    let tmp_path = dir.join(format!(".{prefix}-{sanitized}-{pid}-{seq}.tmp"));
    let encoded = serde_json::to_string_pretty(payload).expect("serialize TLA+ trace JSON");
    std::fs::write(&tmp_path, encoded)
        .unwrap_or_else(|err| panic!("failed writing {}: {err:#}", tmp_path.display()));
    std::fs::rename(&tmp_path, &final_path).unwrap_or_else(|err| {
        panic!(
            "failed renaming {} -> {}: {err:#}",
            tmp_path.display(),
            final_path.display()
        )
    });
}
