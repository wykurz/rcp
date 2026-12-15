//! Parses the displayed CLI summary for integration-test assertions.
//!
//! Byte totals remain text because IEC formatting rounds larger values. They cannot be decoded
//! into the exact byte totals represented by the production summary type.

#[derive(Debug, Default)]
pub(crate) struct DisplayedSummary {
    pub bytes_copied: String,
    pub files_copied: usize,
    pub symlinks_created: usize,
    pub directories_created: usize,
    pub files_unchanged: usize,
    pub symlinks_unchanged: usize,
    pub directories_unchanged: usize,
    pub files_skipped: usize,
    pub symlinks_skipped: usize,
    pub directories_skipped: usize,
    pub specials_skipped: usize,
    pub rm_summary: DisplayedRemovalSummary,
}

#[derive(Debug, Default)]
pub(crate) struct DisplayedRemovalSummary {
    pub bytes_removed: String,
    pub files_removed: usize,
    pub symlinks_removed: usize,
    pub directories_removed: usize,
    pub files_skipped: usize,
    pub symlinks_skipped: usize,
    pub directories_skipped: usize,
}

#[derive(Clone, Copy)]
enum Section {
    Copy,
    Delete,
}

pub(crate) fn parse_summary_from_output(output: &std::process::Output) -> Option<DisplayedSummary> {
    let stdout = String::from_utf8_lossy(&output.stdout);
    let mut summary = DisplayedSummary::default();
    let mut section = None;
    let mut found_any = false;
    for line in stdout.lines() {
        match line {
            "copy:" => {
                section = Some(Section::Copy);
                continue;
            }
            "delete:" => {
                section = Some(Section::Delete);
                continue;
            }
            _ => {}
        }
        let Some((key, value)) = line.split_once(": ") else {
            continue;
        };
        if let Some(target) = match (section, key) {
            (Some(Section::Copy), "bytes copied") => Some(&mut summary.bytes_copied),
            (Some(Section::Delete), "bytes removed") => Some(&mut summary.rm_summary.bytes_removed),
            _ => None,
        } {
            value.clone_into(target);
            found_any = true;
        } else if let Some(target) = match (section, key) {
            (Some(Section::Copy), "files copied") => Some(&mut summary.files_copied),
            (Some(Section::Copy), "symlinks created") => Some(&mut summary.symlinks_created),
            (Some(Section::Copy), "directories created") => Some(&mut summary.directories_created),
            (Some(Section::Copy), "files unchanged") => Some(&mut summary.files_unchanged),
            (Some(Section::Copy), "symlinks unchanged") => Some(&mut summary.symlinks_unchanged),
            (Some(Section::Copy), "directories unchanged") => {
                Some(&mut summary.directories_unchanged)
            }
            (Some(Section::Copy), "files skipped") => Some(&mut summary.files_skipped),
            (Some(Section::Copy), "symlinks skipped") => Some(&mut summary.symlinks_skipped),
            (Some(Section::Copy), "directories skipped") => Some(&mut summary.directories_skipped),
            (Some(Section::Copy), "specials skipped") => Some(&mut summary.specials_skipped),
            (Some(Section::Delete), "files removed") => Some(&mut summary.rm_summary.files_removed),
            (Some(Section::Delete), "symlinks removed") => {
                Some(&mut summary.rm_summary.symlinks_removed)
            }
            (Some(Section::Delete), "directories removed") => {
                Some(&mut summary.rm_summary.directories_removed)
            }
            (Some(Section::Delete), "files skipped") => Some(&mut summary.rm_summary.files_skipped),
            (Some(Section::Delete), "symlinks skipped") => {
                Some(&mut summary.rm_summary.symlinks_skipped)
            }
            (Some(Section::Delete), "directories skipped") => {
                Some(&mut summary.rm_summary.directories_skipped)
            }
            _ => None,
        } {
            *target = value.parse().ok()?;
            found_any = true;
        }
    }
    found_any.then_some(summary)
}
