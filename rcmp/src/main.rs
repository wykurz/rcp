//! CLI tool for comparing large filesets by metadata attributes and file content.

use anyhow::Result;
use clap::Parser;

/// Default comparison attributes for two-way comparisons.
const DEFAULT_COMPARE: &str = "f:mtime,size d:mtime l:mtime";

/// Default comparison attributes for `--is-subset` comparisons.
///
/// Omits directory metadata (`d:mtime`) because extra entries in `dst` modify parent directory
/// timestamps even when every entry in `src` matches.
const DEFAULT_SUBSET_COMPARE: &str = "f:mtime,size l:mtime";

#[derive(Parser, Debug, Clone)]
#[command(
    name = "rcmp",
    version,
    about = "Compare large filesets efficiently",
    long_about = "`rcmp` is a tool for comparing large filesets by metadata attributes and/or file content.

By default, comparison uses metadata (size and mtime) for speed. Add `content` in `--compare`
to perform byte-for-byte file comparison (`f:content`) or symlink target comparison (`l:content`).

By default, differences are printed to stdout. Use --log to write them to a file
instead, or --quiet to suppress stdout output.

EXIT CODES:
    0 - No differences found
    1 - Differences found
    2 - Errors occurred during comparison

EXAMPLES:
    # Compare two directories (differences printed to stdout)
    rcmp /foo /bar --progress --summary

    # Compare file contents byte-for-byte and symlink targets
    rcmp --compare='f:content l:content' /foo /bar --progress --summary

    # Verify that /foo is a subset of /bar (ignore extra entries in /bar)
    rcmp --is-subset /foo /bar --progress --summary

    # Compare and log differences to a file
    rcmp /foo /bar --progress --summary --log compare.log

    # Compare silently (only exit code)
    rcmp /foo /bar --quiet"
)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "clap CLI flags map directly to independent boolean options"
)]
struct Args {
    // Comparison options
    /// Attributes to compare when deciding if objects are "identical"
    ///
    /// The format is: "`<type1>:<attributes1> <type2>:<attributes2>` ..."
    /// Where `<type>` is one of: "f" (file), "d" (directory), "l" (symlink), "o" (other)
    /// And `<attributes>` is a comma separated list of: uid, gid, mode, size, mtime, ctime, content
    ///
    /// `content` compares regular file bytes (`f:content`, implying a size pre-check) or raw
    /// symlink target strings without dereferencing (`l:content`). `content` is not valid for
    /// directories (`d`) or other file types (`o`).
    ///
    /// Defaults to "f:mtime,size d:mtime l:mtime", or "f:mtime,size l:mtime" when --is-subset
    /// is set (skipping directory metadata checks unless overridden).
    ///
    /// Example: "f:mtime,ctime,mode,size d:mtime,ctime,mode l:mtime,ctime,mode"
    /// Example: "f:content l:content"
    #[arg(
        long,
        value_name = "SETTINGS",
        conflicts_with = "metadata_compare",
        help_heading = "Comparison options"
    )]
    compare: Option<String>,

    /// Deprecated alias for --compare
    #[arg(
        long,
        value_name = "SETTINGS",
        conflicts_with = "compare",
        help_heading = "Comparison options"
    )]
    metadata_compare: Option<String>,

    /// Verify that src is a subset of dst (one-way comparison)
    ///
    /// Ignores entries present only in dst (`src_missing`) without scanning dst directories.
    /// Unless --compare is specified explicitly, directory metadata (such as directory
    /// mtime) is not compared since extra entries in dst modify parent directory timestamps.
    #[arg(long, help_heading = "Comparison options")]
    is_subset: bool,

    /// Exit on first error
    #[arg(short = 'e', long = "fail-early", help_heading = "Comparison options")]
    fail_early: bool,

    /// Stop scanning a directory once it observes a mismatch. Comparisons already in progress
    /// can report further differences.
    #[arg(short = 'm', long = "exit-early", help_heading = "Comparison options")]
    exit_early: bool,

    /// When a directory is missing on one side, list its contents individually
    #[arg(long, help_heading = "Comparison options")]
    expand_missing: bool,

    /// Return non-zero exit code only if there were errors performing the comparison
    #[arg(long, help_heading = "Comparison options")]
    no_check: bool,

    /// File to store comparison output (instead of stdout)
    #[arg(long, value_name = "PATH", help_heading = "Comparison options")]
    log: Option<std::path::PathBuf>,

    // Filtering options
    /// Glob pattern for files to include (can be specified multiple times)
    ///
    /// Only files matching at least one include pattern will be compared. Patterns use glob
    /// syntax: * matches anything except /, ** matches anything including /, ? matches single
    /// char, [...] for character classes. Leading / anchors to source root, trailing / matches
    /// only directories. Simple patterns (like *.txt) apply to the source root itself;
    /// anchored patterns (like /src/**) match paths inside the source.
    #[arg(long, value_name = "PATTERN", action = clap::ArgAction::Append, help_heading = "Filtering")]
    include: Vec<String>,

    /// Glob pattern for files to exclude (can be specified multiple times)
    ///
    /// Files matching any exclude pattern will be skipped. Excludes are checked before includes.
    /// Simple patterns (like *.log) can exclude the source root itself; anchored patterns
    /// (like /build/) only match paths inside the source.
    #[arg(long, value_name = "PATTERN", action = clap::ArgAction::Append, help_heading = "Filtering")]
    exclude: Vec<String>,

    /// Read filter patterns from file
    #[arg(long, value_name = "PATH", conflicts_with_all = ["include", "exclude"], help_heading = "Filtering")]
    filter_file: Option<std::path::PathBuf>,

    /// Print summary at the end
    #[arg(long, help_heading = "Progress & output")]
    summary: bool,

    /// Quiet mode, suppress stdout output (errors and differences)
    ///
    /// Without --log, differences are printed to stdout. This flag suppresses that.
    /// When used with --log, differences are still written to the log file.
    #[arg(short = 'q', long = "quiet", help_heading = "Progress & output")]
    quiet: bool,

    /// Output format for differences and summary
    #[arg(
        long,
        default_value = "json",
        value_name = "FORMAT",
        help_heading = "Progress & output"
    )]
    output_format: common::OutputFormat,

    /// Chunk size used to calculate number of I/O per file
    ///
    /// Modifying this setting to a value > 0 is REQUIRED when using --iops-throttle.
    #[arg(
        long,
        default_value = "0",
        value_name = "SIZE",
        help_heading = "Performance & throttling"
    )]
    chunk_size: u64,

    #[command(flatten)]
    common: common::cli::CommonArgs,

    // ARGUMENTS
    /// File or directory to compare
    #[arg()]
    src: std::path::PathBuf,

    /// File or directory to compare
    #[arg()]
    dst: std::path::PathBuf,
}

impl Args {
    fn resolved_compare(&self) -> &str {
        self.compare
            .as_deref()
            .or(self.metadata_compare.as_deref())
            .unwrap_or(if self.is_subset {
                DEFAULT_SUBSET_COMPARE
            } else {
                DEFAULT_COMPARE
            })
    }
}

async fn async_main(args: Args) -> Result<common::cmp::Summary> {
    // build filter settings from CLI arguments
    let filter = common::filter::FilterSettings::from_args(
        args.filter_file.as_deref(),
        &args.include,
        &args.exclude,
    )?;
    let compare = common::parse_compare_settings(args.resolved_compare())?;
    // output to stdout if no log file and not quiet
    let use_stdout = args.log.is_none() && !args.quiet;
    let log_handle =
        common::cmp::LogWriter::new(args.log.as_deref(), use_stdout, args.output_format).await?;
    let comparison = common::cmp(
        &args.src,
        &args.dst,
        &log_handle,
        &common::cmp::Settings {
            fail_early: args.fail_early,
            exit_early: args.exit_early,
            expand_missing: args.expand_missing,
            is_subset: args.is_subset,
            compare,
            filter,
            chunk_size: args.chunk_size,
        },
    )
    .await;
    if let Err(finish_error) = log_handle.finish().await {
        if comparison.is_ok() {
            return Err(finish_error);
        }
        // keep the comparison error as the primary diagnostic
        tracing::error!("{finish_error:#}");
    }
    comparison
}

fn main() -> Result<()> {
    let args = Args::parse();
    if args.metadata_compare.is_some() && !args.quiet {
        eprintln!("WARNING: --metadata-compare is deprecated; use --compare instead");
    }
    let files_in_flight = args.common.resolve_files_in_flight();
    let func = {
        let args = args.clone();
        |_admission| async_main(args)
    };
    let output = args
        .common
        .output_config(args.quiet, args.summary, args.output_format);
    let runtime = args.common.runtime_config();
    let throttle = args
        .common
        .throttle_config(files_in_flight, args.chunk_size);
    let tracing = args.common.tracing_config("rcmp");
    // note: rcmp historically does not treat --progress-delay alone as implying
    // --progress (unlike rrm/rlink). preserve that behavior here.
    let progress = (args.common.progress || args.common.progress_type.is_some()).then(|| {
        common::ProgressSettings {
            progress_type: common::GeneralProgressType::User {
                progress_type: args.common.progress_type.unwrap_or_default(),
                kind: common::progress::LocalProgressKind::Compare,
            },
            progress_delay: args.common.progress_delay,
        }
    });
    let res = common::run(progress, output, runtime, throttle, tracing, func);
    std::process::exit(match res {
        Some(summary) if !args.no_check && summary.has_differences() => 1,
        Some(_) => 0,
        None => 2,
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::CommandFactory;

    #[test]
    fn cli_definition_is_valid() {
        Args::command().debug_assert();
    }

    #[test]
    fn default_compare_depends_on_is_subset() {
        let two_way = Args::try_parse_from(["rcmp", "/src", "/dst"]).expect("parse two-way");
        assert!(!two_way.is_subset);
        let two_way_cmp = common::parse_compare_settings(two_way.resolved_compare())
            .expect("parse two-way compare");
        assert!(two_way_cmp[common::cmp::ObjType::File].mtime);
        assert!(two_way_cmp[common::cmp::ObjType::File].size);
        assert!(!two_way_cmp[common::cmp::ObjType::File].content);
        assert!(two_way_cmp[common::cmp::ObjType::Dir].mtime);
        assert!(two_way_cmp[common::cmp::ObjType::Symlink].mtime);
        let subset =
            Args::try_parse_from(["rcmp", "--is-subset", "/src", "/dst"]).expect("parse subset");
        assert!(subset.is_subset);
        let subset_cmp = common::parse_compare_settings(subset.resolved_compare())
            .expect("parse subset compare");
        assert!(subset_cmp[common::cmp::ObjType::File].mtime);
        assert!(subset_cmp[common::cmp::ObjType::File].size);
        assert!(!subset_cmp[common::cmp::ObjType::Dir].uid);
        assert!(!subset_cmp[common::cmp::ObjType::Dir].gid);
        assert!(!subset_cmp[common::cmp::ObjType::Dir].mode);
        assert!(!subset_cmp[common::cmp::ObjType::Dir].size);
        assert!(!subset_cmp[common::cmp::ObjType::Dir].mtime);
        assert!(!subset_cmp[common::cmp::ObjType::Dir].ctime);
        assert!(!subset_cmp[common::cmp::ObjType::Dir].content);
        assert!(subset_cmp[common::cmp::ObjType::Symlink].mtime);
    }

    #[test]
    fn explicit_compare_and_deprecated_metadata_compare_override_defaults() {
        let overridden = Args::try_parse_from([
            "rcmp",
            "--is-subset",
            "--compare",
            "f:content d:mtime,mode l:content",
            "/src",
            "/dst",
        ])
        .expect("parse overridden subset");
        assert!(overridden.is_subset);
        assert_eq!(
            overridden.resolved_compare(),
            "f:content d:mtime,mode l:content"
        );
        let legacy = Args::try_parse_from([
            "rcmp",
            "--is-subset",
            "--metadata-compare",
            "f:mtime,size d:mtime,mode l:mtime",
            "/src",
            "/dst",
        ])
        .expect("parse legacy overridden subset");
        assert_eq!(
            legacy.resolved_compare(),
            "f:mtime,size d:mtime,mode l:mtime"
        );
        let empty = Args::try_parse_from(["rcmp", "--is-subset", "--compare", "", "/src", "/dst"])
            .expect("parse empty compare");
        assert_eq!(empty.resolved_compare(), "");
        let conflict = Args::try_parse_from([
            "rcmp",
            "--compare",
            "f:content",
            "--metadata-compare",
            "f:size",
            "/src",
            "/dst",
        ]);
        assert!(
            conflict.is_err(),
            "--compare and --metadata-compare must conflict"
        );
    }
}
