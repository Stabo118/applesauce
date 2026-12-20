use crate::progress::{ProgressBarWriter, ProgressBars, Verbosity};
use applesauce::compressor::Kind;
use applesauce::{info, ScanOptions, Stats};
use cfg_if::cfg_if;
use clap::Parser;
use serde::Serialize;
use std::ffi::OsStr;
use std::fs::File;
use std::io::{BufWriter, LineWriter};
use std::num::NonZeroUsize;
use std::path::{Component, Path, PathBuf};
use std::process::ExitCode;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::{fmt, io};
use tracing::metadata::LevelFilter;
use tracing_chrome::ChromeLayerBuilder;
use tracing_subscriber::fmt::time;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;
use tracing_subscriber::{EnvFilter, Layer};

mod progress;

#[derive(Debug, clap::Parser)]
#[command(author, version, about, long_about = None)]
#[command(propagate_version = true)]
struct Cli {
    #[command(subcommand)]
    command: Commands,

    /// Output chrome tracing format to a file
    ///
    /// The passed file can be passed to chrome at chrome://tracing
    #[arg(long, global(true))]
    chrome_tracing: Option<PathBuf>,

    #[arg(short, long, global(true), action = clap::ArgAction::Count)]
    verbose: u8,

    #[arg(short, long, global(true), action = clap::ArgAction::Count, conflicts_with = "verbose")]
    quiet: u8,

    /// Number of worker threads to use
    #[arg(short, long, global(true))]
    jobs: Option<NonZeroUsize>,

    /// Output results in JSON format
    #[arg(long, global(true))]
    json: bool,
}

impl Cli {
    fn verbosity(&self) -> Verbosity {
        let verbosity = self.verbose as i8 - self.quiet as i8;
        match verbosity {
            ..=-1 => Verbosity::Quiet,
            0 => Verbosity::Normal,
            1.. => Verbosity::Verbose,
        }
    }
}

#[derive(Debug, clap::Subcommand)]
enum Commands {
    /// Compress files
    Compress(Compress),

    /// Decompress files
    Decompress(Decompress),

    /// Get info about compression for file(s)
    Info(Info),
}

#[derive(Debug, clap::Args)]
struct FilterArgs {
    /// Simulate without modifying files or creating temp directories
    #[arg(long)]
    dry_run: bool,

    /// Include hidden files and directories (starting with `.`)
    #[arg(long)]
    include_hidden: bool,

    /// Skip files smaller than this size in bytes
    #[arg(long)]
    min_size: Option<u64>,

    /// Exclude files and directories matching these glob patterns
    #[arg(long)]
    exclude: Vec<String>,
}

impl FilterArgs {
    fn into_scan_options(self, force: bool) -> ScanOptions {
        ScanOptions {
            dry_run: self.dry_run,
            include_hidden: self.include_hidden,
            min_size: self.min_size,
            exclude: self.exclude,
            force,
        }
    }
}

#[derive(Debug, clap::Args)]
struct Decompress {
    /// Paths to recursively decompress
    #[arg(required = true)]
    paths: Vec<PathBuf>,

    /// Decompress manually, rather than allowing the OS to do decompression
    ///
    /// This may be useful to do decompression from an older OS version which can't
    /// natively read the compressed file
    #[arg(long)]
    manual: bool,

    /// Verify that the compressed file has the same contents as the original before replacing it
    ///
    /// This is an extra safety check to ensure that the compressed file is exactly the same as the
    /// original file.
    #[arg(long, conflicts_with = "dry_run")]
    verify: bool,

    #[command(flatten)]
    filter: FilterArgs,
}

#[derive(Debug, clap::Args)]
struct Compress {
    /// Paths to recursively compress
    #[arg(required = true)]
    paths: Vec<PathBuf>,

    /// The compression level to use
    #[arg(
        short, long,
        default_value_t = 5,
        value_parser = clap::value_parser!(u32).range(1..=12)
    )]
    level: u32,

    /// The minimum compression ratio
    ///
    /// Files will be skipped if they compress to a larger size than this ratio
    /// of the original size. Large files (>= 1 MiB) with a ratio below 1.0 bail
    /// out early if the first 512 KiB do not compress.
    ///
    /// A value of 0.0 (or less) will skip all files
    /// A value of 1.0 will only skip files which cannot be compressed at all
    /// Values greater than 1.0 are valid, and will allow forcing compression to
    /// be used even if it results in a larger file
    #[arg(short = 'r', long, default_value_t = 0.95)]
    minimum_compression_ratio: f64,

    /// The type of compression to use
    #[arg(short, long, value_enum, default_value_t = Compression::default())]
    compression: Compression,

    /// Verify that the compressed file has the same contents as the original before replacing it
    ///
    /// This is an extra safety check to ensure that the compressed file is exactly the same as the
    /// original file.
    #[arg(long, conflicts_with = "dry_run")]
    verify: bool,

    #[command(flatten)]
    filter: FilterArgs,

    /// Recompress files that are already compressed
    #[arg(short, long, alias = "recompress")]
    force: bool,
}

#[derive(Debug, clap::Args)]
struct Info {
    /// Paths to inspect
    ///
    /// Info will be reported for each path
    #[arg(required = true)]
    paths: Vec<PathBuf>,
}

#[derive(Debug, Copy, Clone, clap::ValueEnum, PartialEq, Eq)]
enum Compression {
    #[cfg(feature = "lzfse")]
    Lzfse,
    #[cfg(feature = "zlib")]
    Zlib,
    #[cfg(feature = "lzvn")]
    Lzvn,
}

impl From<Compression> for Kind {
    fn from(c: Compression) -> Self {
        match c {
            #[cfg(feature = "zlib")]
            Compression::Zlib => Kind::Zlib,
            #[cfg(feature = "lzfse")]
            Compression::Lzfse => Kind::Lzfse,
            #[cfg(feature = "lzvn")]
            Compression::Lzvn => Kind::Lzvn,
        }
    }
}

// Using cfg_if is much easier than using drive and specifying the default as an attribute on a derive
#[allow(clippy::derivable_impls)]
impl Default for Compression {
    fn default() -> Self {
        cfg_if! {
            if #[cfg(feature = "lzfse")] {
                Self::Lzfse
            } else if #[cfg(feature = "zlib")] {
                Self::Zlib
            } else if #[cfg(feature = "lzvn")] {
                Self::Lzvn
            } else {
                compile_error!("At least one compression type must be configured")
            }
        }
    }
}

fn chrome_tracing_file(path: Option<&Path>) -> Option<impl io::Write> {
    let path = path?;

    let file = match File::create(path) {
        Ok(file) => file,
        Err(e) => {
            // Tracing isn't set up yet, log the old-fashioned way
            eprintln!("Unable to open chrome layer: {e}");
            return None;
        }
    };

    Some(BufWriter::new(file))
}

static CANCEL_TOKEN: OnceLock<Arc<AtomicBool>> = OnceLock::new();

extern "C" fn handle_signal(sig: libc::c_int) {
    if let Some(token) = CANCEL_TOKEN.get() {
        if token.swap(true, Ordering::SeqCst) {
            // Second signal: restore default behavior and exit immediately.
            // SAFETY: signal and raise are async-signal-safe POSIX functions.
            unsafe {
                libc::signal(sig, libc::SIG_DFL);
                libc::raise(sig);
            }
        }
    }
}

fn install_signal_handlers(token: Arc<AtomicBool>) {
    let _ = CANCEL_TOKEN.set(token);
    // SAFETY: sigaction struct is valid when zeroed with sa_sigaction set to our extern "C" handler.
    unsafe {
        let mut sa: libc::sigaction = std::mem::zeroed();
        sa.sa_sigaction = handle_signal as *const () as libc::sighandler_t;
        sa.sa_flags = libc::SA_RESTART;
        libc::sigemptyset(&mut sa.sa_mask);
        libc::sigaction(libc::SIGINT, &sa, std::ptr::null_mut());
        libc::sigaction(libc::SIGTERM, &sa, std::ptr::null_mut());
    }
}

fn main() -> ExitCode {
    let cli = Cli::parse();
    let verbosity = cli.verbosity();

    let mut _chrome_guard = None;
    let chrome_file = chrome_tracing_file(cli.chrome_tracing.as_deref());
    let chrome_layer: Option<_> = chrome_file.map(|f| {
        let (layer, guard) = ChromeLayerBuilder::new()
            .writer(f)
            .include_args(true)
            .build();
        _chrome_guard = Some(guard);
        layer
    });

    let json_output = cli.json;
    let progress_bars = ProgressBars::new(if json_output {
        Verbosity::Quiet
    } else {
        cli.verbosity()
    });
    let fmt_writer = Mutex::new(LineWriter::new(ProgressBarWriter::new(
        progress_bars.multi_progress().clone(),
        io::stderr(),
    )));

    let fmt_layer = tracing_subscriber::fmt::layer()
        .with_timer(time::uptime())
        .with_writer(fmt_writer)
        .with_filter(
            EnvFilter::builder()
                .with_default_directive(LevelFilter::OFF.into())
                .from_env_lossy(),
        );

    tracing_subscriber::registry()
        .with(chrome_layer)
        .with(fmt_layer)
        .init();

    match cli.command {
        Commands::Compress(Compress {
            paths,
            compression,
            minimum_compression_ratio,
            level,
            verify,
            filter,
            force,
        }) => {
            let kind: Kind = compression.into();

            if kind != Kind::Zlib && level != 5 {
                tracing::warn!("Compression level is ignored for non-zlib compression");
            }

            let dry_run = filter.dry_run;
            let options = filter.into_scan_options(force);
            let (mut compressor, cancel) = make_compressor(cli.jobs);
            let stats = compressor.recursive_compress_with_options(
                paths.iter().map(Path::new),
                kind,
                minimum_compression_ratio,
                level,
                &progress_bars,
                verify,
                options,
            );
            progress_bars.finish();
            drop(progress_bars);
            finish_operation(&stats, &cancel, "compress", dry_run, json_output, verbosity)
        }
        Commands::Decompress(Decompress {
            paths,
            manual,
            verify,
            filter,
        }) => {
            let dry_run = filter.dry_run;
            let options = filter.into_scan_options(false);
            let (mut compressor, cancel) = make_compressor(cli.jobs);
            let stats = compressor.recursive_decompress_with_options(
                paths.iter().map(Path::new),
                manual,
                &progress_bars,
                verify,
                options,
            );
            progress_bars.finish();
            drop(progress_bars);
            finish_operation(
                &stats,
                &cancel,
                "decompress",
                dry_run,
                json_output,
                verbosity,
            )
        }
        Commands::Info(info) => {
            let mut had_error = false;
            let mut json_entries = Vec::new();
            for path in info.paths {
                if path.is_dir() {
                    let info = match info::get_recursive(&path) {
                        Ok(info) => info,
                        Err(e) => {
                            record_info_error(&path, &e, json_output, &mut json_entries);
                            had_error = true;
                            continue;
                        }
                    };
                    if json_output {
                        json_entries.push(InfoEntryJson::Directory {
                            path: path.display().to_string(),
                            num_compressed_files: info.num_compressed_files,
                            num_files: info.num_files,
                            num_folders: info.num_folders,
                            total_uncompressed_size: info.total_uncompressed_size,
                            total_compressed_size: info.total_compressed_size,
                            compression_savings_percent: info.compression_savings_fraction()
                                * 100.0,
                        });
                        continue;
                    }
                    println!("\n{}:", path.display());

                    println!("Number of compressed files: {}", info.num_compressed_files);
                    println!("Total number of files: {}", info.num_files);
                    println!("Total number of folders: {}", info.num_folders);
                    println!(
                        "Total uncompressed size: {} ({})",
                        format_bytes(info.total_uncompressed_size),
                        info.total_uncompressed_size
                    );
                    println!(
                        "Total compressed size: {} ({})",
                        format_bytes(info.total_compressed_size),
                        info.total_compressed_size
                    );
                    println!(
                        "Compression Savings: {:.1}%",
                        info.compression_savings_fraction() * 100.0,
                    );
                } else {
                    let info = match info::get(&path) {
                        Ok(info) => info,
                        Err(e) => {
                            record_info_error(&path, &e, json_output, &mut json_entries);
                            had_error = true;
                            continue;
                        }
                    };
                    if json_output {
                        let compression_type = info
                            .decmpfs_info
                            .as_ref()
                            .and_then(|r| r.as_ref().ok())
                            .map(|d| d.compression_type.to_string());
                        let decmpfs_orig_size = info
                            .decmpfs_info
                            .as_ref()
                            .and_then(|r| r.as_ref().ok())
                            .map(|d| d.orig_file_size);
                        json_entries.push(InfoEntryJson::File {
                            path: path.display().to_string(),
                            is_compressed: info.is_compressed,
                            compression_type,
                            decmpfs_orig_size,
                            uncompressed_size: info.stat_size,
                            on_disk_size: info.on_disk_size,
                            compression_savings_percent: if info.is_compressed {
                                Some((1.0 - info.compressed_fraction()) * 100.0)
                            } else {
                                None
                            },
                            xattr_count: info.xattr_count,
                            total_xattr_size: info.total_xattr_size,
                        });
                        continue;
                    }
                    if info.is_compressed {
                        println!("{} is compressed", path.display());
                    } else {
                        println!("{} is not compressed", path.display());
                    }

                    match &info.decmpfs_info {
                        Some(Ok(decmpfs_info)) => {
                            println!("Compression type: {}", decmpfs_info.compression_type);
                            println!(
                                "Uncompressed size in decmpfs xattr: {}",
                                decmpfs_info.orig_file_size
                            );
                        }
                        Some(Err(decmpfs_err)) => {
                            if info.is_compressed {
                                tracing::error!(
                                    "compressed file has issue with decompfs xattr: {}",
                                    decmpfs_err
                                );
                            }
                        }
                        None => {
                            if info.is_compressed {
                                tracing::error!("compressed file has no decmpfs xattr");
                            }
                        }
                    }
                    println!("Uncompressed size: {}", info.stat_size);
                    if info.is_compressed {
                        println!("Compressed size: {}", info.on_disk_size);
                        println!(
                            "Compression savings: {:0.2}%",
                            (1.0 - info.compressed_fraction()) * 100.0
                        );
                    }
                    println!("Number of extended attributes: {}", info.xattr_count);
                    println!(
                        "Size of extended attributes: {} bytes",
                        info.total_xattr_size
                    );
                }
            }
            if json_output {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&json_entries).expect("serialize info json")
                );
            }
            if had_error {
                ExitCode::FAILURE
            } else {
                ExitCode::SUCCESS
            }
        }
    }
}

fn make_compressor(jobs: Option<NonZeroUsize>) -> (applesauce::FileCompressor, Arc<AtomicBool>) {
    let compressor = match jobs {
        Some(jobs) => applesauce::FileCompressor::with_threads(jobs.get()),
        None => applesauce::FileCompressor::new(),
    };
    let cancel = compressor.cancel_token();
    install_signal_handlers(Arc::clone(&cancel));
    (compressor, cancel)
}

fn finish_operation(
    stats: &Stats,
    cancel: &AtomicBool,
    mode: &str,
    dry_run: bool,
    json_output: bool,
    verbosity: Verbosity,
) -> ExitCode {
    if cancel.load(Ordering::Relaxed) {
        eprintln!("Interrupted, cleaned up temporary files.");
        return ExitCode::from(130);
    }
    tracing::info!("Finished {mode}ing");
    if json_output {
        print_summary_json(stats, mode, dry_run);
    } else if verbosity >= Verbosity::Normal {
        if dry_run {
            println!("(dry-run)");
        }
        display_stats(stats, mode == "compress");
    }
    if stats.errors.load(Ordering::Relaxed) > 0 {
        ExitCode::FAILURE
    } else {
        ExitCode::SUCCESS
    }
}

fn record_info_error(
    path: &Path,
    err: &io::Error,
    json_output: bool,
    json_entries: &mut Vec<InfoEntryJson>,
) {
    let message = format!(
        "error reading compression info for {}: {err}",
        path.display()
    );
    tracing::error!("{message}");
    if json_output {
        json_entries.push(InfoEntryJson::Error {
            path: path.display().to_string(),
            error: err.to_string(),
        });
    } else {
        eprintln!("{message}");
    }
}

#[derive(Serialize)]
struct SummaryJson<'a> {
    mode: &'a str,
    dry_run: bool,
    total_files: u64,
    compressed_files_start: u64,
    compressed_files_final: u64,
    incompressible_files: u64,
    errors: u64,
    total_file_sizes: u64,
    on_disk_size_start: u64,
    on_disk_size_final: u64,
    savings_percent: f64,
}

#[derive(Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum InfoEntryJson {
    File {
        path: String,
        is_compressed: bool,
        compression_type: Option<String>,
        decmpfs_orig_size: Option<u64>,
        uncompressed_size: u64,
        on_disk_size: u64,
        compression_savings_percent: Option<f64>,
        xattr_count: u32,
        total_xattr_size: u64,
    },
    Directory {
        path: String,
        num_compressed_files: u32,
        num_files: u32,
        num_folders: u32,
        total_uncompressed_size: u64,
        total_compressed_size: u64,
        compression_savings_percent: f64,
    },
    Error {
        path: String,
        error: String,
    },
}

fn print_summary_json(stats: &Stats, mode: &str, dry_run: bool) {
    let summary = SummaryJson {
        mode,
        dry_run,
        total_files: stats.files.load(Ordering::Relaxed),
        compressed_files_start: stats.compressed_file_count_start.load(Ordering::Relaxed),
        compressed_files_final: stats.compressed_file_count_final.load(Ordering::Relaxed),
        incompressible_files: stats.incompressible_file_count.load(Ordering::Relaxed),
        errors: stats.errors.load(Ordering::Relaxed),
        total_file_sizes: stats.total_file_sizes.load(Ordering::Relaxed),
        on_disk_size_start: stats.compressed_size_start.load(Ordering::Relaxed),
        on_disk_size_final: stats.compressed_size_final.load(Ordering::Relaxed),
        savings_percent: stats.compression_change_portion() * 100.0,
    };
    println!(
        "{}",
        serde_json::to_string_pretty(&summary).expect("serialize summary json")
    );
}

pub fn display_stats(stats: &Stats, compress_mode: bool) {
    println!("Total Files: {}", stats.files.load(Ordering::Relaxed));
    let total_file_sizes = stats.total_file_sizes.load(Ordering::Relaxed);

    let compressed_count_start = stats.compressed_file_count_start.load(Ordering::Relaxed);
    let compressed_count_final = stats.compressed_file_count_final.load(Ordering::Relaxed);
    if compress_mode {
        println!(
            "New Files Compressed: {} ({} total compressed)",
            compressed_count_final.saturating_sub(compressed_count_start),
            compressed_count_final,
        );
    } else {
        print!(
            "Files Decompressed: {}",
            compressed_count_start.saturating_sub(compressed_count_final),
        );
        if compressed_count_final != 0 {
            println!(" ({compressed_count_final} remaining compressed)");
        } else {
            println!();
        }
    }

    let compressed_size_start = stats.compressed_size_start.load(Ordering::Relaxed);
    let compressed_size_final = stats.compressed_size_final.load(Ordering::Relaxed);
    println!(
        "Starting Size (total filesize): {} ({})",
        format_bytes(total_file_sizes),
        total_file_sizes,
    );
    println!(
        "Starting Size (on disk):        {} ({})",
        format_bytes(compressed_size_start),
        compressed_size_start,
    );
    println!(
        "Final Size (on disk):           {} ({})",
        format_bytes(compressed_size_final),
        compressed_size_final,
    );
    println!(
        "Savings:                        {:.1}%",
        stats.compression_change_portion() * 100.0
    );
}

#[must_use]
pub fn truncate_path(path: &Path, width: usize) -> PathBuf {
    let mut segments: Vec<_> = path.components().collect();
    let mut total_len = path.as_os_str().len();

    if total_len <= width || segments.len() <= 1 {
        return path.to_owned();
    }

    let mut first = true;
    while total_len > width && segments.len() > 1 {
        // Bias toward the beginning for even counts
        let mid = (segments.len() - 1) / 2;
        let segment = segments[mid];
        if matches!(segment, Component::RootDir | Component::Prefix(_)) {
            break;
        }

        total_len -= segment.as_os_str().len();

        if first {
            // First time, we're just replacing the segment with an ellipsis
            // like `aa/bb/cc/dd` -> `aa/…/cc/dd`, so we remove the
            // segment, and add an ellipsis char
            total_len += 1;
            first = false;
        } else {
            // Other times, we're removing the segment, and a slash
            // `aa/…/cc/dd` -> `aa/…/dd`
            total_len -= 1;
        }
        segments.remove(mid);
    }
    segments.insert(segments.len() / 2, Component::Normal(OsStr::new("…")));
    let mut path = PathBuf::with_capacity(total_len);
    for segment in segments {
        path.push(segment);
    }

    path
}

fn format_bytes(byte_size: u64) -> impl fmt::Display {
    humansize::SizeFormatter::new(byte_size, humansize::BINARY)
}

#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

#[test]
fn minimal_truncate() {
    let orig_path = Path::new("abcd");
    // Trying to truncate smaller than a single segment does nothing
    assert_eq!(truncate_path(orig_path, 1), PathBuf::from("abcd"));

    let orig_path = Path::new("1234/5678");
    // Trying to truncate removes the first element
    assert_eq!(truncate_path(orig_path, 1), PathBuf::from("…/5678"));
    let orig_path = Path::new("/1234/5678");
    // Never truncate the leading /
    assert_eq!(truncate_path(orig_path, 1), PathBuf::from("/…/5678"));

    let orig_path = Path::new("/1234/5678");
    assert_eq!(truncate_path(orig_path, 1), PathBuf::from("/…/5678"));

    let orig_path = Path::new("/1234/5678/90123/4567");
    assert_eq!(truncate_path(orig_path, 1), PathBuf::from("/…/4567"));
}

#[test]
fn no_truncation() {
    let orig_path = Path::new("abcd");
    assert_eq!(truncate_path(orig_path, 4), PathBuf::from(orig_path));

    let orig_path = Path::new("a/b/c/d");
    assert_eq!(truncate_path(orig_path, 7), PathBuf::from(orig_path));
    let orig_path = Path::new("/a/b/c/d");
    assert_eq!(truncate_path(orig_path, 8), PathBuf::from(orig_path));
}

#[test]
fn truncate_single_segment() {
    let orig_path = Path::new("a/bbbbbbbbbb/c");
    assert_eq!(truncate_path(orig_path, 5), PathBuf::from("a/…/c"));
}

#[test]
fn command_check() {
    use clap::CommandFactory;
    Cli::command().debug_assert()
}
