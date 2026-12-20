use crate::buf_pool::BufferPool;
use crate::info::{FileCompressionState, FileInfo, IncompressibleReason};
use crate::progress::{self, Progress, SkipReason};
use crate::volumes::Volumes;
use crate::{info, scan, times, ScanOptions, Stats};
use applesauce_core::compressor;
use std::fs::Metadata;
use std::num::NonZeroUsize;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::{fmt, mem};
use tracing::warn;

pub mod compressing;
pub mod reader;
pub mod writer;

struct ThreadJoiner {
    threads: Vec<JoinHandle<()>>,
}

impl ThreadJoiner {
    fn new(threads: Vec<JoinHandle<()>>) -> Self {
        Self { threads }
    }
}

impl Drop for ThreadJoiner {
    fn drop(&mut self) {
        for handle in self.threads.drain(..) {
            if let Err(e) = handle.join() {
                if !thread::panicking() {
                    std::panic::resume_unwind(e);
                }
            }
        }
    }
}

pub struct BackgroundThreads {
    reader: BgWorker<reader::Work>,
    _compressor: BgWorker<compressing::Work>,
    _writer: BgWorker<writer::Work>,
}

#[derive(Debug)]
pub struct OperationContext {
    mode: Mode,
    stats: Stats,
    finished_stats: crossbeam_channel::Sender<Stats>,
    volumes: Volumes,
    verify: bool,
    cancel: Arc<AtomicBool>,
    options: ScanOptions,
}

impl OperationContext {
    fn new(
        mode: Mode,
        finished_stats: crossbeam_channel::Sender<Stats>,
        volumes: Volumes,
        verify: bool,
        cancel: Arc<AtomicBool>,
        options: ScanOptions,
    ) -> Self {
        Self {
            mode,
            stats: Stats::default(),
            finished_stats,
            volumes,
            verify,
            cancel,
            options,
        }
    }

    pub fn is_temp_dir(&self, path: &Path) -> bool {
        self.volumes.is_temp_dir(path)
    }

    pub(crate) fn options(&self) -> &ScanOptions {
        &self.options
    }

    pub(crate) fn is_cancelled(&self) -> bool {
        self.cancel.load(Ordering::Relaxed)
    }

    pub(crate) fn record_error(&self) {
        self.stats.add_error();
    }
}

impl Drop for OperationContext {
    fn drop(&mut self) {
        let stats = mem::take(&mut self.stats);
        let _ = self.finished_stats.send(stats);
    }
}

pub struct Context {
    // Fields are dropped in top-down order, so ensure we update the parent's times before
    // dropping the operation (which will notify that the operation is done if this is the last
    // file).
    parent_resetter: Option<Arc<times::Resetter>>,
    operation: Arc<OperationContext>,
    path: PathBuf,
    progress: Box<dyn progress::Task + Send + Sync>,
    orig_metadata: Metadata,
    orig_compression_info: FileInfo,
    orig_times: times::Saved,
    stats_reported: AtomicBool,
}

impl Context {
    pub fn report_new_stats(&self) {
        let Ok(metadata) = self.path.symlink_metadata() else {
            return;
        };
        let already_reported = self.stats_reported.swap(true, Ordering::Relaxed);
        assert!(!already_reported, "stats already reported");

        let file_info = info::get_file_info(&self.path, &metadata, &self.operation.volumes);
        self.operation.stats.add_end_file(&metadata, &file_info);
    }

    pub fn report_simulated_stats(&self, on_disk_size: u64, is_compressed: bool) {
        let already_reported = self.stats_reported.swap(true, Ordering::Relaxed);
        assert!(!already_reported, "stats already reported");

        let file_info = FileInfo {
            on_disk_size,
            compression_state: if is_compressed {
                FileCompressionState::Compressed
            } else {
                FileCompressionState::Compressible
            },
        };
        self.operation
            .stats
            .add_end_file(&self.orig_metadata, &file_info);
    }
}

impl Drop for Context {
    fn drop(&mut self) {
        if self.stats_reported.load(Ordering::Relaxed) {
            return;
        }
        self.operation
            .stats
            .add_end_file(&self.orig_metadata, &self.orig_compression_info);
    }
}

#[derive(Debug, Copy, Clone)]
pub enum Mode {
    Compress {
        kind: compressor::Kind,
        minimum_compression_ratio: f64,
        level: u32,
    },
    DecompressManually,
    DecompressByReading,
}

impl Mode {
    pub fn is_compressing(self) -> bool {
        matches!(self, Self::Compress { .. })
    }
}

impl BackgroundThreads {
    #[must_use]
    pub fn new() -> Self {
        let jobs = thread::available_parallelism()
            .map(NonZeroUsize::get)
            .unwrap_or(1);
        Self::with_threads(jobs)
    }

    #[must_use]
    pub fn with_threads(jobs: usize) -> Self {
        let jobs = jobs.max(1);
        let buf_pool = BufferPool::new(jobs * 4 + 32, applesauce_core::BLOCK_SIZE + 1024);

        let compressor = BgWorker::new(
            jobs,
            &compressing::Work {
                buf_pool: buf_pool.clone(),
            },
        );
        let writer = BgWorker::new((jobs * 2).clamp(1, 16), &writer::Work);
        let reader = BgWorker::new(
            jobs.clamp(1, 8),
            &reader::Work {
                compressor: compressor.chan().clone(),
                writer: writer.chan().clone(),
                buf_pool,
            },
        );
        Self {
            reader,
            _compressor: compressor,
            _writer: writer,
        }
    }

    pub fn scan<'a, P>(
        &self,
        mode: Mode,
        paths: impl IntoIterator<Item = &'a Path>,
        progress: &P,
        verify: bool,
        cancel: Arc<AtomicBool>,
        options: ScanOptions,
    ) -> Stats
    where
        P: Progress + Send + Sync,
        P::Task: Send + Sync + 'static,
    {
        let (finished_stats, finished_stats_rx) = crossbeam_channel::bounded(1);
        let volumes = if options.dry_run {
            Volumes::new_dry_run()
        } else {
            Volumes::new()
        };
        let mut walker = scan::Walker::new(progress);
        let mut root_errors = 0u64;
        for path in paths {
            if cancel.load(Ordering::Relaxed) {
                break;
            }
            let metadata = match path.metadata() {
                Ok(metadata) => metadata,
                Err(e) => {
                    progress.error(path, &format!("error accessing path: {e}"));
                    root_errors += 1;
                    continue;
                }
            };
            if !options.dry_run {
                if let Err(e) = volumes.add_root_dir(path, &metadata) {
                    warn!(
                        "failed to find a temp directory for {}: {e}",
                        path.display()
                    );
                }
            }
            walker.add_path(path);
        }
        let operation = Arc::new(OperationContext::new(
            mode,
            finished_stats,
            volumes,
            verify,
            cancel,
            options,
        ));
        if root_errors > 0 {
            operation
                .stats
                .errors
                .fetch_add(root_errors, Ordering::Relaxed);
        }
        let stats = &operation.stats;
        let chan = self.reader.chan();

        walker.run(&operation, |metadata, path, dir_reset, parent_writable| {
            if operation.is_cancelled() {
                return;
            }
            // We really only want to deal with files, not symlinks to files, or fifos, etc.
            #[allow(clippy::filetype_is_file)]
            if !metadata.file_type().is_file() {
                progress.file_skipped(&path, SkipReason::NotFile);
                return;
            }
            if crate::matches_exclude(&operation.options.exclude, &path) {
                progress.file_skipped(&path, SkipReason::Excluded);
                return;
            }
            if let Some(min_size) = operation.options.min_size {
                if metadata.len() < min_size {
                    progress.file_skipped(&path, SkipReason::TooSmall(metadata.len()));
                    return;
                }
            }
            if !parent_writable {
                progress.file_skipped(&path, SkipReason::PermissionDenied);
                return;
            }
            let link_count = metadata.nlink();
            if link_count > 1 {
                // We don't want to break the hard link, so we skip it.
                progress.file_skipped(&path, SkipReason::HardLink);
                return;
            }
            if mode.is_compressing() {
                if let Ok(Some(refcnt)) = info::clone_refcnt(&path) {
                    if refcnt > 1 {
                        progress.file_skipped(&path, SkipReason::ApfsClone);
                        return;
                    }
                }
            }
            let mut file_info = info::get_file_info(&path, &metadata, &operation.volumes);
            stats.add_start_file(&metadata, &file_info);

            let skip_reason: Option<SkipReason> = match &mut file_info.compression_state {
                FileCompressionState::Compressed => {
                    if mode.is_compressing() && !operation.options.force {
                        Some(SkipReason::AlreadyCompressed)
                    } else {
                        None
                    }
                }
                FileCompressionState::Compressible => {
                    if mode.is_compressing() {
                        None
                    } else {
                        Some(SkipReason::NotCompressed)
                    }
                }
                FileCompressionState::Incompressible(reason) => {
                    if mode.is_compressing() {
                        // We don't actually need the real reason, so we'll steal the reason here
                        Some(SkipReason::from(mem::replace(
                            reason,
                            IncompressibleReason::Empty,
                        )))
                    } else {
                        None
                    }
                }
            };
            if let Some(skip_reason) = skip_reason {
                progress.file_skipped(&path, skip_reason);
                stats.add_end_file(&metadata, &file_info);
                return;
            }
            let saved_times = match times::save_times(path.as_path()) {
                Ok(saved_times) => saved_times,
                Err(e) => {
                    progress.file_skipped(&path, SkipReason::ReadError(e));
                    stats.add_end_file(&metadata, &file_info);
                    return;
                }
            };

            let inner_progress = Box::new(progress.file_task(&path, metadata.len()));
            chan.send(reader::WorkItem {
                context: Arc::new(Context {
                    operation: Arc::clone(&operation),
                    path,
                    progress: inner_progress,
                    orig_metadata: metadata,
                    parent_resetter: dir_reset,
                    orig_times: saved_times,
                    orig_compression_info: file_info,
                    stats_reported: AtomicBool::new(false),
                }),
            })
            .unwrap();
        });
        drop(operation);

        finished_stats_rx
            .recv()
            .expect("OperationContext will send stats on drop of all arcs")
    }
}

impl Default for BackgroundThreads {
    fn default() -> Self {
        Self::new()
    }
}

trait WorkHandler<WorkItem> {
    fn handle_item(&mut self, item: WorkItem);
}

trait BgWork {
    type Item: Send + 'static;
    type Handler: WorkHandler<Self::Item> + Send + 'static;

    const NAME: &'static str;

    fn make_handler(&self) -> Self::Handler;
    fn queue_capacity(&self) -> usize {
        1
    }
}

struct BgWorker<Work: BgWork> {
    tx: crossbeam_channel::Sender<Work::Item>,
    _joiner: ThreadJoiner,
}

impl<Work: BgWork> BgWorker<Work> {
    pub fn new(thread_count: usize, work: &Work) -> Self {
        assert!(thread_count > 0);

        let (tx, rx) = crossbeam_channel::bounded(work.queue_capacity());
        let threads: Vec<_> = (0..thread_count)
            .map(|i| {
                let rx = rx.clone();
                let handler = work.make_handler();

                thread::Builder::new()
                    .name(format!("{} {i}", Work::NAME))
                    .spawn(move || handle_fn(rx, handler))
                    .unwrap()
            })
            .collect();

        Self {
            tx,
            _joiner: ThreadJoiner::new(threads),
        }
    }

    pub fn chan(&self) -> &crossbeam_channel::Sender<Work::Item> {
        &self.tx
    }
}

fn handle_fn<WorkItem, Handler: WorkHandler<WorkItem>>(
    rx: crossbeam_channel::Receiver<WorkItem>,
    mut handler: Handler,
) {
    for item in rx {
        handler.handle_item(item);
    }
}

impl fmt::Debug for Context {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Context")
            .field("path", &self.path)
            .field("orig_size", &self.orig_metadata.len())
            .field("operation", &self.operation)
            .finish()
    }
}
