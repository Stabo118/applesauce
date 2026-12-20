use crate::buf_pool::PooledBuf;
use crate::info::FileCompressionState;
use crate::threads::{BgWork, Context, Mode, WorkHandler};
use crate::{seq_queue, set_flags, times, xattr};
use applesauce_core::compressor::Kind;
use applesauce_core::decmpfs;
use resource_fork::ResourceFork;
use std::fs::File;
use std::io::{BufRead, BufReader, BufWriter, Seek, Write};
use std::os::fd::AsRawFd;
use std::os::macos::fs::MetadataExt;
use std::path::Path;
use std::sync::Arc;
use std::{cmp, fmt, io, ptr};
use tempfile::NamedTempFile;

#[derive(Debug)]
enum WriteError {
    NotCompressibleEnough,
    Cancelled,
    Io(io::Error),
}

impl fmt::Display for WriteError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotCompressibleEnough => write!(f, "not compressible enough"),
            Self::Cancelled => write!(f, "cancelled"),
            Self::Io(err) => err.fmt(f),
        }
    }
}

impl From<io::Error> for WriteError {
    fn from(err: io::Error) -> Self {
        Self::Io(err)
    }
}

impl From<decmpfs::DecodeError> for WriteError {
    fn from(err: decmpfs::DecodeError) -> Self {
        Self::Io(err.into())
    }
}

impl From<tempfile::PersistError> for WriteError {
    fn from(err: tempfile::PersistError) -> Self {
        Self::Io(err.error)
    }
}

pub(super) type Sender = crossbeam_channel::Sender<WorkItem>;

pub(super) struct Chunk {
    pub block: PooledBuf,
    pub orig_size: u64,
}

pub(super) struct WorkItem {
    pub context: Arc<Context>,
    pub file: Arc<File>,
    pub blocks: seq_queue::Receiver<Chunk, io::Error>,
}

pub(super) struct Work;

impl BgWork for Work {
    type Item = WorkItem;
    type Handler = Handler;
    const NAME: &'static str = "writer";

    fn make_handler(&self) -> Handler {
        Handler::new()
    }

    fn queue_capacity(&self) -> usize {
        4
    }
}

pub(super) struct Handler {
    decomp_xattr_val_buf: Vec<u8>,
}

impl Handler {
    fn new() -> Self {
        Self {
            decomp_xattr_val_buf: Vec::with_capacity(decmpfs::MAX_XATTR_SIZE),
        }
    }

    #[tracing::instrument(level = "debug", skip_all, err)]
    fn write_blocks(
        &mut self,
        context: &Context,
        chunks: seq_queue::Receiver<Chunk, io::Error>,
        mut on_block: impl FnMut(&[u8]) -> io::Result<()>,
    ) -> Result<u64, WriteError> {
        let block_span = tracing::debug_span!("write block");

        let mut total_compressed_size = 0;
        let minimum_compression_ratio = match context.operation.mode {
            Mode::Compress {
                minimum_compression_ratio,
                ..
            } => minimum_compression_ratio,
            _ => unreachable!("write_blocks called in non-compress mode"),
        };
        const EARLY_CHECK_MIN_FILE_SIZE: u64 = 1024 * 1024;
        const EARLY_CHECK_SAMPLE_BYTES: u64 = 512 * 1024;

        let is_recompress = context.operation.options.force
            && matches!(
                context.orig_compression_info.compression_state,
                FileCompressionState::Compressed
            );
        let baseline_size = if is_recompress {
            context.orig_metadata.len()
        } else {
            cmp::min(
                context.orig_metadata.len(),
                context.orig_compression_info.on_disk_size,
            )
        };
        let max_compressed_size = (baseline_size as f64 * minimum_compression_ratio) as u64;

        let mut total_uncompressed_size = 0u64;
        let mut not_compressible_enough = false;
        let res = chunks.try_for_each(|chunk| {
            if context.operation.is_cancelled() {
                return Err(io::Error::other("cancelled"));
            }
            total_compressed_size += u64::try_from(chunk.block.len()).unwrap();
            total_uncompressed_size += chunk.orig_size;
            if minimum_compression_ratio < 1.0
                && baseline_size >= EARLY_CHECK_MIN_FILE_SIZE
                && total_uncompressed_size >= EARLY_CHECK_SAMPLE_BYTES
                && total_compressed_size >= total_uncompressed_size
            {
                context.progress.not_compressible_enough(&context.path);
                not_compressible_enough = true;
                return Err(io::Error::other(
                    "early bailout: sample data did not compress",
                ));
            }
            if total_compressed_size > max_compressed_size {
                context.progress.not_compressible_enough(&context.path);
                not_compressible_enough = true;
                return Err(io::Error::other(format!(
                    "did not compress to at least {}% of original size",
                    minimum_compression_ratio * 100.0
                )));
            }

            let Chunk { block, orig_size } = chunk;
            let _enter = block_span.enter();

            on_block(&block)?;
            context.progress.increment(orig_size);
            Ok(())
        });
        match res {
            Ok(()) => Ok(total_compressed_size),
            Err(_) if context.operation.is_cancelled() => Err(WriteError::Cancelled),
            Err(_) if not_compressible_enough => Err(WriteError::NotCompressibleEnough),
            Err(e) => Err(WriteError::Io(e)),
        }
    }

    fn write_compressed_file(
        &mut self,
        mut item: WorkItem,
        compressor_kind: Kind,
    ) -> Result<(), WriteError> {
        if item.context.operation.is_cancelled() {
            return Err(WriteError::Cancelled);
        }
        if item.context.operation.options.dry_run {
            let total_compressed_size =
                self.write_blocks(&item.context, item.blocks, |_| Ok(()))?;
            let est_on_disk = if total_compressed_size <= decmpfs::MAX_XATTR_DATA_SIZE as u64 {
                0
            } else {
                applesauce_core::round_to_block_size(
                    total_compressed_size,
                    item.context.orig_metadata.st_blksize(),
                )
            };
            item.context.report_simulated_stats(est_on_disk, true);
            return Ok(());
        }
        let uncompressed_file_size = item.context.orig_metadata.len();

        let mut tmp_file = tmp_file_for(&item)?;
        copy_xattrs(&item.file, tmp_file.as_file())?;
        if matches!(
            item.context.orig_compression_info.compression_state,
            FileCompressionState::Compressed
        ) {
            xattr::remove(tmp_file.as_file(), decmpfs::XATTR_NAME)?;
            xattr::remove(tmp_file.as_file(), resource_fork::XATTR_NAME)?;
        }

        let mut writer =
            applesauce_core::writer::Writer::new(compressor_kind, uncompressed_file_size, || {
                BufWriter::new(ResourceFork::new(tmp_file.as_file()))
            })?;

        self.write_blocks(&item.context, item.blocks, |block| writer.add_block(block))?;

        self.decomp_xattr_val_buf.clear();
        writer.finish_decmpfs_data(&mut self.decomp_xattr_val_buf)?;
        {
            let _entered = tracing::debug_span!("set decmpfs xattr").entered();
            xattr::set(
                tmp_file.as_file(),
                decmpfs::XATTR_NAME,
                &self.decomp_xattr_val_buf,
                0,
            )?;
        }

        copy_metadata(&item.file, tmp_file.as_file())?;
        set_flags(
            tmp_file.as_file(),
            item.context.orig_metadata.st_flags() | libc::UF_COMPRESSED,
        )?;

        if item.context.operation.verify {
            verify_files(&mut item.file, &mut tmp_file, &item.context.path)?;
        }

        if item.context.operation.is_cancelled() {
            return Err(WriteError::Cancelled);
        }

        ensure_unchanged(&item.context.path, &item.context.orig_metadata)?;

        let new_file = {
            let _entered = tracing::debug_span!("rename tmp file").entered();
            tmp_file.persist(&item.context.path)?
        };
        if let Some(resetter) = &item.context.parent_resetter {
            resetter.activate();
        }
        if let Err(e) = times::reset_times(&new_file, &item.context.orig_times) {
            tracing::error!("Unable to reset times: {e}");
        }
        Ok(())
    }

    fn write_uncompressed_file(&mut self, mut item: WorkItem) -> Result<(), WriteError> {
        if item.context.operation.is_cancelled() {
            return Err(WriteError::Cancelled);
        }
        if item.context.operation.options.dry_run {
            let res = item.blocks.try_for_each(|chunk| {
                if item.context.operation.is_cancelled() {
                    return Err(io::Error::other("cancelled"));
                }
                item.context.progress.increment(chunk.block.len() as u64);
                Ok(())
            });
            match res {
                Ok(()) => {
                    let est_on_disk = applesauce_core::round_to_block_size(
                        item.context.orig_metadata.len(),
                        item.context.orig_metadata.st_blksize(),
                    );
                    item.context.report_simulated_stats(est_on_disk, false);
                    return Ok(());
                }
                Err(_) if item.context.operation.is_cancelled() => {
                    return Err(WriteError::Cancelled);
                }
                Err(e) => return Err(WriteError::Io(e)),
            }
        }
        let mut tmp_file = tmp_file_for(&item)?;
        copy_xattrs(&item.file, tmp_file.as_file())?;

        let decmpfs_data = xattr::read(item.file.as_ref(), decmpfs::XATTR_NAME)?
            .ok_or_else(|| io::Error::other("file is not compressed"))?;
        let expected_size = decmpfs::Value::from_data(&decmpfs_data)?.uncompressed_size;
        let mut written_size = 0u64;

        let res = item.blocks.try_for_each(|chunk| {
            if item.context.operation.is_cancelled() {
                return Err(io::Error::other("cancelled"));
            }
            written_size = written_size
                .checked_add(chunk.block.len() as u64)
                .ok_or(io::ErrorKind::InvalidData)?;
            if written_size > expected_size {
                return Err(io::ErrorKind::InvalidData.into());
            }
            tmp_file.write_all(&chunk.block)?;
            // Increment progress by the uncompressed size of the block,
            // not the "original" (compressed) size
            item.context.progress.increment(chunk.block.len() as u64);
            Ok(())
        });
        match res {
            Ok(()) => {}
            Err(_) if item.context.operation.is_cancelled() => {
                return Err(WriteError::Cancelled);
            }
            Err(e) => return Err(WriteError::Io(e)),
        }

        if written_size != expected_size {
            return Err(WriteError::Io(io::Error::new(
                io::ErrorKind::InvalidData,
                "decompressed size does not match decmpfs metadata",
            )));
        }

        copy_metadata(&item.file, tmp_file.as_file())?;
        set_flags(
            tmp_file.as_file(),
            item.context.orig_metadata.st_flags() & !libc::UF_COMPRESSED,
        )?;

        if item.context.operation.verify {
            verify_files(&mut item.file, &mut tmp_file, &item.context.path)?;
        }

        if item.context.operation.is_cancelled() {
            return Err(WriteError::Cancelled);
        }

        ensure_unchanged(&item.context.path, &item.context.orig_metadata)?;

        let new_file = tmp_file.persist(&item.context.path)?;
        if let Some(resetter) = &item.context.parent_resetter {
            resetter.activate();
        }
        if let Err(e) = times::reset_times(&new_file, &item.context.orig_times) {
            tracing::error!("Unable to reset times: {e}");
        }
        Ok(())
    }
}

impl WorkHandler<WorkItem> for Handler {
    fn handle_item(&mut self, item: WorkItem) {
        let context = Arc::clone(&item.context);
        let _entered = tracing::info_span!("writing file", path=%context.path.display()).entered();

        let compressing = context.operation.mode.is_compressing();
        let prefix = if compressing { "" } else { "de" };
        let res = match context.operation.mode {
            Mode::Compress { kind, .. } => self.write_compressed_file(item, kind),
            Mode::DecompressManually | Mode::DecompressByReading => {
                self.write_uncompressed_file(item)
            }
        };

        match res {
            Ok(()) => {
                if !context.operation.options.dry_run {
                    context.report_new_stats();
                }
                tracing::info!("Successfully {prefix}compressed {}", context.path.display());
            }
            Err(WriteError::NotCompressibleEnough) => {
                tracing::debug!("{} not compressible enough", context.path.display());
            }
            Err(WriteError::Cancelled) => {
                tracing::debug!("cancelled {}", context.path.display());
            }
            Err(WriteError::Io(_)) if context.operation.is_cancelled() => {
                tracing::debug!("cancelled {}", context.path.display());
            }
            Err(WriteError::Io(e)) => {
                context.operation.record_error();
                let message = format!("Error {prefix}compressing {}: {e}", context.path.display());
                tracing::error!("{message}");
                context.progress.error(&message);
            }
        }
    }
}

fn verify_files(orig: &mut Arc<File>, tmp: &mut NamedTempFile, path: &Path) -> io::Result<()> {
    let _entered = tracing::info_span!("verify").entered();

    let orig_file = Arc::get_mut(orig)
        .expect("Reader should drop file before finishing writing blocks, writer should have the only reference");
    let mut orig_file = BufReader::new(orig_file);
    let mut new_file = BufReader::new(tmp.as_file_mut());

    orig_file.rewind()?;
    new_file.rewind()?;

    ensure_identical_files(orig_file, new_file).map_err(|e| {
        io::Error::other(format!(
            "verification failed: {e}, {} unchanged",
            path.display()
        ))
    })
}

pub(crate) fn ensure_unchanged(path: &Path, orig: &std::fs::Metadata) -> io::Result<()> {
    use std::os::unix::fs::MetadataExt as _;

    let current = path.symlink_metadata()?;
    if current.dev() != orig.dev()
        || current.ino() != orig.ino()
        || current.len() != orig.len()
        || current.mtime() != orig.mtime()
        || current.mtime_nsec() != orig.mtime_nsec()
        || current.ctime() != orig.ctime()
        || current.ctime_nsec() != orig.ctime_nsec()
    {
        return Err(io::Error::other("file was modified while processing"));
    }
    Ok(())
}

#[tracing::instrument(level="debug", skip_all, err, fields(path=%item.context.path.display()))]
fn tmp_file_for(item: &WorkItem) -> io::Result<NamedTempFile> {
    item.context
        .operation
        .volumes
        .tempfile_for(&item.context.path, &item.context.orig_metadata)
}

#[tracing::instrument(level = "debug", skip_all, err)]
fn copy_xattrs(src: &File, dst: &File) -> io::Result<()> {
    // SAFETY:
    //   src and dst fds are valid
    //   passing null state is allowed
    //   flags are valid
    let rc = unsafe {
        libc::fcopyfile(
            src.as_raw_fd(),
            dst.as_raw_fd(),
            ptr::null_mut(),
            libc::COPYFILE_XATTR,
        )
    };
    if rc == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

#[tracing::instrument(level = "debug", skip_all, err)]
fn copy_metadata(src: &File, dst: &File) -> io::Result<()> {
    // SAFETY:
    //   src and dst fds are valid
    //   passing null state is allowed
    //   flags are valid
    let rc = unsafe {
        libc::fcopyfile(
            src.as_raw_fd(),
            dst.as_raw_fd(),
            ptr::null_mut(),
            libc::COPYFILE_SECURITY,
        )
    };
    if rc == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

fn ensure_identical_files<R1: BufRead, R2: BufRead>(mut lhs: R1, mut rhs: R2) -> io::Result<()> {
    loop {
        let l = lhs.fill_buf()?;
        let r = rhs.fill_buf()?;

        if l.is_empty() && r.is_empty() {
            return Ok(());
        }
        if l.is_empty() || r.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "Files are not the same size",
            ));
        }

        let min_len = cmp::min(l.len(), r.len());
        let l = &l[..min_len];
        let r = &r[..min_len];

        if l != r {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "Files are not identical",
            ));
        }

        lhs.consume(min_len);
        rhs.consume(min_len)
    }
}
