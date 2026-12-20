#![warn(unsafe_op_in_unsafe_fn)]
#![warn(clippy::undocumented_unsafe_blocks)]
#![warn(clippy::cast_lossless)]
#![warn(clippy::cast_ptr_alignment)]
#![warn(clippy::clone_on_ref_ptr)]
#![warn(clippy::cloned_instead_of_copied)]
#![warn(clippy::debug_assert_with_mut_call)]
#![warn(clippy::filetype_is_file)]
#![warn(clippy::match_same_arms)]
extern crate core;

#[cfg(not(any(target_os = "macos", target_os = "ios")))]
compile_error!("applesauce only works on macos/ios");

pub mod info;
pub mod progress;
pub use applesauce_core::compressor;

mod buf_pool;
mod rfork_storage;
mod scan;
mod seq_queue;
mod threads;
mod times;
mod volumes;
mod xattr;

use libc::c_char;
use std::ffi::CStr;
use std::fs::{File, Metadata};
use std::io::prelude::*;
use std::mem::MaybeUninit;
use std::os::unix::io::AsRawFd;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64};
use std::sync::Arc;
use std::{io, mem, ptr};
use tracing::warn;

use crate::info::{FileCompressionState, FileInfo};
use crate::progress::Progress;
use crate::threads::{BackgroundThreads, Mode};
use applesauce_core::compressor::Kind;

const fn c_char_bytes(chars: &[c_char]) -> &[u8] {
    assert!(size_of::<c_char>() == size_of::<u8>());
    assert!(align_of::<c_char>() == align_of::<u8>());
    // SAFETY: c_char is the same layout as u8
    unsafe { mem::transmute(chars) }
}

fn cstr_from_bytes_until_null(bytes: &[c_char]) -> Option<&CStr> {
    let bytes = c_char_bytes(bytes);
    let pos = memchr::memchr(0, bytes)?;
    CStr::from_bytes_with_nul(&bytes[..=pos]).ok()
}

fn vol_supports_compression_cap(mnt_root: &CStr) -> io::Result<bool> {
    #[repr(C)]
    struct VolAttrs {
        length: u32,
        vol_attrs: libc::vol_capabilities_attr_t,
    }
    const IDX: usize = libc::VOL_CAPABILITIES_FORMAT;
    const MASK: libc::attrgroup_t = libc::VOL_CAP_FMT_DECMPFS_COMPRESSION;

    // SAFETY: All fields are simple integers which can be zero-initialized
    let mut attrs = unsafe { MaybeUninit::<libc::attrlist>::zeroed().assume_init() };
    attrs.bitmapcount = libc::ATTR_BIT_MAP_COUNT;
    attrs.volattr = libc::ATTR_VOL_CAPABILITIES;

    let mut vol_attrs = MaybeUninit::<VolAttrs>::uninit();
    // SAFETY:
    // `mnt_root` is a valid pointer, and is null terminated
    // attrs is a valid pointer to initialized memory of the correct type
    // vol_attrs is a valid pointer, and its size is passed as the size of the buffer
    let rc = unsafe {
        libc::getattrlist(
            mnt_root.as_ptr(),
            ptr::addr_of_mut!(attrs).cast(),
            vol_attrs.as_mut_ptr().cast(),
            size_of_val(&vol_attrs),
            0,
        )
    };
    if rc != 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: getattrlist returned success
    let vol_attrs = unsafe { vol_attrs.assume_init_ref() };
    if vol_attrs.length != u32::try_from(size_of::<VolAttrs>()).unwrap() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "getattrlist returned bad size",
        ));
    }

    Ok(vol_attrs.vol_attrs.valid[IDX] & vol_attrs.vol_attrs.capabilities[IDX] & MASK != 0)
}

#[tracing::instrument(level = "trace", skip_all, fields(flags), err)]
fn set_flags(file: &File, flags: libc::c_uint) -> io::Result<()> {
    let rc =
        // SAFETY: fd is valid
        unsafe { libc::fchflags(file.as_raw_fd(), flags) };
    if rc == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

#[derive(Debug, Default)]
pub struct Stats {
    /// Total number of files scanned
    pub files: AtomicU64,
    /// Total of all file sizes (uncompressed)
    pub total_file_sizes: AtomicU64,

    pub compressed_size_start: AtomicU64,
    /// Total of all file sizes (after compression) after performing this operation
    pub compressed_size_final: AtomicU64,
    /// Number of files that were compressed before performing this operation
    pub compressed_file_count_start: AtomicU64,
    /// Number of files that were compressed after performing this operation
    pub compressed_file_count_final: AtomicU64,

    /// Number of files that were incompressible (only present when compressing)
    pub incompressible_file_count: AtomicU64,
    /// Number of errors encountered during this operation
    pub errors: AtomicU64,
}

impl Stats {
    fn add_start_file(&self, metadata: &Metadata, file_info: &FileInfo) {
        self.files
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.total_file_sizes
            .fetch_add(metadata.len(), std::sync::atomic::Ordering::Relaxed);
        self.compressed_size_start
            .fetch_add(file_info.on_disk_size, std::sync::atomic::Ordering::Relaxed);
        match file_info.compression_state {
            FileCompressionState::Compressed => {
                self.compressed_file_count_start
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
            FileCompressionState::Compressible => {}
            FileCompressionState::Incompressible(_) => {
                self.incompressible_file_count
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
        }
    }

    fn add_end_file(&self, _metadata: &Metadata, file_info: &FileInfo) {
        self.compressed_size_final
            .fetch_add(file_info.on_disk_size, std::sync::atomic::Ordering::Relaxed);
        if let FileCompressionState::Compressed = file_info.compression_state {
            self.compressed_file_count_final
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
    }

    pub(crate) fn add_error(&self) {
        self.errors
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    #[must_use]
    pub fn compression_savings(&self) -> f64 {
        let total_file_sizes = self
            .total_file_sizes
            .load(std::sync::atomic::Ordering::Relaxed);
        if total_file_sizes == 0 {
            return 0.0;
        }
        let compressed_size = self
            .compressed_size_final
            .load(std::sync::atomic::Ordering::Relaxed);
        1.0 - (compressed_size as f64 / total_file_sizes as f64)
    }

    #[must_use]
    pub fn compression_change_portion(&self) -> f64 {
        let compressed_size_start = self
            .compressed_size_start
            .load(std::sync::atomic::Ordering::Relaxed);
        if compressed_size_start == 0 {
            return 0.0;
        }
        let compressed_size_final = self
            .compressed_size_final
            .load(std::sync::atomic::Ordering::Relaxed);
        // This is reversed because we're looking at the change in compression:
        // we want a smaller final size to be a positive change in compression
        (compressed_size_start as f64 - compressed_size_final as f64) / compressed_size_start as f64
    }
}

#[derive(Debug, Clone, Default)]
pub struct ScanOptions {
    /// Simulate compression/decompression without modifying files or creating temp directories
    pub dry_run: bool,
    /// Include hidden files and directories (starting with `.`)
    pub include_hidden: bool,
    /// Skip files smaller than this size in bytes
    pub min_size: Option<u64>,
    /// Exclude files and directories matching these glob patterns
    pub exclude: Vec<String>,
    /// Recompress files that are already compressed
    pub force: bool,
}

fn glob_match(pattern: &str, text: &str) -> bool {
    let pat: Vec<char> = pattern.chars().collect();
    let txt: Vec<char> = text.chars().collect();
    let (mut pi, mut ti) = (0usize, 0usize);
    let mut star: Option<(usize, usize, bool)> = None;

    while ti < txt.len() {
        if pi < pat.len() && pat[pi] == '*' {
            let is_double = pi + 1 < pat.len() && pat[pi + 1] == '*';
            while pi < pat.len() && pat[pi] == '*' {
                pi += 1;
            }
            star = Some((pi, ti, is_double));
        } else if pi < pat.len() && ((pat[pi] == '?' && txt[ti] != '/') || pat[pi] == txt[ti]) {
            pi += 1;
            ti += 1;
        } else if let Some((spi, ref mut sti, is_double)) = star {
            if !is_double && txt[*sti] == '/' {
                return false;
            }
            *sti += 1;
            pi = spi;
            ti = *sti;
        } else {
            return false;
        }
    }
    while pi < pat.len() && pat[pi] == '*' {
        pi += 1;
    }
    pi == pat.len()
}

fn matches_path_suffix(pattern: &str, full_path: &str) -> bool {
    if glob_match(pattern, full_path) {
        return true;
    }
    full_path
        .char_indices()
        .any(|(idx, ch)| ch == '/' && glob_match(pattern, &full_path[idx + 1..]))
}

pub(crate) fn matches_exclude(patterns: &[String], path: &Path) -> bool {
    if patterns.is_empty() {
        return false;
    }
    let file_name = path
        .file_name()
        .map(|s| s.to_string_lossy())
        .unwrap_or_default();
    let full_path = path.to_string_lossy();

    for pattern in patterns {
        if let Some(mut rest) = pattern.strip_prefix("**/") {
            while let Some(next) = rest.strip_prefix("**/") {
                rest = next;
            }
            if (!rest.contains('/') && glob_match(rest, &file_name))
                || matches_path_suffix(rest, &full_path)
            {
                return true;
            }
        } else if pattern.contains('/') {
            if pattern.starts_with('/') {
                if glob_match(pattern, &full_path) {
                    return true;
                }
            } else if matches_path_suffix(pattern, &full_path) {
                return true;
            }
        } else if glob_match(pattern, &file_name) {
            return true;
        }
    }
    false
}

#[derive(Default)]
pub struct FileCompressor {
    bg_threads: BackgroundThreads,
    cancel: Arc<AtomicBool>,
}

impl FileCompressor {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    #[must_use]
    pub fn with_threads(jobs: usize) -> Self {
        Self {
            bg_threads: BackgroundThreads::with_threads(jobs),
            cancel: Arc::new(AtomicBool::new(false)),
        }
    }

    #[must_use]
    pub fn cancel_token(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.cancel)
    }

    pub fn cancel(&self) {
        self.cancel.store(true, std::sync::atomic::Ordering::SeqCst);
    }

    #[tracing::instrument(skip_all)]
    pub fn recursive_compress<'a, P>(
        &mut self,
        paths: impl IntoIterator<Item = &'a Path>,
        kind: Kind,
        minimum_compression_ratio: f64,
        level: u32,
        progress: &P,
        verify: bool,
    ) -> Stats
    where
        P: Progress + Send + Sync,
        P::Task: Send + Sync + 'static,
    {
        self.recursive_compress_with_options(
            paths,
            kind,
            minimum_compression_ratio,
            level,
            progress,
            verify,
            ScanOptions::default(),
        )
    }

    #[allow(clippy::too_many_arguments)]
    #[tracing::instrument(skip_all)]
    pub fn recursive_compress_with_options<'a, P>(
        &mut self,
        paths: impl IntoIterator<Item = &'a Path>,
        kind: Kind,
        minimum_compression_ratio: f64,
        level: u32,
        progress: &P,
        verify: bool,
        options: ScanOptions,
    ) -> Stats
    where
        P: Progress + Send + Sync,
        P::Task: Send + Sync + 'static,
    {
        self.bg_threads.scan(
            Mode::Compress {
                kind,
                level,
                minimum_compression_ratio,
            },
            paths,
            progress,
            verify,
            Arc::clone(&self.cancel),
            options,
        )
    }

    #[tracing::instrument(skip_all)]
    pub fn recursive_decompress<'a, P>(
        &mut self,
        paths: impl IntoIterator<Item = &'a Path>,
        manual: bool,
        progress: &P,
        verify: bool,
    ) -> Stats
    where
        P: Progress + Send + Sync,
        P::Task: Send + Sync + 'static,
    {
        self.recursive_decompress_with_options(
            paths,
            manual,
            progress,
            verify,
            ScanOptions::default(),
        )
    }

    #[tracing::instrument(skip_all)]
    pub fn recursive_decompress_with_options<'a, P>(
        &mut self,
        paths: impl IntoIterator<Item = &'a Path>,
        manual: bool,
        progress: &P,
        verify: bool,
        options: ScanOptions,
    ) -> Stats
    where
        P: Progress + Send + Sync,
        P::Task: Send + Sync + 'static,
    {
        let mode = if manual {
            Mode::DecompressManually
        } else {
            Mode::DecompressByReading
        };
        self.bg_threads.scan(
            mode,
            paths,
            progress,
            verify,
            Arc::clone(&self.cancel),
            options,
        )
    }
}

fn try_read_all<R: Read>(mut r: R, buf: &mut [u8]) -> io::Result<usize> {
    let bulk_read_span = tracing::trace_span!(
        "try_read_all",
        len = buf.len(),
        read_len = tracing::field::Empty,
    );
    let full_len = buf.len();
    let mut remaining = buf;
    loop {
        let _enter = bulk_read_span.enter();
        let n = match r.read(remaining) {
            Ok(n) => n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        };
        if n == 0 {
            break;
        }
        remaining = &mut remaining[n..];
        if remaining.is_empty() {
            return Ok(full_len);
        }
    }
    let read_len = full_len - remaining.len();

    bulk_read_span.record("read_len", read_len);
    Ok(read_len)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::progress::{SkipReason, Task};
    use crate::volumes::Volumes;
    use std::collections::HashMap;
    use std::os::unix::fs::symlink;
    use std::path::PathBuf;
    use std::sync::Mutex;
    use std::time::SystemTime;
    use std::{fs, iter};
    use tempfile::TempDir;
    use walkdir::WalkDir;

    struct NoProgress;
    impl Task for NoProgress {
        fn increment(&self, _amt: u64) {}
        fn error(&self, _message: &str) {}
    }
    impl Progress for NoProgress {
        type Task = NoProgress;

        fn error(&self, path: &Path, message: &str) {
            panic!("Expected no errors, got {message} for {path:?}");
        }

        fn file_task(&self, _path: &Path, _size: u64) -> Self::Task {
            NoProgress
        }
    }

    struct MockProgress {
        skip_reasons: Mutex<HashMap<PathBuf, SkipReason>>,
    }
    impl Progress for MockProgress {
        type Task = NoProgress;

        fn error(&self, path: &Path, message: &str) {
            panic!("Expected no errors, got {message} for {path:?}");
        }

        fn file_skipped(&self, path: &Path, why: SkipReason) {
            self.skip_reasons
                .lock()
                .unwrap()
                .insert(path.to_owned(), why);
        }

        fn file_task(&self, _path: &Path, _size: u64) -> Self::Task {
            NoProgress
        }
    }

    #[derive(Debug)]
    struct EntryInfo {
        path: PathBuf,
        modified_time: SystemTime,
        content: Option<Vec<u8>>,
    }

    fn assert_entries_equal(old: &[EntryInfo], new: &[EntryInfo]) {
        assert_eq!(old.len(), new.len());
        for (old, new) in old.iter().zip(new.iter()) {
            assert_eq!(old.path, new.path);
            assert_eq!(
                old.modified_time,
                new.modified_time,
                "modified time mismatch at {}",
                old.path.display()
            );
            assert_eq!(
                old.content,
                new.content,
                "content mismatch at {}",
                old.path.display()
            );
        }
    }

    fn recursive_read(dir: &Path) -> Vec<EntryInfo> {
        let mut result = Vec::new();
        for item in WalkDir::new(dir).sort_by_file_name() {
            let item = item.unwrap();
            let metadata = item.metadata().unwrap();
            let modified_time = metadata.modified().unwrap();
            let content = if !item.file_type().is_dir() {
                Some(fs::read(item.path()).unwrap())
            } else {
                None
            };

            result.push(EntryInfo {
                path: item.into_path(),
                modified_time,
                content,
            });
        }
        result
    }

    fn populate_dir(dir: &Path) {
        // Empty file
        fs::write(dir.join("EMPTY"), b"").unwrap();

        // Medium files
        for i in 0u8..=0xFF {
            let p = dir.join(format!("{i}"));
            fs::write(p, vec![i; usize::from(i) * 1024]).unwrap();
        }

        let subdir = dir.join("subdir");
        fs::create_dir(&subdir).unwrap();
        // Tiny Files
        for i in 0u8..=0xFF {
            let p = subdir.join(format!("{i}"));
            fs::write(p, vec![i; usize::from(i)]).unwrap();
        }

        let big_file = dir.join("BIG");
        let mut big_content = Vec::new();
        for i in 0u8..=0xFF {
            big_content.extend_from_slice(&[i; 1234]);
        }
        fs::write(big_file, big_content).unwrap();
    }

    fn compress_folder(compressor_kind: Kind, dir: &Path) {
        let mut uncompressed_file = tempfile::NamedTempFile::new().unwrap();
        uncompressed_file.write_all(&[0; 8 * 1024]).unwrap();
        uncompressed_file.flush().unwrap();
        populate_dir(dir);
        symlink(uncompressed_file.path(), dir.join("symlink")).unwrap();

        let old_contents = recursive_read(dir);

        let mut fc = FileCompressor::new();
        fc.recursive_compress(iter::once(dir), compressor_kind, 1.0, 2, &NoProgress, true);
        std::thread::sleep(std::time::Duration::from_millis(10));

        let new_contents = recursive_read(dir);
        assert_entries_equal(&old_contents, &new_contents);

        let info = info::get_recursive(dir).unwrap();
        // These are very compressible files
        assert!(info.compression_savings_fraction() > 0.5);

        // Expect symlinked file to not be compressed
        assert!(matches!(
            info::get_file_info(
                uncompressed_file.path(),
                &uncompressed_file.as_file().metadata().unwrap(),
                &Volumes::new(),
            )
            .compression_state,
            FileCompressionState::Compressible,
        ));
        assert!(dir.join("symlink").is_symlink());

        // Now Decompress
        let mut fc = FileCompressor::new();
        fc.recursive_decompress(iter::once(dir), true, &NoProgress, true);

        let new_contents = recursive_read(dir);
        assert_entries_equal(&old_contents, &new_contents);
    }

    #[test]
    fn compress_single_file() {
        let mut compressible_file = tempfile::NamedTempFile::new().unwrap();
        compressible_file.write_all(&[0; 16 * 1024]).unwrap();
        compressible_file.flush().unwrap();
        let contents = recursive_read(compressible_file.path());

        let mut fc = FileCompressor::new();
        fc.recursive_compress(
            iter::once(compressible_file.path()),
            Kind::default(),
            1.0,
            2,
            &NoProgress,
            true,
        );

        let new_contents = recursive_read(compressible_file.path());
        assert_entries_equal(&contents, &new_contents);

        let info = info::get_recursive(compressible_file.path()).unwrap();
        // These are very compressible files
        assert!(info.compression_savings_fraction() > 0.5);
    }

    #[test]
    fn compress_dir_and_file() {
        let outer_dir = TempDir::new().unwrap();
        let inner_dir = outer_dir.path().join("inner");
        fs::create_dir(&inner_dir).unwrap();
        populate_dir(&inner_dir);

        let inner_file_path = outer_dir.path().join("file");
        let mut inner_file = File::create(&inner_file_path).unwrap();
        inner_file.write_all(&[0; 16 * 1024]).unwrap();
        inner_file.flush().unwrap();

        let contents = recursive_read(outer_dir.path());

        let mut fc = FileCompressor::new();
        fc.recursive_compress(
            [inner_dir.as_path(), inner_file_path.as_path()],
            Kind::default(),
            1.0,
            2,
            &NoProgress,
            false,
        );

        let new_contents = recursive_read(outer_dir.path());
        assert_entries_equal(&contents, &new_contents);

        let info = info::get_recursive(outer_dir.path()).unwrap();
        // These are very compressible files
        assert!(info.compression_savings_fraction() > 0.5);
    }

    #[cfg(feature = "zlib")]
    #[test]
    fn compress_zlib() {
        let dir = TempDir::new().unwrap();
        compress_folder(Kind::Zlib, dir.path());
    }

    #[cfg(feature = "lzvn")]
    #[test]
    fn compress_lzvn() {
        let dir = TempDir::new().unwrap();
        compress_folder(Kind::Lzvn, dir.path());
    }

    #[cfg(feature = "lzfse")]
    #[test]
    fn compress_lzfse() {
        let dir = TempDir::new().unwrap();
        compress_folder(Kind::Lzfse, dir.path());
    }

    #[test]
    fn compress_with_hardlinks() {
        let dir = TempDir::new().unwrap();
        let orig_file = dir.path().join("test1.txt");
        fs::write(&orig_file, b"fooooooobaaaaar").unwrap();
        let second_file = dir.path().join("test2.txt");
        fs::hard_link(&orig_file, &second_file).unwrap();

        let progress = MockProgress {
            skip_reasons: Mutex::new(HashMap::new()),
        };

        let orig_contents = recursive_read(dir.path());
        let mut fc = FileCompressor::new();
        fc.recursive_compress([dir.path()], Kind::default(), 2.0, 2, &progress, false);
        let next_contents = recursive_read(dir.path());
        assert_entries_equal(&orig_contents, &next_contents);

        let skip_reasons = progress.skip_reasons.into_inner().unwrap();
        assert_eq!(skip_reasons.len(), 2);
        assert!(matches!(skip_reasons[&orig_file], SkipReason::HardLink));
        assert!(matches!(skip_reasons[&second_file], SkipReason::HardLink));

        assert!(!info::get(&orig_file).unwrap().is_compressed);
        assert!(!info::get(&second_file).unwrap().is_compressed);
    }

    #[test]
    fn decompress_with_verify() {
        for manual in [false, true] {
            let dir = TempDir::new().unwrap();
            let file = dir.path().join("sample.txt");
            fs::write(&file, vec![b'a'; 128 * 1024]).unwrap();

            let orig_contents = recursive_read(dir.path());
            let mut fc = FileCompressor::new();
            let compress_stats =
                fc.recursive_compress([dir.path()], Kind::default(), 1.0, 2, &NoProgress, true);
            assert_eq!(
                compress_stats
                    .errors
                    .load(std::sync::atomic::Ordering::Relaxed),
                0
            );
            assert!(info::get(&file).unwrap().is_compressed);

            let decompress_stats = fc.recursive_decompress([dir.path()], manual, &NoProgress, true);
            assert_eq!(
                decompress_stats
                    .errors
                    .load(std::sync::atomic::Ordering::Relaxed),
                0
            );
            assert!(!info::get(&file).unwrap().is_compressed);

            let new_contents = recursive_read(dir.path());
            assert_entries_equal(&orig_contents, &new_contents);
        }
    }

    #[test]
    fn missing_path_records_error() {
        struct RecordingProgress {
            errors: Mutex<Vec<(PathBuf, String)>>,
        }
        impl Progress for RecordingProgress {
            type Task = NoProgress;

            fn error(&self, path: &Path, message: &str) {
                self.errors
                    .lock()
                    .unwrap()
                    .push((path.to_owned(), message.to_owned()));
            }

            fn file_task(&self, _path: &Path, _size: u64) -> Self::Task {
                NoProgress
            }
        }

        let dir = TempDir::new().unwrap();
        let missing = dir.path().join("does-not-exist");
        let progress = RecordingProgress {
            errors: Mutex::new(Vec::new()),
        };

        let mut fc = FileCompressor::new();
        let stats = fc.recursive_compress(
            [missing.as_path()],
            Kind::default(),
            1.0,
            2,
            &progress,
            false,
        );
        assert_eq!(stats.errors.load(std::sync::atomic::Ordering::Relaxed), 1);
        assert_eq!(progress.errors.lock().unwrap().len(), 1);
        assert!(!stats.compression_savings().is_nan());
        assert_eq!(stats.compression_savings(), 0.0);
        assert!(!stats.compression_change_portion().is_nan());
        assert_eq!(stats.compression_change_portion(), 0.0);
    }

    #[test]
    fn ensure_unchanged_detects_modification() {
        let dir = TempDir::new().unwrap();
        let file = dir.path().join("target.txt");
        fs::write(&file, b"original").unwrap();
        let orig_meta = file.symlink_metadata().unwrap();

        threads::writer::ensure_unchanged(&file, &orig_meta).unwrap();

        // Modify content and size
        fs::write(&file, b"modified content").unwrap();
        assert!(threads::writer::ensure_unchanged(&file, &orig_meta).is_err());

        // Replace with a new file (different inode)
        let orig_meta = file.symlink_metadata().unwrap();
        let replacement = dir.path().join("replacement.txt");
        fs::write(&replacement, b"modified content").unwrap();
        fs::rename(&replacement, &file).unwrap();
        assert!(threads::writer::ensure_unchanged(&file, &orig_meta).is_err());
    }

    #[test]
    fn cancel_stops_and_cleans_temp_dirs() {
        let dir = TempDir::new().unwrap();
        let file = dir.path().join("compressible.bin");
        fs::write(&file, vec![0u8; 256 * 1024]).unwrap();

        let orig_contents = recursive_read(dir.path());
        let mut fc = FileCompressor::new();
        fc.cancel();
        let stats =
            fc.recursive_compress([dir.path()], Kind::default(), 1.0, 2, &NoProgress, false);
        assert_eq!(stats.errors.load(std::sync::atomic::Ordering::Relaxed), 0);
        assert!(!info::get(&file).unwrap().is_compressed);

        let new_contents = recursive_read(dir.path());
        assert_entries_equal(&orig_contents, &new_contents);

        let leftover_tmp: Vec<_> = fs::read_dir(dir.path())
            .unwrap()
            .filter_map(Result::ok)
            .filter(|entry| {
                entry
                    .file_name()
                    .to_string_lossy()
                    .starts_with("applesauce_tmp")
            })
            .collect();
        assert!(
            leftover_tmp.is_empty(),
            "unexpected leftover temp dirs: {leftover_tmp:?}"
        );
    }

    #[test]
    fn sparse_file_not_inflated() {
        let dir = TempDir::new().unwrap();
        let sparse = dir.path().join("sparse.bin");
        let f = File::create(&sparse).unwrap();
        f.set_len(1024 * 1024).unwrap();
        drop(f);

        let mut fc = FileCompressor::new();
        let stats =
            fc.recursive_compress([dir.path()], Kind::default(), 0.95, 2, &NoProgress, false);
        assert_eq!(stats.errors.load(std::sync::atomic::Ordering::Relaxed), 0);
        assert!(!info::get(&sparse).unwrap().is_compressed);
    }

    #[test]
    fn compress_skips_apfs_clones() {
        let dir = TempDir::new().unwrap();
        let orig = dir.path().join("orig.bin");
        let cloned = dir.path().join("cloned.bin");
        fs::write(&orig, vec![0x42u8; 64 * 1024]).unwrap();

        let status = std::process::Command::new("cp")
            .args(["-c"])
            .arg(&orig)
            .arg(&cloned)
            .status()
            .unwrap();
        if !status.success() {
            eprintln!("cp -c not supported on this filesystem, skipping clone test");
            return;
        }

        let refcnt = info::clone_refcnt(&orig).unwrap();
        assert!(
            matches!(refcnt, Some(n) if n > 1),
            "expected APFS clone_refcnt > 1, got {refcnt:?}"
        );
        let progress = MockProgress {
            skip_reasons: Mutex::new(HashMap::new()),
        };
        let mut fc = FileCompressor::new();
        let stats = fc.recursive_compress([dir.path()], Kind::default(), 1.0, 2, &progress, false);
        assert_eq!(stats.errors.load(std::sync::atomic::Ordering::Relaxed), 0);

        let skip_reasons = progress.skip_reasons.into_inner().unwrap();
        assert_eq!(skip_reasons.len(), 2);
        assert!(matches!(skip_reasons[&orig], SkipReason::ApfsClone));
        assert!(matches!(skip_reasons[&cloned], SkipReason::ApfsClone));
        assert!(!info::get(&orig).unwrap().is_compressed);
        assert!(!info::get(&cloned).unwrap().is_compressed);
    }

    #[test]
    fn early_bailout_large_incompressible() {
        let dir = TempDir::new().unwrap();
        let file = dir.path().join("random.bin");
        // Deterministic xorshift64 pseudo-random data (incompressible).
        let mut state: u64 = 0x9e37_79b9_7f4a_7c15;
        let mut data = vec![0u8; 2 * 1024 * 1024];
        for chunk in data.as_chunks_mut::<8>().0 {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            *chunk = state.to_le_bytes();
        }
        fs::write(&file, &data).unwrap();

        let mut fc = FileCompressor::with_threads(2);
        let stats =
            fc.recursive_compress([dir.path()], Kind::default(), 0.95, 2, &NoProgress, false);
        assert_eq!(stats.errors.load(std::sync::atomic::Ordering::Relaxed), 0);
        assert!(!info::get(&file).unwrap().is_compressed);
    }

    #[test]
    fn with_threads_single_worker() {
        let dir = TempDir::new().unwrap();
        let file = dir.path().join("sample.bin");
        fs::write(&file, vec![0xabu8; 192 * 1024]).unwrap();
        let orig_contents = recursive_read(dir.path());

        let mut fc = FileCompressor::with_threads(1);
        let c_stats =
            fc.recursive_compress([dir.path()], Kind::default(), 1.0, 2, &NoProgress, true);
        assert_eq!(c_stats.errors.load(std::sync::atomic::Ordering::Relaxed), 0);
        assert!(info::get(&file).unwrap().is_compressed);

        let d_stats = fc.recursive_decompress([dir.path()], false, &NoProgress, true);
        assert_eq!(d_stats.errors.load(std::sync::atomic::Ordering::Relaxed), 0);
        assert!(!info::get(&file).unwrap().is_compressed);

        let new_contents = recursive_read(dir.path());
        assert_entries_equal(&orig_contents, &new_contents);
    }

    #[test]
    fn glob_matches_exclude_patterns() {
        let patterns = vec![
            "*.log".to_owned(),
            "node_modules".to_owned(),
            "foo/bar/*.txt".to_owned(),
            "**/cache/*".to_owned(),
        ];
        assert!(matches_exclude(&patterns, Path::new("/tmp/a/b/debug.log")));
        assert!(matches_exclude(&patterns, Path::new("/tmp/node_modules")));
        assert!(matches_exclude(
            &patterns,
            Path::new("/tmp/proj/foo/bar/notes.txt")
        ));
        assert!(matches_exclude(
            &patterns,
            Path::new("/tmp/proj/sub/cache/item.bin")
        ));
        assert!(!matches_exclude(&patterns, Path::new("/tmp/a/b/debug.txt")));
        assert!(!matches_exclude(
            &patterns,
            Path::new("/tmp/proj/foo/baz/notes.txt")
        ));
        assert!(!matches_exclude(
            &patterns,
            Path::new("/tmp/proj/foo/bar/sub/notes.txt")
        ));
    }

    #[test]
    fn dry_run_does_not_modify_files() {
        let dir = TempDir::new().unwrap();
        let file = dir.path().join("sample.bin");
        fs::write(&file, vec![0x11u8; 128 * 1024]).unwrap();

        let mut fc = FileCompressor::new();
        let stats = fc.recursive_compress_with_options(
            [dir.path()],
            Kind::default(),
            1.0,
            2,
            &NoProgress,
            false,
            ScanOptions {
                dry_run: true,
                ..ScanOptions::default()
            },
        );
        assert_eq!(stats.errors.load(std::sync::atomic::Ordering::Relaxed), 0);
        assert_eq!(
            stats
                .compressed_file_count_final
                .load(std::sync::atomic::Ordering::Relaxed),
            1
        );
        assert!(!info::get(&file).unwrap().is_compressed);
        let leftover_tmp: Vec<_> = fs::read_dir(dir.path())
            .unwrap()
            .filter_map(Result::ok)
            .filter(|entry| {
                entry
                    .file_name()
                    .to_string_lossy()
                    .starts_with("applesauce_tmp")
            })
            .collect();
        assert!(leftover_tmp.is_empty());
    }

    #[test]
    fn filters_min_size_exclude_and_hidden() {
        let dir = TempDir::new().unwrap();
        let hidden_dir = dir.path().join(".hidden");
        fs::create_dir(&hidden_dir).unwrap();
        let secret = hidden_dir.join("secret.bin");
        fs::write(&secret, vec![0u8; 64 * 1024]).unwrap();

        let tiny = dir.path().join("tiny.bin");
        fs::write(&tiny, vec![0u8; 512]).unwrap();

        let excluded_file = dir.path().join("app.log");
        fs::write(&excluded_file, vec![0u8; 64 * 1024]).unwrap();

        let ignored_dir = dir.path().join("ignored");
        fs::create_dir(&ignored_dir).unwrap();
        let ignored_file = ignored_dir.join("data.bin");
        fs::write(&ignored_file, vec![0u8; 64 * 1024]).unwrap();

        let normal = dir.path().join("normal.bin");
        fs::write(&normal, vec![0u8; 64 * 1024]).unwrap();

        let mut fc = FileCompressor::new();
        let stats = fc.recursive_compress_with_options(
            [dir.path()],
            Kind::default(),
            1.0,
            2,
            &NoProgress,
            false,
            ScanOptions {
                include_hidden: false,
                min_size: Some(4096),
                exclude: vec!["*.log".to_owned(), "ignored".to_owned()],
                ..ScanOptions::default()
            },
        );
        assert_eq!(stats.errors.load(std::sync::atomic::Ordering::Relaxed), 0);
        assert!(info::get(&normal).unwrap().is_compressed);
        assert!(!info::get(&secret).unwrap().is_compressed);
        assert!(!info::get(&tiny).unwrap().is_compressed);
        assert!(!info::get(&excluded_file).unwrap().is_compressed);
        assert!(!info::get(&ignored_file).unwrap().is_compressed);

        // Now include hidden files
        let stats = fc.recursive_compress_with_options(
            [dir.path()],
            Kind::default(),
            1.0,
            2,
            &NoProgress,
            false,
            ScanOptions {
                include_hidden: true,
                min_size: Some(4096),
                exclude: vec!["*.log".to_owned(), "ignored".to_owned()],
                ..ScanOptions::default()
            },
        );
        assert_eq!(stats.errors.load(std::sync::atomic::Ordering::Relaxed), 0);
        assert!(info::get(&secret).unwrap().is_compressed);
    }

    #[cfg(all(feature = "zlib", feature = "lzfse"))]
    #[test]
    fn force_recompress_changes_algorithm() {
        let dir = TempDir::new().unwrap();
        let file = dir.path().join("recompress.bin");
        fs::write(&file, vec![0x33u8; 128 * 1024]).unwrap();
        let orig_contents = recursive_read(dir.path());

        let mut fc = FileCompressor::new();
        let stats = fc.recursive_compress([dir.path()], Kind::Zlib, 1.0, 2, &NoProgress, true);
        assert_eq!(stats.errors.load(std::sync::atomic::Ordering::Relaxed), 0);
        let first_info = info::get(&file).unwrap();
        assert!(first_info.is_compressed);
        let (first_kind, _) = first_info
            .decmpfs_info
            .unwrap()
            .unwrap()
            .compression_type
            .compression_storage()
            .unwrap();
        assert_eq!(first_kind, Kind::Zlib);

        let stats = fc.recursive_compress_with_options(
            [dir.path()],
            Kind::Lzfse,
            1.0,
            5,
            &NoProgress,
            true,
            ScanOptions {
                force: true,
                ..ScanOptions::default()
            },
        );
        assert_eq!(stats.errors.load(std::sync::atomic::Ordering::Relaxed), 0);
        let second_info = info::get(&file).unwrap();
        assert!(second_info.is_compressed);
        let (second_kind, _) = second_info
            .decmpfs_info
            .unwrap()
            .unwrap()
            .compression_type
            .compression_storage()
            .unwrap();
        assert_eq!(second_kind, Kind::Lzfse);

        let new_contents = recursive_read(dir.path());
        assert_entries_equal(&orig_contents, &new_contents);
    }

    #[test]
    fn skip_read_only_parent_dir() {
        use std::os::unix::fs::PermissionsExt;

        let dir = TempDir::new().unwrap();
        let ro = dir.path().join("ro");
        fs::create_dir(&ro).unwrap();
        let file = ro.join("file.bin");
        fs::write(&file, vec![0u8; 64 * 1024]).unwrap();
        fs::set_permissions(&ro, fs::Permissions::from_mode(0o555)).unwrap();

        let progress = MockProgress {
            skip_reasons: Mutex::new(HashMap::new()),
        };
        let mut fc = FileCompressor::new();
        let stats = fc.recursive_compress([dir.path()], Kind::default(), 1.0, 2, &progress, false);

        // Restore write permission before asserting so TempDir cleanup always succeeds.
        fs::set_permissions(&ro, fs::Permissions::from_mode(0o755)).unwrap();

        assert_eq!(stats.errors.load(std::sync::atomic::Ordering::Relaxed), 0);
        let skip_reasons = progress.skip_reasons.into_inner().unwrap();
        assert!(matches!(
            skip_reasons.get(&file),
            Some(SkipReason::PermissionDenied)
        ));
        assert!(!info::get(&file).unwrap().is_compressed);
    }
}
