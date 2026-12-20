use crate::progress::Progress;
use crate::threads::OperationContext;
use crate::{info, times};
use std::fs::Metadata;
use std::path::{Path, PathBuf};
use std::sync::Arc;

fn dir_is_writable(dir: &Path) -> bool {
    info::with_path_cstr(dir, |cstr| {
        // SAFETY: `cstr` is a valid null-terminated C string.
        Ok(unsafe { libc::access(cstr.as_ptr(), libc::W_OK) == 0 })
    })
    .unwrap_or(false)
}

#[derive(Debug, Clone)]
struct EntryState {
    resetter: Option<Arc<times::Resetter>>,
    parent_writable: bool,
}

impl Default for EntryState {
    fn default() -> Self {
        Self {
            resetter: None,
            parent_writable: true,
        }
    }
}

fn walk_dir_over(
    path: &Path,
    context: Arc<OperationContext>,
) -> jwalk::WalkDirGeneric<((), EntryState)> {
    let walker = jwalk::WalkDirGeneric::new(path).skip_hidden(!context.options().include_hidden);
    walker.process_read_dir(
        move |_depth,
              path: &Path,
              _state,
              entries: &mut Vec<jwalk::Result<jwalk::DirEntry<((), EntryState)>>>| {
            let mut reset_times: Option<Option<Arc<times::Resetter>>> = None;
            let dry_run = context.options().dry_run;
            let parent_writable = dry_run || dir_is_writable(path);
            // Remove ignored directories from the list of entries.
            // Also, add the client state to the entry.
            entries.retain_mut(|entry| {
                if let Ok(entry) = entry {
                    let entry_path = entry.path();
                    if entry.file_type().is_dir()
                        && (context.is_temp_dir(&entry_path)
                            || crate::matches_exclude(&context.options().exclude, &entry_path))
                    {
                        return false;
                    }
                    #[allow(clippy::filetype_is_file)]
                    if entry.file_type().is_file() {
                        entry.client_state.parent_writable = parent_writable;
                        if !dry_run && parent_writable {
                            let reset_times = match &mut reset_times {
                                Some(reset_times) => reset_times,
                                None => reset_times.insert(
                                    times::save_times(path)
                                        .and_then(|saved_times| {
                                            times::Resetter::new(path, saved_times)
                                        })
                                        .ok()
                                        .map(Arc::new),
                                ),
                            };
                            entry.client_state.resetter.clone_from(reset_times);
                        }
                    }
                }
                true
            });
        },
    )
}

pub struct Walker<'a, P> {
    paths: Vec<&'a Path>,
    progress: &'a P,
}

impl<'a, P: Progress + Send + Sync> Walker<'a, P> {
    pub fn new(progress: &'a P) -> Self {
        Self {
            paths: Vec::new(),
            progress,
        }
    }

    pub fn add_path(&mut self, path: &'a Path) {
        self.paths.push(path);
    }

    pub fn run(
        self,
        context: &Arc<OperationContext>,
        f: impl Fn(Metadata, PathBuf, Option<Arc<times::Resetter>>, bool) + Send + Sync,
    ) {
        for path in self.paths {
            if context.is_cancelled() {
                break;
            }
            let walker = walk_dir_over(path, Arc::clone(context));
            for entry in walker {
                if context.is_cancelled() {
                    break;
                }
                let mut entry = match entry {
                    Ok(entry) => entry,
                    Err(e) => {
                        context.record_error();
                        self.progress
                            .error(Path::new("?"), &format!("error scanning: {e}"));
                        continue;
                    }
                };
                let path = entry.path();
                let metadata = match entry.metadata() {
                    Ok(metadata) => metadata,
                    Err(e) => {
                        context.record_error();
                        self.progress
                            .error(&path, &format!("error getting metadata: {e}"));
                        continue;
                    }
                };
                if metadata.is_dir() {
                    continue;
                }
                let parent_writable = if entry.depth() == 0 {
                    context.options().dry_run || path.parent().is_none_or(dir_is_writable)
                } else {
                    entry.client_state.parent_writable
                };
                f(
                    metadata,
                    path,
                    entry.client_state.resetter.take(),
                    parent_writable,
                )
            }
        }
    }
}
