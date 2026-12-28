// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

//! Isolated hidden staging directory and atomic publication for local
//! [`super::listing::ListingDatabase::create_table`] operations.
//!
//! When creating a brand-new local table (named or plain-local explicit
//! `location`) whose target directory does not yet exist, LanceDB commits the
//! dataset inside a unique hidden `<parent>/.lancedb_staging_<rand>` directory
//! (which does not end in `.lance` and is therefore invisible to `table_names()`
//! and `list_tables()`), drops handles, and atomically publishes via
//! `std::fs::rename(staging_dir, final_dir)`.
//!
//! - On any failure (mid-stream error, late spill read error, Blob V2 sidecar
//!   error, post-EOF error, or future cancellation), the exclusive staging
//!   directory is removed only after Lance's in-flight `spawn_blocking` I/O
//!   completes, leaving zero visible `<name>.lance` stubs and zero leaked
//!   `.lancedb_staging_*` directories.
//! - If a concurrent writer creates `<final_dir>` before `rename` runs, the
//!   worker replays the committed staged dataset (preserving both legacy Blob
//!   v1 payloads via `BlobHandling::SomeBlobsBinary` and Blob V2 payloads via
//!   `BlobV2BatchRewritePlan` with `preserve_managed=false`) through a
//!   `ReplayCommitHandler` that enforces atomic `manifest.version == 1`
//!   create-only semantics and persistent cancellation, then reopens the final
//!   table with the normal commit handler so subsequent `add()` operations work.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use arrow_array::cast::AsArray;
use arrow_array::types::UInt64Type;
use arrow_array::{Array, RecordBatch};
use arrow_schema::{DataType, Schema, SchemaRef};
use async_trait::async_trait;
use futures::{StreamExt, TryStreamExt, stream::BoxStream};
use lance::dataset::{
    BlobV2BatchRewritePlan, ReadParams, WriteMode, WriteParams, builder::DatasetBuilder,
};
use lance::io::{RecordBatchStream, Storage};
use lance_core::datatypes::BlobHandling;
use lance_io::storage::Path as ObjectPath;
use lance_namespace::LanceNamespace;
use lance_table::format::{IndexMetadata, Manifest, Transaction};
use lance_table::io::commit::{
    CommitError, CommitHandler, ManifestLocation, ManifestNamingScheme, ManifestWriter,
    PredecessorIdentity, commit_handler_from_url_and_store, write_version_hint,
};
use tokio::sync::watch;

use crate::arrow::{SendableRecordBatchStream, SimpleRecordBatchStream};
use crate::data::scannable::Scannable;
use crate::database::listing::LANCE_FILE_EXTENSION;
use crate::error::{Error, Result};
use crate::table::NativeTable;

#[cfg(test)]
pub mod test_hooks {
    use std::collections::{HashMap, HashSet};
    use std::sync::{LazyLock, Mutex};
    use tokio::sync::Notify;

    #[derive(Clone)]
    pub struct StagePauseHook {
        pub entered: std::sync::Arc<Notify>,
        pub release: std::sync::Arc<Notify>,
    }

    type HookMap = LazyLock<Mutex<HashMap<String, StagePauseHook>>>;

    static BEFORE_RENAME_HOOKS: HookMap = LazyLock::new(|| Mutex::new(HashMap::new()));
    static BEFORE_REPLAY_COMMIT_HOOKS: HookMap = LazyLock::new(|| Mutex::new(HashMap::new()));
    static AFTER_REPLAY_COMMIT_ENTERED_HOOKS: HookMap =
        LazyLock::new(|| Mutex::new(HashMap::new()));
    static BEFORE_ATOMIC_V1_COMMIT_HOOKS: LazyLock<
        Mutex<HashMap<std::path::PathBuf, StagePauseHook>>,
    > = LazyLock::new(|| Mutex::new(HashMap::new()));
    static AFTER_RECOVERY_HARD_LINK_HOOKS: LazyLock<
        Mutex<HashMap<std::path::PathBuf, StagePauseHook>>,
    > = LazyLock::new(|| Mutex::new(HashMap::new()));
    static BEFORE_VERIFY_V1_RESOLVE_HOOKS: LazyLock<
        Mutex<HashMap<std::path::PathBuf, StagePauseHook>>,
    > = LazyLock::new(|| Mutex::new(HashMap::new()));
    static AFTER_V1_BLOCKING_PUBLISH_HOOKS: LazyLock<
        Mutex<HashMap<std::path::PathBuf, StagePauseHook>>,
    > = LazyLock::new(|| Mutex::new(HashMap::new()));
    static INJECT_POST_VERSIONS_RENAME_FSYNC_ERR: LazyLock<Mutex<HashSet<std::path::PathBuf>>> =
        LazyLock::new(|| Mutex::new(HashSet::new()));
    static INJECT_RECOVERY_ROLLBACK_UNLINK_ERR: LazyLock<Mutex<HashSet<std::path::PathBuf>>> =
        LazyLock::new(|| Mutex::new(HashSet::new()));
    static INJECT_POST_PUBLISH_HEAD_ERR: LazyLock<Mutex<HashSet<std::path::PathBuf>>> =
        LazyLock::new(|| Mutex::new(HashSet::new()));
    static INJECT_RECOVERY_CONFLICT_CHECK_ERR: LazyLock<Mutex<HashSet<std::path::PathBuf>>> =
        LazyLock::new(|| Mutex::new(HashSet::new()));
    static WORKER_DONE_NOTIFIES: LazyLock<Mutex<HashMap<String, std::sync::Arc<Notify>>>> =
        LazyLock::new(|| Mutex::new(HashMap::new()));

    pub struct PathHookGuard {
        slot: &'static LazyLock<Mutex<HashMap<std::path::PathBuf, StagePauseHook>>>,
        target_dir: std::path::PathBuf,
    }

    impl Drop for PathHookGuard {
        fn drop(&mut self) {
            self.slot.lock().unwrap().remove(&self.target_dir);
        }
    }

    pub struct FsyncErrHookGuard {
        target_dir: std::path::PathBuf,
    }

    impl Drop for FsyncErrHookGuard {
        fn drop(&mut self) {
            INJECT_POST_VERSIONS_RENAME_FSYNC_ERR
                .lock()
                .unwrap()
                .remove(&self.target_dir);
        }
    }

    pub struct RollbackUnlinkErrHookGuard {
        target_dir: std::path::PathBuf,
    }

    impl Drop for RollbackUnlinkErrHookGuard {
        fn drop(&mut self) {
            INJECT_RECOVERY_ROLLBACK_UNLINK_ERR
                .lock()
                .unwrap()
                .remove(&self.target_dir);
        }
    }

    pub struct PostPublishHeadErrHookGuard {
        target_dir: std::path::PathBuf,
    }

    impl Drop for PostPublishHeadErrHookGuard {
        fn drop(&mut self) {
            INJECT_POST_PUBLISH_HEAD_ERR
                .lock()
                .unwrap()
                .remove(&self.target_dir);
        }
    }

    pub struct RecoveryConflictCheckErrHookGuard {
        target_dir: std::path::PathBuf,
    }

    impl Drop for RecoveryConflictCheckErrHookGuard {
        fn drop(&mut self) {
            INJECT_RECOVERY_CONFLICT_CHECK_ERR
                .lock()
                .unwrap()
                .remove(&self.target_dir);
        }
    }

    pub struct HookGuard {
        slot: &'static HookMap,
        table_name: String,
    }

    impl Drop for HookGuard {
        fn drop(&mut self) {
            self.slot.lock().unwrap().remove(&self.table_name);
        }
    }

    pub struct WorkerDoneGuard {
        table_name: String,
    }

    impl Drop for WorkerDoneGuard {
        fn drop(&mut self) {
            WORKER_DONE_NOTIFIES
                .lock()
                .unwrap()
                .remove(&self.table_name);
        }
    }

    pub fn arm_before_rename(table_name: &str, hook: StagePauseHook) -> HookGuard {
        BEFORE_RENAME_HOOKS
            .lock()
            .unwrap()
            .insert(table_name.to_string(), hook);
        HookGuard {
            slot: &BEFORE_RENAME_HOOKS,
            table_name: table_name.to_string(),
        }
    }

    pub fn arm_before_replay_commit(table_name: &str, hook: StagePauseHook) -> HookGuard {
        BEFORE_REPLAY_COMMIT_HOOKS
            .lock()
            .unwrap()
            .insert(table_name.to_string(), hook);
        HookGuard {
            slot: &BEFORE_REPLAY_COMMIT_HOOKS,
            table_name: table_name.to_string(),
        }
    }

    pub fn arm_during_replay_publishing(table_name: &str, hook: StagePauseHook) -> HookGuard {
        AFTER_REPLAY_COMMIT_ENTERED_HOOKS
            .lock()
            .unwrap()
            .insert(table_name.to_string(), hook);
        HookGuard {
            slot: &AFTER_REPLAY_COMMIT_ENTERED_HOOKS,
            table_name: table_name.to_string(),
        }
    }

    pub fn arm_worker_done(table_name: &str, notify: std::sync::Arc<Notify>) -> WorkerDoneGuard {
        WORKER_DONE_NOTIFIES
            .lock()
            .unwrap()
            .insert(table_name.to_string(), notify);
        WorkerDoneGuard {
            table_name: table_name.to_string(),
        }
    }

    pub fn arm_before_atomic_v1_commit(
        target_dir: &std::path::Path,
        hook: StagePauseHook,
    ) -> PathHookGuard {
        BEFORE_ATOMIC_V1_COMMIT_HOOKS
            .lock()
            .unwrap()
            .insert(target_dir.to_path_buf(), hook);
        PathHookGuard {
            slot: &BEFORE_ATOMIC_V1_COMMIT_HOOKS,
            target_dir: target_dir.to_path_buf(),
        }
    }

    pub fn arm_after_recovery_hard_link(
        target_dir: &std::path::Path,
        hook: StagePauseHook,
    ) -> PathHookGuard {
        AFTER_RECOVERY_HARD_LINK_HOOKS
            .lock()
            .unwrap()
            .insert(target_dir.to_path_buf(), hook);
        PathHookGuard {
            slot: &AFTER_RECOVERY_HARD_LINK_HOOKS,
            target_dir: target_dir.to_path_buf(),
        }
    }

    pub fn arm_before_verify_v1_resolve(
        target_dir: &std::path::Path,
        hook: StagePauseHook,
    ) -> PathHookGuard {
        BEFORE_VERIFY_V1_RESOLVE_HOOKS
            .lock()
            .unwrap()
            .insert(target_dir.to_path_buf(), hook);
        PathHookGuard {
            slot: &BEFORE_VERIFY_V1_RESOLVE_HOOKS,
            target_dir: target_dir.to_path_buf(),
        }
    }

    pub fn arm_after_v1_blocking_publish(
        target_dir: &std::path::Path,
        hook: StagePauseHook,
    ) -> PathHookGuard {
        AFTER_V1_BLOCKING_PUBLISH_HOOKS
            .lock()
            .unwrap()
            .insert(target_dir.to_path_buf(), hook);
        PathHookGuard {
            slot: &AFTER_V1_BLOCKING_PUBLISH_HOOKS,
            target_dir: target_dir.to_path_buf(),
        }
    }

    pub fn arm_post_versions_rename_fsync_error(target_dir: &std::path::Path) -> FsyncErrHookGuard {
        INJECT_POST_VERSIONS_RENAME_FSYNC_ERR
            .lock()
            .unwrap()
            .insert(target_dir.to_path_buf());
        FsyncErrHookGuard {
            target_dir: target_dir.to_path_buf(),
        }
    }

    pub fn arm_recovery_rollback_unlink_error(
        target_dir: &std::path::Path,
    ) -> RollbackUnlinkErrHookGuard {
        INJECT_RECOVERY_ROLLBACK_UNLINK_ERR
            .lock()
            .unwrap()
            .insert(target_dir.to_path_buf());
        RollbackUnlinkErrHookGuard {
            target_dir: target_dir.to_path_buf(),
        }
    }

    pub fn arm_post_publish_head_error(
        target_dir: &std::path::Path,
    ) -> PostPublishHeadErrHookGuard {
        INJECT_POST_PUBLISH_HEAD_ERR
            .lock()
            .unwrap()
            .insert(target_dir.to_path_buf());
        PostPublishHeadErrHookGuard {
            target_dir: target_dir.to_path_buf(),
        }
    }

    pub fn arm_recovery_conflict_check_error(
        target_dir: &std::path::Path,
    ) -> RecoveryConflictCheckErrHookGuard {
        INJECT_RECOVERY_CONFLICT_CHECK_ERR
            .lock()
            .unwrap()
            .insert(target_dir.to_path_buf());
        RecoveryConflictCheckErrHookGuard {
            target_dir: target_dir.to_path_buf(),
        }
    }

    pub(super) async fn pause_before_rename(table_name: &str) {
        let hook = BEFORE_RENAME_HOOKS.lock().unwrap().remove(table_name);
        if let Some(hook) = hook {
            hook.entered.notify_waiters();
            hook.release.notified().await;
        }
    }

    pub(super) async fn pause_before_replay_commit(table_name: &str) {
        let hook = BEFORE_REPLAY_COMMIT_HOOKS
            .lock()
            .unwrap()
            .remove(table_name);
        if let Some(hook) = hook {
            hook.entered.notify_waiters();
            hook.release.notified().await;
        }
    }

    pub(super) async fn pause_during_replay_publishing(table_name: &str) {
        let hook = AFTER_REPLAY_COMMIT_ENTERED_HOOKS
            .lock()
            .unwrap()
            .remove(table_name);
        if let Some(hook) = hook {
            hook.entered.notify_waiters();
            hook.release.notified().await;
        }
    }

    pub(super) async fn pause_before_atomic_v1_commit(target_dir: &std::path::Path) {
        let hook = BEFORE_ATOMIC_V1_COMMIT_HOOKS
            .lock()
            .unwrap()
            .remove(target_dir);
        if let Some(hook) = hook {
            hook.entered.notify_waiters();
            hook.release.notified().await;
        }
    }

    pub(super) fn pause_after_recovery_hard_link_blocking(target_dir: &std::path::Path) {
        let hook = AFTER_RECOVERY_HARD_LINK_HOOKS
            .lock()
            .unwrap()
            .remove(target_dir);
        if let Some(hook) = hook {
            let notified = hook.release.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            hook.entered.notify_waiters();
            tokio::runtime::Handle::current().block_on(notified);
        }
    }

    pub(super) async fn pause_before_verify_v1_resolve(target_dir: &std::path::Path) {
        let hook = BEFORE_VERIFY_V1_RESOLVE_HOOKS
            .lock()
            .unwrap()
            .remove(target_dir);
        if let Some(hook) = hook {
            let notified = hook.release.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            hook.entered.notify_waiters();
            notified.await;
        }
    }

    pub(super) async fn pause_after_v1_blocking_publish(target_dir: &std::path::Path) {
        let hook = AFTER_V1_BLOCKING_PUBLISH_HOOKS
            .lock()
            .unwrap()
            .remove(target_dir);
        if let Some(hook) = hook {
            let notified = hook.release.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            hook.entered.notify_waiters();
            notified.await;
        }
    }

    pub(super) fn take_post_versions_rename_fsync_error(target_dir: &std::path::Path) -> bool {
        INJECT_POST_VERSIONS_RENAME_FSYNC_ERR
            .lock()
            .unwrap()
            .remove(target_dir)
    }

    pub(super) fn take_recovery_rollback_unlink_error(target_dir: &std::path::Path) -> bool {
        INJECT_RECOVERY_ROLLBACK_UNLINK_ERR
            .lock()
            .unwrap()
            .remove(target_dir)
    }

    pub(super) fn take_post_publish_head_error(target_dir: &std::path::Path) -> bool {
        INJECT_POST_PUBLISH_HEAD_ERR
            .lock()
            .unwrap()
            .remove(target_dir)
    }

    pub(super) fn take_recovery_conflict_check_error(target_dir: &std::path::Path) -> bool {
        INJECT_RECOVERY_CONFLICT_CHECK_ERR
            .lock()
            .unwrap()
            .remove(target_dir)
    }

    pub(super) fn notify_worker_done(table_name: &str) {
        if let Some(notify) = WORKER_DONE_NOTIFIES.lock().unwrap().get(table_name) {
            notify.notify_waiters();
        }
    }
}

#[derive(Debug)]
pub struct StageableLocalTarget {
    pub final_dir: PathBuf,
    pub parent_dir: PathBuf,
    pub final_table_uri: String,
    staging_path: PathBuf,
    staging_uri: String,
    resolved_store: Arc<Storage>,
}

#[cfg(unix)]
pub fn stat_identity(st: &rustix::fs::Stat) -> (u64, u64) {
    #[allow(clippy::unnecessary_cast)]
    (st.st_dev as u64, st.st_ino as u64)
}

#[cfg(unix)]
pub fn remove_dir_contents_at(dir_fd: std::os::fd::BorrowedFd<'_>) {
    use rustix::fs::{AtFlags, Dir, FileType, Mode, OFlags, openat, statat, unlinkat};
    use std::os::fd::AsFd;

    let Ok(mut dir) = Dir::read_from(dir_fd) else {
        return;
    };
    let mut names = Vec::new();
    while let Some(entry) = dir.read() {
        let Ok(entry) = entry else {
            continue;
        };
        let bytes = entry.file_name().to_bytes();
        if bytes == b"." || bytes == b".." {
            continue;
        }
        names.push(entry.file_name().to_owned());
    }
    drop(dir);

    for name in names {
        let Ok(st) = statat(dir_fd, name.as_c_str(), AtFlags::SYMLINK_NOFOLLOW) else {
            continue;
        };
        if FileType::from_raw_mode(st.st_mode) == FileType::Directory {
            if let Ok(child_fd) = openat(
                dir_fd,
                name.as_c_str(),
                OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                Mode::empty(),
            ) {
                remove_dir_contents_at(child_fd.as_fd());
            }
            let _ = unlinkat(dir_fd, name.as_c_str(), AtFlags::REMOVEDIR);
        } else {
            let _ = unlinkat(dir_fd, name.as_c_str(), AtFlags::empty());
        }
    }
}

#[cfg(unix)]
pub fn default_unix_dir_mode() -> rustix::fs::Mode {
    use rustix::fs::Mode;
    Mode::RWXU | Mode::RWXG | Mode::RWXO
}

#[cfg(unix)]
pub fn default_unix_file_mode() -> rustix::fs::Mode {
    rustix::fs::Mode::from_raw_mode(0o666)
}

/// Opens an existing directory as an anchor for `*at` operations without
/// requiring read (`r`) permission when the OS supports `O_PATH`
/// (Linux/FreeBSD).
#[cfg(unix)]
pub fn open_dir_anchor(path: &Path) -> std::io::Result<std::os::fd::OwnedFd> {
    use rustix::fs::{CWD, Mode, OFlags, openat};
    #[cfg(any(target_os = "linux", target_os = "freebsd"))]
    let flags = OFlags::PATH | OFlags::DIRECTORY | OFlags::CLOEXEC;
    #[cfg(not(any(target_os = "linux", target_os = "freebsd")))]
    let flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC;
    openat(CWD, path, flags, Mode::empty()).map_err(std::io::Error::from)
}

/// Exclusive staging directory created on Unix (either `0o700` when `private`
/// is true or process-umask default when false) and automatically removed on
/// drop unless disarmed after atomic publication.
///
/// On Unix, cleanup recursively empties the original `dir_fd` using
/// `*at`/`NOFOLLOW` operations and verifies `(dev, ino)` before calling
/// `unlinkat(REMOVEDIR)` so a replacement directory or symlink swapped into a
/// shared parent directory is never recursively traversed. Publication
/// verifies `(dev, ino)` before calling `renameat` (within POSIX's name-based
/// `renameat`/`unlinkat` semantics).
pub struct StagingDirGuard {
    path: PathBuf,
    #[cfg(unix)]
    parent_fd: Option<std::os::fd::OwnedFd>,
    #[cfg(unix)]
    dir_name: std::ffi::OsString,
    #[cfg(unix)]
    dir_fd: std::os::fd::OwnedFd,
    #[cfg(unix)]
    dir_identity: (u64, u64),
    disarmed: bool,
}

pub enum GuardedRenameError {
    #[cfg(unix)]
    IdentityChanged(std::io::Error),
    RenameFailed(std::io::Error),
}

impl StagingDirGuard {
    fn create_exclusive(path: PathBuf) -> std::io::Result<Self> {
        Self::create_exclusive_with_mode(path, true)
    }

    fn create_exclusive_with_mode(path: PathBuf, private: bool) -> std::io::Result<Self> {
        #[cfg(unix)]
        {
            use rustix::fs::{AtFlags, CWD, Mode, OFlags, fstat, mkdirat, openat, unlinkat};
            let parent = match path.parent() {
                Some(p) if !p.as_os_str().is_empty() => p,
                _ => Path::new("."),
            };
            let dir_name = path
                .file_name()
                .ok_or_else(|| {
                    std::io::Error::new(
                        std::io::ErrorKind::InvalidInput,
                        format!("Staging path '{}' has no directory name", path.display()),
                    )
                })?
                .to_os_string();
            let mode = if private {
                Mode::RWXU
            } else {
                default_unix_dir_mode()
            };
            let parent_fd = match open_dir_anchor(parent) {
                Ok(fd) => Some(fd),
                // Non-O_PATH Unixes (e.g. macOS) reject `O_RDONLY` on a
                // write+search-only (`0o300`) parent directory; allow creating
                // the staging dir directly and still bind `dir_fd` + identity.
                Err(e) if e.kind() == std::io::ErrorKind::PermissionDenied => None,
                Err(e) => return Err(e),
            };
            let dir_fd = if let Some(ref pfd) = parent_fd {
                mkdirat(pfd, &dir_name, mode).map_err(std::io::Error::from)?;
                match openat(
                    pfd,
                    &dir_name,
                    OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                    Mode::empty(),
                ) {
                    Ok(fd) => fd,
                    Err(e) => {
                        let _ = unlinkat(pfd, &dir_name, AtFlags::REMOVEDIR);
                        return Err(std::io::Error::from(e));
                    }
                }
            } else {
                use std::os::unix::fs::DirBuilderExt;
                let mut builder = std::fs::DirBuilder::new();
                builder.mode(if private { 0o700 } else { 0o777 });
                builder.create(&path)?;
                match openat(
                    CWD,
                    &path,
                    OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                    Mode::empty(),
                ) {
                    Ok(fd) => fd,
                    Err(e) => {
                        let _ = std::fs::remove_dir(&path);
                        return Err(std::io::Error::from(e));
                    }
                }
            };
            let st = match fstat(&dir_fd) {
                Ok(st) => st,
                Err(e) => {
                    if let Some(ref pfd) = parent_fd {
                        let _ = unlinkat(pfd, &dir_name, AtFlags::REMOVEDIR);
                    } else {
                        let _ = std::fs::remove_dir(&path);
                    }
                    return Err(std::io::Error::from(e));
                }
            };
            Ok(Self {
                path,
                parent_fd,
                dir_name,
                dir_fd,
                dir_identity: stat_identity(&st),
                disarmed: false,
            })
        }
        #[cfg(not(unix))]
        {
            let _ = private;
            let builder = std::fs::DirBuilder::new();
            builder.create(&path)?;
            Ok(Self {
                path,
                disarmed: false,
            })
        }
    }

    fn path(&self) -> &Path {
        &self.path
    }

    #[cfg(unix)]
    fn dir_fd(&self) -> std::os::fd::BorrowedFd<'_> {
        use std::os::fd::AsFd;
        self.dir_fd.as_fd()
    }

    #[cfg(unix)]
    fn dir_identity(&self) -> (u64, u64) {
        self.dir_identity
    }

    #[cfg(unix)]
    fn current_entry_matches_identity(&self) -> bool {
        use rustix::fs::{AtFlags, FileType, statat};
        if let Some(ref pfd) = self.parent_fd {
            match statat(pfd, &self.dir_name, AtFlags::SYMLINK_NOFOLLOW) {
                Ok(st) => {
                    FileType::from_raw_mode(st.st_mode) == FileType::Directory
                        && stat_identity(&st) == self.dir_identity
                }
                Err(_) => false,
            }
        } else {
            use std::os::unix::fs::MetadataExt;
            match std::fs::symlink_metadata(&self.path) {
                Ok(m) => m.file_type().is_dir() && (m.dev(), m.ino()) == self.dir_identity,
                Err(_) => false,
            }
        }
    }

    fn rename_to(&self, dst: &Path) -> std::result::Result<(), GuardedRenameError> {
        #[cfg(unix)]
        {
            if !self.current_entry_matches_identity() {
                return Err(GuardedRenameError::IdentityChanged(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!(
                        "Staging directory '{}' identity changed before rename",
                        self.path.display()
                    ),
                )));
            }
            if let Some(ref pfd) = self.parent_fd
                && self.path.parent() == dst.parent()
                && let Some(dst_name) = dst.file_name()
            {
                return rustix::fs::renameat(pfd, &self.dir_name, pfd, dst_name)
                    .map_err(|e| GuardedRenameError::RenameFailed(std::io::Error::from(e)));
            }
        }
        std::fs::rename(&self.path, dst).map_err(GuardedRenameError::RenameFailed)
    }

    fn disarm(&mut self) {
        self.disarmed = true;
    }
}

impl Drop for StagingDirGuard {
    fn drop(&mut self) {
        if self.disarmed {
            return;
        }
        #[cfg(unix)]
        {
            use rustix::fs::{AtFlags, unlinkat};
            use std::os::fd::AsFd;
            if !self.current_entry_matches_identity() {
                return;
            }
            remove_dir_contents_at(self.dir_fd.as_fd());
            if self.current_entry_matches_identity() {
                if let Some(ref pfd) = self.parent_fd {
                    let _ = unlinkat(pfd, &self.dir_name, AtFlags::REMOVEDIR);
                } else {
                    let _ = std::fs::remove_dir(&self.path);
                }
            }
        }
        #[cfg(not(unix))]
        {
            if let Ok(meta) = std::fs::symlink_metadata(&self.path)
                && meta.file_type().is_dir()
            {
                let _ = std::fs::remove_dir_all(&self.path);
            }
        }
    }
}

pub fn format_staging_uri(scheme: Option<&str>, staging_path: &Path) -> Result<String> {
    match scheme {
        Some(scheme) => {
            // Build a properly percent-encoded `file://` URL from the filesystem path
            // so characters like `#`, `?`, `%`, or spaces in parent directory names
            // cannot be misinterpreted as URI fragments or queries.
            let file_url =
                url::Url::from_file_path(staging_path).map_err(|()| Error::InvalidInput {
                    message: format!(
                        "Staging path '{}' cannot be represented as a file URL",
                        staging_path.display()
                    ),
                })?;
            let encoded = file_url.as_str();
            if scheme == "file" {
                Ok(encoded.to_string())
            } else {
                let rest = encoded
                    .strip_prefix("file://")
                    .ok_or_else(|| Error::InvalidInput {
                        message: format!("Unexpected file URL format: {encoded}"),
                    })?;
                Ok(format!("{scheme}://{rest}"))
            }
        }
        None => staging_path
            .to_str()
            .map(ToString::to_string)
            .ok_or_else(|| Error::InvalidInput {
                message: format!(
                    "Staging path '{}' is not valid UTF-8",
                    staging_path.display()
                ),
            }),
    }
}

pub fn supported_local_scheme(scheme: &str) -> bool {
    matches!(scheme, "file" | "file+uring" | "file+direct")
}

pub fn parse_plain_local_uri_inner(uri: &str, allow_query: bool) -> Option<(Option<String>, PathBuf)> {
    if !allow_query && uri.contains('?') {
        return None;
    }
    match url::Url::parse(uri) {
        Ok(url) if url.scheme().len() == 1 && cfg!(windows) => {
            if uri.contains('?') {
                return None;
            }
            let resolved = lance_io::storage::uri_to_url(uri)
                .ok()?
                .to_file_path()
                .ok()?;
            Some((None, resolved.components().collect()))
        }
        Ok(url) => {
            let scheme = url.scheme();
            if !supported_local_scheme(scheme) {
                return None;
            }
            // Exclude UNC / remote host authorities (e.g. `file://server/share/...`).
            if url
                .host_str()
                .is_some_and(|h| !h.is_empty() && !h.eq_ignore_ascii_case("localhost"))
            {
                return None;
            }
            // Decode percent-encoded file path if any; avoid raw `url.path()` if invalid.
            let mut file_url = url.clone();
            let _ = file_url.set_scheme("file");
            file_url.set_query(None);
            file_url.set_fragment(None);
            let local_path = file_url.to_file_path().ok()?;
            Some((Some(scheme.to_string()), local_path.components().collect()))
        }
        Err(_) => {
            // Plain filesystem path (no URI scheme). Reject anything that looks like
            // an unknown URI scheme (`foo://`).
            if uri.contains("://") || uri.contains('?') {
                return None;
            }
            // Delegate plain-path resolution (including `~/` tilde expansion and
            // relative path normalization) to Lance's own `uri_to_url` so staging
            // and subsequent `NativeTable::open_with_params` always resolve to the
            // exact same directory.
            let resolved = lance_io::storage::uri_to_url(uri)
                .ok()?
                .to_file_path()
                .ok()?;
            Some((None, resolved.components().collect()))
        }
    }
}

pub fn parse_plain_local_uri(uri: &str) -> Option<(Option<String>, PathBuf)> {
    parse_plain_local_uri_inner(uri, false)
}

pub fn scheme_from_db_uri(db_uri: &str) -> Option<String> {
    match url::Url::parse(db_uri) {
        Ok(url) if url.scheme().len() == 1 && cfg!(windows) => None,
        Ok(url) if supported_local_scheme(url.scheme()) => Some(url.scheme().to_string()),
        _ => None,
    }
}

/// Checks whether a root-namespace `ListingDatabase::create_table` request is
/// eligible for isolated hidden staging directory + atomic `rename` publish.
///
/// Resolves the target store through the request's session store registry
/// before touching the local filesystem so disabled file providers fail cleanly
/// with zero filesystem mutations and custom `file` providers (e.g. in-memory
/// overrides reporting `has_direct_local_paths() == false`) keep ownership of
/// their own storage mapping.
#[allow(clippy::too_many_arguments)]
pub async fn resolve_stageable_local_target(
    db_uri: &str,
    db_base_path: &ObjectPath,
    db_object_store: &Arc<Storage>,
    db_session: &Arc<lance::session::Session>,
    has_store_wrapper: bool,
    has_query_string: bool,
    table_name: &str,
    explicit_location: Option<&str>,
    final_table_uri: &str,
    write_params: &WriteParams,
) -> Result<Option<StageableLocalTarget>> {
    if has_store_wrapper || has_query_string {
        return Ok(None);
    }
    if write_params.commit_handler.is_some() {
        return Ok(None);
    }
    if write_params
        .store_params
        .as_ref()
        .is_some_and(|p| !p.backend_wrappers.is_empty())
    {
        return Ok(None);
    }
    if write_params.initial_bases.is_some()
        || write_params.target_bases.is_some()
        || write_params.target_base_names_or_paths.is_some()
        || write_params.target_all_bases.unwrap_or(false)
    {
        return Ok(None);
    }

    let effective_session = write_params.session.as_ref().unwrap_or(db_session);

    let (scheme, raw_final_dir, expected_db_local, target_uri_to_resolve) =
        if let Some(loc) = explicit_location {
            let Some((scheme, path)) = parse_plain_local_uri(loc) else {
                return Ok(None);
            };
            (scheme, path, None, loc)
        } else {
            if !db_object_store.has_direct_local_paths() {
                return Ok(None);
            }
            let Some((parsed_scheme, parsed_path)) = parse_plain_local_uri(final_table_uri) else {
                return Ok(None);
            };
            let dir_name = format!("{table_name}.{LANCE_FILE_EXTENSION}");
            let full_path = db_base_path.clone().join(dir_name);
            let db_local = PathBuf::from(lance_io::local::to_local_path(&full_path));
            let scheme = parsed_scheme.or_else(|| scheme_from_db_uri(db_uri));
            (scheme, parsed_path, Some(db_local), final_table_uri)
        };

    // Resolve relative paths (including bare names like `"t.lance"` whose `.parent()`
    // is `""`) against the current working directory so `parent_dir` is always a real
    // directory and `Url::from_file_path` always succeeds.
    let final_dir = if raw_final_dir.is_relative() {
        let cwd = std::env::current_dir().map_err(|e| Error::Other {
            message: format!(
                "Failed to resolve current working directory for '{}': {}",
                raw_final_dir.display(),
                e
            ),
            source: Some(e.into()),
        })?;
        cwd.join(raw_final_dir)
    } else {
        raw_final_dir
    };

    if let Some(db_local) = expected_db_local
        && !db_local.components().eq(final_dir.components())
    {
        return Ok(None);
    }

    let Some(parent_dir) = final_dir.parent().map(Path::to_path_buf) else {
        return Ok(None);
    };
    if final_dir.file_name().is_none() || parent_dir.as_os_str().is_empty() {
        return Ok(None);
    }

    // Resolve the target URI through the request's session store registry BEFORE
    // touching the local filesystem. Disabled providers fail cleanly here with
    // zero filesystem mutations, and custom `file` providers that either disallow
    // direct local paths or remap paths via `extract_path` bypass local staging.
    let store_params = write_params.store_params.clone().unwrap_or_default();
    let (resolved_store, resolved_obj_path) = Storage::from_uri_and_params(
        effective_session.store_registry(),
        target_uri_to_resolve,
        &store_params,
    )
    .await?;
    if !resolved_store.has_direct_local_paths() {
        return Ok(None);
    }
    let resolved_target_local = PathBuf::from(lance_io::local::to_local_path(&resolved_obj_path));
    if !resolved_target_local
        .components()
        .eq(final_dir.components())
    {
        return Ok(None);
    }

    // Generate the EXACT staging path/URI that will be created and written, and
    // verify it through the same store registry. If the provider rejects hidden
    // siblings or remaps the actual staging path (e.g. case folding), gracefully
    // fall back to the direct non-staged create path before consuming input.
    let staging_path = parent_dir.join(format!(
        ".lancedb_staging_{}",
        uuid::Uuid::new_v4().simple()
    ));
    let Ok(staging_uri) = format_staging_uri(scheme.as_deref(), &staging_path) else {
        return Ok(None);
    };
    let Ok((staging_store, staging_obj_path)) = Storage::from_uri_and_params(
        effective_session.store_registry(),
        &staging_uri,
        &store_params,
    )
    .await
    else {
        return Ok(None);
    };
    if !staging_store.has_direct_local_paths() {
        return Ok(None);
    }
    let staging_resolved_local = PathBuf::from(lance_io::local::to_local_path(&staging_obj_path));
    if !staging_resolved_local
        .components()
        .eq(staging_path.components())
    {
        return Ok(None);
    }

    let candidate = StageableLocalTarget {
        final_dir,
        parent_dir,
        final_table_uri: final_table_uri.to_string(),
        staging_path,
        staging_uri,
        resolved_store,
    };

    // If `<final_dir>` already exists before this call (existing committed table
    // or pre-existing uncommitted orphan stub), keep the existing direct path so
    // `Overwrite`, `ExistOk`, `Create -> TableAlreadyExists`, and orphan-create
    // semantics stay intact.
    if candidate.final_dir.try_exists().map_err(|e| Error::Other {
        message: format!(
            "Failed to inspect target table directory '{}': {}",
            candidate.final_dir.display(),
            e
        ),
        source: Some(e.into()),
    })? {
        return Ok(None);
    }

    Ok(Some(candidate))
}

/// Parses `local_fsync` using the exact rules of pinned `lance-io`
/// (`StorageOptions::local_bool`): case-insensitive key lookup preferring exact
/// lowercase `"local_fsync"`, trimmed ASCII-lowercase `"true"` / `"false"`.
pub fn parse_local_fsync(write_params: &WriteParams) -> Result<bool> {
    let Some(options) = write_params
        .store_params
        .as_ref()
        .and_then(|p| p.storage_options())
    else {
        return Ok(false);
    };
    let Some((_, value)) = options
        .iter()
        .filter(|(key, _)| key.eq_ignore_ascii_case("local_fsync"))
        .min_by_key(|(key, _)| (key.as_str() != "local_fsync", key.as_str()))
    else {
        return Ok(false);
    };
    match value.trim().to_ascii_lowercase().as_str() {
        "true" => Ok(true),
        "false" => Ok(false),
        _ => Err(Error::InvalidInput {
            message: format!("storage option local_fsync must be `true` or `false`, got `{value}`"),
        }),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PublishPhase {
    InProgress,
    Publishing,
    Cancelled,
}

/// Shared publish/cancellation state machine across both fast-path `rename` and
/// conflict-replay manifest commit.
///
/// `cancelled` is persisted independently of `phase` so a caller drop during
/// `Publishing` is never lost if the in-flight commit attempt hits a
/// `CommitConflict` and would otherwise retry.
#[derive(Debug)]
pub struct PublishGate {
    cancelled: AtomicBool,
    phase: std::sync::Mutex<PublishPhase>,
}

impl PublishGate {
    fn new() -> Self {
        Self {
            cancelled: AtomicBool::new(false),
            phase: std::sync::Mutex::new(PublishPhase::InProgress),
        }
    }

    fn mark_cancelled(&self) {
        self.cancelled.store(true, Ordering::SeqCst);
        let mut phase = self.phase.lock().unwrap_or_else(|e| e.into_inner());
        if *phase == PublishPhase::InProgress {
            *phase = PublishPhase::Cancelled;
        }
    }

    fn try_begin_publish(&self) -> bool {
        let mut phase = self.phase.lock().unwrap_or_else(|e| e.into_inner());
        if self.cancelled.load(Ordering::SeqCst) || *phase == PublishPhase::Cancelled {
            *phase = PublishPhase::Cancelled;
            return false;
        }
        *phase = PublishPhase::Publishing;
        true
    }

    /// Reverts `Publishing -> InProgress` after a recoverable conflict (e.g.
    /// `rename` collision entering replay, or `CommitConflict` before retry),
    /// returning `false` if cancellation arrived while `Publishing` was active.
    fn end_publish_on_conflict(&self) -> bool {
        let mut phase = self.phase.lock().unwrap_or_else(|e| e.into_inner());
        if self.cancelled.load(Ordering::SeqCst) {
            *phase = PublishPhase::Cancelled;
            return false;
        }
        *phase = PublishPhase::InProgress;
        true
    }
}

pub struct CancelOnDrop {
    gate: Arc<PublishGate>,
    cancel_tx: watch::Sender<bool>,
    disarmed: bool,
}

impl CancelOnDrop {
    fn disarm(&mut self) {
        self.disarmed = true;
    }
}

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        if !self.disarmed {
            self.gate.mark_cancelled();
            let _ = self.cancel_tx.send(true);
        }
    }
}

pub fn cancelled_error() -> Error {
    Error::Runtime {
        message: "create_table was cancelled before publication".to_string(),
    }
}

pub struct CancellableScannable {
    inner: Option<Box<dyn Scannable>>,
    schema: SchemaRef,
    cancel_rx: watch::Receiver<bool>,
}

impl CancellableScannable {
    fn new(inner: Box<dyn Scannable>, cancel_rx: watch::Receiver<bool>) -> Self {
        let schema = inner.schema();
        Self {
            inner: Some(inner),
            schema,
            cancel_rx,
        }
    }
}

impl Scannable for CancellableScannable {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn scan_as_stream(&mut self) -> SendableRecordBatchStream {
        let stream = self
            .inner
            .as_mut()
            .expect("CancellableScannable scanned once")
            .scan_as_stream();
        let cancel_rx = self.cancel_rx.clone();
        let schema = self.schema.clone();
        wrap_stream_with_cancel(stream, schema, cancel_rx)
    }
}

pub fn wrap_stream_with_cancel(
    stream: SendableRecordBatchStream,
    schema: SchemaRef,
    cancel_rx: watch::Receiver<bool>,
) -> SendableRecordBatchStream {
    let stream = futures::stream::unfold(
        (stream, cancel_rx, false),
        |(mut inner, mut cancel_rx, done)| async move {
            if done {
                return None;
            }
            if *cancel_rx.borrow() {
                return Some((Err(cancelled_error()), (inner, cancel_rx, true)));
            }
            enum PollOutcome {
                Cancelled,
                Item(Option<Result<RecordBatch>>),
            }
            let outcome = tokio::select! {
                biased;
                _ = cancel_rx.wait_for(|&c| c) => PollOutcome::Cancelled,
                next = inner.next() => PollOutcome::Item(next),
            };
            match outcome {
                PollOutcome::Cancelled => Some((Err(cancelled_error()), (inner, cancel_rx, true))),
                PollOutcome::Item(next) => next.map(|item| (item, (inner, cancel_rx, false))),
            }
        },
    );
    Box::pin(SimpleRecordBatchStream::new(stream, schema))
}

/// Maximum total Blob V2 payload bytes materialized per `transform_batch` call
/// during collision replay, preventing a large descriptor batch from allocating
/// gigabytes in a single `LargeBinaryBuilder`.
pub const MAX_BLOB_V2_REPLAY_BATCH_BYTES: usize = 16 * 1024 * 1024;

pub fn is_committed_manifest_filename(name: &str) -> bool {
    if name.starts_with('.') {
        return false;
    }
    name.strip_suffix(".manifest")
        .is_some_and(|stem| !stem.is_empty() && stem.bytes().all(|b| b.is_ascii_digit()))
}

/// Detects an in-flight `object_store::local` `PutMode::Create` staging file
/// for a manifest (e.g. `1.manifest#1` or `18446744073709551614.manifest#1`).
pub fn is_object_store_manifest_staging_filename(name: &str) -> bool {
    let Some((base, suffix)) = name.rsplit_once('#') else {
        return false;
    };
    !suffix.is_empty()
        && suffix.bytes().all(|b| b.is_ascii_digit())
        && is_committed_manifest_filename(base)
}

pub const INITIAL_VERSION_LOCK_FILENAME: &str = ".lancedb_v1.lock";

/// Handle to a verified `<final_dir>/_versions` directory used during initial
/// manifest recovery.
///
/// On Unix, `_versions` is opened with `O_DIRECTORY | O_NOFOLLOW` relative to
/// `final_dir` and EVERY subsequent recovery operation (directory listing,
/// `.lancedb_v1.lock` creation/locking/inode verification, `linkat`, `unlinkat`,
/// and `fsync`) executes strictly against that directory file descriptor so a
/// symlink at `_versions` or `.lancedb_v1.lock` can never redirect publication
/// outside the table directory.
pub struct VerifiedVersionsDir {
    #[cfg(unix)]
    dir_fd: std::os::fd::OwnedFd,
    #[cfg(not(unix))]
    path: PathBuf,
}

impl VerifiedVersionsDir {
    fn open(final_dir: &Path) -> std::io::Result<Self> {
        #[cfg(unix)]
        {
            use rustix::fs::{CWD, Mode, OFlags, openat};
            let dir_fd = match open_dir_anchor(final_dir) {
                Ok(final_dir_fd) => openat(
                    &final_dir_fd,
                    "_versions",
                    OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                    Mode::empty(),
                )
                .map_err(std::io::Error::from)?,
                Err(e) if e.kind() == std::io::ErrorKind::PermissionDenied => openat(
                    CWD,
                    final_dir.join("_versions"),
                    OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                    Mode::empty(),
                )
                .map_err(std::io::Error::from)?,
                Err(e) => return Err(e),
            };
            Ok(Self { dir_fd })
        }
        #[cfg(not(unix))]
        {
            let path = final_dir.join("_versions");
            let meta = std::fs::symlink_metadata(&path)?;
            if !meta.file_type().is_dir() || meta.file_type().is_symlink() {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    format!(
                        "Refusing to publish into non-directory or symlink _versions entry '{}'",
                        path.display()
                    ),
                ));
            }
            Ok(Self { path })
        }
    }

    fn has_committed_manifest(&self) -> std::io::Result<bool> {
        #[cfg(unix)]
        {
            let mut dir = rustix::fs::Dir::read_from(&self.dir_fd).map_err(std::io::Error::from)?;
            while let Some(entry) = dir.read() {
                let entry = entry.map_err(std::io::Error::from)?;
                if let Ok(name) = entry.file_name().to_str()
                    && is_committed_manifest_filename(name)
                {
                    return Ok(true);
                }
            }
            Ok(false)
        }
        #[cfg(not(unix))]
        {
            for entry in std::fs::read_dir(&self.path)? {
                let entry = entry?;
                if let Some(name) = entry.file_name().to_str()
                    && is_committed_manifest_filename(name)
                {
                    return Ok(true);
                }
            }
            Ok(false)
        }
    }

    /// Returns `true` only if the opposite naming scheme's version-1 manifest
    /// (`1.manifest` when publishing V2, or `18446744073709551614.manifest` when
    /// publishing V1) is present in `_versions`.
    ///
    /// Checking strictly the opposite scheme's version-1 filename ensures a
    /// legitimate concurrent `append` that advances the newly created table to
    /// version 2+ (`2.manifest` or `18446744073709551613.manifest`) is never
    /// misclassified as a conflicting initial creation.
    fn has_conflicting_v1_manifest(&self, opposite_v1_filename: &str) -> std::io::Result<bool> {
        #[cfg(unix)]
        {
            use rustix::fs::{AtFlags, statat};
            use rustix::io::Errno;
            match statat(
                &self.dir_fd,
                opposite_v1_filename,
                AtFlags::SYMLINK_NOFOLLOW,
            ) {
                Ok(_) => Ok(true),
                Err(Errno::NOENT) => Ok(false),
                Err(e) => Err(std::io::Error::from(e)),
            }
        }
        #[cfg(not(unix))]
        {
            self.path.join(opposite_v1_filename).try_exists()
        }
    }

    fn has_in_flight_manifest_staging_file(&self) -> std::io::Result<bool> {
        #[cfg(unix)]
        {
            let mut dir = rustix::fs::Dir::read_from(&self.dir_fd).map_err(std::io::Error::from)?;
            while let Some(entry) = dir.read() {
                let entry = entry.map_err(std::io::Error::from)?;
                if let Ok(name) = entry.file_name().to_str()
                    && is_object_store_manifest_staging_filename(name)
                {
                    return Ok(true);
                }
            }
            Ok(false)
        }
        #[cfg(not(unix))]
        {
            for entry in std::fs::read_dir(&self.path)? {
                let entry = entry?;
                if let Some(name) = entry.file_name().to_str()
                    && is_object_store_manifest_staging_filename(name)
                {
                    return Ok(true);
                }
            }
            Ok(false)
        }
    }

    /// Acquires an OS-managed exclusive advisory lock on `.lancedb_v1.lock`
    /// inside this verified `_versions` directory without following symlinks.
    ///
    /// Unlike `O_CREAT|O_EXCL` sentinel files, kernel file locks (`flock` /
    /// `LockFileEx`) are automatically released if the holding process terminates
    /// abnormally, so a leftover `.lancedb_v1.lock` file on disk never blocks
    /// subsequent recovery or table creation.
    fn acquire_lock(&self) -> std::io::Result<std::fs::File> {
        #[cfg(unix)]
        {
            use rustix::fs::{AtFlags, FileType, OFlags, fstat, openat, statat};
            use rustix::io::Errno;
            loop {
                let fd = openat(
                    &self.dir_fd,
                    INITIAL_VERSION_LOCK_FILENAME,
                    OFlags::CREATE | OFlags::RDWR | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                    default_unix_file_mode(),
                )
                .map_err(std::io::Error::from)?;
                let file = std::fs::File::from(fd);
                let f_st = fstat(&file).map_err(std::io::Error::from)?;
                if FileType::from_raw_mode(f_st.st_mode) != FileType::RegularFile {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidInput,
                        "Refusing to lock non-regular initial version lock entry",
                    ));
                }
                file.lock()?;
                match statat(
                    &self.dir_fd,
                    INITIAL_VERSION_LOCK_FILENAME,
                    AtFlags::SYMLINK_NOFOLLOW,
                ) {
                    Ok(p_st) => {
                        if FileType::from_raw_mode(p_st.st_mode) != FileType::RegularFile {
                            return Err(std::io::Error::new(
                                std::io::ErrorKind::InvalidInput,
                                "Initial version lock entry is not a regular file",
                            ));
                        }
                        if stat_identity(&f_st) == stat_identity(&p_st) {
                            return Ok(file);
                        }
                    }
                    Err(Errno::NOENT) => {}
                    Err(e) => return Err(std::io::Error::from(e)),
                }
            }
        }
        #[cfg(not(unix))]
        {
            let lock_path = self.path.join(INITIAL_VERSION_LOCK_FILENAME);
            if let Ok(meta) = std::fs::symlink_metadata(&lock_path)
                && (!meta.file_type().is_file() || meta.file_type().is_symlink())
            {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    format!(
                        "Refusing to lock non-regular or symlink initial version lock '{}'",
                        lock_path.display()
                    ),
                ));
            }
            let file = std::fs::OpenOptions::new()
                .create(true)
                .read(true)
                .write(true)
                .truncate(false)
                .open(&lock_path)?;
            file.lock()?;
            Ok(file)
        }
    }

    /// Atomically publishes `manifest_filename` from a verified `temp_ver`
    /// directory guard into this verified `_versions` handle via `linkat` /
    /// `hard_link` without ever overwriting an existing manifest or re-looking
    /// up either directory by path on Unix.
    fn publish_manifest_create_only(
        &self,
        temp_ver: &StagingDirGuard,
        manifest_filename: &str,
    ) -> std::io::Result<()> {
        #[cfg(unix)]
        {
            rustix::fs::linkat(
                temp_ver.dir_fd(),
                manifest_filename,
                &self.dir_fd,
                manifest_filename,
                rustix::fs::AtFlags::empty(),
            )
            .map_err(std::io::Error::from)
        }
        #[cfg(not(unix))]
        {
            std::fs::hard_link(
                temp_ver.path().join(manifest_filename),
                self.path.join(manifest_filename),
            )
        }
    }

    fn remove_file(&self, name: &str) -> std::io::Result<()> {
        #[cfg(unix)]
        {
            rustix::fs::unlinkat(&self.dir_fd, name, rustix::fs::AtFlags::empty())
                .map_err(std::io::Error::from)
        }
        #[cfg(not(unix))]
        {
            std::fs::remove_file(self.path.join(name))
        }
    }

    #[cfg(unix)]
    fn fsync(&self) -> std::io::Result<()> {
        rustix::fs::fsync(&self.dir_fd).map_err(std::io::Error::from)
    }
}

pub fn v1_conflict_error(_strict_create_only: bool, base_path_str: String) -> CommitError {
    // Always return structured `DatasetAlreadyExists` for version-1 creation
    // conflicts (both `Create` and initial-create `Overwrite`). In Lance
    // v16.0.0-beta.11+, `CommitError::CommitConflict` during cross-scheme V1/V2
    // initial creation is converted by `verify_commit_outcome` into an opaque
    // string-backed `CommitStatusUnknownError`, whereas returning
    // `DatasetAlreadyExists` preserves the definitive local conflict error.
    CommitError::OtherError(lance::Error::dataset_already_exists(base_path_str))
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct UnverifiedManifestFingerprint {
    filename: String,
    bytes: Vec<u8>,
}

/// Per-manifest tracker for version-1 recovery commits whose outcome became
/// unverified after our manifest was hard-linked into `_versions` (for example,
/// an I/O error while checking for an opposite-scheme version-1 manifest or
/// while rolling back our hard-linked manifest).
///
/// Keying by `(base_path, filename, exact serialized manifest bytes)` — with no
/// path-level `clear` — binds each unverified verdict to that individual
/// commit's manifest (which carries a unique per-commit transaction UUID):
/// - Overlapping creations on other branches or a deleted-and-recreated
///   same-named branch can never clear another commit's verdict.
/// - Checking out a healthy recreated branch at the same path
///   (`checkout_branch(name, Some(1))`) observes a different manifest payload
///   and resolves normally, even through the original handle.
/// - `propagate_commit_error_after_success()` stays immutable, preserving
///   transient post-publication `head` recovery for unrelated commits and
///   `version > 1` writes when `local_fsync=false`.
#[derive(Debug, Default)]
pub struct UnverifiedV1Manifests {
    has_any: std::sync::atomic::AtomicBool,
    entries: std::sync::Mutex<HashMap<ObjectPath, HashSet<UnverifiedManifestFingerprint>>>,
}

impl UnverifiedV1Manifests {
    fn mark(&self, base_path: &ObjectPath, filename: String, bytes: Vec<u8>) {
        let mut guard = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        guard
            .entry(base_path.clone())
            .or_default()
            .insert(UnverifiedManifestFingerprint { filename, bytes });
        self.has_any
            .store(true, std::sync::atomic::Ordering::Release);
    }

    fn candidates_for(
        &self,
        base_path: &ObjectPath,
        filename: &str,
        size: Option<u64>,
    ) -> Vec<Vec<u8>> {
        if !self.has_any.load(std::sync::atomic::Ordering::Acquire) {
            return Vec::new();
        }
        let guard = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        let Some(set) = guard.get(base_path) else {
            return Vec::new();
        };
        set.iter()
            .filter(|entry| {
                entry.filename == filename && size.is_none_or(|s| s == entry.bytes.len() as u64)
            })
            .map(|entry| entry.bytes.clone())
            .collect()
    }
}

async fn resolve_version_location_checked(
    inner: &Arc<dyn CommitHandler>,
    unverified_v1_manifests: &UnverifiedV1Manifests,
    base_path: &ObjectPath,
    version: u64,
    object_store: &Storage,
) -> lance_core::Result<ManifestLocation> {
    let location = inner
        .resolve_version_location(base_path, version, object_store)
        .await?;
    if version == 1
        && let Some(filename) = location.path.filename()
    {
        let candidates = unverified_v1_manifests.candidates_for(base_path, filename, location.size);
        if !candidates.is_empty() {
            let actual_bytes = object_store
                .read_object(&location.path)
                .await
                .map_err(|e| match e {
                    lance_io::storage::Error::NotFound { .. } => {
                        lance_core::Error::not_found(location.path.to_string())
                    }
                    other => lance_core::Error::io(format!(
                        "Failed to read manifest '{}' while verifying version-1 commit state: {other}",
                        location.path
                    )),
                })?
                .bytes()
                .await
                .map_err(|e| {
                    lance_core::Error::io(format!(
                        "Failed to read manifest bytes '{}' while verifying version-1 commit state: {e}",
                        location.path
                    ))
                })?;
            if candidates
                .iter()
                .any(|expected| expected.as_slice() == actual_bytes.as_ref())
            {
                return Err(lance_core::Error::io(format!(
                    "Initial version-1 commit outcome for '{base_path}' is unverified after a \
                     post-publication conflict-check or rollback I/O failure"
                )));
            }
        }
    }
    Ok(location)
}

/// Atomically publishes initial version 1 by staging the single manifest inside
/// a hidden temporary directory within `final_dir` and renaming it onto
/// `<final_dir>/_versions`.
///
/// - Because POSIX/Windows `rename(dir, non_empty_dir)` atomically fails with
///   `ENOTEMPTY`/`EEXIST` regardless of whether a concurrent winner wrote a V1
///   (`1.manifest`) or V2 (`18446744073709551614.manifest`) filename, two writers
///   with different manifest naming schemes can NEVER produce a mixed `_versions`
///   directory regardless of publish order or write mode (`Create` vs `Overwrite`).
/// - If `_versions` already exists only because of a stray non-manifest temp file
///   left by an interrupted prior write (zero committed `*.manifest` files), an
///   OS-kernel exclusive file lock (`.lancedb_v1.lock`) inside `_versions`
///   serializes initial manifest publication without misclassifying the orphan
///   file as an existing table.
#[allow(clippy::too_many_arguments)]
async fn commit_initial_version_atomic_versions(
    final_dir: &Path,
    #[cfg_attr(not(unix), allow(unused_variables))] extra_created_parents: &[PathBuf],
    #[cfg_attr(not(unix), allow(unused_variables))] extra_first_existing: Option<&Path>,
    strict_create_only: bool,
    local_fsync: bool,
    unverified_v1_manifests: &Arc<UnverifiedV1Manifests>,
    manifest: &mut Manifest,
    indices: Option<Vec<IndexMetadata>>,
    base_path: &ObjectPath,
    object_store: &Storage,
    manifest_writer: ManifestWriter,
    naming_scheme: ManifestNamingScheme,
    transaction: Option<Transaction>,
) -> std::result::Result<ManifestLocation, CommitError> {
    let path = naming_scheme.manifest_path(base_path, manifest.version);
    let manifest_filename = path
        .filename()
        .ok_or_else(|| {
            CommitError::OtherError(lance::Error::io(format!(
                "Invalid manifest path without filename: {path}"
            )))
        })?
        .to_string();
    let opposite_scheme = match naming_scheme {
        ManifestNamingScheme::V1 => ManifestNamingScheme::V2,
        ManifestNamingScheme::V2 => ManifestNamingScheme::V1,
    };
    let opposite_v1_filename = opposite_scheme
        .manifest_path(base_path, 1)
        .filename()
        .ok_or_else(|| {
            CommitError::OtherError(lance::Error::io(
                "Invalid opposite manifest path without filename".to_string(),
            ))
        })?
        .to_string();

    let memory_store = Storage::memory();
    let dummy_path = ObjectPath::from("dummy");
    manifest_writer(&memory_store, manifest, indices, &dummy_path, transaction).await?;
    let manifest_bytes = memory_store
        .read_one_all(&dummy_path)
        .await
        .map_err(lance::Error::from)?;
    let size = manifest_bytes.len() as u64;

    let temp_ver_dirname = format!(".lancedb_ver_{}", uuid::Uuid::new_v4().simple());
    let staged_manifest_obj_path = base_path
        .clone()
        .join(temp_ver_dirname.as_str())
        .join(manifest_filename.as_str());

    #[cfg(test)]
    let final_dir_for_hook = final_dir.to_path_buf();
    let final_dir_stage = final_dir.to_path_buf();
    let manifest_filename_stage = manifest_filename.clone();
    let manifest_bytes_stage = manifest_bytes.clone();
    let temp_ver_dirname_stage = temp_ver_dirname.clone();

    // Owns both `temp_ver` and newly created parent directories from the moment
    // they are created inside `spawn_blocking`. Even if the async caller is
    // cancelled before receiving the blocking worker's return value or during
    // `head().await`, `Drop` removes `.lancedb_ver_*` first and then cleans up
    // any empty parent directories created by this attempt.
    struct StagedVersionCommit {
        temp_ver: Option<StagingDirGuard>,
        created_chain: Option<CreatedParentChain>,
    }

    impl StagedVersionCommit {
        fn into_parts(mut self) -> (CreatedParentChain, StagingDirGuard) {
            let created_chain = self
                .created_chain
                .take()
                .expect("created_chain present before publish");
            let temp_ver = self
                .temp_ver
                .take()
                .expect("temp_ver present before publish");
            (created_chain, temp_ver)
        }
    }

    impl Drop for StagedVersionCommit {
        fn drop(&mut self) {
            drop(self.temp_ver.take());
            if let Some(chain) = self.created_chain.take() {
                cleanup_empty_created_parents(&chain.created_dirs);
            }
        }
    }

    // Stage the manifest file inside a private per-commit temporary directory
    // before reading its ETag so the returned `e_tag` is strictly bound to this
    // commit's own inode/mtime/size and can never observe a replacement writer's
    // file after publication (matching `LocalFileSystem::put_opts`).
    let staged = tokio::task::spawn_blocking(
        move || -> std::result::Result<StagedVersionCommit, CommitError> {
            let created_chain = ensure_dir_all_tracking_ancestors(&final_dir_stage)
                .map_err(|e| CommitError::OtherError(lance::Error::io(e.to_string())))?;
            let mut staged = StagedVersionCommit {
                temp_ver: None,
                created_chain: Some(created_chain),
            };

            let temp_ver_path = final_dir_stage.join(&temp_ver_dirname_stage);
            let temp_ver = StagingDirGuard::create_exclusive_with_mode(temp_ver_path, false)
                .map_err(|e| CommitError::OtherError(lance::Error::io(e.to_string())))?;
            staged.temp_ver = Some(temp_ver);
            let temp_ver_ref = staged.temp_ver.as_ref().expect("temp_ver just set");

            {
                use std::io::Write;
                #[cfg(unix)]
                let mut f = {
                    use rustix::fs::{OFlags, openat};
                    let fd = openat(
                        temp_ver_ref.dir_fd(),
                        &manifest_filename_stage,
                        OFlags::RDWR | OFlags::CREATE | OFlags::EXCL | OFlags::CLOEXEC,
                        default_unix_file_mode(),
                    )
                    .map_err(|e| {
                        CommitError::OtherError(lance::Error::io(
                            std::io::Error::from(e).to_string(),
                        ))
                    })?;
                    std::fs::File::from(fd)
                };
                #[cfg(not(unix))]
                let mut f = {
                    let staged_manifest = temp_ver_ref.path().join(&manifest_filename_stage);
                    std::fs::OpenOptions::new()
                        .write(true)
                        .create_new(true)
                        .open(&staged_manifest)
                        .map_err(|e| CommitError::OtherError(lance::Error::io(e.to_string())))?
                };
                f.write_all(&manifest_bytes_stage)
                    .map_err(|e| CommitError::OtherError(lance::Error::io(e.to_string())))?;
                if local_fsync {
                    f.sync_all()
                        .map_err(|e| CommitError::OtherError(lance::Error::io(e.to_string())))?;
                }
            }
            #[cfg(unix)]
            if local_fsync {
                rustix::fs::fsync(temp_ver_ref.dir_fd()).map_err(|e| {
                    CommitError::OtherError(lance::Error::io(std::io::Error::from(e).to_string()))
                })?;
            }
            Ok(staged)
        },
    )
    .await
    .map_err(|e| CommitError::OtherError(lance::Error::io(e.to_string())))??;

    let staged_e_tag = object_store
        .stat(&staged_manifest_obj_path)
        .await
        .map_err(|e| CommitError::OtherError(e.into()))?
        .e_tag;

    let final_dir = final_dir.to_path_buf();
    let final_versions_dir = final_dir.join("_versions");
    let unverified_v1_manifests_blocking = unverified_v1_manifests.clone();
    let base_path_blocking = base_path.clone();
    #[cfg(unix)]
    let extra_created = extra_created_parents.to_vec();
    #[cfg(unix)]
    let extra_first = extra_first_existing.map(Path::to_path_buf);
    let base_path_str = base_path.to_string();

    tokio::task::spawn_blocking(move || -> std::result::Result<(), CommitError> {
        let (created_chain, mut temp_ver) = staged.into_parts();

        // On Windows, `std::fs::rename` fails if the destination directory exists even
        // when empty; `remove_dir` atomically removes ONLY an empty `_versions` dir
        // (never follow symlinks).
        #[cfg(windows)]
        if let Ok(meta) = std::fs::symlink_metadata(&final_versions_dir)
            && meta.file_type().is_dir()
            && !meta.file_type().is_symlink()
        {
            let _ = std::fs::remove_dir(&final_versions_dir);
        }

        match temp_ver.rename_to(&final_versions_dir) {
            Ok(()) => {
                temp_ver.disarm();
                #[cfg(unix)]
                if local_fsync {
                    #[cfg(test)]
                    if test_hooks::take_post_versions_rename_fsync_error(&final_dir) {
                        return Err(CommitError::OtherError(lance::Error::io(
                            "injected post-_versions-rename fsync EIO".to_string(),
                        )));
                    }
                    let mut all_created = created_chain.fsync_dirs;
                    all_created.extend(extra_created);
                    let first_existing = extra_first
                        .as_deref()
                        .or(created_chain.first_existing.as_deref());
                    let sync_dirs = dirs_to_fsync_chain(&final_dir, &all_created, first_existing);
                    fsync_dir_chain(&sync_dirs)
                        .map_err(|e| CommitError::OtherError(lance::Error::io(e.to_string())))?;
                }
                Ok(())
            }
            #[cfg(unix)]
            Err(GuardedRenameError::IdentityChanged(err)) => {
                drop(temp_ver);
                cleanup_empty_created_parents(&created_chain.created_dirs);
                Err(CommitError::OtherError(lance::Error::io(format!(
                    "Refused to publish temporary _versions directory into '{}': {}",
                    final_versions_dir.display(),
                    err
                ))))
            }
            Err(GuardedRenameError::RenameFailed(rename_err)) => {
                let verified_versions = match VerifiedVersionsDir::open(&final_dir) {
                    Ok(v) => v,
                    Err(open_err) => {
                        drop(temp_ver);
                        cleanup_empty_created_parents(&created_chain.created_dirs);
                        return Err(CommitError::OtherError(lance::Error::io(format!(
                            "Failed to publish initial _versions directory '{}': {} (open _versions: {})",
                            final_versions_dir.display(),
                            rename_err,
                            open_err
                        ))));
                    }
                };

                // Check whether `_versions` actually holds a committed manifest or only
                // stray `.tmp` artifacts left by an interrupted prior write.
                if verified_versions
                    .has_committed_manifest()
                    .map_err(|e| CommitError::OtherError(lance::Error::io(e.to_string())))?
                {
                    drop(temp_ver);
                    cleanup_empty_created_parents(&created_chain.created_dirs);
                    return Err(v1_conflict_error(strict_create_only, base_path_str));
                }

                // `_versions` exists with stray non-manifest entries and zero committed
                // manifests: serialize version-1 publication via an OS kernel exclusive
                // file lock bound to `verified_versions` without following symlinks.
                let lock_file = match verified_versions.acquire_lock() {
                    Ok(f) => f,
                    Err(e) => {
                        drop(temp_ver);
                        cleanup_empty_created_parents(&created_chain.created_dirs);
                        return Err(CommitError::OtherError(lance::Error::io(format!(
                            "Failed to acquire initial version lock in '{}': {}",
                            final_versions_dir.display(),
                            e
                        ))));
                    }
                };

                if verified_versions
                    .has_committed_manifest()
                    .map_err(|e| CommitError::OtherError(lance::Error::io(e.to_string())))?
                {
                    drop(lock_file);
                    drop(temp_ver);
                    cleanup_empty_created_parents(&created_chain.created_dirs);
                    return Err(v1_conflict_error(strict_create_only, base_path_str));
                }

                // If an external default Lance `ConditionalPutCommitHandler` is actively
                // staging `<ver>.manifest#<n>`, give it a brief window to finish its
                // rename/link before deciding whether it is an abandoned temp file.
                for _ in 0..20 {
                    if !verified_versions
                        .has_in_flight_manifest_staging_file()
                        .map_err(|e| CommitError::OtherError(lance::Error::io(e.to_string())))?
                    {
                        break;
                    }
                    std::thread::sleep(std::time::Duration::from_millis(5));
                    if verified_versions
                        .has_committed_manifest()
                        .map_err(|e| CommitError::OtherError(lance::Error::io(e.to_string())))?
                    {
                        drop(lock_file);
                        drop(temp_ver);
                        cleanup_empty_created_parents(&created_chain.created_dirs);
                        return Err(v1_conflict_error(strict_create_only, base_path_str));
                    }
                }

                // Atomically link (never overwrite an existing manifest or expose a
                // zero-byte partial file) directly from `temp_ver` into the verified `_versions` handle.
                if let Err(link_err) = verified_versions
                    .publish_manifest_create_only(&temp_ver, &manifest_filename)
                {
                    drop(lock_file);
                    drop(temp_ver);
                    cleanup_empty_created_parents(&created_chain.created_dirs);
                    if link_err.kind() == std::io::ErrorKind::AlreadyExists {
                        return Err(v1_conflict_error(strict_create_only, base_path_str));
                    }
                    return Err(CommitError::OtherError(lance::Error::io(format!(
                        "Failed to publish initial manifest '{}' into '{}': {}",
                        manifest_filename,
                        final_versions_dir.display(),
                        link_err
                    ))));
                }

                #[cfg(test)]
                test_hooks::pause_after_recovery_hard_link_blocking(&final_dir);

                // Verify no external writer using the opposite manifest naming scheme
                // published a conflicting version-1 manifest concurrently between our
                // pre-check and `hard_link`. Strictly ignore version 2+ manifests
                // created by a legitimate concurrent `append` after v1 became visible.
                let conflict_check_res = {
                    #[cfg(test)]
                    {
                        if test_hooks::take_recovery_conflict_check_error(&final_dir) {
                            Err(std::io::Error::other(
                                "injected recovery conflict check EIO",
                            ))
                        } else {
                            verified_versions.has_conflicting_v1_manifest(&opposite_v1_filename)
                        }
                    }
                    #[cfg(not(test))]
                    {
                        verified_versions.has_conflicting_v1_manifest(&opposite_v1_filename)
                    }
                };
                let has_conflict = match conflict_check_res {
                    Ok(v) => v,
                    Err(e) => {
                        // Our manifest is already hard-linked, but we could not
                        // verify whether an opposite-scheme v1 manifest exists:
                        // record this exact manifest fingerprint so Lance's
                        // `verify_commit_outcome` returns `CommitOutcome::Unknown`
                        // for THIS commit without affecting any other branch or
                        // a later healthy recreation at the same path.
                        unverified_v1_manifests_blocking.mark(
                            &base_path_blocking,
                            manifest_filename.clone(),
                            manifest_bytes.to_vec(),
                        );
                        drop(lock_file);
                        drop(temp_ver);
                        cleanup_empty_created_parents(&created_chain.created_dirs);
                        return Err(CommitError::OtherError(lance::Error::io(format!(
                            "Failed to verify conflicting v1 manifest in '{}' after publishing '{}': {}",
                            final_versions_dir.display(),
                            manifest_filename,
                            e
                        ))));
                    }
                };
                if has_conflict {
                    let remove_res = {
                        #[cfg(test)]
                        {
                            if test_hooks::take_recovery_rollback_unlink_error(&final_dir) {
                                Err(std::io::Error::new(
                                    std::io::ErrorKind::PermissionDenied,
                                    "injected recovery rollback unlink error",
                                ))
                            } else {
                                verified_versions.remove_file(&manifest_filename)
                            }
                        }
                        #[cfg(not(test))]
                        {
                            verified_versions.remove_file(&manifest_filename)
                        }
                    };
                    drop(lock_file);
                    drop(temp_ver);
                    cleanup_empty_created_parents(&created_chain.created_dirs);
                    return match remove_res {
                        Ok(()) => Err(v1_conflict_error(strict_create_only, base_path_str)),
                        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                            Err(v1_conflict_error(strict_create_only, base_path_str))
                        }
                        Err(remove_err) => {
                            unverified_v1_manifests_blocking.mark(
                                &base_path_blocking,
                                manifest_filename.clone(),
                                manifest_bytes.to_vec(),
                            );
                            Err(CommitError::OtherError(lance::Error::io(format!(
                                "Conflicting initial manifest detected in '{}' and removing our \
                                 staged manifest '{}' failed (both v1 manifests may remain on disk): {}",
                                final_versions_dir.display(),
                                manifest_filename,
                                remove_err
                            ))))
                        }
                    };
                }

                // Unlink after the manifest is published so any waiter waking on the
                // old inode or opening a fresh inode sees the committed manifest.
                let _ = verified_versions.remove_file(INITIAL_VERSION_LOCK_FILENAME);
                drop(lock_file);
                drop(temp_ver);

                #[cfg(unix)]
                if local_fsync {
                    #[cfg(test)]
                    if test_hooks::take_post_versions_rename_fsync_error(&final_dir) {
                        return Err(CommitError::OtherError(lance::Error::io(
                            "injected post-_versions-rename fsync EIO".to_string(),
                        )));
                    }
                    verified_versions
                        .fsync()
                        .map_err(|e| CommitError::OtherError(lance::Error::io(e.to_string())))?;
                    let mut all_created = created_chain.fsync_dirs;
                    all_created.extend(extra_created);
                    let first_existing = extra_first
                        .as_deref()
                        .or(created_chain.first_existing.as_deref());
                    let sync_dirs = dirs_to_fsync_chain(&final_dir, &all_created, first_existing);
                    fsync_dir_chain(&sync_dirs)
                        .map_err(|e| CommitError::OtherError(lance::Error::io(e.to_string())))?;
                }
                Ok(())
            }
        }
    })
    .await
    .map_err(|e| CommitError::OtherError(lance::Error::io(e.to_string())))??;

    #[cfg(test)]
    test_hooks::pause_after_v1_blocking_publish(&final_dir_for_hook).await;

    write_version_hint(object_store, base_path, manifest.version).await;
    #[cfg(test)]
    if test_hooks::take_post_publish_head_error(&final_dir_for_hook) {
        return Err(CommitError::OtherError(lance::Error::io(
            "injected post-publish head EIO".to_string(),
        )));
    }
    Ok(ManifestLocation {
        version: manifest.version,
        path,
        size: Some(size),
        naming_scheme,
        e_tag: staged_e_tag,
        identity: None,
        last_modified: None,
    })
}

/// Commit handler wrapper for plain-local dataset creation (`Create`, `Overwrite`,
/// or `Append` onto a target that may not yet have version 1).
///
/// For `manifest.version == 1`, resolves the target directory dynamically from
/// `base_path` (so branches created later from version 1 publish to their own
/// branch directory rather than the main table directory) and publishes `_versions`
/// atomically via directory `rename` so concurrent local writers using different
/// manifest naming schemes (V1 `1.manifest` vs V2 `18446744073709551614.manifest`)
/// can never produce a mixed `_versions` directory in any publish order.
/// For `manifest.version > 1`, delegates directly to `self.inner`.
#[derive(Debug)]
pub struct AtomicInitialVersionCommitHandler {
    inner: Arc<dyn CommitHandler>,
    strict_create_only: bool,
    local_fsync: bool,
    unverified_v1_manifests: Arc<UnverifiedV1Manifests>,
}

impl AtomicInitialVersionCommitHandler {
    async fn check_no_existing_manifest(
        &self,
        base_path: &ObjectPath,
        object_store: &Storage,
    ) -> std::result::Result<(), CommitError> {
        let mut manifests = self
            .inner
            .list_manifest_locations(base_path, object_store, false);
        if let Some(existing) = manifests.next().await {
            match existing {
                Ok(_) => {
                    return Err(v1_conflict_error(
                        self.strict_create_only,
                        base_path.to_string(),
                    ));
                }
                Err(e) if !e.is_not_found() => return Err(CommitError::OtherError(e)),
                Err(_) => {}
            }
        }
        Ok(())
    }
}

#[async_trait]
impl CommitHandler for AtomicInitialVersionCommitHandler {
    fn is_version_not_found_definitive(&self) -> bool {
        self.inner.is_version_not_found_definitive()
    }

    fn propagate_commit_error_after_success(&self) -> bool {
        // Keep propagation policy immutable across concurrent commits sharing
        // this handler (`Dataset::create_branch`): `local_fsync` failures
        // always propagate, while per-manifest post-hard-link conflict-check
        // and rollback-unlink failures are isolated via `unverified_v1_manifests`
        // in `resolve_version_location`.
        self.local_fsync || self.inner.propagate_commit_error_after_success()
    }

    async fn resolve_latest_location(
        &self,
        base_path: &ObjectPath,
        object_store: &Storage,
    ) -> lance_core::Result<ManifestLocation> {
        self.inner
            .resolve_latest_location(base_path, object_store)
            .await
    }

    async fn resolve_version_location(
        &self,
        base_path: &ObjectPath,
        version: u64,
        object_store: &Storage,
    ) -> lance_core::Result<ManifestLocation> {
        #[cfg(test)]
        if version == 1 {
            let target_dir = PathBuf::from(lance_io::local::to_local_path(base_path));
            test_hooks::pause_before_verify_v1_resolve(&target_dir).await;
        }
        resolve_version_location_checked(
            &self.inner,
            &self.unverified_v1_manifests,
            base_path,
            version,
            object_store,
        )
        .await
    }

    async fn version_exists(
        &self,
        base_path: &ObjectPath,
        version: u64,
        object_store: &Storage,
        naming_scheme: ManifestNamingScheme,
    ) -> lance_core::Result<bool> {
        self.inner
            .version_exists(base_path, version, object_store, naming_scheme)
            .await
    }

    async fn is_manifest_path_authoritative(
        &self,
        base_path: &ObjectPath,
        version: u64,
        path: &ObjectPath,
        object_store: &Storage,
    ) -> lance_core::Result<bool> {
        self.inner
            .is_manifest_path_authoritative(base_path, version, path, object_store)
            .await
    }

    fn list_detached_manifest_locations<'a>(
        &self,
        base_path: &ObjectPath,
        object_store: &'a Storage,
    ) -> BoxStream<'a, lance_core::Result<ManifestLocation>> {
        self.inner
            .list_detached_manifest_locations(base_path, object_store)
    }

    fn list_manifest_locations<'a>(
        &self,
        base_path: &ObjectPath,
        object_store: &'a Storage,
        sorted_descending: bool,
    ) -> BoxStream<'a, lance_core::Result<ManifestLocation>> {
        self.inner
            .list_manifest_locations(base_path, object_store, sorted_descending)
    }

    fn list_manifest_locations_since<'a>(
        &self,
        base_path: &ObjectPath,
        object_store: &'a Storage,
        since_version: u64,
    ) -> BoxStream<'a, lance_core::Result<ManifestLocation>> {
        self.inner
            .list_manifest_locations_since(base_path, object_store, since_version)
    }

    async fn commit(
        &self,
        manifest: &mut Manifest,
        indices: Option<Vec<IndexMetadata>>,
        base_path: &ObjectPath,
        object_store: &Storage,
        manifest_writer: ManifestWriter,
        naming_scheme: ManifestNamingScheme,
        transaction: Option<Transaction>,
    ) -> std::result::Result<ManifestLocation, CommitError> {
        if manifest.version == 1 && object_store.native_initial_manifest_fsync().is_some() {
            let target_dir = PathBuf::from(lance_io::local::to_local_path(base_path));
            #[cfg(test)]
            test_hooks::pause_before_atomic_v1_commit(&target_dir).await;

            self.check_no_existing_manifest(base_path, object_store)
                .await?;
            return commit_initial_version_atomic_versions(
                &target_dir,
                &[],
                None,
                self.strict_create_only,
                self.local_fsync,
                &self.unverified_v1_manifests,
                manifest,
                indices,
                base_path,
                object_store,
                manifest_writer,
                naming_scheme,
                transaction,
            )
            .await;
        }
        self.inner
            .commit(
                manifest,
                indices,
                base_path,
                object_store,
                manifest_writer,
                naming_scheme,
                transaction,
            )
            .await
    }

    async fn commit_with_transaction_id(
        &self,
        manifest: &mut Manifest,
        indices: Option<Vec<IndexMetadata>>,
        base_path: &ObjectPath,
        object_store: &Storage,
        manifest_writer: ManifestWriter,
        naming_scheme: ManifestNamingScheme,
        transaction: Option<Transaction>,
        transaction_uuid: &str,
        read_version: u64,
    ) -> std::result::Result<ManifestLocation, CommitError> {
        if manifest.version == 1 && object_store.native_initial_manifest_fsync().is_some() {
            let target_dir = PathBuf::from(lance_io::local::to_local_path(base_path));
            #[cfg(test)]
            test_hooks::pause_before_atomic_v1_commit(&target_dir).await;

            self.check_no_existing_manifest(base_path, object_store)
                .await?;
            return commit_initial_version_atomic_versions(
                &target_dir,
                &[],
                None,
                self.strict_create_only,
                self.local_fsync,
                &self.unverified_v1_manifests,
                manifest,
                indices,
                base_path,
                object_store,
                manifest_writer,
                naming_scheme,
                transaction,
            )
            .await;
        }
        self.inner
            .commit_with_transaction_id(
                manifest,
                indices,
                base_path,
                object_store,
                manifest_writer,
                naming_scheme,
                transaction,
                transaction_uuid,
                read_version,
            )
            .await
    }

    fn supports_predecessor_condition(&self) -> bool {
        self.inner.supports_predecessor_condition()
    }

    async fn resolve_latest_identity(
        &self,
        base_path: &ObjectPath,
        object_store: &Storage,
    ) -> lance_core::Result<Option<PredecessorIdentity>> {
        self.inner
            .resolve_latest_identity(base_path, object_store)
            .await
    }

    async fn resolve_identity(
        &self,
        base_path: &ObjectPath,
        object_store: &Storage,
        version: u64,
    ) -> lance_core::Result<Option<PredecessorIdentity>> {
        self.inner
            .resolve_identity(base_path, object_store, version)
            .await
    }

    async fn forget_version(
        &self,
        base_path: &ObjectPath,
        version: u64,
        identity: &str,
    ) -> lance_core::Result<()> {
        self.inner
            .forget_version(base_path, version, identity)
            .await
    }

    async fn delete(&self, base_path: &ObjectPath) -> lance_core::Result<()> {
        self.inner.delete(base_path).await
    }
}

/// Attaches [`AtomicInitialVersionCommitHandler`] to `params` when `uri` is a
/// plain local path with no custom commit handler, object store wrapper, or
/// multi-base params (covering `Create`, `Overwrite`, and `Append` whenever a
/// local write may publish logical version 1).
pub async fn maybe_attach_atomic_initial_version_commit_handler(
    uri: &str,
    params: &mut WriteParams,
) -> Result<()> {
    if params.commit_handler.is_some() {
        return Ok(());
    }
    if params
        .store_params
        .as_ref()
        .is_some_and(|p| !p.backend_wrappers.is_empty())
    {
        return Ok(());
    }
    if params.initial_bases.is_some()
        || params.target_bases.is_some()
        || params.target_base_names_or_paths.is_some()
        || params.target_all_bases.unwrap_or(false)
    {
        return Ok(());
    }
    let Some((_, final_dir)) = parse_plain_local_uri_inner(uri, true) else {
        return Ok(());
    };
    if final_dir.file_name().is_none()
        || final_dir.parent().is_none_or(|p| p.as_os_str().is_empty())
    {
        return Ok(());
    }
    let registry = params
        .session
        .as_ref()
        .map(|s| s.store_registry())
        .unwrap_or_else(|| Arc::new(lance_io::storage::StorageRegistry::default()));
    let store_params = params.store_params.clone().unwrap_or_default();
    let (resolved_store, _) = Storage::from_uri_and_params(registry, uri, &store_params).await?;
    if !resolved_store.has_direct_local_paths() {
        return Ok(());
    }
    let local_fsync = parse_local_fsync(params)?;
    let strict_create_only = matches!(params.mode, WriteMode::Create);
    let inner =
        commit_handler_from_url_and_store(uri, &params.store_params, &resolved_store).await?;
    params.commit_handler = Some(Arc::new(AtomicInitialVersionCommitHandler {
        inner,
        strict_create_only,
        local_fsync,
        unverified_v1_manifests: Arc::new(UnverifiedV1Manifests::default()),
    }));
    Ok(())
}

/// Commit handler wrapper used exclusively during conflict replay onto
/// `final_table_uri`.
///
/// - When `create_only == true` (`Create` / `ExistOk`), enforces that replay can
///   ONLY commit logical version 1 onto a target with zero existing manifests
///   (even across differing v1/v2 manifest naming schemes), rejecting any later
///   version with `DatasetAlreadyExists`.
/// - Shares `PublishGate` with `CancelOnDrop` so cancellation before commit or
///   during a conflicting attempt prevents any subsequent retry from publishing.
#[derive(Debug)]
pub struct ReplayCommitHandler {
    inner: Arc<dyn CommitHandler>,
    create_only: bool,
    final_dir: PathBuf,
    created_parents: Vec<PathBuf>,
    first_existing_parent: Option<PathBuf>,
    local_fsync: bool,
    unverified_v1_manifests: Arc<UnverifiedV1Manifests>,
    gate: Arc<PublishGate>,
    #[cfg(test)]
    table_name: String,
}

impl ReplayCommitHandler {
    async fn pre_commit_check(
        &self,
        manifest: &Manifest,
        base_path: &ObjectPath,
        object_store: &Storage,
    ) -> std::result::Result<(), CommitError> {
        #[cfg(test)]
        test_hooks::pause_before_replay_commit(&self.table_name).await;

        if self.create_only {
            if manifest.version != 1 {
                return Err(CommitError::OtherError(
                    lance::Error::dataset_already_exists(base_path.to_string()),
                ));
            }
            let mut manifests = self
                .inner
                .list_manifest_locations(base_path, object_store, false);
            if let Some(existing) = manifests.next().await {
                match existing {
                    Ok(_) => {
                        return Err(CommitError::OtherError(
                            lance::Error::dataset_already_exists(base_path.to_string()),
                        ));
                    }
                    Err(e) if !e.is_not_found() => return Err(CommitError::OtherError(e)),
                    Err(_) => {}
                }
            }
        }

        if !self.gate.try_begin_publish() {
            return Err(CommitError::OtherError(lance::Error::io(
                "create_table was cancelled before commit",
            )));
        }

        #[cfg(test)]
        test_hooks::pause_during_replay_publishing(&self.table_name).await;

        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn commit_initial_version(
        &self,
        manifest: &mut Manifest,
        indices: Option<Vec<IndexMetadata>>,
        base_path: &ObjectPath,
        object_store: &Storage,
        manifest_writer: ManifestWriter,
        naming_scheme: ManifestNamingScheme,
        transaction: Option<Transaction>,
    ) -> std::result::Result<ManifestLocation, CommitError> {
        commit_initial_version_atomic_versions(
            &self.final_dir,
            &self.created_parents,
            self.first_existing_parent.as_deref(),
            self.create_only,
            self.local_fsync,
            &self.unverified_v1_manifests,
            manifest,
            indices,
            base_path,
            object_store,
            manifest_writer,
            naming_scheme,
            transaction,
        )
        .await
    }

    fn handle_commit_result(
        &self,
        res: std::result::Result<ManifestLocation, CommitError>,
    ) -> std::result::Result<ManifestLocation, CommitError> {
        match res {
            Ok(loc) => Ok(loc),
            Err(CommitError::CommitConflict) => {
                if !self.gate.end_publish_on_conflict() {
                    Err(CommitError::OtherError(lance::Error::io(
                        "create_table was cancelled during commit conflict",
                    )))
                } else {
                    Err(CommitError::CommitConflict)
                }
            }
            Err(other) => Err(other),
        }
    }
}

#[async_trait]
impl CommitHandler for ReplayCommitHandler {
    fn is_version_not_found_definitive(&self) -> bool {
        self.inner.is_version_not_found_definitive()
    }

    fn propagate_commit_error_after_success(&self) -> bool {
        // Keep propagation policy immutable; per-manifest post-hard-link
        // conflict-check and rollback-unlink failures are isolated via
        // `unverified_v1_manifests` in `resolve_version_location`.
        self.local_fsync || self.inner.propagate_commit_error_after_success()
    }

    async fn resolve_latest_location(
        &self,
        base_path: &ObjectPath,
        object_store: &Storage,
    ) -> lance_core::Result<ManifestLocation> {
        self.inner
            .resolve_latest_location(base_path, object_store)
            .await
    }

    async fn resolve_version_location(
        &self,
        base_path: &ObjectPath,
        version: u64,
        object_store: &Storage,
    ) -> lance_core::Result<ManifestLocation> {
        resolve_version_location_checked(
            &self.inner,
            &self.unverified_v1_manifests,
            base_path,
            version,
            object_store,
        )
        .await
    }

    async fn version_exists(
        &self,
        base_path: &ObjectPath,
        version: u64,
        object_store: &Storage,
        naming_scheme: ManifestNamingScheme,
    ) -> lance_core::Result<bool> {
        self.inner
            .version_exists(base_path, version, object_store, naming_scheme)
            .await
    }

    async fn is_manifest_path_authoritative(
        &self,
        base_path: &ObjectPath,
        version: u64,
        path: &ObjectPath,
        object_store: &Storage,
    ) -> lance_core::Result<bool> {
        self.inner
            .is_manifest_path_authoritative(base_path, version, path, object_store)
            .await
    }

    fn list_detached_manifest_locations<'a>(
        &self,
        base_path: &ObjectPath,
        object_store: &'a Storage,
    ) -> BoxStream<'a, lance_core::Result<ManifestLocation>> {
        self.inner
            .list_detached_manifest_locations(base_path, object_store)
    }

    fn list_manifest_locations<'a>(
        &self,
        base_path: &ObjectPath,
        object_store: &'a Storage,
        sorted_descending: bool,
    ) -> BoxStream<'a, lance_core::Result<ManifestLocation>> {
        self.inner
            .list_manifest_locations(base_path, object_store, sorted_descending)
    }

    fn list_manifest_locations_since<'a>(
        &self,
        base_path: &ObjectPath,
        object_store: &'a Storage,
        since_version: u64,
    ) -> BoxStream<'a, lance_core::Result<ManifestLocation>> {
        self.inner
            .list_manifest_locations_since(base_path, object_store, since_version)
    }

    async fn commit(
        &self,
        manifest: &mut Manifest,
        indices: Option<Vec<IndexMetadata>>,
        base_path: &ObjectPath,
        object_store: &Storage,
        manifest_writer: ManifestWriter,
        naming_scheme: ManifestNamingScheme,
        transaction: Option<Transaction>,
    ) -> std::result::Result<ManifestLocation, CommitError> {
        self.pre_commit_check(manifest, base_path, object_store)
            .await?;
        let res = if self.create_only || manifest.version == 1 {
            self.commit_initial_version(
                manifest,
                indices,
                base_path,
                object_store,
                manifest_writer,
                naming_scheme,
                transaction,
            )
            .await
        } else {
            self.inner
                .commit(
                    manifest,
                    indices,
                    base_path,
                    object_store,
                    manifest_writer,
                    naming_scheme,
                    transaction,
                )
                .await
        };
        self.handle_commit_result(res)
    }

    async fn commit_with_transaction_id(
        &self,
        manifest: &mut Manifest,
        indices: Option<Vec<IndexMetadata>>,
        base_path: &ObjectPath,
        object_store: &Storage,
        manifest_writer: ManifestWriter,
        naming_scheme: ManifestNamingScheme,
        transaction: Option<Transaction>,
        transaction_uuid: &str,
        read_version: u64,
    ) -> std::result::Result<ManifestLocation, CommitError> {
        self.pre_commit_check(manifest, base_path, object_store)
            .await?;
        let res = if self.create_only || manifest.version == 1 {
            self.commit_initial_version(
                manifest,
                indices,
                base_path,
                object_store,
                manifest_writer,
                naming_scheme,
                transaction,
            )
            .await
        } else {
            self.inner
                .commit_with_transaction_id(
                    manifest,
                    indices,
                    base_path,
                    object_store,
                    manifest_writer,
                    naming_scheme,
                    transaction,
                    transaction_uuid,
                    read_version,
                )
                .await
        };
        self.handle_commit_result(res)
    }

    fn supports_predecessor_condition(&self) -> bool {
        self.inner.supports_predecessor_condition()
    }

    async fn resolve_latest_identity(
        &self,
        base_path: &ObjectPath,
        object_store: &Storage,
    ) -> lance_core::Result<Option<PredecessorIdentity>> {
        self.inner
            .resolve_latest_identity(base_path, object_store)
            .await
    }

    async fn resolve_identity(
        &self,
        base_path: &ObjectPath,
        object_store: &Storage,
        version: u64,
    ) -> lance_core::Result<Option<PredecessorIdentity>> {
        self.inner
            .resolve_identity(base_path, object_store, version)
            .await
    }

    async fn forget_version(
        &self,
        base_path: &ObjectPath,
        version: u64,
        identity: &str,
    ) -> lance_core::Result<()> {
        self.inner
            .forget_version(base_path, version, identity)
            .await
    }

    async fn delete(&self, base_path: &ObjectPath) -> lance_core::Result<()> {
        self.inner.delete(base_path).await
    }
}

pub fn effective_read_params(
    write_params: &WriteParams,
    session: &Arc<lance::session::Session>,
) -> ReadParams {
    let mut read_params = ReadParams::default();
    if let Some(store_params) = &write_params.store_params {
        read_params.store_params = Some(store_params.clone());
    }
    read_params.session(session.clone());
    read_params
}

async fn reopen_published_table(
    uri: &str,
    table_name: &str,
    read_params: ReadParams,
    read_consistency_interval: Option<std::time::Duration>,
    namespace_client: Option<Arc<dyn LanceNamespace>>,
) -> Result<NativeTable> {
    // Reopen with the storage options used by the create and the normal commit
    // handler. The namespace may have no record of this locally published table.
    let table = NativeTable::open_with_params(
        uri,
        table_name,
        Vec::new(),
        None,
        Some(read_params),
        read_consistency_interval,
        None,
        HashSet::new(),
        None,
    )
    .await?;
    Ok(match namespace_client {
        Some(client) => table.with_namespace_client(client),
        None => table,
    })
}

pub fn field_contains_blob_v2(field: &lance_core::datatypes::Field) -> bool {
    field.is_blob_v2() || field.children.iter().any(field_contains_blob_v2)
}

pub fn estimate_blob_v2_row_payload_bytes(
    array: &dyn Array,
    field: &lance_core::datatypes::Field,
    row: usize,
) -> usize {
    if field.is_blob_v2() {
        let Some(struct_arr) = array.as_struct_opt() else {
            return 0;
        };
        if struct_arr.is_null(row) {
            return 0;
        }
        if let Some(size_col) = struct_arr.column_by_name("size")
            && let Some(sizes) = size_col.as_primitive_opt::<UInt64Type>()
            && !sizes.is_null(row)
        {
            return usize::try_from(sizes.value(row)).unwrap_or(usize::MAX);
        }
        return 0;
    }
    match field.data_type() {
        DataType::Struct(_) => {
            let Some(struct_arr) = array.as_struct_opt() else {
                return 0;
            };
            if struct_arr.is_null(row) {
                return 0;
            }
            let mut total = 0usize;
            for child_field in &field.children {
                if let Some(child_arr) = struct_arr.column_by_name(&child_field.name) {
                    total = total.saturating_add(estimate_blob_v2_row_payload_bytes(
                        child_arr.as_ref(),
                        child_field,
                        row,
                    ));
                }
            }
            total
        }
        DataType::List(_) => {
            let Some(list_arr) = array.as_list_opt::<i32>() else {
                return 0;
            };
            if list_arr.is_null(row) {
                return 0;
            }
            let Some(child_field) = field.children.first() else {
                return 0;
            };
            let offsets = list_arr.value_offsets();
            let start = offsets[row] as usize;
            let end = offsets[row + 1] as usize;
            let values = list_arr.values();
            let mut total = 0usize;
            for idx in start..end {
                total = total.saturating_add(estimate_blob_v2_row_payload_bytes(
                    values.as_ref(),
                    child_field,
                    idx,
                ));
            }
            total
        }
        DataType::LargeList(_) => {
            let Some(list_arr) = array.as_list_opt::<i64>() else {
                return 0;
            };
            if list_arr.is_null(row) {
                return 0;
            }
            let Some(child_field) = field.children.first() else {
                return 0;
            };
            let offsets = list_arr.value_offsets();
            let start = offsets[row] as usize;
            let end = offsets[row + 1] as usize;
            let values = list_arr.values();
            let mut total = 0usize;
            for idx in start..end {
                total = total.saturating_add(estimate_blob_v2_row_payload_bytes(
                    values.as_ref(),
                    child_field,
                    idx,
                ));
            }
            total
        }
        _ => 0,
    }
}

/// Computes the next sub-batch row count starting at `offset` whose summed Blob V2
/// descriptor payload sizes stay within `max_payload_bytes` (always advancing by
/// at least 1 row so single large blobs still replay).
pub fn next_blob_v2_replay_chunk_rows(
    batch: &RecordBatch,
    lance_fields: &[lance_core::datatypes::Field],
    offset: usize,
    max_payload_bytes: usize,
) -> usize {
    let total_rows = batch.num_rows();
    if offset >= total_rows {
        return 0;
    }
    let blob_cols: Vec<(usize, &lance_core::datatypes::Field)> = lance_fields
        .iter()
        .filter_map(|f| {
            if !field_contains_blob_v2(f) {
                return None;
            }
            batch.schema().index_of(&f.name).ok().map(|idx| (idx, f))
        })
        .collect();
    if blob_cols.is_empty() {
        return total_rows - offset;
    }

    let mut acc_bytes: usize = 0;
    let mut rows: usize = 0;
    while offset + rows < total_rows {
        let row_idx = offset + rows;
        let mut row_bytes = 0usize;
        for &(col_idx, field) in &blob_cols {
            row_bytes = row_bytes.saturating_add(estimate_blob_v2_row_payload_bytes(
                batch.column(col_idx).as_ref(),
                field,
                row_idx,
            ));
        }
        if rows > 0 && acc_bytes.saturating_add(row_bytes) > max_payload_bytes {
            break;
        }
        acc_bytes = acc_bytes.saturating_add(row_bytes);
        rows += 1;
        if acc_bytes >= max_payload_bytes {
            break;
        }
    }
    rows.max(1)
}

/// Builds a replay stream from the committed staged dataset, preserving legacy
/// Blob v1 payload bytes (`BlobHandling::SomeBlobsBinary`) and materializing
/// Blob V2 payloads (`BlobV2BatchRewritePlan` with `preserve_managed=false`) in
/// payload-bounded sub-batches so the target owns all blob payloads independently
/// after `staging_dir` drops without unbounded single-batch builder allocation.
async fn build_staged_replay_stream(
    staging_uri: &str,
    read_params: ReadParams,
    cancel_rx: watch::Receiver<bool>,
) -> Result<SendableRecordBatchStream> {
    let staged_ds = Arc::new(
        DatasetBuilder::from_uri(staging_uri)
            .with_read_params(read_params)
            .load()
            .await?,
    );

    let lance_schema = staged_ds.schema();
    let table_metadata = lance_schema.metadata.clone();
    let has_blob_v2 = lance_schema
        .fields_pre_order()
        .any(|field| field.is_blob_v2());
    let legacy_blob_ids: HashSet<u32> = lance_schema
        .fields_pre_order()
        .filter(|field| field.is_blob() && !field.is_blob_v2())
        .map(|field| field.id as u32)
        .collect();

    let mut scanner = staged_ds.scan();
    if !legacy_blob_ids.is_empty() {
        scanner.blob_handling(BlobHandling::SomeBlobsBinary(legacy_blob_ids));
    }
    if has_blob_v2 {
        scanner.with_row_address();
    }

    let raw_stream = scanner.try_into_stream().await?;
    let scan_schema = raw_stream.schema();

    if has_blob_v2 {
        let rewrite = Arc::new(BlobV2BatchRewritePlan::try_new(
            lance_schema,
            scan_schema.as_ref(),
            false,
            false,
        )?);
        let orig_arrow_schema = Schema::from(lance_schema);
        let fields = rewrite
            .output_schema()
            .fields()
            .iter()
            .enumerate()
            .map(|(i, rewritten_field)| {
                if let Some(orig_field) = orig_arrow_schema.fields().get(i) {
                    let mut f = rewritten_field.as_ref().clone();
                    if f.metadata().is_empty() && !orig_field.metadata().is_empty() {
                        f.set_metadata(orig_field.metadata().clone());
                    }
                    Arc::new(f)
                } else {
                    rewritten_field.clone()
                }
            })
            .collect::<Vec<_>>();
        let output_schema = Arc::new(Schema::new_with_metadata(fields, table_metadata));
        let lance_fields = Arc::new(lance_schema.fields.clone());
        let ds_for_stream = staged_ds.clone();
        let out_schema_for_stream = output_schema.clone();
        let chunk_budget = MAX_BLOB_V2_REPLAY_BATCH_BYTES;

        let mapped = futures::stream::unfold(
            (
                raw_stream,
                None::<(RecordBatch, usize)>,
                ds_for_stream,
                rewrite,
                lance_fields,
                out_schema_for_stream,
            ),
            move |(mut raw, mut pending, ds, rewrite, lance_fields, schema)| async move {
                loop {
                    let (batch, offset) = match pending.take() {
                        Some((b, off)) if off < b.num_rows() => (b, off),
                        _ => match raw.try_next().await {
                            Ok(Some(b)) if b.num_rows() == 0 => continue,
                            Ok(Some(b)) => (b, 0),
                            Ok(None) => return None,
                            Err(e) => {
                                return Some((
                                    Err(Error::from(e)),
                                    (raw, None, ds, rewrite, lance_fields, schema),
                                ));
                            }
                        },
                    };

                    let take =
                        next_blob_v2_replay_chunk_rows(&batch, &lance_fields, offset, chunk_budget);
                    let sub_batch = if offset == 0 && take == batch.num_rows() {
                        batch
                    } else {
                        let slice = batch.slice(offset, take);
                        if offset + take < batch.num_rows() {
                            pending = Some((batch, offset + take));
                        }
                        slice
                    };

                    let res = match rewrite.transform_batch(&ds, sub_batch).await {
                        Ok(rewritten) => {
                            RecordBatch::try_new(schema.clone(), rewritten.columns().to_vec())
                                .map_err(Error::from)
                        }
                        Err(e) => Err(Error::from(e)),
                    };
                    return Some((res, (raw, pending, ds, rewrite, lance_fields, schema)));
                }
            },
        );
        let stream: SendableRecordBatchStream =
            Box::pin(SimpleRecordBatchStream::new(mapped, output_schema.clone()));
        Ok(wrap_stream_with_cancel(stream, output_schema, cancel_rx))
    } else {
        // Restore exact table metadata and field metadata (including legacy
        // `lance-encoding:blob` field metadata so Blob v1 columns write back as blobs).
        let orig_arrow_schema = Schema::from(lance_schema);
        let fields = scan_schema
            .fields()
            .iter()
            .enumerate()
            .map(|(i, scan_field)| {
                if let Some(orig_field) = orig_arrow_schema.fields().get(i) {
                    let mut f = scan_field.as_ref().clone();
                    f.set_metadata(orig_field.metadata().clone());
                    Arc::new(f)
                } else {
                    scan_field.clone()
                }
            })
            .collect::<Vec<_>>();
        let output_schema = Arc::new(Schema::new_with_metadata(fields, table_metadata));
        let out_schema_for_map = output_schema.clone();
        let mapped = raw_stream.map_err(Error::from).and_then(move |batch| {
            let schema = out_schema_for_map.clone();
            std::future::ready(
                RecordBatch::try_new(schema, batch.columns().to_vec()).map_err(Error::from),
            )
        });
        let stream: SendableRecordBatchStream =
            Box::pin(SimpleRecordBatchStream::new(mapped, output_schema.clone()));
        Ok(wrap_stream_with_cancel(stream, output_schema, cancel_rx))
    }
}

#[derive(Debug, Clone)]
pub struct CreatedDir {
    path: PathBuf,
    #[cfg(unix)]
    identity: Option<(u64, u64)>,
}

#[derive(Debug, Clone)]
pub struct CreatedParentChain {
    /// Directories actually created by THIS call (deepest-first), used strictly
    /// for identity-verified cleanup on failure so a concurrent writer's
    /// ancestor is never deleted.
    created_dirs: Vec<CreatedDir>,
    /// All directories observed missing before creation began (deepest-first),
    /// including any ancestor created concurrently by another writer
    /// (`AlreadyExists`), so `local_fsync=true` always syncs the full chain up
    /// to the original pre-existing ancestor.
    fsync_dirs: Vec<PathBuf>,
    /// The deepest ancestor that already existed BEFORE this call's creation
    /// loop began (never advanced past a concurrent `AlreadyExists` directory).
    first_existing: Option<PathBuf>,
}

impl CreatedParentChain {
    #[cfg(test)]
    fn created_paths(&self) -> Vec<PathBuf> {
        self.created_dirs.iter().map(|d| d.path.clone()).collect()
    }
}

/// Ensures `dir` exists by creating missing ancestors one level at a time,
/// separating cleanup ownership (`created_dirs`, only directories created by
/// this call with their Unix `(dev, ino)` identity) from durability scope
/// (`fsync_dirs` + original `first_existing`, covering any concurrent
/// `AlreadyExists` ancestor whose parent may not have been `fsync`ed yet).
pub fn ensure_dir_all_tracking_ancestors(dir: &Path) -> Result<CreatedParentChain> {
    if dir.try_exists().map_err(|e| Error::Other {
        message: format!("Failed to inspect directory '{}': {}", dir.display(), e),
        source: Some(e.into()),
    })? {
        let meta = std::fs::metadata(dir).map_err(|e| Error::Other {
            message: format!("Failed to inspect directory '{}': {}", dir.display(), e),
            source: Some(e.into()),
        })?;
        if !meta.is_dir() {
            return Err(Error::Other {
                message: format!(
                    "Path '{}' already exists and is not a directory",
                    dir.display()
                ),
                source: None,
            });
        }
        return Ok(CreatedParentChain {
            created_dirs: Vec::new(),
            fsync_dirs: Vec::new(),
            first_existing: Some(dir.to_path_buf()),
        });
    }

    // `dir` was already observed missing above; start scanning at `dir.parent()`
    // so a concurrent writer creating `dir` right after the first `try_exists()`
    // cannot advance `first_existing` to `dir` and skip fsyncing `dir.parent()`.
    let mut to_create = vec![dir.to_path_buf()];
    let mut first_existing = None;
    let mut cur = dir.parent();
    while let Some(path) = cur {
        if path.as_os_str().is_empty() {
            break;
        }
        match path.try_exists() {
            Ok(true) => {
                first_existing = Some(path.to_path_buf());
                break;
            }
            Ok(false) => {
                to_create.push(path.to_path_buf());
                cur = path.parent();
            }
            Err(e) => {
                return Err(Error::Other {
                    message: format!("Failed to inspect directory '{}': {}", path.display(), e),
                    source: Some(e.into()),
                });
            }
        }
    }

    create_missing_ancestors_step_by_step(to_create, first_existing)
}

pub fn create_missing_ancestors_step_by_step(
    to_create: Vec<PathBuf>,
    first_existing: Option<PathBuf>,
) -> Result<CreatedParentChain> {
    // Preserve the full missing chain (deepest-first) for `local_fsync=true`
    // durability even if another writer races and triggers `AlreadyExists`.
    let fsync_dirs = to_create.clone();
    let mut created_shallow_to_deep: Vec<CreatedDir> = Vec::new();
    for ancestor in to_create.into_iter().rev() {
        match std::fs::create_dir(&ancestor) {
            Ok(()) => {
                #[cfg(unix)]
                let identity = {
                    use std::os::unix::fs::MetadataExt;
                    std::fs::symlink_metadata(&ancestor)
                        .ok()
                        .filter(|m| m.file_type().is_dir())
                        .map(|m| (m.dev(), m.ino()))
                };
                created_shallow_to_deep.push(CreatedDir {
                    path: ancestor,
                    #[cfg(unix)]
                    identity,
                });
            }
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                let meta = std::fs::metadata(&ancestor).map_err(|meta_err| {
                    let mut rollback = created_shallow_to_deep.clone();
                    rollback.reverse();
                    cleanup_empty_created_parents(&rollback);
                    Error::Other {
                        message: format!(
                            "Failed to inspect existing directory '{}': {}",
                            ancestor.display(),
                            meta_err
                        ),
                        source: Some(meta_err.into()),
                    }
                })?;
                if !meta.is_dir() {
                    let mut rollback = created_shallow_to_deep;
                    rollback.reverse();
                    cleanup_empty_created_parents(&rollback);
                    return Err(Error::Other {
                        message: format!(
                            "Failed to create directory '{}': existing path is not a directory",
                            ancestor.display()
                        ),
                        source: Some(e.into()),
                    });
                }
                // Intentionally leave `ancestor` out of `created_shallow_to_deep`
                // so failure cleanup never deletes another writer's directory,
                // while keeping `first_existing` at the original pre-existing
                // ancestor so `local_fsync=true` still fsyncs `ancestor`'s parent.
            }
            Err(e) => {
                let mut rollback = created_shallow_to_deep;
                rollback.reverse();
                cleanup_empty_created_parents(&rollback);
                return Err(Error::Other {
                    message: format!("Failed to create directory '{}': {}", ancestor.display(), e),
                    source: Some(e.into()),
                });
            }
        }
    }

    created_shallow_to_deep.reverse();
    Ok(CreatedParentChain {
        created_dirs: created_shallow_to_deep,
        fsync_dirs,
        first_existing,
    })
}

/// Builds the deduplicated bottom-up list of directories to `fsync` on Unix
/// after publishing inside `published_dir` so all newly created ancestors and
/// the first pre-existing ancestor are durable on disk.
#[cfg_attr(not(any(unix, test)), allow(dead_code))]
pub fn dirs_to_fsync_chain(
    published_dir: &Path,
    created_dirs: &[PathBuf],
    first_existing: Option<&Path>,
) -> Vec<PathBuf> {
    let mut out = Vec::new();
    let mut push_unique = |p: &Path| {
        if !out.iter().any(|existing: &PathBuf| existing.as_path() == p) {
            out.push(p.to_path_buf());
        }
    };
    push_unique(published_dir);
    for dir in created_dirs {
        push_unique(dir);
    }
    if let Some(ancestor) = first_existing {
        push_unique(ancestor);
    }
    out
}

#[cfg(unix)]
pub fn fsync_dir_chain(dirs: &[PathBuf]) -> std::io::Result<()> {
    for dir in dirs {
        std::fs::File::open(dir)?.sync_all()?;
    }
    Ok(())
}

pub fn cleanup_empty_created_parents(created_parents: &[CreatedDir]) {
    for entry in created_parents {
        #[cfg(unix)]
        {
            use rustix::fs::{AtFlags, FileType, statat, unlinkat};
            let Some(expected_identity) = entry.identity else {
                continue;
            };
            let parent = match entry.path.parent() {
                Some(p) if !p.as_os_str().is_empty() => p,
                _ => Path::new("."),
            };
            let Some(name) = entry.path.file_name() else {
                continue;
            };
            match open_dir_anchor(parent) {
                Ok(parent_fd) => {
                    let Ok(st) = statat(&parent_fd, name, AtFlags::SYMLINK_NOFOLLOW) else {
                        continue;
                    };
                    if FileType::from_raw_mode(st.st_mode) != FileType::Directory
                        || stat_identity(&st) != expected_identity
                    {
                        continue;
                    }
                    // `unlinkat(..., REMOVEDIR)` removes ONLY empty directories
                    // and safely fails if another concurrent writer created entries inside.
                    let _ = unlinkat(&parent_fd, name, AtFlags::REMOVEDIR);
                }
                Err(e) if e.kind() == std::io::ErrorKind::PermissionDenied => {
                    use std::os::unix::fs::MetadataExt;
                    if let Ok(meta) = std::fs::symlink_metadata(&entry.path)
                        && meta.file_type().is_dir()
                        && (meta.dev(), meta.ino()) == expected_identity
                    {
                        let _ = std::fs::remove_dir(&entry.path);
                    }
                }
                Err(_) => continue,
            }
        }
        #[cfg(not(unix))]
        {
            if let Ok(meta) = std::fs::symlink_metadata(&entry.path)
                && meta.file_type().is_dir()
                && !meta.file_type().is_symlink()
            {
                let _ = std::fs::remove_dir(&entry.path);
            }
        }
    }
}

pub enum PublishRenameOutcome {
    Published,
    #[cfg(unix)]
    PublishedWithPermissionError(std::io::Error),
    #[cfg(unix)]
    PrePublishError(std::io::Error),
    RenameFailed(std::io::Error),
}

/// Atomically publishes the private (`0o700`) staging directory via `rename`
/// first, then restores the default process-umask directory mode (matching
/// `<src>/_versions`) via an open directory descriptor (`fchmod`) held from
/// before `rename`.
///
/// Validates both `expected_identity` (when provided) and `_versions` (via
/// `statat(..., SYMLINK_NOFOLLOW)`) strictly BEFORE `rename` so an invalid or
/// replaced staging directory can never be published, while keeping
/// `set_permissions` strictly AFTER `rename` so an unpublished `.lancedb_staging_*`
/// directory never has broadened permissions.
#[cfg(unix)]
pub fn publish_staging_dir_with_permissions<R, F>(
    src: &Path,
    expected_identity: Option<(u64, u64)>,
    rename_fn: R,
    mut set_perms: F,
) -> PublishRenameOutcome
where
    R: FnOnce() -> std::result::Result<(), GuardedRenameError>,
    F: FnMut(&std::fs::File, std::fs::Permissions) -> std::io::Result<()>,
{
    use rustix::fs::{AtFlags, CWD, FileType, Mode, OFlags, fstat, openat, statat};
    use std::os::unix::fs::PermissionsExt;

    let dir_fd = match openat(
        CWD,
        src,
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::empty(),
    ) {
        Ok(fd) => std::fs::File::from(fd),
        Err(e) => return PublishRenameOutcome::PrePublishError(std::io::Error::from(e)),
    };
    if let Some(expected) = expected_identity {
        match fstat(&dir_fd) {
            Ok(st) if stat_identity(&st) == expected => {}
            Ok(_) => {
                return PublishRenameOutcome::PrePublishError(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "Staging directory identity changed before publication",
                ));
            }
            Err(e) => return PublishRenameOutcome::PrePublishError(std::io::Error::from(e)),
        }
    }
    let src_perms = dir_fd.metadata().ok().map(|m| m.permissions());
    let ver_perms = match statat(&dir_fd, "_versions", AtFlags::SYMLINK_NOFOLLOW)
        .map_err(std::io::Error::from)
        .and_then(|st| {
            if FileType::from_raw_mode(st.st_mode) != FileType::Directory {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "Refusing to read permissions from non-directory _versions entry",
                ));
            }
            #[allow(clippy::unnecessary_cast)]
            Ok(std::fs::Permissions::from_mode(
                (st.st_mode as u32) & 0o7777,
            ))
        }) {
        Ok(p) => p,
        Err(e) => return PublishRenameOutcome::PrePublishError(e),
    };
    match rename_fn() {
        Ok(()) => {
            if src_perms.as_ref().map(|p| p.mode() & 0o7777) != Some(ver_perms.mode() & 0o7777)
                && let Err(e) = set_perms(&dir_fd, ver_perms)
            {
                return PublishRenameOutcome::PublishedWithPermissionError(e);
            }
            PublishRenameOutcome::Published
        }
        Err(GuardedRenameError::IdentityChanged(err)) => PublishRenameOutcome::PrePublishError(err),
        Err(GuardedRenameError::RenameFailed(rename_err)) => {
            PublishRenameOutcome::RenameFailed(rename_err)
        }
    }
}

#[cfg(not(unix))]
pub fn publish_staging_dir(src: &Path, dst: &Path) -> PublishRenameOutcome {
    match std::fs::rename(src, dst) {
        Ok(()) => PublishRenameOutcome::Published,
        Err(rename_err) => PublishRenameOutcome::RenameFailed(rename_err),
    }
}

/// Executes a staged local `Create` inside a cancellation-safe spawned worker
/// that owns `staging_dir: TempDir` until all Lance I/O settles.
#[allow(clippy::too_many_arguments)]
pub async fn execute_staged_local_create(
    target: StageableLocalTarget,
    table_name: String,
    data: Box<dyn Scannable>,
    create_only: bool,
    write_params: WriteParams,
    session: Arc<lance::session::Session>,
    read_consistency_interval: Option<std::time::Duration>,
    namespace_client: Option<Arc<dyn LanceNamespace>>,
) -> Result<NativeTable> {
    let local_fsync = parse_local_fsync(&write_params)?;
    let parent_chain = ensure_dir_all_tracking_ancestors(&target.parent_dir)?;

    let staging_dir = match StagingDirGuard::create_exclusive(target.staging_path.clone()) {
        Ok(dir) => dir,
        Err(e) => {
            cleanup_empty_created_parents(&parent_chain.created_dirs);
            return Err(Error::Other {
                message: format!(
                    "Failed to create staging directory '{}': {}",
                    target.staging_path.display(),
                    e
                ),
                source: Some(e.into()),
            });
        }
    };
    let staging_uri = target.staging_uri.clone();

    let gate = Arc::new(PublishGate::new());
    let (cancel_tx, cancel_rx) = watch::channel(false);
    let mut cancel_guard = CancelOnDrop {
        gate: gate.clone(),
        cancel_tx,
        disarmed: false,
    };

    let cancellable_data = CancellableScannable::new(data, cancel_rx.clone());

    // Spawn worker owning `staging_dir` so even if the outer future is dropped
    // mid-`spawn_blocking(create_dir_all)`, the worker waits for in-flight Lance
    // I/O to return before `staging_dir` is dropped and deleted.
    let worker = tokio::spawn(async move {
        #[cfg(test)]
        let notify_table_name = table_name.clone();
        let created_for_cleanup = parent_chain.created_dirs.clone();
        let result = run_staged_worker(
            staging_dir,
            staging_uri,
            target,
            parent_chain,
            table_name,
            cancellable_data,
            create_only,
            local_fsync,
            write_params,
            session,
            read_consistency_interval,
            namespace_client,
            gate,
            cancel_rx,
        )
        .await;
        if result.is_err() {
            cleanup_empty_created_parents(&created_for_cleanup);
        }
        #[cfg(test)]
        test_hooks::notify_worker_done(&notify_table_name);
        result
    });

    let res = worker.await.map_err(|e| Error::Runtime {
        message: format!("Staged create_table worker failed: {e}"),
    })?;
    cancel_guard.disarm();
    res
}

#[allow(clippy::too_many_arguments)]
async fn run_staged_worker(
    staging_dir: StagingDirGuard,
    staging_uri: String,
    target: StageableLocalTarget,
    parent_chain: CreatedParentChain,
    table_name: String,
    cancellable_data: CancellableScannable,
    create_only: bool,
    local_fsync: bool,
    write_params: WriteParams,
    session: Arc<lance::session::Session>,
    read_consistency_interval: Option<std::time::Duration>,
    namespace_client: Option<Arc<dyn LanceNamespace>>,
    gate: Arc<PublishGate>,
    cancel_rx: watch::Receiver<bool>,
) -> Result<NativeTable> {
    let mut staging_write_params = write_params.clone();
    staging_write_params.mode = WriteMode::Create;

    let staged_table = NativeTable::create(
        &staging_uri,
        &table_name,
        Vec::new(),
        Box::new(cancellable_data) as Box<dyn Scannable>,
        None,
        Some(staging_write_params),
        read_consistency_interval,
        namespace_client.clone(),
        HashSet::new(),
    )
    .await?;

    // Release any table handles before renaming the directory (required on Windows).
    drop(staged_table);

    #[cfg(test)]
    test_hooks::pause_before_rename(&table_name).await;

    if !gate.try_begin_publish() {
        return Err(cancelled_error());
    }

    let dst = target.final_dir.clone();
    let (mut staging_dir, rename_outcome) = tokio::task::spawn_blocking(move || {
        #[cfg(unix)]
        let outcome = {
            let src = staging_dir.path().to_path_buf();
            let expected_identity = Some(staging_dir.dir_identity());
            publish_staging_dir_with_permissions(
                &src,
                expected_identity,
                || staging_dir.rename_to(&dst),
                |dir_fd, perms| dir_fd.set_permissions(perms),
            )
        };
        #[cfg(not(unix))]
        let outcome = publish_staging_dir(staging_dir.path(), &dst);
        (staging_dir, outcome)
    })
    .await
    .map_err(|e| Error::Runtime {
        message: format!("Failed to join rename task: {e}"),
    })?;

    match rename_outcome {
        PublishRenameOutcome::Published => {
            // Table directory is now published at `target.final_dir`; disarm
            // `StagingDirGuard` immediately so it can NEVER delete the published
            // table on subsequent error.
            staging_dir.disarm();

            #[cfg(unix)]
            if local_fsync {
                let sync_dirs = dirs_to_fsync_chain(
                    &target.parent_dir,
                    &parent_chain.fsync_dirs,
                    parent_chain.first_existing.as_deref(),
                );
                let sync_res = tokio::task::spawn_blocking(move || fsync_dir_chain(&sync_dirs))
                    .await
                    .map_err(|e| Error::Runtime {
                        message: format!(
                            "Table '{}' was published at '{}' and is now visible, but joining \
                             parent directory fsync task failed: {}",
                            table_name, target.final_table_uri, e
                        ),
                    })?;
                if let Err(err) = sync_res {
                    return Err(Error::Runtime {
                        message: format!(
                            "Table '{}' was published at '{}' and is now visible, but parent \
                             directory durability (local_fsync) was not confirmed: {}",
                            table_name, target.final_table_uri, err
                        ),
                    });
                }
            }

            reopen_published_table(
                &target.final_table_uri,
                &table_name,
                effective_read_params(&write_params, &session),
                read_consistency_interval,
                namespace_client,
            )
            .await
            .map_err(|err| Error::Runtime {
                message: format!(
                    "Table '{}' was published at '{}' and is now visible, but reopening it \
                     failed: {}",
                    table_name, target.final_table_uri, err
                ),
            })
        }
        #[cfg(unix)]
        PublishRenameOutcome::PublishedWithPermissionError(err) => {
            // `rename` already published the table at `target.final_dir`; disarm
            // `StagingDirGuard` immediately and report the post-publish permission
            // error rather than silently returning `Ok` with `0o700`.
            staging_dir.disarm();
            Err(Error::Runtime {
                message: format!(
                    "Table '{}' was published at '{}' and is now visible, but restoring \
                     default directory permissions failed: {}",
                    table_name, target.final_table_uri, err
                ),
            })
        }
        #[cfg(unix)]
        PublishRenameOutcome::PrePublishError(err) => Err(Error::Other {
            message: format!(
                "Refused to publish staged table '{}' to '{}': {}",
                table_name,
                target.final_dir.display(),
                err
            ),
            source: Some(err.into()),
        }),
        PublishRenameOutcome::RenameFailed(rename_err) => {
            // If `<final_dir>` does not exist, this is a genuine I/O failure.
            if !target.final_dir.try_exists().unwrap_or(false) {
                return Err(Error::Other {
                    message: format!(
                        "Failed to publish staged table '{}' to '{}': {}",
                        table_name,
                        target.final_dir.display(),
                        rename_err
                    ),
                    source: Some(rename_err.into()),
                });
            }

            // Concurrent writer created `<final_dir>` while we were staging.
            // Revert `Publishing -> InProgress` unless cancellation arrived.
            if !gate.end_publish_on_conflict() {
                return Err(cancelled_error());
            }

            let read_params = effective_read_params(&write_params, &session);
            let replay_stream =
                build_staged_replay_stream(&staging_uri, read_params.clone(), cancel_rx).await?;

            let inner_handler = commit_handler_from_url_and_store(
                &target.final_table_uri,
                &write_params.store_params,
                &target.resolved_store,
            )
            .await?;
            let replay_handler: Arc<dyn CommitHandler> = Arc::new(ReplayCommitHandler {
                inner: inner_handler,
                create_only,
                final_dir: target.final_dir.clone(),
                created_parents: parent_chain.fsync_dirs.clone(),
                first_existing_parent: parent_chain.first_existing.clone(),
                local_fsync,
                unverified_v1_manifests: Arc::new(UnverifiedV1Manifests::default()),
                gate: gate.clone(),
                #[cfg(test)]
                table_name: table_name.clone(),
            });

            let mut replay_write_params = write_params;
            replay_write_params.commit_handler = Some(replay_handler);
            replay_write_params.mode = if create_only {
                WriteMode::Create
            } else {
                WriteMode::Overwrite
            };

            let replay_table = NativeTable::create(
                &target.final_table_uri,
                &table_name,
                Vec::new(),
                Box::new(replay_stream) as Box<dyn Scannable>,
                None,
                Some(replay_write_params),
                read_consistency_interval,
                namespace_client.clone(),
                HashSet::new(),
            )
            .await?;

            // Drop the replay commit handler before reopening for subsequent writes.
            drop(replay_table);

            #[cfg(unix)]
            if local_fsync && !create_only && !parent_chain.fsync_dirs.is_empty() {
                let sync_dirs = dirs_to_fsync_chain(
                    &target.parent_dir,
                    &parent_chain.fsync_dirs,
                    parent_chain.first_existing.as_deref(),
                );
                tokio::task::spawn_blocking(move || fsync_dir_chain(&sync_dirs))
                    .await
                    .map_err(|e| Error::Runtime {
                        message: format!("Joining overwrite parent fsync task failed: {e}"),
                    })?
                    .map_err(|e| Error::Runtime {
                        message: format!(
                            "Parent directory durability (local_fsync) failed after overwrite replay: {e}"
                        ),
                    })?;
            }

            let reopened = reopen_published_table(
                &target.final_table_uri,
                &table_name,
                read_params,
                read_consistency_interval,
                namespace_client,
            )
            .await?;

            // `staging_dir` drops here, removing `.lancedb_staging_*`.
            drop(staging_dir);
            Ok(reopened)
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::time::Duration;

    use arrow_array::cast::AsArray;
    use arrow_array::types::Int32Type;
    use arrow_array::{Int32Array, LargeBinaryArray};
    use arrow_schema::{DataType, Field};
    use lance::io::{StorageOptionsAccessor, StorageParams};
    use lance_arrow::BLOB_META_KEY;
    use lance_file::version::LanceFileVersion;
    use lance_namespace::models::ListTablesRequest;
    use serial_test::serial;
    use tokio::sync::Notify;

    use super::*;
    use crate::connect;
    use crate::database::{CreateTableMode, CreateTableRequest, TableNamesRequest};
    use crate::query::ExecutableQuery;
    use crate::table::WriteOptions;

    fn int_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]))
    }

    fn int_batch(vals: Vec<i32>) -> RecordBatch {
        RecordBatch::try_new(int_schema(), vec![Arc::new(Int32Array::from(vals))]).unwrap()
    }

    fn list_dir_names(dir: &Path) -> Vec<String> {
        let mut names: Vec<String> = std::fs::read_dir(dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        names.sort();
        names
    }

    fn count_staging_dirs(dir: &Path) -> usize {
        list_dir_names(dir)
            .into_iter()
            .filter(|n| n.starts_with(".lancedb_staging_"))
            .count()
    }

    struct FailingAfterFirstBatch {
        first: Option<RecordBatch>,
        schema: SchemaRef,
    }

    impl FailingAfterFirstBatch {
        fn new(batch: RecordBatch) -> Self {
            let schema = batch.schema();
            Self {
                first: Some(batch),
                schema,
            }
        }
    }

    impl Scannable for FailingAfterFirstBatch {
        fn schema(&self) -> SchemaRef {
            self.schema.clone()
        }

        fn scan_as_stream(&mut self) -> SendableRecordBatchStream {
            let first = self.first.take().unwrap();
            let schema = self.schema.clone();
            let stream = futures::stream::iter(vec![
                Ok(first),
                Err(Error::Runtime {
                    message: "injected second-batch failure".to_string(),
                }),
            ]);
            Box::pin(SimpleRecordBatchStream::new(stream, schema))
        }
    }

    struct PendingScannable {
        schema: SchemaRef,
    }

    impl Scannable for PendingScannable {
        fn schema(&self) -> SchemaRef {
            self.schema.clone()
        }

        fn scan_as_stream(&mut self) -> SendableRecordBatchStream {
            let schema = self.schema.clone();
            Box::pin(SimpleRecordBatchStream::new(
                futures::stream::pending(),
                schema,
            ))
        }
    }

    async fn read_ids(table: &crate::Table) -> Vec<i32> {
        let batches: Vec<RecordBatch> = table
            .query()
            .execute()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        batches
            .iter()
            .flat_map(|b| b["id"].as_primitive::<Int32Type>().values().to_vec())
            .collect()
    }

    #[tokio::test]
    #[serial]
    async fn test_staged_create_and_overwrite_midstream_failure_leaves_zero_ghost_tables() {
        // 1. LocalFS `Create` and `Overwrite` (new table)
        let dir = tempfile::tempdir().unwrap();
        let db = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();

        for (name, mode) in [
            ("failed_create", CreateTableMode::Create),
            ("failed_overwrite_new", CreateTableMode::Overwrite),
        ] {
            let err = db
                .database()
                .create_table(CreateTableRequest {
                    name: name.to_string(),
                    namespace_path: vec![],
                    data: Box::new(FailingAfterFirstBatch::new(int_batch(vec![1, 2, 3]))),
                    mode,
                    write_options: Default::default(),
                    location: None,
                    namespace_client: None,
                })
                .await
                .unwrap_err();
            assert!(err.to_string().contains("injected second-batch failure"));
        }

        #[allow(deprecated)]
        let names = db
            .database()
            .table_names(TableNamesRequest::default())
            .await
            .unwrap();
        assert!(
            names.is_empty(),
            "expected no visible tables, got {names:?}"
        );
        let listed = db
            .database()
            .list_tables(ListTablesRequest::default())
            .await
            .unwrap();
        assert!(listed.tables.is_empty());
        assert!(matches!(
            db.open_table("failed_create").execute().await,
            Err(Error::TableNotFound { .. })
        ));
        assert_eq!(list_dir_names(dir.path()), Vec::<String>::new());

        // 2. InMemory `memory://` also leaves zero ghost tables on stream error
        let mem_uri = format!("memory:///failed-create-{}", uuid::Uuid::new_v4());
        let mem_db = connect(&mem_uri).execute().await.unwrap();
        let err = mem_db
            .database()
            .create_table(CreateTableRequest {
                name: "mem_fail".to_string(),
                namespace_path: vec![],
                data: Box::new(FailingAfterFirstBatch::new(int_batch(vec![1, 2]))),
                mode: CreateTableMode::Create,
                write_options: Default::default(),
                location: None,
                namespace_client: None,
            })
            .await
            .unwrap_err();
        assert!(err.to_string().contains("injected second-batch failure"));
        #[allow(deprecated)]
        let mem_names = mem_db
            .database()
            .table_names(TableNamesRequest::default())
            .await
            .unwrap();
        assert!(mem_names.is_empty());
    }

    #[tokio::test]
    #[serial]
    async fn test_failed_overwrite_on_existing_table_preserves_v1_intact() {
        let dir = tempfile::tempdir().unwrap();
        let db = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();

        let created = db
            .create_table("existing", int_batch(vec![10, 20, 30]))
            .execute()
            .await
            .unwrap();
        assert_eq!(read_ids(&created).await, vec![10, 20, 30]);

        let err = db
            .database()
            .create_table(CreateTableRequest {
                name: "existing".to_string(),
                namespace_path: vec![],
                data: Box::new(FailingAfterFirstBatch::new(int_batch(vec![99]))),
                mode: CreateTableMode::Overwrite,
                write_options: Default::default(),
                location: None,
                namespace_client: None,
            })
            .await
            .unwrap_err();
        assert!(err.to_string().contains("injected second-batch failure"));

        let reopened = db.open_table("existing").execute().await.unwrap();
        assert_eq!(read_ids(&reopened).await, vec![10, 20, 30]);
        assert_eq!(count_staging_dirs(dir.path()), 0);
    }

    #[tokio::test]
    #[serial]
    async fn test_concurrent_uncommitted_dir_collision_replays_succeeds_and_supports_v2_add() {
        let dir = tempfile::tempdir().unwrap();
        let db = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();

        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let _hook = test_hooks::arm_before_rename(
            "race_tbl",
            test_hooks::StagePauseHook {
                entered: entered.clone(),
                release: release.clone(),
            },
        );

        let db_clone = db.clone();
        let named_task = tokio::spawn(async move {
            db_clone
                .create_table("race_tbl", int_batch(vec![1, 2, 3]))
                .execute()
                .await
        });

        // Wait until named create finished staging and paused right before `rename`.
        tokio::time::timeout(Duration::from_secs(10), entered.notified())
            .await
            .expect("timed out waiting for before_rename");

        // Simulate an explicit-location writer creating `race_tbl.lance/data/` then failing
        // without ever committing a manifest (making `rename` fail with ENOTEMPTY).
        let orphan_data_dir = dir.path().join("race_tbl.lance").join("data");
        std::fs::create_dir_all(&orphan_data_dir).unwrap();
        std::fs::write(orphan_data_dir.join("uncommitted.lance"), b"partial").unwrap();

        // Release named create -> rename sees ENOTEMPTY, replays into `race_tbl.lance`,
        // commits v1 cleanly, and reopens with normal handler!
        release.notify_waiters();
        let table = named_task.await.unwrap().unwrap();
        assert_eq!(table.version().await.unwrap(), 1);
        assert_eq!(read_ids(&table).await, vec![1, 2, 3]);
        assert_eq!(count_staging_dirs(dir.path()), 0);

        // R5 #1 verification: returned handle must NOT retain `ReplayCommitHandler(create_only)`,
        // so an immediate `add()` must commit v2 cleanly!
        table.add(int_batch(vec![4, 5])).execute().await.unwrap();
        assert_eq!(table.version().await.unwrap(), 2);
        assert_eq!(read_ids(&table).await, vec![1, 2, 3, 4, 5]);
    }

    #[tokio::test]
    #[serial]
    async fn test_replay_never_overwrites_v1_winner_for_create_or_exist_ok() {
        let dir = tempfile::tempdir().unwrap();
        let db = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();

        let rename_entered = Arc::new(Notify::new());
        let rename_release = Arc::new(Notify::new());
        let commit_entered = Arc::new(Notify::new());
        let commit_release = Arc::new(Notify::new());
        let _h1 = test_hooks::arm_before_rename(
            "winner_tbl",
            test_hooks::StagePauseHook {
                entered: rename_entered.clone(),
                release: rename_release.clone(),
            },
        );
        let _h2 = test_hooks::arm_before_replay_commit(
            "winner_tbl",
            test_hooks::StagePauseHook {
                entered: commit_entered.clone(),
                release: commit_release.clone(),
            },
        );

        let db_clone = db.clone();
        let replay_task = tokio::spawn(async move {
            db_clone
                .create_table("winner_tbl", int_batch(vec![100, 200]))
                .execute()
                .await
        });

        tokio::time::timeout(Duration::from_secs(10), rename_entered.notified())
            .await
            .unwrap();

        // Create uncommitted `winner_tbl.lance/data/` so `rename` triggers replay and
        // replay passes `validate_write` with no manifest yet!
        std::fs::create_dir_all(dir.path().join("winner_tbl.lance").join("data")).unwrap();
        rename_release.notify_waiters();

        // Wait until replay passed `validate_write` and paused right before commit.
        tokio::time::timeout(Duration::from_secs(10), commit_entered.notified())
            .await
            .unwrap();

        // Now another writer commits v1 directly onto `winner_tbl.lance`!
        let winner_uri = dir.path().join("winner_tbl.lance");
        let winner_batch = int_batch(vec![7, 8, 9]);
        let winner_schema = winner_batch.schema();
        NativeTable::create(
            winner_uri.to_str().unwrap(),
            "winner_tbl",
            vec![],
            arrow_array::RecordBatchIterator::new(vec![Ok(winner_batch)], winner_schema),
            None,
            None,
            None,
            None,
            HashSet::new(),
        )
        .await
        .unwrap();

        // Release replay -> `ReplayCommitHandler` MUST reject instead of committing v2!
        commit_release.notify_waiters();
        let err = replay_task.await.unwrap().unwrap_err();
        assert!(
            matches!(err, Error::TableAlreadyExists { .. }),
            "expected TableAlreadyExists, got {err:?}"
        );

        let opened = db.open_table("winner_tbl").execute().await.unwrap();
        assert_eq!(opened.version().await.unwrap(), 1);
        assert_eq!(read_ids(&opened).await, vec![7, 8, 9]);
        assert_eq!(count_staging_dirs(dir.path()), 0);

        // Verify `ExistOk` on the same race opens the winner and validates schema!
        let mismatch_schema = Arc::new(Schema::new(vec![Field::new(
            "other",
            DataType::Int32,
            false,
        )]));
        let mismatch_batch =
            RecordBatch::try_new(mismatch_schema, vec![Arc::new(Int32Array::from(vec![1]))])
                .unwrap();
        let exist_ok_err = db
            .create_table("winner_tbl", mismatch_batch)
            .mode(CreateTableMode::exist_ok(|req| req))
            .execute()
            .await
            .unwrap_err();
        assert!(
            matches!(exist_ok_err, Error::Schema { .. }),
            "expected schema mismatch on ExistOk, got {exist_ok_err:?}"
        );
    }

    #[tokio::test]
    #[serial]
    async fn test_concurrent_named_and_explicit_location_mixed_v2_manifest_paths() {
        let dir = tempfile::tempdir().unwrap();
        let db = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let explicit_loc = dir.path().join("mixed_tbl.lance");

        let wp_v2 = WriteParams {
            enable_v2_manifest_paths: true,
            ..Default::default()
        };
        let wp_v1 = WriteParams {
            enable_v2_manifest_paths: false,
            ..Default::default()
        };

        let left = db.database().create_table(CreateTableRequest {
            name: "mixed_tbl".to_string(),
            namespace_path: vec![],
            data: Box::new(int_batch(vec![1, 2])),
            mode: CreateTableMode::Create,
            write_options: WriteOptions {
                lance_write_params: Some(wp_v2),
            },
            location: None,
            namespace_client: None,
        });
        let right = db.database().create_table(CreateTableRequest {
            name: "mixed_tbl".to_string(),
            namespace_path: vec![],
            data: Box::new(int_batch(vec![3, 4])),
            mode: CreateTableMode::Create,
            write_options: WriteOptions {
                lance_write_params: Some(wp_v1),
            },
            location: Some(explicit_loc.to_str().unwrap().to_string()),
            namespace_client: None,
        });

        let (r1, r2) = tokio::join!(left, right);
        let results = [r1, r2];
        assert_eq!(
            results.iter().filter(|r| r.is_ok()).count(),
            1,
            "expected exactly 1 winner, got {results:?}"
        );
        assert_eq!(
            results
                .iter()
                .filter(|r| matches!(r, Err(Error::TableAlreadyExists { .. })))
                .count(),
            1,
            "expected exactly 1 TableAlreadyExists, got {results:?}"
        );

        // Must have exactly 1 manifest in `_versions/` (zero mixed-naming corruption!)
        let versions_dir = explicit_loc.join("_versions");
        let manifests: Vec<String> = list_dir_names(&versions_dir)
            .into_iter()
            .filter(|n| n.ends_with(".manifest"))
            .collect();
        assert_eq!(
            manifests.len(),
            1,
            "expected single v1 manifest, found {manifests:?}"
        );
        let reopened = db.open_table("mixed_tbl").execute().await.unwrap();
        let ids = read_ids(&reopened).await;
        assert!(
            ids == vec![1, 2] || ids == vec![3, 4],
            "unexpected ids {ids:?}"
        );
        assert_eq!(count_staging_dirs(dir.path()), 0);
    }

    #[tokio::test]
    #[serial]
    async fn test_cancellation_before_subscribe_before_rename_and_before_replay_commit() {
        let dir = tempfile::tempdir().unwrap();
        let db = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();

        // (a) Cancel immediately on a permanently pending stream (even before first subscribe)
        {
            let done = Arc::new(Notify::new());
            let _done_guard = test_hooks::arm_worker_done("cancel_pending", done.clone());
            let fut = db.database().create_table(CreateTableRequest {
                name: "cancel_pending".to_string(),
                namespace_path: vec![],
                data: Box::new(PendingScannable {
                    schema: int_schema(),
                }),
                mode: CreateTableMode::Create,
                write_options: Default::default(),
                location: None,
                namespace_client: None,
            });
            let _ = tokio::time::timeout(Duration::from_millis(25), fut).await;
            tokio::time::timeout(Duration::from_secs(5), done.notified())
                .await
                .expect("pending worker did not settle after cancel");
            assert_eq!(count_staging_dirs(dir.path()), 0);
            assert!(!dir.path().join("cancel_pending.lance").exists());
        }

        // (b) Cancel right before `rename`
        {
            let entered = Arc::new(Notify::new());
            let release = Arc::new(Notify::new());
            let done = Arc::new(Notify::new());
            let _h = test_hooks::arm_before_rename(
                "cancel_rename",
                test_hooks::StagePauseHook {
                    entered: entered.clone(),
                    release: release.clone(),
                },
            );
            let _done_guard = test_hooks::arm_worker_done("cancel_rename", done.clone());

            let db_clone = db.clone();
            let handle = tokio::spawn(async move {
                db_clone
                    .create_table("cancel_rename", int_batch(vec![1, 2]))
                    .execute()
                    .await
            });
            tokio::time::timeout(Duration::from_secs(5), entered.notified())
                .await
                .unwrap();
            handle.abort();
            let _ = handle.await;
            release.notify_waiters();
            tokio::time::timeout(Duration::from_secs(5), done.notified())
                .await
                .unwrap();
            assert_eq!(count_staging_dirs(dir.path()), 0);
            assert!(!dir.path().join("cancel_rename.lance").exists());
        }

        // (c) Cancel right before replay `commit`
        {
            let rename_entered = Arc::new(Notify::new());
            let rename_release = Arc::new(Notify::new());
            let commit_entered = Arc::new(Notify::new());
            let commit_release = Arc::new(Notify::new());
            let done = Arc::new(Notify::new());
            let _h1 = test_hooks::arm_before_rename(
                "cancel_replay",
                test_hooks::StagePauseHook {
                    entered: rename_entered.clone(),
                    release: rename_release.clone(),
                },
            );
            let _h2 = test_hooks::arm_before_replay_commit(
                "cancel_replay",
                test_hooks::StagePauseHook {
                    entered: commit_entered.clone(),
                    release: commit_release.clone(),
                },
            );
            let _done_guard = test_hooks::arm_worker_done("cancel_replay", done.clone());

            let db_clone = db.clone();
            let handle = tokio::spawn(async move {
                db_clone
                    .create_table("cancel_replay", int_batch(vec![1, 2]))
                    .execute()
                    .await
            });
            tokio::time::timeout(Duration::from_secs(5), rename_entered.notified())
                .await
                .unwrap();
            std::fs::create_dir_all(dir.path().join("cancel_replay.lance").join("data")).unwrap();
            rename_release.notify_waiters();
            tokio::time::timeout(Duration::from_secs(5), commit_entered.notified())
                .await
                .unwrap();

            handle.abort();
            let _ = handle.await;
            commit_release.notify_waiters();
            tokio::time::timeout(Duration::from_secs(5), done.notified())
                .await
                .unwrap();
            assert_eq!(count_staging_dirs(dir.path()), 0);
            assert!(matches!(
                db.open_table("cancel_replay").execute().await,
                Err(Error::TableNotFound { .. })
            ));
        }

        // (d) R5 #2: Cancel during `Publishing` followed by `CommitConflict` on `Overwrite`
        // replay must NOT retry and overwrite a competing append!
        {
            let rename_entered = Arc::new(Notify::new());
            let rename_release = Arc::new(Notify::new());
            let pub_entered = Arc::new(Notify::new());
            let pub_release = Arc::new(Notify::new());
            let done = Arc::new(Notify::new());
            let _h1 = test_hooks::arm_before_rename(
                "cancel_conflict",
                test_hooks::StagePauseHook {
                    entered: rename_entered.clone(),
                    release: rename_release.clone(),
                },
            );
            let _h2 = test_hooks::arm_during_replay_publishing(
                "cancel_conflict",
                test_hooks::StagePauseHook {
                    entered: pub_entered.clone(),
                    release: pub_release.clone(),
                },
            );
            let _done_guard = test_hooks::arm_worker_done("cancel_conflict", done.clone());

            let db_clone = db.clone();
            let handle = tokio::spawn(async move {
                db_clone
                    .create_table("cancel_conflict", int_batch(vec![999]))
                    .mode(CreateTableMode::Overwrite)
                    .execute()
                    .await
            });
            tokio::time::timeout(Duration::from_secs(5), rename_entered.notified())
                .await
                .unwrap();

            // Another writer commits v1 before rename runs so Overwrite enters replay targeting v2.
            let target_uri = dir.path().join("cancel_conflict.lance");
            let v1_batch = int_batch(vec![1]);
            let v1_schema = v1_batch.schema();
            let v1 = NativeTable::create(
                target_uri.to_str().unwrap(),
                "cancel_conflict",
                vec![],
                arrow_array::RecordBatchIterator::new(vec![Ok(v1_batch)], v1_schema),
                None,
                None,
                None,
                None,
                HashSet::new(),
            )
            .await
            .unwrap();
            drop(v1);
            rename_release.notify_waiters();

            // Wait until Overwrite replay entered `Publishing` (trying to commit v2).
            tokio::time::timeout(Duration::from_secs(5), pub_entered.notified())
                .await
                .unwrap();

            // Caller drops/cancels while worker is in `Publishing`!
            handle.abort();
            let _ = handle.await;

            // Competing append commits v2 while replay is paused, guaranteeing `CommitConflict`.
            let tbl = db.open_table("cancel_conflict").execute().await.unwrap();
            tbl.add(int_batch(vec![2])).execute().await.unwrap();
            assert_eq!(tbl.version().await.unwrap(), 2);

            // Release replay -> gets `CommitConflict`, sees persistent `cancelled == true`,
            // aborts instead of retrying as v3!
            pub_release.notify_waiters();
            tokio::time::timeout(Duration::from_secs(5), done.notified())
                .await
                .unwrap();

            let final_tbl = db.open_table("cancel_conflict").execute().await.unwrap();
            assert_eq!(
                final_tbl.version().await.unwrap(),
                2,
                "cancelled Overwrite replay must not retry after CommitConflict"
            );
            assert_eq!(read_ids(&final_tbl).await, vec![1, 2]);
            assert_eq!(count_staging_dirs(dir.path()), 0);
        }
    }

    #[tokio::test]
    #[serial]
    async fn test_concurrent_replay_preserves_legacy_blob_v1_and_blob_v2_payloads() {
        let dir = tempfile::tempdir().unwrap();
        let db = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();

        let blob_field = Field::new("payload", DataType::LargeBinary, true).with_metadata(
            HashMap::from([(BLOB_META_KEY.to_string(), "true".to_string())]),
        );
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            blob_field,
        ]));
        let b0 = vec![0xABu8; 4096];
        let b1 = vec![0xCDu8; 8192];
        let make_blob_batch = || {
            RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(Int32Array::from(vec![1, 2])),
                    Arc::new(LargeBinaryArray::from(vec![
                        Some(b0.as_slice()),
                        Some(b1.as_slice()),
                    ])),
                ],
            )
            .unwrap()
        };

        for (table_name, version) in [
            ("blob_v1_replay", LanceFileVersion::V2_1),
            ("blob_v2_replay", LanceFileVersion::V2_2),
        ] {
            let entered = Arc::new(Notify::new());
            let release = Arc::new(Notify::new());
            let _h = test_hooks::arm_before_rename(
                table_name,
                test_hooks::StagePauseHook {
                    entered: entered.clone(),
                    release: release.clone(),
                },
            );

            let wp = WriteParams {
                data_storage_version: Some(version),
                ..Default::default()
            };
            let db_clone = db.clone();
            let batch = make_blob_batch();
            let name_owned = table_name.to_string();
            let task = tokio::spawn(async move {
                db_clone
                    .create_table(&name_owned, batch)
                    .mode(CreateTableMode::Overwrite)
                    .write_options(WriteOptions {
                        lance_write_params: Some(wp),
                    })
                    .execute()
                    .await
            });

            tokio::time::timeout(Duration::from_secs(10), entered.notified())
                .await
                .unwrap();

            // Force `rename` collision via an uncommitted `<table_name>.lance/data/` dir.
            std::fs::create_dir_all(dir.path().join(format!("{table_name}.lance")).join("data"))
                .unwrap();
            release.notify_waiters();

            let table = task.await.unwrap().unwrap();
            assert_eq!(count_staging_dirs(dir.path()), 0);

            // Read back exact blob payload bytes from final table via Lance `take_blobs_by_indices`
            // AFTER staging dir has been completely deleted!
            let ds = table.as_native().unwrap().dataset.get().await.unwrap();
            let blobs = ds.take_blobs_by_indices(&[0, 1], "payload").await.unwrap();
            let read0 = blobs[0].as_ref().unwrap().read().await.unwrap();
            let read1 = blobs[1].as_ref().unwrap().read().await.unwrap();
            assert_eq!(
                read0.as_ref(),
                b0.as_slice(),
                "{table_name}: blob 0 mismatch"
            );
            assert_eq!(
                read1.as_ref(),
                b1.as_slice(),
                "{table_name}: blob 1 mismatch"
            );
        }
    }

    #[tokio::test]
    #[serial]
    async fn test_local_fsync_parsing_parity_and_staged_create() {
        let make_wp = |pairs: &[(&str, &str)]| {
            let map: HashMap<String, String> = pairs
                .iter()
                .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
                .collect();
            WriteParams {
                store_params: Some(StorageParams {
                    storage_options_accessor: Some(Arc::new(
                        StorageOptionsAccessor::with_static_options(map),
                    )),
                    ..Default::default()
                }),
                ..Default::default()
            }
        };

        assert!(!parse_local_fsync(&WriteParams::default()).unwrap());
        assert!(parse_local_fsync(&make_wp(&[("LOCAL_FSYNC", " TRUE ")])).unwrap());
        assert!(!parse_local_fsync(&make_wp(&[("local_fsync", " false ")])).unwrap());
        // Exact lowercase key takes precedence over differently-cased key (matches lance-io).
        assert!(
            !parse_local_fsync(&make_wp(&[
                ("LOCAL_FSYNC", "true"),
                ("local_fsync", "false"),
            ]))
            .unwrap()
        );
        assert!(matches!(
            parse_local_fsync(&make_wp(&[("local_fsync", "yes")])),
            Err(Error::InvalidInput { .. })
        ));

        // End-to-end staged create with request-level `LOCAL_FSYNC = " TRUE "`.
        let dir = tempfile::tempdir().unwrap();
        let db = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let table = db
            .create_table("durable_tbl", int_batch(vec![42, 43]))
            .write_options(WriteOptions {
                lance_write_params: Some(make_wp(&[("LOCAL_FSYNC", " TRUE ")])),
            })
            .execute()
            .await
            .unwrap();
        assert_eq!(read_ids(&table).await, vec![42, 43]);
        assert_eq!(count_staging_dirs(dir.path()), 0);
    }

    #[tokio::test]
    #[serial]
    async fn test_replay_mixed_v1_v2_during_publishing_leaves_single_manifest_and_readable_winner()
    {
        let dir = tempfile::tempdir().unwrap();
        let db = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();

        let rename_entered = Arc::new(Notify::new());
        let rename_release = Arc::new(Notify::new());
        let pub_entered = Arc::new(Notify::new());
        let pub_release = Arc::new(Notify::new());
        let _h1 = test_hooks::arm_before_rename(
            "mixed_pub_race",
            test_hooks::StagePauseHook {
                entered: rename_entered.clone(),
                release: rename_release.clone(),
            },
        );
        let _h2 = test_hooks::arm_during_replay_publishing(
            "mixed_pub_race",
            test_hooks::StagePauseHook {
                entered: pub_entered.clone(),
                release: pub_release.clone(),
            },
        );

        // Writer A uses V2 manifest naming and enters replay on an uncommitted dir.
        let wp_v2 = WriteParams {
            enable_v2_manifest_paths: true,
            ..Default::default()
        };
        let db_clone = db.clone();
        let replay_task = tokio::spawn(async move {
            db_clone
                .create_table("mixed_pub_race", int_batch(vec![100, 200]))
                .write_options(WriteOptions {
                    lance_write_params: Some(wp_v2),
                })
                .execute()
                .await
        });

        tokio::time::timeout(Duration::from_secs(10), rename_entered.notified())
            .await
            .unwrap();
        std::fs::create_dir_all(dir.path().join("mixed_pub_race.lance").join("data")).unwrap();
        rename_release.notify_waiters();

        // Pause Writer A AFTER `pre_commit_check` listed empty `_versions/`.
        tokio::time::timeout(Duration::from_secs(10), pub_entered.notified())
            .await
            .unwrap();

        // While Writer A is paused in `Publishing`, Writer B commits v1 using V1 naming!
        let target_uri = dir.path().join("mixed_pub_race.lance");
        let wp_v1 = WriteParams {
            enable_v2_manifest_paths: false,
            ..Default::default()
        };
        let winner_batch = int_batch(vec![7, 8, 9]);
        let winner_schema = winner_batch.schema();
        NativeTable::create(
            target_uri.to_str().unwrap(),
            "mixed_pub_race",
            vec![],
            arrow_array::RecordBatchIterator::new(vec![Ok(winner_batch)], winner_schema),
            None,
            Some(wp_v1),
            None,
            None,
            HashSet::new(),
        )
        .await
        .unwrap();

        // Release Writer A -> atomic `_versions` rename MUST fail with TableAlreadyExists
        // instead of writing a conflicting V2 manifest next to V1 `1.manifest`!
        pub_release.notify_waiters();
        let err = replay_task.await.unwrap().unwrap_err();
        assert!(
            matches!(err, Error::TableAlreadyExists { .. }),
            "expected TableAlreadyExists, got {err:?}"
        );

        // Verify `_versions/` has EXACTLY ONE `.manifest` file (no mixed V1+V2 corruption)
        // and the winner's table opens cleanly with exact rows `[7, 8, 9]`.
        let manifest_files: Vec<_> = std::fs::read_dir(target_uri.join("_versions"))
            .unwrap()
            .filter_map(|e| e.ok())
            .filter(|e| e.file_name().to_string_lossy().ends_with(".manifest"))
            .collect();
        assert_eq!(
            manifest_files.len(),
            1,
            "expected exactly 1 manifest in _versions, found {:?}",
            manifest_files
        );
        let winner = db.open_table("mixed_pub_race").execute().await.unwrap();
        assert_eq!(read_ids(&winner).await, vec![7, 8, 9]);
        assert_eq!(count_staging_dirs(dir.path()), 0);
    }

    #[tokio::test]
    #[serial]
    async fn test_staged_create_handles_percent_encoded_file_uri_bare_relative_and_missing_parent()
    {
        let dir = tempfile::tempdir().unwrap();
        let db = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();

        // (a) Percent-encoded `file://` URI with `#` in parent directory name (`run#a`).
        let hash_parent = dir.path().join("run#a");
        std::fs::create_dir_all(&hash_parent).unwrap();
        let hash_target = hash_parent.join("t.lance");
        let encoded_uri = url::Url::from_file_path(&hash_target).unwrap().to_string();
        assert!(
            encoded_uri.contains("run%23a"),
            "expected percent-encoded '#', got {encoded_uri}"
        );

        let tbl = db
            .create_table("hash_ok", int_batch(vec![11, 22]))
            .location(&encoded_uri)
            .execute()
            .await
            .unwrap();
        assert_eq!(read_ids(&tbl).await, vec![11, 22]);
        assert!(hash_target.exists());
        // Must NOT have written to a truncated `/.../run` directory!
        assert!(!dir.path().join("run").exists());
        assert_eq!(count_staging_dirs(&hash_parent), 0);

        // Mid-stream failure on percent-encoded `file://` URI leaves zero ghost table.
        let hash_fail_target = hash_parent.join("fail_t.lance");
        let encoded_fail_uri = url::Url::from_file_path(&hash_fail_target)
            .unwrap()
            .to_string();
        let err = db
            .database()
            .create_table(CreateTableRequest {
                name: "hash_fail".to_string(),
                namespace_path: vec![],
                data: Box::new(FailingAfterFirstBatch {
                    schema: int_schema(),
                    first: Some(int_batch(vec![1, 2])),
                }),
                mode: CreateTableMode::Create,
                write_options: Default::default(),
                location: Some(encoded_fail_uri),
                namespace_client: None,
            })
            .await
            .unwrap_err();
        assert!(err.to_string().contains("injected second-batch failure"));
        assert!(!hash_fail_target.exists());
        assert_eq!(count_staging_dirs(&hash_parent), 0);

        // (b) Explicit location whose parent directory does not yet exist.
        let missing_parent = dir.path().join("new_parent").join("nested");
        let missing_target = missing_parent.join("created.lance");
        let tbl2 = db
            .create_table("missing_parent_ok", int_batch(vec![33, 44]))
            .location(missing_target.to_str().unwrap())
            .execute()
            .await
            .unwrap();
        assert_eq!(read_ids(&tbl2).await, vec![33, 44]);
        assert!(missing_target.exists());
        assert_eq!(count_staging_dirs(&missing_parent), 0);

        // Mid-stream failure with missing parent leaves zero ghost table and prunes empty parents.
        let fail_missing_root = dir.path().join("fail_parent_root");
        let fail_missing_target = fail_missing_root.join("sub").join("ghost.lance");
        let err = db
            .database()
            .create_table(CreateTableRequest {
                name: "missing_parent_fail".to_string(),
                namespace_path: vec![],
                data: Box::new(FailingAfterFirstBatch {
                    schema: int_schema(),
                    first: Some(int_batch(vec![1])),
                }),
                mode: CreateTableMode::Create,
                write_options: Default::default(),
                location: Some(fail_missing_target.to_str().unwrap().to_string()),
                namespace_client: None,
            })
            .await
            .unwrap_err();
        assert!(err.to_string().contains("injected second-batch failure"));
        assert!(!fail_missing_target.exists());
        assert!(!fail_missing_root.exists());

        // (c) Bare relative explicit location `"bare_rel_tbl.lance"` (`.parent()` == `""`).
        let rel_dir = tempfile::tempdir().unwrap();
        let prev_cwd = std::env::current_dir().unwrap();
        std::env::set_current_dir(rel_dir.path()).unwrap();
        let rel_res = db
            .database()
            .create_table(CreateTableRequest {
                name: "bare_rel_fail".to_string(),
                namespace_path: vec![],
                data: Box::new(FailingAfterFirstBatch {
                    schema: int_schema(),
                    first: Some(int_batch(vec![1])),
                }),
                mode: CreateTableMode::Create,
                write_options: Default::default(),
                location: Some("bare_rel_tbl.lance".to_string()),
                namespace_client: None,
            })
            .await;
        std::env::set_current_dir(&prev_cwd).unwrap();
        assert!(rel_res.is_err());
        assert!(!rel_dir.path().join("bare_rel_tbl.lance").exists());
        assert_eq!(count_staging_dirs(rel_dir.path()), 0);
    }

    #[tokio::test]
    async fn test_blob_v2_replay_chunk_slicing_bounds_payload_bytes() {
        let dir = tempfile::tempdir().unwrap();
        let db = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();

        let blob_field = Field::new("payload", DataType::LargeBinary, true).with_metadata(
            HashMap::from([(BLOB_META_KEY.to_string(), "true".to_string())]),
        );
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            blob_field,
        ]));
        let num_rows = 16usize;
        let payload = vec![0x5Au8; 32 * 1024];
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from_iter_values(0..num_rows as i32)),
                Arc::new(LargeBinaryArray::from(vec![
                    Some(payload.as_slice());
                    num_rows
                ])),
            ],
        )
        .unwrap();

        let wp = WriteParams {
            data_storage_version: Some(LanceFileVersion::V2_2),
            ..Default::default()
        };
        let table = db
            .create_table("blob_v2_chunk_probe", batch)
            .write_options(WriteOptions {
                lance_write_params: Some(wp),
            })
            .execute()
            .await
            .unwrap();

        let ds = table.as_native().unwrap().dataset.get().await.unwrap();
        let lance_schema = ds.schema();
        assert!(
            lance_schema.fields_pre_order().any(|f| f.is_blob_v2()),
            "expected real V2_2 Blob V2 field in dataset schema"
        );
        let mut scanner = ds.scan();
        scanner.with_row_address();
        let batches: Vec<RecordBatch> = scanner
            .try_into_stream()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        let desc_batch = arrow::compute::concat_batches(&batches[0].schema(), &batches).unwrap();
        assert_eq!(desc_batch.num_rows(), num_rows);

        // Under a 64 KiB cap, 16 rows of 32 KiB blobs must split into 8 chunks of 2 rows each.
        let mut offset = 0;
        let mut chunks = Vec::new();
        while offset < num_rows {
            let take = next_blob_v2_replay_chunk_rows(
                &desc_batch,
                &lance_schema.fields,
                offset,
                64 * 1024,
            );
            chunks.push(take);
            offset += take;
        }
        assert_eq!(chunks, vec![2, 2, 2, 2, 2, 2, 2, 2]);

        // Even when a single row (32 KiB) exceeds a 16 KiB cap, chunker must advance by 1 row.
        assert_eq!(
            next_blob_v2_replay_chunk_rows(&desc_batch, &lance_schema.fields, 0, 16 * 1024),
            1
        );
    }

    #[tokio::test]
    #[serial]
    async fn test_staged_create_with_namespace_client_does_not_call_describe_table() {
        use std::sync::atomic::AtomicUsize;

        #[derive(Debug, Default)]
        struct FailingDescribeNamespace {
            describe_calls: AtomicUsize,
        }

        #[async_trait]
        impl LanceNamespace for FailingDescribeNamespace {
            fn namespace_id(&self) -> String {
                "failing-describe".to_string()
            }

            async fn describe_table(
                &self,
                _request: lance_namespace::models::DescribeTableRequest,
            ) -> lance_core::Result<lance_namespace::models::DescribeTableResponse> {
                self.describe_calls.fetch_add(1, Ordering::SeqCst);
                Err(lance_core::Error::io(
                    "describe_table must not be called during staged create reopen",
                ))
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let db = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let ns = Arc::new(FailingDescribeNamespace::default());

        // (a) Fast-path atomic rename with `namespace_client` attached.
        let tbl = db
            .database()
            .create_table(CreateTableRequest {
                name: "ns_rename_tbl".to_string(),
                namespace_path: vec![],
                data: Box::new(int_batch(vec![1, 2, 3])),
                mode: CreateTableMode::Create,
                write_options: Default::default(),
                location: None,
                namespace_client: Some(ns.clone()),
            })
            .await
            .unwrap();
        assert_eq!(ns.describe_calls.load(Ordering::SeqCst), 0);
        let opened = db.open_table("ns_rename_tbl").execute().await.unwrap();
        assert_eq!(read_ids(&opened).await, vec![1, 2, 3]);
        drop(tbl);

        // (b) Collision replay path with `namespace_client` attached.
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let _h = test_hooks::arm_before_rename(
            "ns_replay_tbl",
            test_hooks::StagePauseHook {
                entered: entered.clone(),
                release: release.clone(),
            },
        );
        let db_clone = db.clone();
        let ns_clone = ns.clone();
        let task = tokio::spawn(async move {
            db_clone
                .database()
                .create_table(CreateTableRequest {
                    name: "ns_replay_tbl".to_string(),
                    namespace_path: vec![],
                    data: Box::new(int_batch(vec![4, 5])),
                    mode: CreateTableMode::Create,
                    write_options: Default::default(),
                    location: None,
                    namespace_client: Some(ns_clone),
                })
                .await
        });
        tokio::time::timeout(Duration::from_secs(10), entered.notified())
            .await
            .unwrap();
        std::fs::create_dir_all(dir.path().join("ns_replay_tbl.lance").join("data")).unwrap();
        release.notify_waiters();
        let _ = task.await.unwrap().unwrap();
        assert_eq!(ns.describe_calls.load(Ordering::SeqCst), 0);
        let opened2 = db.open_table("ns_replay_tbl").execute().await.unwrap();
        assert_eq!(read_ids(&opened2).await, vec![4, 5]);
    }

    #[tokio::test]
    #[serial]
    async fn test_reverse_order_v1_writer_paused_while_v2_replay_wins_leaves_single_manifest() {
        // Reverse publish order of `test_concurrent_v1_and_v2_manifest_publish_cannot_mix_naming_schemes`:
        // 1. Writer A (V2 naming, staged) pauses right before `rename`.
        // 2. Writer B (V1 naming, direct `NativeTable::create`) writes fragments into
        //    `<final_dir>/data/` and pauses right before publishing version 1.
        // 3. Writer A resumes, hits rename collision on Writer B's uncommitted `<final_dir>`,
        //    enters replay, and atomically publishes V2 `_versions/`.
        // 4. Writer B resumes and MUST fail with `TableAlreadyExists` without writing
        //    `1.manifest` alongside the V2 manifest.
        let dir = tempfile::tempdir().unwrap();
        let db = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let target_dir = dir.path().join("rev_mixed_race.lance");

        let rename_entered = Arc::new(Notify::new());
        let rename_release = Arc::new(Notify::new());
        let _h_rename = test_hooks::arm_before_rename(
            "rev_mixed_race",
            test_hooks::StagePauseHook {
                entered: rename_entered.clone(),
                release: rename_release.clone(),
            },
        );

        let v1_entered = Arc::new(Notify::new());
        let v1_release = Arc::new(Notify::new());
        let _h_v1 = test_hooks::arm_before_atomic_v1_commit(
            &target_dir,
            test_hooks::StagePauseHook {
                entered: v1_entered.clone(),
                release: v1_release.clone(),
            },
        );

        let db_a = db.clone();
        let writer_a = tokio::spawn(async move {
            let wp_v2 = WriteParams {
                enable_v2_manifest_paths: true,
                ..Default::default()
            };
            db_a.create_table("rev_mixed_race", int_batch(vec![10, 20, 30]))
                .write_options(WriteOptions {
                    lance_write_params: Some(wp_v2),
                })
                .execute()
                .await
        });

        tokio::time::timeout(Duration::from_secs(10), rename_entered.notified())
            .await
            .unwrap();

        let target_uri_str = target_dir.to_str().unwrap().to_string();
        let writer_b = tokio::spawn(async move {
            let wp_v1 = WriteParams {
                enable_v2_manifest_paths: false,
                ..Default::default()
            };
            let batch = int_batch(vec![1, 2, 3]);
            let schema = batch.schema();
            NativeTable::create(
                &target_uri_str,
                "rev_mixed_race",
                vec![],
                arrow_array::RecordBatchIterator::new(vec![Ok(batch)], schema),
                None,
                Some(wp_v1),
                None,
                None,
                HashSet::new(),
            )
            .await
        });

        // Writer B has passed `validate_write`, written fragments into `<final_dir>/data`,
        // and paused right before version 1 publication.
        tokio::time::timeout(Duration::from_secs(10), v1_entered.notified())
            .await
            .unwrap();
        assert!(target_dir.exists());

        // Release Writer A (V2) -> hits collision, replays, and wins `_versions/`.
        rename_release.notify_waiters();
        let winner_table = writer_a.await.unwrap().unwrap();
        assert_eq!(read_ids(&winner_table).await, vec![10, 20, 30]);

        // Release Writer B (V1) -> MUST fail with TableAlreadyExists without writing `1.manifest`.
        v1_release.notify_waiters();
        let err = writer_b.await.unwrap().unwrap_err();
        assert!(
            matches!(err, Error::TableAlreadyExists { .. }),
            "expected TableAlreadyExists from V1 loser, got {err:?}"
        );

        let manifest_files: Vec<_> = std::fs::read_dir(target_dir.join("_versions"))
            .unwrap()
            .filter_map(|e| e.ok())
            .filter(|e| e.file_name().to_string_lossy().ends_with(".manifest"))
            .collect();
        assert_eq!(
            manifest_files.len(),
            1,
            "expected exactly 1 manifest in _versions (no mixed V1+V2), found {:?}",
            manifest_files
        );
        assert!(
            !target_dir.join("_versions").join("1.manifest").exists(),
            "V1 1.manifest must not exist beside V2 manifest"
        );

        // Winner table opens cleanly and supports subsequent v2 writes.
        let reopened = db.open_table("rev_mixed_race").execute().await.unwrap();
        assert_eq!(read_ids(&reopened).await, vec![10, 20, 30]);
        reopened.add(int_batch(vec![40])).execute().await.unwrap();
        assert_eq!(read_ids(&reopened).await, vec![10, 20, 30, 40]);
        assert_eq!(count_staging_dirs(dir.path()), 0);
    }

    #[tokio::test]
    async fn test_local_fsync_missing_nested_parents_syncs_full_ancestor_chain() {
        let dir = tempfile::tempdir().unwrap();
        let existing = dir.path().join("existing");
        std::fs::create_dir_all(&existing).unwrap();
        let new_dir = existing.join("new");
        let nested_dir = new_dir.join("nested");

        let chain = ensure_dir_all_tracking_ancestors(&nested_dir).unwrap();
        let created_paths = chain.created_paths();
        assert_eq!(created_paths, vec![nested_dir.clone(), new_dir.clone()]);
        assert_eq!(chain.first_existing.as_deref(), Some(existing.as_path()));

        let sync_dirs =
            dirs_to_fsync_chain(&nested_dir, &created_paths, chain.first_existing.as_deref());
        assert_eq!(
            sync_dirs,
            vec![nested_dir.clone(), new_dir.clone(), existing.clone()],
            "must fsync every newly created directory up to and including first_existing"
        );

        let target_dir = nested_dir.join("t.lance");
        let replay_sync_dirs =
            dirs_to_fsync_chain(&target_dir, &created_paths, chain.first_existing.as_deref());
        assert_eq!(
            replay_sync_dirs,
            vec![target_dir, nested_dir, new_dir, existing]
        );

        // End-to-end staged create with `LOCAL_FSYNC = " TRUE "` onto uncreated nested parents.
        let db = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let e2e_target = dir
            .path()
            .join("existing")
            .join("fresh_a")
            .join("fresh_b")
            .join("durable.lance");
        let wp = WriteParams {
            store_params: Some(StorageParams {
                storage_options_accessor: Some(Arc::new(
                    StorageOptionsAccessor::with_static_options(HashMap::from([(
                        "LOCAL_FSYNC".to_string(),
                        " TRUE ".to_string(),
                    )])),
                )),
                ..Default::default()
            }),
            ..Default::default()
        };
        let tbl = db
            .create_table("durable_nested", int_batch(vec![101, 202]))
            .location(e2e_target.to_str().unwrap())
            .write_options(WriteOptions {
                lance_write_params: Some(wp),
            })
            .execute()
            .await
            .unwrap();
        assert_eq!(read_ids(&tbl).await, vec![101, 202]);
        assert!(e2e_target.exists());
        assert_eq!(count_staging_dirs(e2e_target.parent().unwrap()), 0);
    }

    #[tokio::test]
    #[serial]
    async fn test_nested_list_and_large_list_blob_v2_replay_chunking_and_end_to_end_replay() {
        use arrow_array::builder::{LargeBinaryBuilder, LargeListBuilder, ListBuilder};

        let dir = tempfile::tempdir().unwrap();
        let db = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();

        let list_item = Arc::new(
            Field::new("item", DataType::LargeBinary, true).with_metadata(HashMap::from([(
                BLOB_META_KEY.to_string(),
                "true".to_string(),
            )])),
        );
        let large_list_item = Arc::new(
            Field::new("item", DataType::LargeBinary, true).with_metadata(HashMap::from([(
                BLOB_META_KEY.to_string(),
                "true".to_string(),
            )])),
        );
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("list_blobs", DataType::List(list_item.clone()), true),
            Field::new(
                "large_list_blobs",
                DataType::LargeList(large_list_item.clone()),
                true,
            ),
        ]));

        // 8 rows: each row has 2 x 16 KiB blobs in `list_blobs` (32 KiB)
        // and 2 x 16 KiB blobs in `large_list_blobs` (32 KiB) => 64 KiB/row.
        let num_rows = 8usize;
        let mut list_builder =
            ListBuilder::new(LargeBinaryBuilder::new()).with_field(list_item.clone());
        let mut large_list_builder =
            LargeListBuilder::new(LargeBinaryBuilder::new()).with_field(large_list_item.clone());
        for row in 0..num_rows {
            let b1 = vec![(row as u8).wrapping_mul(3).wrapping_add(1); 16 * 1024];
            let b2 = vec![(row as u8).wrapping_mul(3).wrapping_add(2); 16 * 1024];
            list_builder.values().append_value(&b1);
            list_builder.values().append_value(&b2);
            list_builder.append(true);

            let lb1 = vec![(row as u8).wrapping_mul(5).wrapping_add(3); 16 * 1024];
            let lb2 = vec![(row as u8).wrapping_mul(5).wrapping_add(4); 16 * 1024];
            large_list_builder.values().append_value(&lb1);
            large_list_builder.values().append_value(&lb2);
            large_list_builder.append(true);
        }

        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from_iter_values(0..num_rows as i32)),
                Arc::new(list_builder.finish()),
                Arc::new(large_list_builder.finish()),
            ],
        )
        .unwrap();

        let wp = WriteParams {
            data_storage_version: Some(LanceFileVersion::V2_2),
            ..Default::default()
        };

        // 1. Force collision replay so staged `List<BlobV2>` + `LargeList<BlobV2>` goes
        // through `build_staged_replay_stream` + `next_blob_v2_replay_chunk_rows`, and
        // `staging_dir` is deleted afterward.
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let _hook = test_hooks::arm_before_rename(
            "nested_list_blob_v2",
            test_hooks::StagePauseHook {
                entered: entered.clone(),
                release: release.clone(),
            },
        );
        let db_clone = db.clone();
        let batch_clone = batch.clone();
        let wp_clone = wp.clone();
        let task = tokio::spawn(async move {
            db_clone
                .create_table("nested_list_blob_v2", batch_clone)
                .write_options(WriteOptions {
                    lance_write_params: Some(wp_clone),
                })
                .execute()
                .await
        });

        tokio::time::timeout(Duration::from_secs(10), entered.notified())
            .await
            .unwrap();
        std::fs::create_dir_all(dir.path().join("nested_list_blob_v2.lance").join("data")).unwrap();
        release.notify_waiters();

        let replayed = task.await.unwrap().unwrap();
        assert_eq!(count_staging_dirs(dir.path()), 0);

        // 2. Verify `next_blob_v2_replay_chunk_rows` accurately bounds nested list payloads.
        let ds = replayed.as_native().unwrap().dataset.get().await.unwrap();
        let lance_schema = ds.schema();
        assert!(
            lance_schema
                .fields
                .iter()
                .filter(|f| field_contains_blob_v2(f))
                .count()
                == 2,
            "expected both List<BlobV2> and LargeList<BlobV2> to be detected"
        );
        let mut scanner = ds.scan();
        scanner.with_row_address();
        let desc_batches: Vec<RecordBatch> = scanner
            .try_into_stream()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        let desc_batch =
            arrow::compute::concat_batches(&desc_batches[0].schema(), &desc_batches).unwrap();
        assert_eq!(desc_batch.num_rows(), num_rows);

        // 64 KiB/row under 128 KiB budget => 4 chunks of 2 rows each.
        let mut offset = 0;
        let mut chunks_128k = Vec::new();
        while offset < num_rows {
            let take = next_blob_v2_replay_chunk_rows(
                &desc_batch,
                &lance_schema.fields,
                offset,
                128 * 1024,
            );
            chunks_128k.push(take);
            offset += take;
        }
        assert_eq!(chunks_128k, vec![2, 2, 2, 2]);

        // Under 64 KiB budget => 8 chunks of 1 row each.
        let mut offset = 0;
        let mut chunks_64k = Vec::new();
        while offset < num_rows {
            let take = next_blob_v2_replay_chunk_rows(
                &desc_batch,
                &lance_schema.fields,
                offset,
                64 * 1024,
            );
            chunks_64k.push(take);
            offset += take;
        }
        assert_eq!(chunks_64k, vec![1; 8]);

        // 3. Reopen and materialize the replayed `List<BlobV2>` and `LargeList<BlobV2>`
        // payloads AFTER `staging_dir` has been deleted, proving independent ownership.
        let reopened = db
            .open_table("nested_list_blob_v2")
            .execute()
            .await
            .unwrap();
        let reopened_ds = reopened.as_native().unwrap().dataset.get().await.unwrap();
        let mut read_scanner = reopened_ds.scan();
        read_scanner.with_row_address();
        let raw_batches: Vec<RecordBatch> = read_scanner
            .try_into_stream()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        let raw_merged =
            arrow::compute::concat_batches(&raw_batches[0].schema(), &raw_batches).unwrap();
        let verify_rewrite = BlobV2BatchRewritePlan::try_new(
            reopened_ds.schema(),
            raw_merged.schema().as_ref(),
            false,
            false,
        )
        .unwrap();
        let materialized = verify_rewrite
            .transform_batch(&reopened_ds, raw_merged)
            .await
            .unwrap();
        assert_eq!(materialized.num_rows(), num_rows);
        let list_col = materialized
            .column_by_name("list_blobs")
            .unwrap()
            .as_list::<i32>();
        let large_list_col = materialized
            .column_by_name("large_list_blobs")
            .unwrap()
            .as_list::<i64>();
        for row in 0..num_rows {
            let l_vals = list_col.value(row);
            let l_bin = l_vals
                .as_struct()
                .column_by_name("data")
                .unwrap()
                .as_binary::<i64>();
            assert_eq!(l_bin.len(), 2);
            assert_eq!(
                l_bin.value(0),
                vec![(row as u8).wrapping_mul(3).wrapping_add(1); 16 * 1024].as_slice()
            );
            assert_eq!(
                l_bin.value(1),
                vec![(row as u8).wrapping_mul(3).wrapping_add(2); 16 * 1024].as_slice()
            );

            let ll_vals = large_list_col.value(row);
            let ll_bin = ll_vals
                .as_struct()
                .column_by_name("data")
                .unwrap()
                .as_binary::<i64>();
            assert_eq!(ll_bin.len(), 2);
            assert_eq!(
                ll_bin.value(0),
                vec![(row as u8).wrapping_mul(5).wrapping_add(3); 16 * 1024].as_slice()
            );
            assert_eq!(
                ll_bin.value(1),
                vec![(row as u8).wrapping_mul(5).wrapping_add(4); 16 * 1024].as_slice()
            );
        }
    }

    #[tokio::test]
    #[serial]
    async fn test_concurrent_v1_overwrite_and_v2_create_never_mix_manifest_naming() {
        // V1 Overwrite onto an uncommitted directory pauses right before publishing
        // logical version 1. While paused, V2 Create wins `_versions/` with a V2
        // manifest. When V1 Overwrite resumes, it receives `CommitConflict` and
        // rebases onto V2 version 2 rather than writing `1.manifest` beside V2!
        let dir = tempfile::tempdir().unwrap();
        let db = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let target_dir = dir.path().join("overwrite_vs_create.lance");

        let rename_entered = Arc::new(Notify::new());
        let rename_release = Arc::new(Notify::new());
        let _h_rename = test_hooks::arm_before_rename(
            "overwrite_vs_create",
            test_hooks::StagePauseHook {
                entered: rename_entered.clone(),
                release: rename_release.clone(),
            },
        );

        let v1_entered = Arc::new(Notify::new());
        let v1_release = Arc::new(Notify::new());
        let _h_v1 = test_hooks::arm_before_atomic_v1_commit(
            &target_dir,
            test_hooks::StagePauseHook {
                entered: v1_entered.clone(),
                release: v1_release.clone(),
            },
        );

        // Writer A: V2 Create pauses right before rename.
        let db_a = db.clone();
        let writer_a = tokio::spawn(async move {
            let wp_v2 = WriteParams {
                enable_v2_manifest_paths: true,
                ..Default::default()
            };
            db_a.create_table("overwrite_vs_create", int_batch(vec![10, 20]))
                .write_options(WriteOptions {
                    lance_write_params: Some(wp_v2),
                })
                .execute()
                .await
        });
        tokio::time::timeout(Duration::from_secs(10), rename_entered.notified())
            .await
            .unwrap();

        // Writer B: direct V1 Overwrite writes fragments and pauses right before v1 commit.
        let target_uri_str = target_dir.to_str().unwrap().to_string();
        let writer_b = tokio::spawn(async move {
            let wp_v1 = WriteParams {
                mode: WriteMode::Overwrite,
                enable_v2_manifest_paths: false,
                ..Default::default()
            };
            let batch = int_batch(vec![99, 100]);
            let schema = batch.schema();
            NativeTable::create(
                &target_uri_str,
                "overwrite_vs_create",
                vec![],
                arrow_array::RecordBatchIterator::new(vec![Ok(batch)], schema),
                None,
                Some(wp_v1),
                None,
                None,
                HashSet::new(),
            )
            .await
        });
        tokio::time::timeout(Duration::from_secs(10), v1_entered.notified())
            .await
            .unwrap();

        // Release Writer A (V2 Create) -> wins v1 in `_versions/`.
        rename_release.notify_waiters();
        let _tbl_a = writer_a.await.unwrap().unwrap();

        // Release Writer B (V1 Overwrite, which Lance converted into initial create
        // because no manifest existed at `validate_write`) -> MUST NOT write `1.manifest`
        // alongside the V2 manifest; Lance maps the v1 conflict to `TableAlreadyExists`.
        v1_release.notify_waiters();
        let err = writer_b.await.unwrap().unwrap_err();
        assert!(
            matches!(err, Error::TableAlreadyExists { .. }),
            "expected TableAlreadyExists from losing V1 Overwrite initial-create, got {err:?}"
        );

        let manifest_files: Vec<_> = std::fs::read_dir(target_dir.join("_versions"))
            .unwrap()
            .filter_map(|e| e.ok())
            .filter(|e| e.file_name().to_string_lossy().ends_with(".manifest"))
            .collect();
        assert_eq!(
            manifest_files.len(),
            1,
            "expected exactly 1 manifest in _versions (no mixed V1+V2), found {:?}",
            manifest_files
        );
        assert!(
            !target_dir.join("_versions").join("1.manifest").exists(),
            "V1 1.manifest must not coexist with V2 manifests"
        );
        let opened = db
            .open_table("overwrite_vs_create")
            .execute()
            .await
            .unwrap();
        assert_eq!(read_ids(&opened).await, vec![10, 20]);

        // Subsequent Overwrite onto the committed V2 table commits v2 cleanly.
        let overwritten = db
            .create_table("overwrite_vs_create", int_batch(vec![99, 100]))
            .mode(CreateTableMode::Overwrite)
            .execute()
            .await
            .unwrap();
        assert_eq!(read_ids(&overwritten).await, vec![99, 100]);
        assert!(!target_dir.join("_versions").join("1.manifest").exists());
    }

    #[cfg(unix)]
    #[tokio::test]
    #[serial]
    async fn test_local_fsync_post_versions_rename_error_is_not_swallowed() {
        let dir = tempfile::tempdir().unwrap();
        let db = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let target_dir = dir.path().join("fsync_eio.lance");
        // Pre-create empty directory so `create_table` takes the direct `NativeTable::create`
        // path with `AtomicInitialVersionCommitHandler` (`local_fsync = true`).
        std::fs::create_dir_all(&target_dir).unwrap();
        let _h = test_hooks::arm_post_versions_rename_fsync_error(&target_dir);

        let wp = WriteParams {
            store_params: Some(StorageParams {
                storage_options_accessor: Some(Arc::new(
                    StorageOptionsAccessor::with_static_options(HashMap::from([(
                        "local_fsync".to_string(),
                        "true".to_string(),
                    )])),
                )),
                ..Default::default()
            }),
            ..Default::default()
        };
        let err = db
            .create_table("fsync_eio", int_batch(vec![1, 2]))
            .write_options(WriteOptions {
                lance_write_params: Some(wp),
            })
            .execute()
            .await
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("injected post-_versions-rename fsync EIO"),
            "expected post-rename fsync error to propagate, got {err:?}"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    #[serial]
    async fn test_connection_local_fsync_controls_direct_create() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().to_str().unwrap();

        let default_db = connect(path).execute().await.unwrap();
        let default_target = dir.path().join("connection_fsync_default.lance");
        std::fs::create_dir_all(&default_target).unwrap();
        let _default_hook = test_hooks::arm_post_versions_rename_fsync_error(&default_target);
        let default_table = default_db
            .create_table("connection_fsync_default", int_batch(vec![1, 2]))
            .execute()
            .await
            .expect("the fsync-only hook must not fire without local_fsync");
        assert_eq!(read_ids(&default_table).await, vec![1, 2]);

        let durable_db = connect(path)
            .storage_option("local_fsync", "true")
            .execute()
            .await
            .unwrap();
        let durable_target = dir.path().join("connection_fsync_enabled.lance");
        std::fs::create_dir_all(&durable_target).unwrap();
        let _durable_hook = test_hooks::arm_post_versions_rename_fsync_error(&durable_target);
        let err = durable_db
            .create_table("connection_fsync_enabled", int_batch(vec![3, 4]))
            .execute()
            .await
            .expect_err("connection-level local_fsync must enable the durable create path");
        assert!(
            err.to_string()
                .contains("injected post-_versions-rename fsync EIO"),
            "expected the connection-level fsync error to propagate, got {err:?}"
        );

        let override_target = dir.path().join("connection_fsync_override.lance");
        std::fs::create_dir_all(&override_target).unwrap();
        let _override_hook = test_hooks::arm_post_versions_rename_fsync_error(&override_target);
        let override_table = durable_db
            .create_table("connection_fsync_override", int_batch(vec![5, 6]))
            .storage_option("local_fsync", "false")
            .execute()
            .await
            .expect("table-level local_fsync=false must override the connection option");
        assert_eq!(read_ids(&override_table).await, vec![5, 6]);
    }

    #[tokio::test]
    async fn test_direct_create_on_preexisting_empty_dir_supports_create_branch_v1() {
        let dir = tempfile::tempdir().unwrap();
        let db = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        // Pre-create empty `my_table.lance` so `create_table` uses `NativeTable::create`
        // directly (attaching `AtomicInitialVersionCommitHandler`).
        std::fs::create_dir_all(dir.path().join("my_table.lance")).unwrap();

        let table = db
            .create_table("my_table", int_batch(vec![1, 2, 3]))
            .execute()
            .await
            .unwrap();
        let ds = table.as_native().unwrap().dataset.get().await.unwrap();
        let mut ds_clone = (*ds).clone();
        let branch = ds_clone.create_branch("exp", 1, None).await.unwrap();
        assert_eq!(branch.count_rows(None).await.unwrap(), 3);
    }

    #[tokio::test]
    async fn test_interrupted_tmp_file_in_versions_does_not_block_create() {
        let dir = tempfile::tempdir().unwrap();
        let db = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let versions_dir = dir.path().join("orphan_tmp.lance").join("_versions");
        std::fs::create_dir_all(&versions_dir).unwrap();
        std::fs::write(versions_dir.join(".tmp-interrupted-manifest"), b"partial").unwrap();

        let table = db
            .create_table("orphan_tmp", int_batch(vec![7, 8, 9]))
            .execute()
            .await
            .unwrap();
        assert_eq!(read_ids(&table).await, vec![7, 8, 9]);
        assert!(!versions_dir.join(".lancedb_v1.lock").exists());
        let reopened = db.open_table("orphan_tmp").execute().await.unwrap();
        assert_eq!(read_ids(&reopened).await, vec![7, 8, 9]);

        // Also verify a stale `.lancedb_v1.lock` left behind by a killed process
        // (with zero committed manifests) does not block subsequent creation.
        let stale_versions_dir = dir.path().join("stale_lock.lance").join("_versions");
        std::fs::create_dir_all(&stale_versions_dir).unwrap();
        std::fs::write(stale_versions_dir.join(".lancedb_v1.lock"), b"").unwrap();
        let recovered = db
            .create_table("stale_lock", int_batch(vec![11, 12]))
            .execute()
            .await
            .unwrap();
        assert_eq!(read_ids(&recovered).await, vec![11, 12]);
        assert!(!stale_versions_dir.join(".lancedb_v1.lock").exists());
        let reopened_stale = db.open_table("stale_lock").execute().await.unwrap();
        assert_eq!(read_ids(&reopened_stale).await, vec![11, 12]);
    }

    #[tokio::test]
    async fn test_explicit_tilde_location_publishes_and_reopens_under_home_dir() {
        let Some(home_dir) = std::env::home_dir() else {
            return;
        };
        let home_tmp = tempfile::Builder::new()
            .prefix(".lancedb_tilde_test_")
            .tempdir_in(&home_dir)
            .unwrap();
        let tmp_name = home_tmp.path().file_name().unwrap().to_str().unwrap();
        let tilde_loc = format!("~/{tmp_name}/nested/t.lance");

        let db_dir = tempfile::tempdir().unwrap();
        let db = connect(db_dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let tbl = db
            .create_table("tilde_tbl", int_batch(vec![42, 43]))
            .location(&tilde_loc)
            .execute()
            .await
            .unwrap();
        assert_eq!(read_ids(&tbl).await, vec![42, 43]);
        assert!(home_tmp.path().join("nested").join("t.lance").exists());
        assert!(
            !std::env::current_dir().unwrap().join("~").exists(),
            "tilde path must expand to home_dir, not literal cwd/~"
        );
    }

    #[tokio::test]
    async fn test_recovery_publish_never_overwrites_default_lance_manifest_or_mixes_schemes() {
        // (a) Verify `publish_manifest_create_only` atomically rejects AlreadyExists
        // and never replaces an already-committed `1.manifest` (unlike Unix `rename`).
        let dir = tempfile::tempdir().unwrap();
        let same_scheme_table = dir.path().join("same_scheme.lance");
        let versions_dir = same_scheme_table.join("_versions");
        std::fs::create_dir_all(&versions_dir).unwrap();
        let winner_path = versions_dir.join("1.manifest");
        std::fs::write(&winner_path, b"winner-v1-bytes").unwrap();
        let staged_dir = dir.path().join("loser_stage");
        let staged_guard =
            StagingDirGuard::create_exclusive_with_mode(staged_dir.clone(), false).unwrap();
        std::fs::write(staged_guard.path().join("1.manifest"), b"loser-v1-bytes").unwrap();

        let verified = VerifiedVersionsDir::open(&same_scheme_table).unwrap();
        let err = verified
            .publish_manifest_create_only(&staged_guard, "1.manifest")
            .unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::AlreadyExists);
        assert_eq!(std::fs::read(&winner_path).unwrap(), b"winner-v1-bytes");

        // (b) Verify concurrent default Lance `ConditionalPutCommitHandler` writer
        // (V1 naming) vs LanceDB V2 create on a directory containing an orphan
        // `_versions/1.manifest#1` temp file: only ONE manifest survives, table
        // remains readable, and query-string local file URIs also attach the
        // atomic initial-version handler.
        let target_dir = dir.path().join("cross_default_lance.lance");
        let cross_versions = target_dir.join("_versions");
        std::fs::create_dir_all(&cross_versions).unwrap();
        std::fs::write(cross_versions.join("1.manifest#1"), b"in-flight").unwrap();

        let db = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let target_uri = target_dir.to_str().unwrap().to_string();

        // Pause LanceDB V2 create right before v1 commit while default Lance V1 writer commits.
        let v2_entered = Arc::new(Notify::new());
        let v2_release = Arc::new(Notify::new());
        let _h = test_hooks::arm_before_atomic_v1_commit(
            &target_dir,
            test_hooks::StagePauseHook {
                entered: v2_entered.clone(),
                release: v2_release.clone(),
            },
        );

        let db_v2 = db.clone();
        let v2_task = tokio::spawn(async move {
            let wp_v2 = WriteParams {
                enable_v2_manifest_paths: true,
                ..Default::default()
            };
            db_v2
                .create_table("cross_default_lance", int_batch(vec![100, 200]))
                .write_options(WriteOptions {
                    lance_write_params: Some(wp_v2),
                })
                .execute()
                .await
        });
        tokio::time::timeout(Duration::from_secs(10), v2_entered.notified())
            .await
            .unwrap();

        // Default Lance writer using `ConditionalPutCommitHandler` directly (V1 naming).
        let default_batch = int_batch(vec![1, 2, 3]);
        let default_schema = default_batch.schema();
        let default_reader =
            arrow_array::RecordBatchIterator::new(vec![Ok(default_batch)], default_schema);
        let default_wp = WriteParams {
            enable_v2_manifest_paths: false,
            ..Default::default()
        };
        lance::Dataset::write(default_reader, &target_uri, Some(default_wp))
            .await
            .unwrap();

        v2_release.notify_waiters();
        let v2_err = v2_task.await.unwrap().unwrap_err();
        assert!(
            matches!(v2_err, Error::TableAlreadyExists { .. }),
            "expected TableAlreadyExists after default Lance writer won v1, got {v2_err:?}"
        );

        let committed: Vec<_> = std::fs::read_dir(&cross_versions)
            .unwrap()
            .filter_map(|e| e.ok())
            .filter(|e| {
                e.file_name()
                    .to_str()
                    .is_some_and(is_committed_manifest_filename)
            })
            .collect();
        assert_eq!(
            committed.len(),
            1,
            "expected exactly 1 committed manifest (no mixed V1+V2), found {:?}",
            committed
        );
        let opened = db
            .open_table("cross_default_lance")
            .execute()
            .await
            .unwrap();
        assert_eq!(read_ids(&opened).await, vec![1, 2, 3]);

        // (c) Verify query-string local `file://` URI attaches `AtomicInitialVersionCommitHandler`.
        let q_target = dir.path().join("with_query.lance");
        let q_uri = format!("{}?ignored=1", url::Url::from_file_path(&q_target).unwrap());
        let mut q_params = WriteParams::default();
        maybe_attach_atomic_initial_version_commit_handler(&q_uri, &mut q_params)
            .await
            .unwrap();
        assert!(
            q_params.commit_handler.is_some(),
            "query-string local file:// URI must attach AtomicInitialVersionCommitHandler"
        );
    }

    #[tokio::test]
    #[serial]
    async fn test_recovery_publish_concurrent_append_v2_does_not_delete_v1() {
        // Reproduces R5 #2: `_versions/` has an interrupted `.tmp` file so create
        // takes the recovery `hard_link` path. Immediately after `hard_link`
        // publishes version 1 (before post-link verification runs), another reader
        // opens version 1 and appends version 2. Resuming create MUST succeed and
        // MUST preserve both version 1 and version 2 intact!
        let dir = tempfile::tempdir().unwrap();
        let target_dir = dir.path().join("recovery_append_v2.lance");
        let versions_dir = target_dir.join("_versions");
        std::fs::create_dir_all(&versions_dir).unwrap();
        std::fs::write(versions_dir.join(".tmp-interrupted-manifest"), b"partial").unwrap();

        let db = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();

        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let _h = test_hooks::arm_after_recovery_hard_link(
            &target_dir,
            test_hooks::StagePauseHook {
                entered: entered.clone(),
                release: release.clone(),
            },
        );

        let db_clone = db.clone();
        let create_task = tokio::spawn(async move {
            db_clone
                .create_table("recovery_append_v2", int_batch(vec![1, 2, 3]))
                .execute()
                .await
        });

        tokio::time::timeout(Duration::from_secs(10), entered.notified())
            .await
            .unwrap();

        // Version 1 is now published via `hard_link`; open it and append version 2!
        let opened_v1 = db.open_table("recovery_append_v2").execute().await.unwrap();
        opened_v1.add(int_batch(vec![4])).execute().await.unwrap();

        // Resume create -> must NOT treat version 2 as a conflict or delete version 1!
        release.notify_waiters();
        let _created = create_task.await.unwrap().unwrap();

        let final_tbl = db.open_table("recovery_append_v2").execute().await.unwrap();
        assert_eq!(read_ids(&final_tbl).await, vec![1, 2, 3, 4]);
        let ds = final_tbl.as_native().unwrap().dataset.get().await.unwrap();
        let v1 = ds.checkout_version(1).await.unwrap();
        assert_eq!(v1.count_rows(None).await.unwrap(), 3);
    }

    #[test]
    fn test_explicit_location_disabled_file_provider_creates_no_directories() {
        // Reproduces Gatekeeper #3a: when the session's store registry disables all
        // file providers, `create_table().location(...)` must fail at provider
        // resolution before touching the local filesystem (even if polled once and
        // immediately cancelled).
        use lance_io::storage::StorageRegistry;

        let temp = tempfile::tempdir().unwrap();
        let forbidden_parent = temp.path().join("forbidden").join("nested");
        let target = forbidden_parent.join("t.lance");
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let registry = Arc::new(
                StorageRegistry::default()
                    .without_providers(["file", "file-object-store", "file+uring", "file+direct"])
                    .unwrap(),
            );
            let session = Arc::new(lance::session::Session::new(16, 16, registry));
            let db = connect("memory:///gate_no_file")
                .session(session)
                .execute()
                .await
                .unwrap();
            let mut future = Box::pin(
                db.create_table("t", int_batch(vec![1]))
                    .location(target.to_str().unwrap())
                    .execute(),
            );
            let _outcome = futures::poll!(future.as_mut());
            drop(future);
        });
        drop(runtime);
        assert!(
            !forbidden_parent.exists(),
            "a registry with every file provider disabled created {}",
            forbidden_parent.display()
        );
    }

    #[tokio::test]
    async fn test_explicit_location_respects_custom_file_provider() {
        // Reproduces Gatekeeper #3b: a custom `file` provider backed by an in-memory
        // store (`has_direct_local_paths() == false`) must keep ownership of its
        // mapping without local filesystem staging or rename.
        use lance_io::storage::{StorageParams, StorageProvider, StorageRegistry};
        use object_store::memory::InMemory;
        use url::Url;

        #[derive(Debug)]
        struct PersistentMemoryFileProvider(Arc<InMemory>);

        #[async_trait]
        impl StorageProvider for PersistentMemoryFileProvider {
            async fn new_backend(
                &self,
                url: Url,
                _params: &StorageParams,
            ) -> lance_core::Result<lance_io::storage::BackendConfig> {
                let backend =
                    lance_io::storage::backend::object_store::from_object_store(self.0.clone());
                let mut config = lance_io::storage::BackendConfig::new(backend, url.scheme());
                config.is_remote = false;
                config.list_is_lexically_ordered = true;
                config.io_parallelism = 16;
                Ok(config)
            }
        }

        let temp = tempfile::tempdir().unwrap();
        let target = temp.path().join("provided.lance");
        let registry = Arc::new(StorageRegistry::default());
        registry.insert(
            "file",
            Arc::new(PersistentMemoryFileProvider(Arc::new(InMemory::new()))),
        );
        let session = Arc::new(lance::session::Session::new(16, 16, registry));
        let db = connect("memory:///gate_custom_file")
            .session(session)
            .execute()
            .await
            .unwrap();
        let table = db
            .create_table("provided", int_batch(vec![1]))
            .location(target.to_str().unwrap())
            .execute()
            .await
            .unwrap();
        assert_eq!(table.count_rows(None).await.unwrap(), 1);
        assert!(
            !target.exists(),
            "custom file provider must own its filesystem mapping"
        );
    }

    #[tokio::test]
    async fn test_remapping_local_file_provider_bypasses_staging_for_explicit_and_named() {
        // Reproduces Gate 2 catch: a custom `file` provider that still reports
        // `has_direct_local_paths() == true` (wrapping `LocalStoreProvider`) but
        // remaps `/alias/...` to `/backing/...` via `extract_path` must bypass
        // local filesystem staging so Lance writes and reopens directly under
        // `/backing/...` without creating or renaming anything under `/alias/...`.
        use lance_io::storage::{StorageParams, StorageProvider, StorageRegistry};
        use url::Url;

        #[derive(Debug)]
        struct RemappingLocalFileProvider {
            inner: Arc<dyn StorageProvider>,
            alias_root: PathBuf,
            backing_root: PathBuf,
        }

        impl RemappingLocalFileProvider {
            fn remap_url(&self, url: &Url) -> Url {
                if let Ok(path) = url.to_file_path()
                    && let Ok(rel) = path.strip_prefix(&self.alias_root)
                {
                    return Url::from_file_path(self.backing_root.join(rel)).unwrap();
                }
                url.clone()
            }
        }

        #[async_trait]
        impl StorageProvider for RemappingLocalFileProvider {
            async fn new_backend(
                &self,
                url: Url,
                params: &StorageParams,
            ) -> lance_core::Result<lance_io::storage::BackendConfig> {
                let remapped = self.remap_url(&url);
                self.inner.new_backend(remapped, params).await
            }

            fn extract_path(&self, url: &Url) -> lance_core::Result<ObjectPath> {
                let remapped = self.remap_url(url);
                self.inner.extract_path(&remapped)
            }
        }

        let temp = tempfile::tempdir().unwrap();
        let alias_root = temp.path().join("alias");
        let backing_root = temp.path().join("backing");
        std::fs::create_dir_all(&backing_root).unwrap();

        let registry = Arc::new(StorageRegistry::default());
        let default_file_provider = registry.get_provider("file").unwrap();
        registry.insert(
            "file",
            Arc::new(RemappingLocalFileProvider {
                inner: default_file_provider,
                alias_root: alias_root.clone(),
                backing_root: backing_root.clone(),
            }),
        );
        let session = Arc::new(lance::session::Session::new(16, 16, registry));

        // Arm before-rename hooks that would block forever if either remapped
        // create entered local staging — completing proves staging was bypassed!
        let explicit_entered = Arc::new(Notify::new());
        let explicit_release = Arc::new(Notify::new());
        let _h_explicit = test_hooks::arm_before_rename(
            "remapped_explicit_tbl",
            test_hooks::StagePauseHook {
                entered: explicit_entered.clone(),
                release: explicit_release.clone(),
            },
        );
        let named_entered = Arc::new(Notify::new());
        let named_release = Arc::new(Notify::new());
        let _h_named = test_hooks::arm_before_rename(
            "remapped_named_tbl",
            test_hooks::StagePauseHook {
                entered: named_entered.clone(),
                release: named_release.clone(),
            },
        );

        // 1) Explicit location through remapping provider.
        let mem_db = connect("memory:///gate_remap_explicit")
            .session(session.clone())
            .execute()
            .await
            .unwrap();
        let alias_explicit = alias_root.join("remapped_explicit_tbl.lance");
        let backing_explicit = backing_root.join("remapped_explicit_tbl.lance");
        let tbl = tokio::time::timeout(
            Duration::from_secs(10),
            mem_db
                .create_table("remapped_explicit_tbl", int_batch(vec![10, 20]))
                .location(alias_explicit.to_str().unwrap())
                .execute(),
        )
        .await
        .expect("explicit remapped create must bypass staging")
        .unwrap();
        assert_eq!(read_ids(&tbl).await, vec![10, 20]);
        assert!(backing_explicit.exists());
        assert!(!alias_root.exists());

        // 2) Named table under a local DB rooted at `alias_root`.
        let local_db = connect(alias_root.to_str().unwrap())
            .session(session)
            .execute()
            .await
            .unwrap();
        let named_tbl = tokio::time::timeout(
            Duration::from_secs(10),
            local_db
                .create_table("remapped_named_tbl", int_batch(vec![30, 40]))
                .execute(),
        )
        .await
        .expect("named remapped create must bypass staging")
        .unwrap();
        assert_eq!(read_ids(&named_tbl).await, vec![30, 40]);
        let reopened = local_db
            .open_table("remapped_named_tbl")
            .execute()
            .await
            .unwrap();
        assert_eq!(read_ids(&reopened).await, vec![30, 40]);
        assert!(backing_root.join("remapped_named_tbl.lance").exists());
        assert!(!alias_root.join("remapped_named_tbl.lance").exists());
        if alias_root.exists() {
            assert_eq!(
                std::fs::read_dir(&alias_root).unwrap().count(),
                0,
                "remapped named table must not create any table or staging entries under alias_root"
            );
        }
    }

    #[tokio::test]
    async fn test_provider_rejecting_hidden_staging_sibling_falls_back_to_direct_create() {
        // Reproduces Gate 2 catch: a custom `file` provider that accepts `.lance`
        // table targets (`has_direct_local_paths() == true`) but rejects hidden
        // `.lancedb_staging_*` siblings (in `extract_path`, which runs on every
        // `Storage::from_uri_and_params` call even on registry cache hits)
        // must NOT fail `create_table`; staging resolution must see the exact UUID
        // staging path, fall back to direct create, and bypass the rename hook.
        use lance_io::storage::{StorageParams, StorageProvider, StorageRegistry};
        use std::sync::Mutex;
        use url::Url;

        #[derive(Debug)]
        struct RejectHiddenStagingProvider {
            inner: Arc<dyn StorageProvider>,
            rejected_staging_paths: Arc<Mutex<Vec<String>>>,
        }

        #[async_trait]
        impl StorageProvider for RejectHiddenStagingProvider {
            async fn new_backend(
                &self,
                url: Url,
                params: &StorageParams,
            ) -> lance_core::Result<lance_io::storage::BackendConfig> {
                if url.path().contains(".lancedb_staging_") {
                    self.rejected_staging_paths
                        .lock()
                        .unwrap()
                        .push(url.path().to_string());
                    return Err(lance_core::Error::invalid_input(
                        "hidden staging paths are disallowed by provider".to_string(),
                    ));
                }
                self.inner.new_backend(url, params).await
            }

            fn extract_path(&self, url: &Url) -> lance_core::Result<ObjectPath> {
                if url.path().contains(".lancedb_staging_") {
                    self.rejected_staging_paths
                        .lock()
                        .unwrap()
                        .push(url.path().to_string());
                    return Err(lance_core::Error::invalid_input(
                        "hidden staging paths are disallowed by provider".to_string(),
                    ));
                }
                self.inner.extract_path(url)
            }
        }

        let temp = tempfile::tempdir().unwrap();
        let rejected_staging_paths = Arc::new(Mutex::new(Vec::new()));
        let registry = Arc::new(StorageRegistry::default());
        let default_file_provider = registry.get_provider("file").unwrap();
        registry.insert(
            "file",
            Arc::new(RejectHiddenStagingProvider {
                inner: default_file_provider,
                rejected_staging_paths: rejected_staging_paths.clone(),
            }),
        );
        let session = Arc::new(lance::session::Session::new(16, 16, registry));
        let db = connect(temp.path().to_str().unwrap())
            .session(session)
            .execute()
            .await
            .unwrap();

        // Arm a before-rename hook that would block forever if staging were entered.
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let _h = test_hooks::arm_before_rename(
            "direct_only_tbl",
            test_hooks::StagePauseHook {
                entered: entered.clone(),
                release: release.clone(),
            },
        );

        let tbl = tokio::time::timeout(
            Duration::from_secs(10),
            db.create_table("direct_only_tbl", int_batch(vec![1, 2, 3]))
                .execute(),
        )
        .await
        .expect("provider rejecting hidden staging sibling must bypass staging rename")
        .unwrap();
        assert_eq!(read_ids(&tbl).await, vec![1, 2, 3]);
        assert!(temp.path().join("direct_only_tbl.lance").exists());
        assert_eq!(count_staging_dirs(temp.path()), 0);

        let seen = rejected_staging_paths.lock().unwrap();
        assert!(
            seen.iter().any(|p| {
                p.trim_end_matches('/')
                    .rsplit('/')
                    .next()
                    .and_then(|name| name.strip_prefix(".lancedb_staging_"))
                    .is_some_and(|hex| {
                        hex.len() == 32 && hex.bytes().all(|b| b.is_ascii_hexdigit())
                    })
            }),
            "expected provider to receive and reject the real UUID staging path, saw: {:?}",
            *seen
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn test_staged_create_private_while_staging_and_default_umask_mode_after_publish() {
        // Reproduces Gate 2 catch: staging directory must stay private (`0o700`)
        // while writing, and the published `<name>.lance` directory must have the
        // exact same umask-derived mode (e.g. `0o755` under `umask 0022`) as a
        // direct non-staged create.
        use std::os::unix::fs::PermissionsExt;

        let temp = tempfile::tempdir().unwrap();
        let db = connect(temp.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();

        // Reference directory created directly with default process umask.
        let direct_ref = temp.path().join("direct_ref_mode.lance");
        std::fs::create_dir(&direct_ref).unwrap();
        let expected_mode = std::fs::metadata(&direct_ref).unwrap().permissions().mode() & 0o777;

        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let _h = test_hooks::arm_before_rename(
            "staged_mode_tbl",
            test_hooks::StagePauseHook {
                entered: entered.clone(),
                release: release.clone(),
            },
        );

        let db_clone = db.clone();
        let create_task = tokio::spawn(async move {
            db_clone
                .create_table("staged_mode_tbl", int_batch(vec![1, 2, 3]))
                .execute()
                .await
        });

        tokio::time::timeout(Duration::from_secs(10), entered.notified())
            .await
            .unwrap();

        // While paused before rename, the staging dir must remain private (0o700).
        let staging_dir = std::fs::read_dir(temp.path())
            .unwrap()
            .filter_map(|e| e.ok().map(|e| e.path()))
            .find(|p| {
                p.file_name()
                    .and_then(|n| n.to_str())
                    .is_some_and(|n| n.starts_with(".lancedb_staging_"))
            })
            .expect("expected active staging directory while paused before rename");
        let staging_mode = std::fs::metadata(&staging_dir)
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(
            staging_mode, 0o700,
            "staging dir should stay private (0o700) before publish, got {staging_mode:o}"
        );

        release.notify_waiters();
        let tbl = create_task.await.unwrap().unwrap();
        assert_eq!(read_ids(&tbl).await, vec![1, 2, 3]);

        let published_dir = temp.path().join("staged_mode_tbl.lance");
        let published_mode = std::fs::metadata(&published_dir)
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(
            published_mode, expected_mode,
            "published table dir mode ({published_mode:o}) must match direct create mode ({expected_mode:o})"
        );
    }

    #[cfg(unix)]
    #[test]
    fn test_publish_staging_dir_keeps_staging_private_until_rename_and_propagates_post_publish_chmod_error()
     {
        // Verifies the Unix staging privacy contract:
        // 1) Happy path: `set_permissions` is called ONLY AFTER `rename` succeeds
        //    (targeting `dst`, while `src` no longer exists), so the staging name
        //    never has broadened permissions.
        // 2) Rename collision: `set_permissions` is NEVER called and `src` stays
        //    strictly `0o700`.
        // 3) Post-rename `set_permissions` failure returns
        //    `PublishedWithPermissionError` rather than silently succeeding with `0o700`.
        use std::os::unix::fs::PermissionsExt;

        let temp = tempfile::tempdir().unwrap();

        // Case 1: Happy path applies permissions strictly after `rename` via `fchmod`.
        let src1 = temp.path().join(".lancedb_staging_ok");
        let dst1 = temp.path().join("dst1.lance");
        std::fs::create_dir(&src1).unwrap();
        std::fs::set_permissions(&src1, std::fs::Permissions::from_mode(0o700)).unwrap();
        let ver1 = src1.join("_versions");
        std::fs::create_dir(&ver1).unwrap();
        std::fs::set_permissions(&ver1, std::fs::Permissions::from_mode(0o755)).unwrap();

        let mut called = false;
        let outcome1 = publish_staging_dir_with_permissions(
            &src1,
            None,
            || std::fs::rename(&src1, &dst1).map_err(GuardedRenameError::RenameFailed),
            |fd, perms| {
                assert!(
                    !src1.exists() && dst1.exists(),
                    "set_permissions must run only after rename publishes dst"
                );
                called = true;
                fd.set_permissions(perms)
            },
        );
        assert!(called);
        assert!(matches!(outcome1, PublishRenameOutcome::Published));
        assert_eq!(
            std::fs::metadata(&dst1).unwrap().permissions().mode() & 0o777,
            0o755
        );

        // Case 2: `rename` fails on non-empty destination collision -> `set_permissions`
        // is never invoked and `src2` remains strictly `0o700`.
        let src2 = temp.path().join(".lancedb_staging_conflict");
        let dst2 = temp.path().join("dst2.lance");
        std::fs::create_dir(&src2).unwrap();
        std::fs::set_permissions(&src2, std::fs::Permissions::from_mode(0o700)).unwrap();
        let ver2 = src2.join("_versions");
        std::fs::create_dir(&ver2).unwrap();
        std::fs::set_permissions(&ver2, std::fs::Permissions::from_mode(0o755)).unwrap();
        std::fs::create_dir(&dst2).unwrap();
        std::fs::write(dst2.join("blocker"), b"x").unwrap();

        let mut calls = 0usize;
        let outcome2 = publish_staging_dir_with_permissions(
            &src2,
            None,
            || std::fs::rename(&src2, &dst2).map_err(GuardedRenameError::RenameFailed),
            |fd, perms| {
                calls += 1;
                fd.set_permissions(perms)
            },
        );
        assert_eq!(calls, 0);
        assert!(matches!(outcome2, PublishRenameOutcome::RenameFailed(_)));
        assert_eq!(
            std::fs::metadata(&src2).unwrap().permissions().mode() & 0o777,
            0o700
        );

        // Case 3: Post-rename `set_permissions` failure is explicitly propagated.
        let src3 = temp.path().join(".lancedb_staging_err");
        let dst3 = temp.path().join("dst3.lance");
        std::fs::create_dir(&src3).unwrap();
        std::fs::set_permissions(&src3, std::fs::Permissions::from_mode(0o700)).unwrap();
        let ver3 = src3.join("_versions");
        std::fs::create_dir(&ver3).unwrap();
        std::fs::set_permissions(&ver3, std::fs::Permissions::from_mode(0o755)).unwrap();

        let outcome3 = publish_staging_dir_with_permissions(
            &src3,
            None,
            || std::fs::rename(&src3, &dst3).map_err(GuardedRenameError::RenameFailed),
            |_fd, _perms| {
                Err(std::io::Error::new(
                    std::io::ErrorKind::PermissionDenied,
                    "injected post-rename chmod failure",
                ))
            },
        );
        assert!(matches!(
            outcome3,
            PublishRenameOutcome::PublishedWithPermissionError(_)
        ));
        assert!(!src3.exists() && dst3.exists());

        // Case 4: Concurrent drop + recreate at `dst` between `rename` and `fchmod`
        // must ONLY update the originally published directory inode and NEVER relax
        // permissions on the newly created replacement directory at `dst`.
        let src4 = temp.path().join(".lancedb_staging_replaced");
        let dst4 = temp.path().join("dst4.lance");
        let moved_old = temp.path().join("dst4_old_inode.lance");
        std::fs::create_dir(&src4).unwrap();
        std::fs::set_permissions(&src4, std::fs::Permissions::from_mode(0o700)).unwrap();
        let ver4 = src4.join("_versions");
        std::fs::create_dir(&ver4).unwrap();
        std::fs::set_permissions(&ver4, std::fs::Permissions::from_mode(0o755)).unwrap();

        let outcome4 = publish_staging_dir_with_permissions(
            &src4,
            None,
            || std::fs::rename(&src4, &dst4).map_err(GuardedRenameError::RenameFailed),
            |fd, perms| {
                // Simulate concurrent drop + recreate of a private `0o700` table at `dst4`.
                std::fs::rename(&dst4, &moved_old).unwrap();
                std::fs::create_dir(&dst4).unwrap();
                std::fs::set_permissions(&dst4, std::fs::Permissions::from_mode(0o700)).unwrap();
                fd.set_permissions(perms)
            },
        );
        assert!(matches!(outcome4, PublishRenameOutcome::Published));
        assert_eq!(
            std::fs::metadata(&dst4).unwrap().permissions().mode() & 0o777,
            0o700,
            "replacement table at dst4 must keep its own 0o700 permissions"
        );
        assert_eq!(
            std::fs::metadata(&moved_old).unwrap().permissions().mode() & 0o777,
            0o755,
            "fchmod must target only the originally published inode"
        );

        // Case 5: Invalid/symlink `_versions` and mismatched staging identity
        // (both before `rename_fn` and inside `StagingDirGuard::rename_to`)
        // must return `PrePublishError` (never `RenameFailed` / conflict replay)
        // and never publish `dst`.
        let src5 = temp.path().join(".lancedb_staging_bad_ver");
        let dst5 = temp.path().join("dst5.lance");
        let outside_ver = temp.path().join("outside_ver");
        std::fs::create_dir(&src5).unwrap();
        std::fs::create_dir(&outside_ver).unwrap();
        std::os::unix::fs::symlink(&outside_ver, src5.join("_versions")).unwrap();
        let outcome5 = publish_staging_dir_with_permissions(
            &src5,
            None,
            || std::fs::rename(&src5, &dst5).map_err(GuardedRenameError::RenameFailed),
            |fd, perms| fd.set_permissions(perms),
        );
        assert!(matches!(outcome5, PublishRenameOutcome::PrePublishError(_)));
        assert!(
            !dst5.exists(),
            "invalid symlink _versions must reject BEFORE rename"
        );

        let src6 = temp.path().join(".lancedb_staging_wrong_id");
        let dst6 = temp.path().join("dst6.lance");
        std::fs::create_dir_all(src6.join("_versions")).unwrap();
        let outcome6 = publish_staging_dir_with_permissions(
            &src6,
            Some((0, 0)),
            || std::fs::rename(&src6, &dst6).map_err(GuardedRenameError::RenameFailed),
            |fd, perms| fd.set_permissions(perms),
        );
        assert!(matches!(outcome6, PublishRenameOutcome::PrePublishError(_)));
        assert!(
            !dst6.exists(),
            "staging identity mismatch must reject BEFORE rename"
        );

        // Case 6: Staging directory swapped BETWEEN the first identity check and
        // `StagingDirGuard::rename_to`'s second check must classify as
        // `PrePublishError` (never `RenameFailed`, so conflict replay cannot run).
        let src7 = temp.path().join(".lancedb_staging_swapped_mid_publish");
        let moved_src7 = temp.path().join(".lancedb_staging_swapped_aside");
        let dst7 = temp.path().join("dst7.lance");
        let guard7 = StagingDirGuard::create_exclusive(src7.clone()).unwrap();
        std::fs::create_dir(src7.join("_versions")).unwrap();
        let outcome7 = publish_staging_dir_with_permissions(
            &src7,
            Some(guard7.dir_identity()),
            || {
                std::fs::rename(&src7, &moved_src7).unwrap();
                std::fs::create_dir(&src7).unwrap();
                guard7.rename_to(&dst7)
            },
            |fd, perms| fd.set_permissions(perms),
        );
        assert!(
            matches!(outcome7, PublishRenameOutcome::PrePublishError(_)),
            "second-check identity mismatch must return PrePublishError, never RenameFailed"
        );
        assert!(!dst7.exists());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn test_initial_version_recovery_rejects_versions_and_lockfile_symlinks_unix() {
        use std::os::unix::fs::symlink;

        let dir = tempfile::tempdir().unwrap();
        let db_root = dir.path().join("db");
        std::fs::create_dir(&db_root).unwrap();
        let db = connect(db_root.to_str().unwrap()).execute().await.unwrap();

        // Case 1: Pre-existing empty table directory whose `_versions` is a
        // symlink to an outside directory must NEVER publish a manifest or lock
        // file outside the table directory.
        let outside_dir = dir.path().join("outside_versions_target");
        std::fs::create_dir(&outside_dir).unwrap();
        let sym_versions_table = db_root.join("sym_versions.lance");
        std::fs::create_dir(&sym_versions_table).unwrap();
        symlink(&outside_dir, sym_versions_table.join("_versions")).unwrap();

        let err = db
            .create_table("sym_versions", int_batch(vec![1, 2, 3]))
            .execute()
            .await
            .expect_err("recovery must reject a symlinked _versions directory");
        let _ = err;
        assert_eq!(
            std::fs::read_dir(&outside_dir).unwrap().count(),
            0,
            "symlinked _versions target must remain completely untouched"
        );

        // Case 2: Pre-existing empty table directory with a real `_versions`
        // directory containing a stray temp file and a symlinked `.lancedb_v1.lock`
        // must refuse to follow the lockfile symlink or publish a manifest.
        let outside_lock_target = dir.path().join("outside_lock_target.txt");
        std::fs::write(&outside_lock_target, b"untouched").unwrap();
        let sym_lock_table = db_root.join("sym_lock.lance");
        let sym_lock_versions = sym_lock_table.join("_versions");
        std::fs::create_dir_all(&sym_lock_versions).unwrap();
        std::fs::write(sym_lock_versions.join("orphan.tmp"), b"stray").unwrap();
        symlink(
            &outside_lock_target,
            sym_lock_versions.join(INITIAL_VERSION_LOCK_FILENAME),
        )
        .unwrap();

        let err = db
            .create_table("sym_lock", int_batch(vec![4, 5, 6]))
            .execute()
            .await
            .expect_err("recovery must reject a symlinked .lancedb_v1.lock");
        let _ = err;
        assert_eq!(
            std::fs::read(&outside_lock_target).unwrap(),
            b"untouched",
            "symlinked lock target must not be modified"
        );
        let manifest_count = std::fs::read_dir(&sym_lock_versions)
            .unwrap()
            .filter_map(|e| e.ok())
            .filter(|e| {
                e.file_name()
                    .to_str()
                    .is_some_and(is_committed_manifest_filename)
            })
            .count();
        assert_eq!(
            manifest_count, 0,
            "no manifest may be published when lock acquisition rejects a symlink"
        );
    }

    #[cfg(unix)]
    #[test]
    fn test_staging_guard_and_parent_cleanup_verify_dir_identity_unix() {
        use std::os::unix::fs::symlink;

        let temp = tempfile::tempdir().unwrap();

        // Case 1: Normal drop removes the owned staging directory and its nested contents.
        let owned = temp.path().join(".lancedb_staging_owned");
        {
            let guard = StagingDirGuard::create_exclusive(owned.clone()).unwrap();
            std::fs::create_dir(guard.path().join("sub")).unwrap();
            std::fs::write(guard.path().join("sub").join("file.bin"), b"data").unwrap();
        }
        assert!(
            !owned.exists(),
            "normal StagingDirGuard drop must remove owned staging directory"
        );

        // Case 2: If another process swaps the staging path in a shared parent
        // directory with a different directory, drop must NOT delete the replacement.
        let swapped = temp.path().join(".lancedb_staging_swapped");
        let moved_aside = temp.path().join(".moved_aside");
        {
            let guard = StagingDirGuard::create_exclusive(swapped.clone()).unwrap();
            std::fs::write(guard.path().join("ours.txt"), b"ours").unwrap();
            std::fs::rename(&swapped, &moved_aside).unwrap();
            std::fs::create_dir(&swapped).unwrap();
            std::fs::write(swapped.join("other_owner.txt"), b"keep").unwrap();
        }
        assert_eq!(
            std::fs::read(swapped.join("other_owner.txt")).unwrap(),
            b"keep",
            "StagingDirGuard::drop must never delete a replacement directory at the same path"
        );
        assert_eq!(
            std::fs::read(moved_aside.join("ours.txt")).unwrap(),
            b"ours",
            "StagingDirGuard::drop must not delete contents after the entry was moved away"
        );

        // Case 3: If another process replaces the staging path with a symlink to
        // an outside directory, drop must leave both the target and symlink untouched.
        let sym_staging = temp.path().join(".lancedb_staging_symlinked");
        let outside = temp.path().join("outside_secret");
        std::fs::create_dir(&outside).unwrap();
        std::fs::write(outside.join("secret.txt"), b"secret").unwrap();
        {
            let _guard = StagingDirGuard::create_exclusive(sym_staging.clone()).unwrap();
            std::fs::remove_dir(&sym_staging).unwrap();
            symlink(&outside, &sym_staging).unwrap();
        }
        assert!(
            std::fs::symlink_metadata(&sym_staging)
                .unwrap()
                .file_type()
                .is_symlink()
        );
        assert_eq!(
            std::fs::read(outside.join("secret.txt")).unwrap(),
            b"secret"
        );

        // Case 4: `cleanup_empty_created_parents` verifies `(dev, ino)` identity
        // and refuses to delete a directory replaced by another writer.
        let parent_a = temp.path().join("a");
        let parent_b = parent_a.join("b");
        let moved_b = temp.path().join("moved_b");
        let chain = ensure_dir_all_tracking_ancestors(&parent_b).unwrap();
        assert_eq!(
            chain.created_paths(),
            vec![parent_b.clone(), parent_a.clone()]
        );
        // Move `parent_b` aside rather than deleting it immediately so the
        // filesystem keeps the original inode allocated and assigns a distinct
        // inode to the newly created replacement directory.
        std::fs::rename(&parent_b, &moved_b).unwrap();
        std::fs::create_dir(&parent_b).unwrap();
        cleanup_empty_created_parents(&chain.created_dirs);
        assert!(
            parent_b.is_dir(),
            "replacement directory with a new inode must not be removed by parent cleanup"
        );
        assert!(
            parent_a.is_dir(),
            "non-empty ancestor holding replacement child must also remain intact"
        );

        // Case 5: Write+search-only (`0o300`) parent directory remains compatible
        // with `StagingDirGuard`, `VerifiedVersionsDir`, and `cleanup_empty_created_parents`.
        use std::os::unix::fs::PermissionsExt;
        let wx_parent = temp.path().join("wx_only_parent");
        std::fs::create_dir(&wx_parent).unwrap();
        let wx_versions_table = wx_parent.join("t.lance");
        std::fs::create_dir_all(wx_versions_table.join("_versions")).unwrap();
        std::fs::set_permissions(&wx_parent, std::fs::Permissions::from_mode(0o300)).unwrap();
        std::fs::set_permissions(&wx_versions_table, std::fs::Permissions::from_mode(0o300))
            .unwrap();
        let wx_res = (|| -> std::io::Result<()> {
            let guard = StagingDirGuard::create_exclusive(wx_parent.join(".lancedb_staging_wx"))?;
            drop(guard);
            let verified = VerifiedVersionsDir::open(&wx_versions_table)?;
            let lock = verified.acquire_lock()?;
            // Verify lock file respects process umask (`0o666 & !umask`) rather than forced `0o600`.
            let probe = temp.path().join("umask_probe.txt");
            let _ = std::fs::File::create(&probe)?;
            let expected_mode = std::fs::metadata(&probe)?.permissions().mode() & 0o777;
            let lock_mode = lock.metadata()?.permissions().mode() & 0o777;
            assert_eq!(lock_mode, expected_mode);
            drop(lock);
            let _ = verified.remove_file(INITIAL_VERSION_LOCK_FILENAME);
            Ok(())
        })();
        // Restore readable permissions so tempdir cleanup succeeds even on assertion failure.
        let _ =
            std::fs::set_permissions(&wx_versions_table, std::fs::Permissions::from_mode(0o700));
        let _ = std::fs::set_permissions(&wx_parent, std::fs::Permissions::from_mode(0o700));
        wx_res.unwrap();

        // Case 6: Concurrent `AlreadyExists` on an intermediate ancestor leaves
        // it out of failure cleanup (`created_dirs`) while preserving BOTH it
        // (`fsync_dirs`) and the original `first_existing` for `local_fsync=true`.
        let root_existing = temp.path().join("concurrent_root");
        std::fs::create_dir(&root_existing).unwrap();
        let raced_a = root_existing.join("raced_a");
        let leaf_b = raced_a.join("leaf_b");
        std::fs::create_dir(&raced_a).unwrap();
        let raced_chain = create_missing_ancestors_step_by_step(
            vec![leaf_b.clone(), raced_a.clone()],
            Some(root_existing.clone()),
        )
        .unwrap();
        assert_eq!(
            raced_chain.created_paths(),
            vec![leaf_b.clone()],
            "concurrent writer's raced_a must not be owned by this call's failure cleanup"
        );
        assert_eq!(
            raced_chain.fsync_dirs,
            vec![leaf_b.clone(), raced_a.clone()],
            "fsync_dirs must retain raced_a so local_fsync=true persists its directory entry"
        );
        assert_eq!(
            raced_chain.first_existing.as_deref(),
            Some(root_existing.as_path()),
            "first_existing must stay at root_existing so raced_a's parent is fsynced"
        );
        cleanup_empty_created_parents(&raced_chain.created_dirs);
        assert!(
            !leaf_b.exists(),
            "leaf_b created by this call must be cleaned up"
        );
        assert!(
            raced_a.is_dir(),
            "raced_a created by the concurrent writer must survive failure cleanup"
        );
    }

    #[tokio::test]
    async fn test_public_overwrite_race_on_empty_dir_returns_error_without_panic() {
        let dir = tempfile::tempdir().unwrap();
        let db = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let target_dir = dir.path().join("pub_overwrite_race.lance");
        // Pre-create an empty directory (zero manifests) so public
        // `create_table(...).mode(Overwrite)` takes the direct-create path.
        std::fs::create_dir_all(&target_dir).unwrap();

        let entered = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let hook = test_hooks::StagePauseHook {
            entered: entered.clone(),
            release: release.clone(),
        };
        let _guard = test_hooks::arm_before_atomic_v1_commit(&target_dir, hook);

        let db_overwrite = db.clone();
        let overwrite_task = tokio::spawn(async move {
            db_overwrite
                .create_table("pub_overwrite_race", int_batch(vec![1, 2]))
                .mode(crate::database::CreateTableMode::Overwrite)
                .execute()
                .await
        });

        entered.notified().await;

        // Concurrent creator wins version 1 while the Overwrite initial-create is paused.
        let winner = db
            .create_table("pub_overwrite_race", int_batch(vec![10, 20, 30]))
            .execute()
            .await
            .unwrap();
        assert_eq!(read_ids(&winner).await, vec![10, 20, 30]);

        release.notify_one();
        let err = overwrite_task
            .await
            .expect("public Overwrite race must NOT panic on unreachable!()")
            .expect_err("losing Overwrite initial-create must report TableAlreadyExists");
        assert!(
            matches!(err, Error::TableAlreadyExists { .. }),
            "expected TableAlreadyExists from public Overwrite race, got {err:?}"
        );

        let reopened = db.open_table("pub_overwrite_race").execute().await.unwrap();
        assert_eq!(read_ids(&reopened).await, vec![10, 20, 30]);
    }

    #[tokio::test]
    async fn test_recovery_rollback_unlink_failure_is_not_masked_as_table_already_exists() {
        let dir = tempfile::tempdir().unwrap();
        let db = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let target_dir = dir.path().join("rollback_unlink_err.lance");
        let versions_dir = target_dir.join("_versions");
        std::fs::create_dir_all(&versions_dir).unwrap();
        std::fs::write(versions_dir.join("stray.tmp"), b"orphan").unwrap();

        let entered = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let entered_fut = entered.notified();
        tokio::pin!(entered_fut);
        entered_fut.as_mut().enable();
        let hook = test_hooks::StagePauseHook {
            entered: entered.clone(),
            release: release.clone(),
        };
        let _pause_guard = test_hooks::arm_after_recovery_hard_link(&target_dir, hook);
        let _unlink_err_guard = test_hooks::arm_recovery_rollback_unlink_error(&target_dir);

        let db_clone = db.clone();
        let v2_task = tokio::spawn(async move {
            db_clone
                .create_table("rollback_unlink_err", int_batch(vec![1, 2]))
                .execute()
                .await
        });

        entered_fut.await;
        // Inject a conflicting V1 manifest right after V2 hard-linked its manifest,
        // triggering rollback whose unlink is configured to fail.
        std::fs::write(versions_dir.join("1.manifest"), b"conflicting-v1").unwrap();
        release.notify_one();

        let err = v2_task
            .await
            .unwrap()
            .expect_err("failed rollback unlink must return an error");
        assert!(
            !matches!(err, Error::TableAlreadyExists { .. }),
            "rollback unlink failure must NOT be masked as TableAlreadyExists, got {err:?}"
        );
        assert!(
            err.to_string()
                .contains("injected recovery rollback unlink error"),
            "expected rollback unlink error details, got {err}"
        );
    }

    #[tokio::test]
    async fn test_post_publish_head_eio_recovers_to_ok_when_local_fsync_false() {
        let dir = tempfile::tempdir().unwrap();
        let db = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let target_dir = dir.path().join("head_eio_recover.lance");
        // Pre-create an empty directory so `create_table` takes the direct
        // `AtomicInitialVersionCommitHandler` path with `local_fsync = false`.
        std::fs::create_dir_all(&target_dir).unwrap();

        let _head_err_guard = test_hooks::arm_post_publish_head_error(&target_dir);
        let table = db
            .create_table("head_eio_recover", int_batch(vec![11, 22, 33]))
            .execute()
            .await
            .expect("transient post-publish head EIO must recover to Ok when local_fsync is false");
        assert_eq!(read_ids(&table).await, vec![11, 22, 33]);
    }

    #[tokio::test]
    async fn test_recovery_conflict_check_eio_is_not_swallowed_as_ok() {
        let dir = tempfile::tempdir().unwrap();
        let db = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let target_dir = dir.path().join("conflict_check_eio.lance");
        let versions_dir = target_dir.join("_versions");
        std::fs::create_dir_all(&versions_dir).unwrap();
        std::fs::write(versions_dir.join("stray.tmp"), b"orphan").unwrap();

        let entered = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let entered_fut = entered.notified();
        tokio::pin!(entered_fut);
        entered_fut.as_mut().enable();
        let hook = test_hooks::StagePauseHook {
            entered: entered.clone(),
            release: release.clone(),
        };
        let _pause_guard = test_hooks::arm_after_recovery_hard_link(&target_dir, hook);
        let _check_err_guard = test_hooks::arm_recovery_conflict_check_error(&target_dir);

        let db_clone = db.clone();
        let v2_task = tokio::spawn(async move {
            db_clone
                .create_table("conflict_check_eio", int_batch(vec![1, 2]))
                .execute()
                .await
        });

        entered_fut.await;
        // Concurrent V1 manifest exists on disk, and checking for it returns EIO.
        std::fs::write(versions_dir.join("1.manifest"), b"conflicting-v1").unwrap();
        release.notify_one();

        let err = v2_task
            .await
            .unwrap()
            .expect_err("conflict check EIO after hard_link must NOT be swallowed as Ok(Table)");
        assert!(
            !matches!(err, Error::TableAlreadyExists { .. }),
            "conflict check EIO must surface as an error, not TableAlreadyExists: {err:?}"
        );
        assert!(
            err.to_string()
                .contains("injected recovery conflict check EIO"),
            "expected conflict check EIO details, got {err}"
        );
    }

    #[tokio::test]
    async fn test_concurrent_branch_creations_isolate_post_publish_errors_when_local_fsync_false() {
        let dir = tempfile::tempdir().unwrap();
        let db = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        // Pre-create empty `shared_branches.lance` so `create_table` takes the
        // direct path attaching `AtomicInitialVersionCommitHandler` with
        // `local_fsync = false` onto the returned `Dataset`.
        std::fs::create_dir_all(dir.path().join("shared_branches.lance")).unwrap();

        let table = db
            .create_table("shared_branches", int_batch(vec![1, 2, 3]))
            .execute()
            .await
            .unwrap();
        let ds = table.as_native().unwrap().dataset.get().await.unwrap();

        let branch_a_loc = ds.branch_location().find_branch(Some("branch_a")).unwrap();
        let (_, branch_a_obj_path) = Storage::from_uri(&branch_a_loc.uri).await.unwrap();
        let branch_a_dir = PathBuf::from(lance_io::local::to_local_path(&branch_a_obj_path));

        let branch_b_loc = ds.branch_location().find_branch(Some("branch_b")).unwrap();
        let (_, branch_b_obj_path) = Storage::from_uri(&branch_b_loc.uri).await.unwrap();
        let branch_b_dir = PathBuf::from(lance_io::local::to_local_path(&branch_b_obj_path));

        // Reserve `branch_a` first (so `reserve_branch`'s leftover-version check
        // passes), then seed `branch_a/_versions/stray.tmp` so `complete_branch`
        // enters the recovery hard-link path, hits a post-link conflict-check
        // EIO, and pauses inside Lance's async `verify_commit_outcome`.
        let ds_a = (*ds).clone();
        let reservation_a = ds_a.reserve_branch("branch_a", 1).await.unwrap();
        std::fs::create_dir_all(branch_a_dir.join("_versions")).unwrap();
        std::fs::write(branch_a_dir.join("_versions").join("stray.tmp"), b"orphan").unwrap();

        let _check_err_guard = test_hooks::arm_recovery_conflict_check_error(&branch_a_dir);
        let verify_entered = Arc::new(tokio::sync::Notify::new());
        let verify_release = Arc::new(tokio::sync::Notify::new());
        let verify_entered_fut = verify_entered.notified();
        tokio::pin!(verify_entered_fut);
        verify_entered_fut.as_mut().enable();
        let _verify_pause = test_hooks::arm_before_verify_v1_resolve(
            &branch_a_dir,
            test_hooks::StagePauseHook {
                entered: verify_entered.clone(),
                release: verify_release.clone(),
            },
        );

        let branch_a_task =
            tokio::spawn(async move { ds_a.complete_branch(reservation_a, None).await });

        // Wait until `branch_a` has recorded its post-link conflict-check EIO
        // and entered `verify_commit_outcome`.
        verify_entered_fut.await;

        // While `branch_a` is mid-verification on the SAME shared
        // `AtomicInitialVersionCommitHandler`, create `branch_b` with a
        // transient post-publish `head` EIO:
        // 1) `branch_b` must still recover to `Ok` (`branch_a`'s failure must
        //    not disable recovery for `branch_b`);
        // 2) `branch_b`'s v1 commit must NOT clear `branch_a`'s recorded error.
        let _head_err_guard = test_hooks::arm_post_publish_head_error(&branch_b_dir);
        let mut ds_b = (*ds).clone();
        let branch_b = ds_b
            .create_branch("branch_b", 1, None)
            .await
            .expect("branch_b transient post-publish head EIO must still recover");
        assert_eq!(branch_b.count_rows(None).await.unwrap(), 3);

        // Resume `branch_a` verification: it must still surface its error
        // rather than returning `Ok(Dataset)`.
        verify_release.notify_one();
        let err = branch_a_task
            .await
            .unwrap()
            .expect_err("concurrent branch_b commit must NOT hide branch_a's post-publish EIO");
        assert!(
            err.to_string()
                .contains("injected recovery conflict check EIO"),
            "expected branch_a conflict check EIO details, got {err}"
        );
    }

    // A current writer holds a publication intent that prevents deletion even
    // after an uncertain commit. Model a legacy writer that published the clone
    // directly through the same staging handler after reserving the branch.
    async fn complete_legacy_branch(
        source: lance::Dataset,
        reservation: lance::dataset::refs::BranchReservation,
    ) -> lance::Result<lance::Dataset> {
        use lance::dataset::CommitBuilder;
        use lance::dataset::transaction::{Operation, Transaction};

        let location = source.branch_location();
        let destination = location.find_branch(Some(reservation.branch()))?;
        let version = reservation.source_version();
        let clone = Operation::Clone {
            is_shallow: true,
            ref_name: reservation.source_branch().map(str::to_owned),
            ref_version: version,
            ref_path: location.uri,
            branch_name: Some(reservation.branch().to_owned()),
        };
        let store = source.storage(None).await?;
        CommitBuilder::new(destination.uri.as_str())
            .with_store_params(source.store_params().cloned().unwrap_or_default())
            .with_storage(store.clone())
            .with_source_store(store)
            .with_session(source.session())
            .with_commit_handler(source.commit_handler())
            .execute(Transaction::new(version, clone, None))
            .await
    }

    #[tokio::test]
    async fn test_same_branch_delete_and_recreate_does_not_clear_new_commit_error_when_local_fsync_false()
     {
        let dir = tempfile::tempdir().unwrap();
        let db = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        std::fs::create_dir_all(dir.path().join("same_branch_recreate.lance")).unwrap();

        let table = db
            .create_table("same_branch_recreate", int_batch(vec![1, 2, 3]))
            .execute()
            .await
            .unwrap();
        let ds = table.as_native().unwrap().dataset.get().await.unwrap();

        let exp_loc = ds.branch_location().find_branch(Some("exp")).unwrap();
        let (_, exp_obj_path) = Storage::from_uri(&exp_loc.uri).await.unwrap();
        let exp_dir = PathBuf::from(lance_io::local::to_local_path(&exp_obj_path));

        // Commit A publishes `exp` in `spawn_blocking`, then pauses BEFORE
        // finishing its async post-publish steps.
        let a_entered = Arc::new(tokio::sync::Notify::new());
        let a_release = Arc::new(tokio::sync::Notify::new());
        let a_entered_fut = a_entered.notified();
        tokio::pin!(a_entered_fut);
        a_entered_fut.as_mut().enable();
        let _a_pause = test_hooks::arm_after_v1_blocking_publish(
            &exp_dir,
            test_hooks::StagePauseHook {
                entered: a_entered.clone(),
                release: a_release.clone(),
            },
        );

        let ds_a = (*ds).clone();
        let reservation = ds_a.reserve_branch("exp", 1).await.unwrap();
        let task_a = tokio::spawn(complete_legacy_branch(ds_a, reservation));
        a_entered_fut.await;

        // Delete `exp` while A is paused, then recreate the SAME branch name
        // `exp` on the SAME shared handler, hitting a post-link conflict-check
        // EIO in Commit B and pausing B inside `verify_commit_outcome`.
        let mut ds_del = (*ds).clone();
        ds_del.force_delete_branch("exp").await.unwrap();

        let ds_b = (*ds).clone();
        let reservation_b = ds_b.reserve_branch("exp", 1).await.unwrap();
        std::fs::create_dir_all(exp_dir.join("_versions")).unwrap();
        std::fs::write(exp_dir.join("_versions").join("stray.tmp"), b"orphan").unwrap();

        let _check_err_guard = test_hooks::arm_recovery_conflict_check_error(&exp_dir);
        let b_verify_entered = Arc::new(tokio::sync::Notify::new());
        let b_verify_release = Arc::new(tokio::sync::Notify::new());
        let b_verify_entered_fut = b_verify_entered.notified();
        tokio::pin!(b_verify_entered_fut);
        b_verify_entered_fut.as_mut().enable();
        let _b_verify_pause = test_hooks::arm_before_verify_v1_resolve(
            &exp_dir,
            test_hooks::StagePauseHook {
                entered: b_verify_entered.clone(),
                release: b_verify_release.clone(),
            },
        );

        let task_b = tokio::spawn(async move { ds_b.complete_branch(reservation_b, None).await });
        b_verify_entered_fut.await;

        // Release old Commit A while Commit B is mid-verification: A's
        // completion must NOT clear B's recorded unverified manifest.
        a_release.notify_one();
        let _ = task_a.await.unwrap();

        b_verify_release.notify_one();
        let err_b = task_b
            .await
            .unwrap()
            .expect_err("old commit A completing must NOT clear new commit B's post-publish EIO");
        assert!(
            err_b
                .to_string()
                .contains("injected recovery conflict check EIO"),
            "expected commit B conflict check EIO details, got {err_b}"
        );
    }

    #[tokio::test]
    async fn test_recreated_healthy_branch_allows_version_1_checkout_on_original_handle() {
        let dir = tempfile::tempdir().unwrap();
        let db = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        std::fs::create_dir_all(dir.path().join("recreated_checkout.lance")).unwrap();

        let table = db
            .create_table("recreated_checkout", int_batch(vec![10, 20, 30]))
            .execute()
            .await
            .unwrap();
        let ds_orig = table.as_native().unwrap().dataset.get().await.unwrap();

        let exp_loc = ds_orig.branch_location().find_branch(Some("exp")).unwrap();
        let (_, exp_obj_path) = Storage::from_uri(&exp_loc.uri).await.unwrap();
        let exp_dir = PathBuf::from(lance_io::local::to_local_path(&exp_obj_path));

        // Fail creating `exp` with a post-link conflict-check EIO on the
        // original handle (recording its unverified manifest fingerprint).
        let ds_fail = (*ds_orig).clone();
        let reservation = ds_fail.reserve_branch("exp", 1).await.unwrap();
        std::fs::create_dir_all(exp_dir.join("_versions")).unwrap();
        std::fs::write(exp_dir.join("_versions").join("stray.tmp"), b"orphan").unwrap();
        let _check_err_guard = test_hooks::arm_recovery_conflict_check_error(&exp_dir);
        let err = complete_legacy_branch(ds_fail, reservation)
            .await
            .expect_err("initial failed exp creation must return EIO");
        assert!(
            err.to_string()
                .contains("injected recovery conflict check EIO"),
            "unexpected error: {err}"
        );

        // Delete `exp` via Lance's branch deletion (which bypasses
        // `CommitHandler::delete`), then recreate a healthy `exp` from an
        // independently opened handle.
        let mut ds_del = (*ds_orig).clone();
        ds_del.force_delete_branch("exp").await.unwrap();

        let independent_table = db.open_table("recreated_checkout").execute().await.unwrap();
        independent_table.create_branch("exp", 1).await.unwrap();

        // Both latest and explicit version-1 checkout on the ORIGINAL handle
        // must succeed because the recreated branch has a different manifest.
        let latest_branch = table.checkout_branch("exp", None).await.unwrap();
        assert_eq!(read_ids(&latest_branch).await, vec![10, 20, 30]);

        let v1_branch = table
            .checkout_branch("exp", Some(1))
            .await
            .expect("original handle must be able to checkout healthy recreated branch v1");
        assert_eq!(read_ids(&v1_branch).await, vec![10, 20, 30]);
    }

    #[tokio::test]
    async fn test_deleted_and_recreated_branch_commit_a_cannot_return_stale_data_under_b_identity()
    {
        let dir = tempfile::tempdir().unwrap();
        let db = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        std::fs::create_dir_all(dir.path().join("branch_etag_isolation.lance")).unwrap();

        let table = db
            .create_table("branch_etag_isolation", int_batch(vec![1, 2, 3]))
            .execute()
            .await
            .unwrap();

        let ds = table.as_native().unwrap().dataset.get().await.unwrap();
        let exp_loc = ds.branch_location().find_branch(Some("exp")).unwrap();
        let (exp_store, exp_obj_path) = Storage::from_uri(&exp_loc.uri).await.unwrap();
        let exp_dir = PathBuf::from(lance_io::local::to_local_path(&exp_obj_path));

        // Commit A creates `exp` from source version 1 and pauses right after
        // publishing its version-1 manifest (`18446744073709551614.manifest`).
        let a_entered = Arc::new(tokio::sync::Notify::new());
        let a_release = Arc::new(tokio::sync::Notify::new());
        let a_entered_fut = a_entered.notified();
        tokio::pin!(a_entered_fut);
        a_entered_fut.as_mut().enable();
        let _a_pause = test_hooks::arm_after_v1_blocking_publish(
            &exp_dir,
            test_hooks::StagePauseHook {
                entered: a_entered.clone(),
                release: a_release.clone(),
            },
        );

        let ds_a = (*ds).clone();
        let reservation = ds_a.reserve_branch("exp", 1).await.unwrap();
        let task_a = tokio::spawn(complete_legacy_branch(ds_a, reservation));
        a_entered_fut.await;

        // Capture A's published version-1 manifest path and on-disk ETag BEFORE
        // deleting `exp`. Keep a read-only handle open on Unix so the kernel
        // cannot recycle A's inode number when B creates its replacement file.
        let v1_manifest_path = ManifestNamingScheme::V2.manifest_path(&exp_obj_path, 1);
        let e_tag_a_on_disk = exp_store
            .stat(&v1_manifest_path)
            .await
            .unwrap()
            .e_tag
            .expect("local manifest must have an ETag");
        #[cfg(unix)]
        let _keep_a_inode_alive = std::fs::File::open(PathBuf::from(
            lance_io::local::to_local_path(&v1_manifest_path),
        ))
        .unwrap();

        // While A is paused post-publish, delete `exp` and recreate `exp` from
        // the SAME source version 1 via Commit B so both commits publish the
        // exact same manifest filename and version (`version == 1`).
        let mut ds_del = (*ds).clone();
        ds_del.force_delete_branch("exp").await.unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;

        let mut ds_b = (*ds).clone();
        let branch_b = ds_b.create_branch("exp", 1, None).await.unwrap();
        assert_eq!(branch_b.manifest_location().path, v1_manifest_path);
        let e_tag_b_on_disk = branch_b
            .manifest_location()
            .e_tag
            .clone()
            .expect("recreated branch B manifest must have an ETag");
        assert_ne!(
            e_tag_a_on_disk, e_tag_b_on_disk,
            "recreated branch B must have a distinct ETag from deleted branch A"
        );
        let txn_b = branch_b
            .manifest()
            .transaction_file
            .clone()
            .expect("branch B manifest must record its transaction file");

        // Resume Commit A and keep its returned Dataset handle. A must retain
        // its own pre-deletion ETag (NEVER B's ETag), must not poison
        // `DSMetadataCache` under B's ETag, and `checkout_latest()` on A's
        // handle must advance to B's manifest (`txn_b`).
        a_release.notify_one();
        let mut branch_a = task_a.await.unwrap().unwrap();
        assert_eq!(
            branch_a.manifest_location().e_tag.as_deref(),
            Some(e_tag_a_on_disk.as_str()),
            "Commit A must return A's own staged ETag, not B's replacement ETag"
        );
        let txn_a = branch_a
            .manifest()
            .transaction_file
            .clone()
            .expect("branch A manifest must record its transaction file");
        assert_ne!(txn_a, txn_b);

        branch_a.checkout_latest().await.unwrap();
        assert_eq!(
            branch_a.manifest().transaction_file.as_deref(),
            Some(txn_b.as_str()),
            "A's handle calling checkout_latest() must see B's transaction_file, not A's stale commit"
        );
        assert_eq!(
            branch_a.manifest_location().e_tag.as_deref(),
            Some(e_tag_b_on_disk.as_str()),
        );

        let checked_out = table.checkout_branch("exp", None).await.unwrap();
        let checked_out_ds = checked_out
            .as_native()
            .unwrap()
            .dataset
            .get()
            .await
            .unwrap();
        assert_eq!(
            checked_out_ds.manifest().transaction_file.as_deref(),
            Some(txn_b.as_str()),
            "shared session metadata cache must serve B's manifest, not A's stale manifest"
        );
    }
}
