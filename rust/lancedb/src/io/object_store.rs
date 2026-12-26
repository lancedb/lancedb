// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

//! A mirroring object store that mirror writes to a secondary object store

use std::{fmt::Formatter, io::ErrorKind, ops::Range, sync::Arc};

use bytes::Bytes;

use futures::{StreamExt, TryFutureExt, TryStreamExt, stream::BoxStream};
use lance_io::storage::{
    BackendWrapper, CopyMode, CopyOptions, Error, GetOptions, GetResult, ListResult,
    MultipartUpload, ObjectMeta, PaginatedListOptions, PaginatedListResult, Path,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions, RenameTargetMode,
    Result, StorageBackend, UploadPart,
    backend::object_store::{from_error, from_object_store},
};
use object_store::local::LocalFileSystem;

use async_trait::async_trait;

#[derive(Debug)]
pub struct MirroringObjectStore {
    primary: Arc<dyn StorageBackend>,
    secondary: Arc<dyn StorageBackend>,
    secondary_directories: Option<Arc<LocalFileSystem>>,
}

impl std::fmt::Display for MirroringObjectStore {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        writeln!(f, "MirrowingObjectStore")?;
        writeln!(f, "primary:")?;
        self.primary.fmt(f)?;
        writeln!(f, "secondary:")?;
        self.secondary.fmt(f)?;
        Ok(())
    }
}

pub trait PrimaryOnly {
    fn primary_only(&self) -> bool;
}

impl PrimaryOnly for Path {
    fn primary_only(&self) -> bool {
        if self.filename() == Some("_latest.manifest") {
            return true;
        }
        // Staged write state uses conditional creation. A write or failure on
        // the secondary must not affect ownership of an authoritative slot.
        let path = self.as_ref();
        let staged = path
            .rsplit_once("/data/_transactions/")
            .map(|(_, staged)| staged)
            .or_else(|| path.strip_prefix("data/_transactions/"));
        staged
            .and_then(|staged| staged.split_once('/'))
            .is_some_and(|(upload, _)| uuid::Uuid::parse_str(upload).is_ok())
    }
}

/// An object store that mirrors write to secondsry object store first
/// and than commit to primary object store.
///
/// This is meant to mirrow writes to a less-durable but lower-latency
/// store. We have primary store that is durable but slow, and a secondary
/// store that is fast but not asdurable
///
/// Note: this object store does not mirror writes to *.manifest files
#[async_trait]
impl StorageBackend for MirroringObjectStore {
    async fn put_opts(
        &self,
        location: &Path,
        bytes: PutPayload,
        options: PutOptions,
    ) -> Result<PutResult> {
        if location.primary_only() {
            self.primary.put_opts(location, bytes, options).await
        } else {
            self.secondary
                .put_opts(location, bytes.clone(), options.clone())
                .await?;
            self.primary.put_opts(location, bytes, options).await
        }
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        if location.primary_only() {
            return self.primary.put_multipart_opts(location, opts).await;
        }

        let mut secondary = self
            .secondary
            .put_multipart_opts(location, opts.clone())
            .await?;
        let primary = match self.primary.put_multipart_opts(location, opts).await {
            Ok(primary) => primary,
            Err(err) => {
                let _ = secondary.abort().await;
                return Err(err);
            }
        };

        Ok(Box::new(MirroringUpload { primary, secondary }))
    }

    // Reads are routed to primary only
    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        self.primary.get_opts(location, options).await
    }

    async fn get_ranges(&self, location: &Path, ranges: &[Range<u64>]) -> Result<Vec<Bytes>> {
        self.primary.get_ranges(location, ranges).await
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.primary.list(prefix)
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, Result<ObjectMeta>> {
        self.primary.list_with_offset(prefix, offset)
    }

    async fn list_paginated(
        &self,
        prefix: Option<&str>,
        options: PaginatedListOptions,
    ) -> Result<PaginatedListResult> {
        self.primary.list_paginated(prefix, options).await
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.primary.list_with_delimiter(prefix).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        let primary = self.primary.clone();
        let secondary = self.secondary.clone();
        let secondary_directories = self.secondary_directories.clone();
        locations
            .map(move |location| {
                let primary = primary.clone();
                let secondary = secondary.clone();
                let secondary_directories = secondary_directories.clone();
                async move {
                    let location = location?;
                    let secondary_result = match secondary_directories {
                        Some(store) => remove_local_directory(&store, &location).await,
                        None if !location.primary_only() => secondary.delete(&location).await,
                        None => Ok(()),
                    };
                    match secondary_result {
                        Err(Error::NotFound { .. }) | Ok(()) => {}
                        Err(err) => return Err(err),
                    }
                    primary.delete(&location).await?;
                    Ok(location)
                }
            })
            .buffered(10)
            .boxed()
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        if to.primary_only() {
            self.primary.copy_opts(from, to, options).await
        } else {
            // The secondary store can be process-local and less durable than the
            // primary, so a source written by another process may not exist here
            // or may be evicted before the copy begins.
            match self.secondary.copy_opts(from, to, options.clone()).await {
                Ok(()) | Err(Error::NotFound { .. }) => {}
                Err(err) => return Err(err),
            }
            self.primary.copy_opts(from, to, options).await
        }
    }

    async fn rename_opts(&self, from: &Path, to: &Path, options: RenameOptions) -> Result<()> {
        // Preserve mirrored copy and delete for both destination conditions.
        self.copy_opts(
            from,
            to,
            CopyOptions {
                mode: match options.target_mode {
                    RenameTargetMode::Overwrite => CopyMode::Overwrite,
                    RenameTargetMode::Create => CopyMode::Create,
                },
                extensions: options.extensions,
            },
        )
        .await?;
        self.delete_stream(futures::stream::iter([Ok(from.clone())]).boxed())
            .try_for_each(|_| async { Ok(()) })
            .await
    }
}

async fn remove_local_directory(store: &LocalFileSystem, location: &Path) -> Result<()> {
    // Use a valid file name to map directory paths that may end in #<digits>.
    let path = location.clone().join("__lancedb_directory__");
    let path = object_store::path::Path::parse(path.as_ref())
        .map_err(|source| from_error(object_store::Error::InvalidPath { source }))?;
    let mut directory = store.path_to_filesystem(&path).map_err(from_error)?;
    directory.pop();
    let Err(source) = tokio::fs::remove_dir(&directory).await else {
        return Ok(());
    };
    match source.kind() {
        // A same-stem file or children present only in the mirror can keep
        // this path occupied after the primary's file deletions.
        ErrorKind::NotFound | ErrorKind::NotADirectory | ErrorKind::DirectoryNotEmpty => Ok(()),
        _ => Err(Error::Generic {
            store: "MirroringObjectStore",
            source: Box::new(source),
        }),
    }
}

#[derive(Debug)]
pub struct MirroringUpload {
    primary: Box<dyn MultipartUpload>,
    secondary: Box<dyn MultipartUpload>,
}

#[async_trait]
impl MultipartUpload for MirroringUpload {
    fn put_part(&mut self, data: PutPayload) -> UploadPart {
        let put_primary = self.primary.put_part(data.clone());
        let put_secondary = self.secondary.put_part(data);
        Box::pin(put_secondary.and_then(|_| put_primary))
    }

    async fn complete(&mut self) -> Result<PutResult> {
        self.secondary.complete().await?;
        self.primary.complete().await
    }

    async fn abort(&mut self) -> Result<()> {
        let secondary = self.secondary.abort().await;
        let primary = self.primary.abort().await;
        primary?;
        secondary
    }
}

#[derive(Debug)]
pub struct MirroringObjectStoreWrapper {
    secondary: Arc<dyn StorageBackend>,
    local_secondary: Option<Arc<LocalFileSystem>>,
}

impl MirroringObjectStoreWrapper {
    /// Mirror object writes and file deletes. Directory marker deletes go to the primary.
    pub fn new(secondary: Arc<dyn object_store::ObjectStore>) -> Self {
        Self::from_backend(from_object_store(secondary))
    }

    fn from_backend(secondary: Arc<dyn StorageBackend>) -> Self {
        Self {
            secondary,
            local_secondary: None,
        }
    }

    pub fn new_local(secondary: LocalFileSystem) -> Self {
        let secondary = Arc::new(secondary);
        Self {
            secondary: from_object_store(secondary.clone()),
            local_secondary: Some(secondary),
        }
    }
}

impl BackendWrapper for MirroringObjectStoreWrapper {
    fn wrap(
        &self,
        _store_prefix: &str,
        primary: Arc<dyn StorageBackend>,
    ) -> Arc<dyn StorageBackend> {
        Arc::new(MirroringObjectStore {
            primary,
            secondary: self.secondary.clone(),
            secondary_directories: None,
        })
    }

    fn wrap_directory_removal(
        &self,
        _store_prefix: &str,
        directory_store: Arc<dyn StorageBackend>,
    ) -> Arc<dyn StorageBackend> {
        let Some(local_secondary) = &self.local_secondary else {
            // An opaque secondary only exposes file deletes.
            return directory_store;
        };
        Arc::new(MirroringObjectStore {
            primary: directory_store,
            secondary: self.secondary.clone(),
            secondary_directories: Some(local_secondary.clone()),
        })
    }
}

// windows pathing can't be simply concatenated
#[cfg(all(test, not(windows)))]
mod test {
    use super::*;

    use lance::{dataset::WriteParams, io::StorageParams};
    use lance_testing::datagen::{BatchGenerator, IncrementingInt32, RandomVector};
    use object_store::memory::InMemory;
    use std::time::Duration;
    use tempfile;

    use crate::{
        connect,
        query::{ExecutableQuery, QueryBase},
        table::WriteOptions,
    };

    #[derive(Debug)]
    struct EvictBeforeCopyStore {
        inner: Arc<dyn StorageBackend>,
    }

    impl std::fmt::Display for EvictBeforeCopyStore {
        fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
            write!(f, "EvictBeforeCopyStore")
        }
    }

    #[async_trait]
    impl StorageBackend for EvictBeforeCopyStore {
        async fn put_opts(
            &self,
            location: &Path,
            payload: PutPayload,
            options: PutOptions,
        ) -> Result<PutResult> {
            self.inner.put_opts(location, payload, options).await
        }

        async fn put_multipart_opts(
            &self,
            location: &Path,
            options: PutMultipartOptions,
        ) -> Result<Box<dyn MultipartUpload>> {
            self.inner.put_multipart_opts(location, options).await
        }

        async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
            self.inner.get_opts(location, options).await
        }

        async fn get_ranges(&self, path: &Path, ranges: &[Range<u64>]) -> Result<Vec<Bytes>> {
            self.inner.get_ranges(path, ranges).await
        }

        fn delete_stream(
            &self,
            locations: BoxStream<'static, Result<Path>>,
        ) -> BoxStream<'static, Result<Path>> {
            self.inner.delete_stream(locations)
        }

        fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
            self.inner.list(prefix)
        }

        async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        fn list_with_offset(
            &self,
            prefix: Option<&Path>,
            offset: &Path,
        ) -> BoxStream<'static, Result<ObjectMeta>> {
            self.inner.list_with_offset(prefix, offset)
        }

        async fn list_paginated(
            &self,
            prefix: Option<&str>,
            options: PaginatedListOptions,
        ) -> Result<PaginatedListResult> {
            self.inner.list_paginated(prefix, options).await
        }

        async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
            self.inner.delete(from).await?;
            self.inner.copy_opts(from, to, options).await
        }

        async fn rename_opts(&self, from: &Path, to: &Path, options: RenameOptions) -> Result<()> {
            self.inner.rename_opts(from, to, options).await
        }
    }

    #[tokio::test]
    async fn test_copy_when_source_is_missing_from_secondary() {
        let primary_dir = tempfile::tempdir().unwrap();
        let secondary_dir = tempfile::tempdir().unwrap();
        let primary: Arc<dyn StorageBackend> = from_object_store(Arc::new(
            LocalFileSystem::new_with_prefix(primary_dir.path()).unwrap(),
        ));
        let secondary: Arc<dyn StorageBackend> = from_object_store(Arc::new(
            LocalFileSystem::new_with_prefix(secondary_dir.path()).unwrap(),
        ));
        let store = MirroringObjectStoreWrapper::from_backend(secondary.clone())
            .wrap("test", primary.clone());
        let staging = Path::from("_versions/1.manifest-staging");
        let finalized = Path::from("_versions/1.manifest");

        primary
            .put(&staging, "manifest contents".into())
            .await
            .unwrap();

        tokio::time::timeout(Duration::from_secs(5), store.copy(&staging, &finalized))
            .await
            .expect("copy should not hang when the secondary source is missing")
            .unwrap();

        let copied = primary
            .get(&finalized)
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        assert_eq!(copied, "manifest contents");
        assert!(matches!(
            secondary.head(&finalized).await,
            Err(Error::NotFound { .. })
        ));
    }

    #[tokio::test]
    async fn test_copy_when_secondary_source_disappears_after_head() {
        let primary: Arc<dyn StorageBackend> = from_object_store(Arc::new(InMemory::new()));
        let secondary_inner: Arc<dyn StorageBackend> = from_object_store(Arc::new(InMemory::new()));
        let secondary: Arc<dyn StorageBackend> = Arc::new(EvictBeforeCopyStore {
            inner: secondary_inner.clone(),
        });
        let store =
            MirroringObjectStoreWrapper::from_backend(secondary).wrap("test", primary.clone());
        let staging = Path::from("_versions/1.manifest-staging");
        let finalized = Path::from("_versions/1.manifest");

        primary
            .put(&staging, "manifest contents".into())
            .await
            .unwrap();
        secondary_inner
            .put(&staging, "manifest contents".into())
            .await
            .unwrap();

        store.copy(&staging, &finalized).await.unwrap();

        let copied = primary
            .get(&finalized)
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        assert_eq!(copied, "manifest contents");
        assert!(matches!(
            secondary_inner.head(&finalized).await,
            Err(Error::NotFound { .. })
        ));
    }

    #[tokio::test]
    async fn test_mirror_directory_removal() {
        let secondary_root = tempfile::tempdir().unwrap();
        let secondary = LocalFileSystem::new_with_prefix(secondary_root.path()).unwrap();
        let wrapper = MirroringObjectStoreWrapper::new_local(secondary);
        let primary = from_object_store(Arc::new(InMemory::new()));
        let files = wrapper.wrap("test", primary.clone());
        let same_stem = Path::from("table.lance/same-stem");
        files.put(&same_stem, "contents".into()).await.unwrap();

        let empty = Path::parse("table.lance/empty#42").unwrap();
        let empty_dir = secondary_root.path().join(empty.as_ref());
        std::fs::create_dir_all(&empty_dir).unwrap();
        let missing = Path::from("table.lance/missing");

        // The primary directory view stores markers independently of file keys.
        let primary_markers = from_object_store(Arc::new(InMemory::new()));
        let directories = wrapper.wrap_directory_removal("test", primary_markers.clone());
        for directory in [&same_stem, &empty, &missing] {
            primary_markers.put(directory, "".into()).await.unwrap();
            directories.delete(directory).await.unwrap();
            assert!(matches!(
                primary_markers.head(directory).await,
                Err(Error::NotFound { .. })
            ));
        }
        assert!(!empty_dir.try_exists().unwrap());
        let mirrored_file = secondary_root.path().join(same_stem.as_ref());
        assert_eq!(std::fs::read(&mirrored_file).unwrap(), b"contents");
        let primary_file = primary
            .get(&same_stem)
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        assert_eq!(primary_file, "contents");

        files.delete(&same_stem).await.unwrap();
        assert!(!mirrored_file.try_exists().unwrap());
        assert!(matches!(
            primary.head(&same_stem).await,
            Err(Error::NotFound { .. })
        ));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn test_mirror_directory_removal_propagates_secondary_io_error() {
        let secondary_root = tempfile::tempdir().unwrap();
        let secondary = LocalFileSystem::new_with_prefix(secondary_root.path()).unwrap();
        let wrapper = MirroringObjectStoreWrapper::new_local(secondary);
        let primary_markers = from_object_store(Arc::new(InMemory::new()));
        let directories = wrapper.wrap_directory_removal("test", primary_markers.clone());
        let marker = Path::from("loop/child");
        primary_markers.put(&marker, "".into()).await.unwrap();
        std::os::unix::fs::symlink("loop", secondary_root.path().join("loop")).unwrap();
        let directory = secondary_root.path().join(marker.as_ref());
        let expected_error = std::fs::remove_dir(&directory).unwrap_err();

        let error = directories.delete(&marker).await.unwrap_err();
        let Error::Generic { source, .. } = error else {
            panic!("Unexpected directory removal error {error}");
        };
        let source = source.downcast_ref::<std::io::Error>().unwrap();
        assert_eq!(source.raw_os_error(), expected_error.raw_os_error());
        primary_markers.head(&marker).await.unwrap();
    }

    #[tokio::test]
    async fn test_mirror_directory_removal_with_opaque_secondary() {
        let native_secondary = Arc::new(InMemory::new());
        let wrapper = MirroringObjectStoreWrapper::new(native_secondary.clone());
        let secondary = from_object_store(native_secondary);
        let primary_markers = from_object_store(Arc::new(InMemory::new()));
        let directories = wrapper.wrap_directory_removal("test", primary_markers.clone());
        let marker = Path::from("table.lance/same-stem");
        primary_markers.put(&marker, "".into()).await.unwrap();
        secondary.put(&marker, "contents".into()).await.unwrap();

        directories.delete(&marker).await.unwrap();
        assert!(matches!(
            primary_markers.head(&marker).await,
            Err(Error::NotFound { .. })
        ));
        secondary.head(&marker).await.unwrap();
    }

    #[tokio::test]
    async fn test_e2e() {
        let dir1 = tempfile::tempdir().unwrap().keep().canonicalize().unwrap();
        let dir2 = tempfile::tempdir().unwrap().keep().canonicalize().unwrap();

        let secondary_store = LocalFileSystem::new_with_prefix(dir2.to_str().unwrap()).unwrap();
        let object_store_wrapper =
            Arc::new(MirroringObjectStoreWrapper::new_local(secondary_store));

        // Exercise mirroring through Lance's object-backed filesystem provider.
        let db = connect(&format!("file-object-store://{}", dir1.display()))
            .execute()
            .await
            .unwrap();

        let mut param = WriteParams::default();
        let store_params = StorageParams {
            backend_wrappers: vec![object_store_wrapper],
            ..Default::default()
        };
        param.store_params = Some(store_params);

        let mut datagen = BatchGenerator::new();
        datagen = datagen.col(Box::<IncrementingInt32>::default());
        datagen = datagen.col(Box::new(RandomVector::default().named("vector".into())));

        let data: Box<dyn arrow_array::RecordBatchReader + Send> = Box::new(datagen.batch(100));
        let res = db
            .create_table("test", data)
            .write_options(WriteOptions {
                lance_write_params: Some(param),
            })
            .execute()
            .await;

        // leave this here for easy debugging
        let t = res.unwrap();

        assert_eq!(t.count_rows(None).await.unwrap(), 100);

        let q = t
            .query()
            .limit(10)
            .nearest_to(&[0.1, 0.1, 0.1, 0.1])
            .unwrap()
            .execute()
            .await
            .unwrap();

        let bateches = q.try_collect::<Vec<_>>().await.unwrap();
        assert_eq!(bateches.len(), 1);
        assert_eq!(bateches[0].num_rows(), 10);

        use walkdir::WalkDir;

        let primary_location = dir1.join("test.lance").canonicalize().unwrap();
        let secondary_location = dir2.join(primary_location.strip_prefix("/").unwrap());

        // Skip lance internal directories (_versions, _transactions) and manifest files
        let should_skip = |path: &std::path::Path| -> bool {
            let path_str = path.to_str().unwrap();
            path_str.contains("_latest.manifest")
                || path_str.contains("_versions")
                || path_str.contains("_transactions")
        };

        let mut primary_files: Vec<_> = WalkDir::new(&primary_location)
            .into_iter()
            .filter_entry(|e| !should_skip(e.path()))
            .filter_map(|e| e.ok())
            .map(|e| {
                e.path()
                    .strip_prefix(&primary_location)
                    .unwrap()
                    .to_path_buf()
            })
            .collect();
        primary_files.sort();

        let mut secondary_files: Vec<_> = WalkDir::new(&secondary_location)
            .into_iter()
            .filter_entry(|e| !should_skip(e.path()))
            .filter_map(|e| e.ok())
            .map(|e| {
                e.path()
                    .strip_prefix(&secondary_location)
                    .unwrap()
                    .to_path_buf()
            })
            .collect();
        secondary_files.sort();

        assert_eq!(primary_files, secondary_files, "File lists should match");
    }

    #[derive(Debug)]
    struct TrackingUpload {
        label: &'static str,
        fail_abort: bool,
        abort_calls: Arc<std::sync::atomic::AtomicUsize>,
    }

    #[async_trait]
    impl MultipartUpload for TrackingUpload {
        fn put_part(&mut self, _data: PutPayload) -> UploadPart {
            Box::pin(async { Ok(()) })
        }

        async fn complete(&mut self) -> Result<PutResult> {
            unimplemented!()
        }

        async fn abort(&mut self) -> Result<()> {
            self.abort_calls
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if self.fail_abort {
                Err(Error::Generic {
                    store: self.label,
                    source: format!("{} abort failed", self.label).into(),
                })
            } else {
                Ok(())
            }
        }
    }

    #[derive(Debug)]
    struct TrackingMultipartStore {
        label: &'static str,
        fail_init: bool,
        fail_abort: bool,
        abort_calls: Arc<std::sync::atomic::AtomicUsize>,
    }

    impl std::fmt::Display for TrackingMultipartStore {
        fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
            write!(f, "TrackingMultipartStore({})", self.label)
        }
    }

    #[async_trait]
    impl StorageBackend for TrackingMultipartStore {
        async fn put_opts(
            &self,
            _location: &Path,
            _payload: PutPayload,
            _options: PutOptions,
        ) -> Result<PutResult> {
            unimplemented!()
        }

        async fn put_multipart_opts(
            &self,
            _location: &Path,
            _options: PutMultipartOptions,
        ) -> Result<Box<dyn MultipartUpload>> {
            if self.fail_init {
                return Err(Error::Generic {
                    store: self.label,
                    source: format!("{} init failed", self.label).into(),
                });
            }
            Ok(Box::new(TrackingUpload {
                label: self.label,
                fail_abort: self.fail_abort,
                abort_calls: self.abort_calls.clone(),
            }))
        }

        async fn get_opts(&self, _location: &Path, _options: GetOptions) -> Result<GetResult> {
            unimplemented!()
        }

        async fn get_ranges(&self, _path: &Path, _ranges: &[Range<u64>]) -> Result<Vec<Bytes>> {
            unimplemented!()
        }

        fn delete_stream(
            &self,
            _locations: BoxStream<'static, Result<Path>>,
        ) -> BoxStream<'static, Result<Path>> {
            unimplemented!()
        }

        fn list(&self, _prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
            unimplemented!()
        }

        async fn list_with_delimiter(&self, _prefix: Option<&Path>) -> Result<ListResult> {
            unimplemented!()
        }

        fn list_with_offset(
            &self,
            _prefix: Option<&Path>,
            _offset: &Path,
        ) -> BoxStream<'static, Result<ObjectMeta>> {
            unimplemented!()
        }

        async fn list_paginated(
            &self,
            _prefix: Option<&str>,
            _options: PaginatedListOptions,
        ) -> Result<PaginatedListResult> {
            unimplemented!()
        }

        async fn copy_opts(&self, _from: &Path, _to: &Path, _options: CopyOptions) -> Result<()> {
            unimplemented!()
        }

        async fn rename_opts(
            &self,
            _from: &Path,
            _to: &Path,
            _options: RenameOptions,
        ) -> Result<()> {
            unimplemented!()
        }
    }

    #[tokio::test]
    async fn test_mirror_multipart_abort_always_aborts_primary() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        // Secondary abort fails, primary abort succeeds: primary must still be aborted and the
        // secondary error must still be surfaced.
        let primary_aborts = Arc::new(AtomicUsize::new(0));
        let secondary_aborts = Arc::new(AtomicUsize::new(0));
        let primary = Arc::new(TrackingMultipartStore {
            label: "primary",
            fail_init: false,
            fail_abort: false,
            abort_calls: primary_aborts.clone(),
        });
        let secondary = Arc::new(TrackingMultipartStore {
            label: "secondary",
            fail_init: false,
            fail_abort: true,
            abort_calls: secondary_aborts.clone(),
        });
        let mirror = MirroringObjectStoreWrapper::from_backend(secondary).wrap("test", primary);
        let mut upload = mirror
            .put_multipart(&Path::from("data/part.lance"))
            .await
            .unwrap();
        let err = upload.abort().await.unwrap_err();
        assert!(err.to_string().contains("secondary abort failed"), "{err}");
        assert_eq!(secondary_aborts.load(Ordering::SeqCst), 1);
        assert_eq!(primary_aborts.load(Ordering::SeqCst), 1);

        // Both aborts fail: both must be attempted and primary's error takes precedence.
        let primary_aborts = Arc::new(AtomicUsize::new(0));
        let secondary_aborts = Arc::new(AtomicUsize::new(0));
        let primary = Arc::new(TrackingMultipartStore {
            label: "primary",
            fail_init: false,
            fail_abort: true,
            abort_calls: primary_aborts.clone(),
        });
        let secondary = Arc::new(TrackingMultipartStore {
            label: "secondary",
            fail_init: false,
            fail_abort: true,
            abort_calls: secondary_aborts.clone(),
        });
        let mirror = MirroringObjectStoreWrapper::from_backend(secondary).wrap("test", primary);
        let mut upload = mirror
            .put_multipart(&Path::from("data/part.lance"))
            .await
            .unwrap();
        let err = upload.abort().await.unwrap_err();
        assert!(err.to_string().contains("primary abort failed"), "{err}");
        assert_eq!(secondary_aborts.load(Ordering::SeqCst), 1);
        assert_eq!(primary_aborts.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn test_mirror_put_multipart_aborts_secondary_when_primary_init_fails() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let primary_aborts = Arc::new(AtomicUsize::new(0));
        let secondary_aborts = Arc::new(AtomicUsize::new(0));
        let primary = Arc::new(TrackingMultipartStore {
            label: "primary",
            fail_init: true,
            fail_abort: false,
            abort_calls: primary_aborts.clone(),
        });
        let secondary = Arc::new(TrackingMultipartStore {
            label: "secondary",
            fail_init: false,
            fail_abort: false,
            abort_calls: secondary_aborts.clone(),
        });
        let mirror = MirroringObjectStoreWrapper::from_backend(secondary).wrap("test", primary);
        let err = mirror
            .put_multipart(&Path::from("data/part.lance"))
            .await
            .unwrap_err();
        assert!(err.to_string().contains("primary init failed"), "{err}");
        assert_eq!(secondary_aborts.load(Ordering::SeqCst), 1);
        assert_eq!(primary_aborts.load(Ordering::SeqCst), 0);
    }
}
