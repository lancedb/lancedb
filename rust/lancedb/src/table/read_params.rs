// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::sync::Arc;

use lance::dataset::ReadParams;

use crate::database::OpenTableRequest;

const ASSUMED_INDEX_ENTRY_SIZE_BYTES: usize = 20 * 1024 * 1024;

fn resolved_cache_capacity(
    override_bytes: Option<usize>,
    parent_capacity: Option<u64>,
    fallback_default: usize,
) -> usize {
    override_bytes.unwrap_or_else(|| {
        parent_capacity
            .map(|bytes| usize::try_from(bytes).unwrap_or(usize::MAX))
            .unwrap_or(fallback_default)
    })
}

/// Derives an isolated table-scoped session from `parent` with the requested
/// cache overrides while retaining resource limits and runtime configuration.
pub fn derive_scoped_session(
    parent: &lance::session::Session,
    index_cache_size_bytes: Option<usize>,
    metadata_cache_size_bytes: Option<usize>,
) -> Arc<lance::session::Session> {
    let parent_diag = parent.cache_diagnostics();
    let defaults = ReadParams::default();
    let index_capacity = resolved_cache_capacity(
        index_cache_size_bytes,
        parent_diag.index.backend.capacity_bytes,
        defaults.index_cache_size_bytes,
    );
    let metadata_capacity = resolved_cache_capacity(
        metadata_cache_size_bytes,
        parent_diag.metadata.backend.capacity_bytes,
        defaults.metadata_cache_size_bytes,
    );
    let scoped = parent.with_cache_identity(None);
    if let Err(err) = scoped.set_index_cache_capacity(index_capacity) {
        log::warn!("failed to set scoped index cache capacity: {err}");
    }
    if let Err(err) = scoped.set_metadata_cache_capacity(metadata_capacity) {
        log::warn!("failed to set scoped metadata cache capacity: {err}");
    }
    Arc::new(scoped)
}

#[derive(Clone, Copy, Debug, Default)]
pub struct CacheSizeOverrides {
    pub index: Option<usize>,
    pub metadata: Option<usize>,
}

impl CacheSizeOverrides {
    pub fn merge(&mut self, index: Option<usize>, metadata: Option<usize>) {
        if index.is_some() {
            self.index = index;
        }
        if metadata.is_some() {
            self.metadata = metadata;
        }
    }

    pub fn apply(
        self,
        request: &mut OpenTableRequest,
        parent_session: Option<&lance::session::Session>,
    ) {
        if self.index.is_none() && self.metadata.is_none() {
            return;
        }
        let defaults = ReadParams::default();
        let read_params = request
            .lance_read_params
            .get_or_insert_with(Default::default);
        #[allow(deprecated)]
        let deprecated_index = request
            .index_cache_size
            .map(|n| (n as usize).saturating_mul(ASSUMED_INDEX_ENTRY_SIZE_BYTES));
        let effective_index = self.index.or(deprecated_index).or_else(|| {
            (read_params.index_cache_size_bytes != defaults.index_cache_size_bytes)
                .then_some(read_params.index_cache_size_bytes)
        });
        let effective_metadata = self.metadata.or_else(|| {
            (read_params.metadata_cache_size_bytes != defaults.metadata_cache_size_bytes)
                .then_some(read_params.metadata_cache_size_bytes)
        });
        if let Some(bytes) = effective_index {
            read_params.index_cache_size_bytes(bytes);
        }
        if let Some(bytes) = effective_metadata {
            read_params.metadata_cache_size_bytes(bytes);
        }
        if read_params.session.is_none()
            && let Some(parent) = parent_session
        {
            read_params.session(derive_scoped_session(
                parent,
                effective_index,
                effective_metadata,
            ));
        }
    }
}

/// Resolves [`ReadParams`] for opening a table, applying the deprecated
/// `index_cache_size` entry count unless `lance_read_params` already specifies
/// an explicit `session` or non-default `index_cache_size_bytes`.
pub fn resolve_open_table_read_params(
    lance_read_params: Option<ReadParams>,
    index_cache_size: Option<u32>,
) -> ReadParams {
    let defaults = ReadParams::default();
    let mut read_params = lance_read_params.unwrap_or_default();
    if let Some(index_cache_size) = index_cache_size
        && read_params.session.is_none()
        && read_params.index_cache_size_bytes == defaults.index_cache_size_bytes
    {
        #[allow(deprecated)]
        read_params.index_cache_size(index_cache_size as usize);
    }
    read_params
}

/// Applies a connection [`lance::session::Session`] to `read_params`, deriving
/// an isolated table-scoped session when custom cache sizes are requested while
/// retaining the connection session's resource limits and runtime configuration.
pub fn apply_session_to_read_params(
    read_params: &mut ReadParams,
    session: Arc<lance::session::Session>,
) {
    if read_params.session.is_some() {
        return;
    }
    let defaults = ReadParams::default();
    let index_override = (read_params.index_cache_size_bytes != defaults.index_cache_size_bytes)
        .then_some(read_params.index_cache_size_bytes);
    let metadata_override = (read_params.metadata_cache_size_bytes
        != defaults.metadata_cache_size_bytes)
        .then_some(read_params.metadata_cache_size_bytes);
    if index_override.is_some() || metadata_override.is_some() {
        read_params.session(derive_scoped_session(
            session.as_ref(),
            index_override,
            metadata_override,
        ));
    } else {
        read_params.session(session);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use lance::session::{Session, UnregisteredExternalBlobPolicy};

    #[test]
    fn test_apply_session_to_read_params() {
        let store_registry = Arc::new(lance::io::ObjectStoreRegistry::default());
        let base_session = Arc::new(
            Session::new(1024, 2048, store_registry.clone())
                .with_unregistered_external_blob_policy(UnregisteredExternalBlobPolicy::Deny),
        );

        let mut default_params = ReadParams::default();
        apply_session_to_read_params(&mut default_params, base_session.clone());
        assert!(Arc::ptr_eq(
            default_params.session.as_ref().unwrap(),
            &base_session
        ));

        let mut custom_params = ReadParams::default();
        custom_params.index_cache_size_bytes(0);
        apply_session_to_read_params(&mut custom_params, base_session.clone());
        let custom_session = custom_params.session.as_ref().unwrap();
        assert!(!Arc::ptr_eq(custom_session, &base_session));
        assert!(Arc::ptr_eq(
            &custom_session.store_registry(),
            &store_registry
        ));
        assert_eq!(
            custom_session.unregistered_external_blob_policy(),
            UnregisteredExternalBlobPolicy::Deny
        );
        let custom_diag = custom_session.cache_diagnostics();
        assert_eq!(custom_diag.index.backend.capacity_bytes, Some(0));
        assert_eq!(custom_diag.index.backend.enabled, Some(false));
        assert_eq!(custom_diag.metadata.backend.capacity_bytes, Some(2048));
        assert_eq!(custom_diag.metadata.backend.enabled, Some(true));

        let mut enabled_params = ReadParams::default();
        enabled_params.index_cache_size_bytes(4096);
        apply_session_to_read_params(&mut enabled_params, base_session.clone());
        let enabled_diag = enabled_params.session.as_ref().unwrap().cache_diagnostics();
        assert_eq!(enabled_diag.index.backend.capacity_bytes, Some(4096));
        assert_eq!(enabled_diag.index.backend.enabled, Some(true));
        assert_eq!(enabled_diag.metadata.backend.capacity_bytes, Some(2048));
        assert_eq!(enabled_diag.metadata.backend.enabled, Some(true));

        let explicit_session = Arc::new(Session::default());
        let mut explicit_params = ReadParams::default();
        explicit_params.index_cache_size_bytes(0);
        explicit_params.session(explicit_session.clone());
        apply_session_to_read_params(&mut explicit_params, base_session);
        assert!(Arc::ptr_eq(
            explicit_params.session.as_ref().unwrap(),
            &explicit_session
        ));
    }

    #[test]
    fn explicit_cache_overrides_on_disabled_session() {
        let default_index_bytes = ReadParams::default().index_cache_size_bytes;
        let disabled = Session::new(0, 0, Arc::new(lance::io::ObjectStoreRegistry::default()));

        let mut index_only_req = OpenTableRequest {
            name: "t".to_string(),
            namespace_path: vec![],
            index_cache_size: None,
            lance_read_params: None,
            location: None,
            namespace_client: None,
            managed_versioning: None,
        };
        CacheSizeOverrides {
            index: Some(default_index_bytes),
            metadata: None,
        }
        .apply(&mut index_only_req, Some(&disabled));
        let index_diag = index_only_req
            .lance_read_params
            .as_ref()
            .unwrap()
            .session
            .as_ref()
            .unwrap()
            .cache_diagnostics();
        assert_eq!(
            index_diag.index.backend.capacity_bytes,
            Some(default_index_bytes as u64)
        );
        assert_eq!(index_diag.index.backend.enabled, Some(true));
        assert_eq!(index_diag.metadata.backend.capacity_bytes, Some(0));
        assert_eq!(index_diag.metadata.backend.enabled, Some(false));

        let mut metadata_only_req = OpenTableRequest {
            name: "t".to_string(),
            namespace_path: vec![],
            index_cache_size: None,
            lance_read_params: None,
            location: None,
            namespace_client: None,
            managed_versioning: None,
        };
        CacheSizeOverrides {
            index: None,
            metadata: Some(4096),
        }
        .apply(&mut metadata_only_req, Some(&disabled));
        let meta_diag = metadata_only_req
            .lance_read_params
            .as_ref()
            .unwrap()
            .session
            .as_ref()
            .unwrap()
            .cache_diagnostics();
        assert_eq!(meta_diag.index.backend.capacity_bytes, Some(0));
        assert_eq!(meta_diag.index.backend.enabled, Some(false));
        assert_eq!(meta_diag.metadata.backend.capacity_bytes, Some(4096));
        assert_eq!(meta_diag.metadata.backend.enabled, Some(true));

        let mut both_req = OpenTableRequest {
            name: "t".to_string(),
            namespace_path: vec![],
            index_cache_size: None,
            lance_read_params: None,
            location: None,
            namespace_client: None,
            managed_versioning: None,
        };
        CacheSizeOverrides {
            index: Some(default_index_bytes),
            metadata: Some(4096),
        }
        .apply(&mut both_req, Some(&disabled));
        let both_diag = both_req
            .lance_read_params
            .as_ref()
            .unwrap()
            .session
            .as_ref()
            .unwrap()
            .cache_diagnostics();
        assert_eq!(
            both_diag.index.backend.capacity_bytes,
            Some(default_index_bytes as u64)
        );
        assert_eq!(both_diag.index.backend.enabled, Some(true));
        assert_eq!(both_diag.metadata.backend.capacity_bytes, Some(4096));
        assert_eq!(both_diag.metadata.backend.enabled, Some(true));
    }

    #[tokio::test]
    async fn scoped_cache_retains_connection_resource_limits() {
        use tokio::io::AsyncWriteExt;

        let original = Arc::new(
            Session::default()
                .with_read_memory_limit(1024)
                .with_spill_store(Arc::new(
                    lance_io::spill::LocalSpillStore::with_cap(0).unwrap(),
                ))
                .with_datafusion_session(datafusion::execution::context::SessionContext::new()),
        );
        let mut params = ReadParams::default();
        params.index_cache_size_bytes(0);
        apply_session_to_read_params(&mut params, original.clone());
        let scoped = params.session.unwrap();

        let (mut parent_writer, _parent_spill) = original.spill_store().new_spill().await.unwrap();
        assert!(parent_writer.write_all(b"x").await.is_err());
        let (mut scoped_writer, _scoped_spill) = scoped.spill_store().new_spill().await.unwrap();
        let scoped_spill_is_capped = scoped_writer.write_all(b"x").await.is_err();
        assert_eq!(
            (scoped.read_budget().is_some(), scoped_spill_is_capped),
            (true, true),
        );
        assert!(Arc::ptr_eq(
            scoped.read_budget().unwrap(),
            original.read_budget().unwrap(),
        ));
        assert!(scoped.datafusion_session().is_some());
    }
}
