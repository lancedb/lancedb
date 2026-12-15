// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::sync::Arc;

use lance::dataset::ReadParams;

/// Applies a connection [`lance::session::Session`] to `read_params`, preserving
/// custom cache sizes unless an explicit `session` was already provided.
pub fn apply_session_to_read_params(
    read_params: &mut ReadParams,
    session: Arc<lance::session::Session>,
) {
    if read_params.session.is_some() {
        return;
    }
    let defaults = ReadParams::default();
    if read_params.index_cache_size_bytes != defaults.index_cache_size_bytes
        || read_params.metadata_cache_size_bytes != defaults.metadata_cache_size_bytes
    {
        let mut table_session = lance::session::Session::new(
            read_params.index_cache_size_bytes,
            read_params.metadata_cache_size_bytes,
            session.store_registry(),
        )
        .with_unregistered_external_blob_policy(session.unregistered_external_blob_policy());
        if let Some(df_session) = session.datafusion_session() {
            table_session = table_session.with_datafusion_session(df_session.clone());
        }
        read_params.session(Arc::new(table_session));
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
}
