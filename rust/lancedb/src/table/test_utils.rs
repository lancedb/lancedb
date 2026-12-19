// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use super::*;

impl Table {
    pub fn new_with_handler<T>(
        name: impl Into<String>,
        handler: impl Fn(reqwest::Request) -> http::Response<T> + Clone + Send + Sync + 'static,
    ) -> Self
    where
        T: Into<reqwest::Body>,
    {
        let inner = Arc::new(crate::remote::table::RemoteTable::new_mock(
            name.into(),
            handler.clone(),
            None,
        ));
        let database = Arc::new(crate::remote::db::RemoteDatabase::new_mock(handler));
        Self {
            inner,
            database: Some(database),
            // Registry is unused.
            embedding_registry: Arc::new(MemoryRegistry::new()),
            source_collect_threshold_bytes:
                crate::table::merge::DEFAULT_SOURCE_COLLECT_THRESHOLD_BYTES,
        }
    }

    pub fn new_with_handler_and_interval<T>(
        name: impl Into<String>,
        handler: impl Fn(reqwest::Request) -> http::Response<T> + Clone + Send + Sync + 'static,
        read_consistency_interval: Option<std::time::Duration>,
    ) -> Self
    where
        T: Into<reqwest::Body>,
    {
        let inner = Arc::new(
            crate::remote::table::RemoteTable::new_mock_with_consistency_interval(
                name.into(),
                handler.clone(),
                read_consistency_interval,
            ),
        );
        let database = Arc::new(crate::remote::db::RemoteDatabase::new_mock(handler));
        Self {
            inner,
            database: Some(database),
            // Registry is unused.
            embedding_registry: Arc::new(MemoryRegistry::new()),
            source_collect_threshold_bytes:
                crate::table::merge::DEFAULT_SOURCE_COLLECT_THRESHOLD_BYTES,
        }
    }

    pub fn new_with_handler_version<T>(
        name: impl Into<String>,
        version: semver::Version,
        handler: impl Fn(reqwest::Request) -> http::Response<T> + Clone + Send + Sync + 'static,
    ) -> Self
    where
        T: Into<reqwest::Body>,
    {
        let inner = Arc::new(crate::remote::table::RemoteTable::new_mock(
            name.into(),
            handler.clone(),
            Some(version),
        ));
        let database = Arc::new(crate::remote::db::RemoteDatabase::new_mock(handler));
        Self {
            inner,
            database: Some(database),
            // Registry is unused.
            embedding_registry: Arc::new(MemoryRegistry::new()),
            source_collect_threshold_bytes:
                crate::table::merge::DEFAULT_SOURCE_COLLECT_THRESHOLD_BYTES,
        }
    }

    pub fn new_with_handler_and_config<T>(
        name: impl Into<String>,
        handler: impl Fn(reqwest::Request) -> http::Response<T> + Clone + Send + Sync + 'static,
        config: crate::remote::ClientConfig,
    ) -> Self
    where
        T: Into<reqwest::Body>,
    {
        let inner = Arc::new(crate::remote::table::RemoteTable::new_mock_with_config(
            name.into(),
            handler.clone(),
            config.clone(),
        ));
        let database = Arc::new(crate::remote::db::RemoteDatabase::new_mock_with_config(
            handler, config,
        ));
        Self {
            inner,
            database: Some(database),
            // Registry is unused.
            embedding_registry: Arc::new(MemoryRegistry::new()),
            source_collect_threshold_bytes:
                crate::table::merge::DEFAULT_SOURCE_COLLECT_THRESHOLD_BYTES,
        }
    }

    pub fn new_with_handler_version_and_config<T>(
        name: impl Into<String>,
        version: semver::Version,
        handler: impl Fn(reqwest::Request) -> http::Response<T> + Clone + Send + Sync + 'static,
        config: crate::remote::ClientConfig,
    ) -> Self
    where
        T: Into<reqwest::Body>,
    {
        let inner = Arc::new(
            crate::remote::table::RemoteTable::new_mock_with_version_and_config(
                name.into(),
                handler.clone(),
                Some(version),
                config.clone(),
            ),
        );
        let database = Arc::new(crate::remote::db::RemoteDatabase::new_mock_with_config(
            handler, config,
        ));
        Self {
            inner,
            database: Some(database),
            // Registry is unused.
            embedding_registry: Arc::new(MemoryRegistry::new()),
            source_collect_threshold_bytes:
                crate::table::merge::DEFAULT_SOURCE_COLLECT_THRESHOLD_BYTES,
        }
    }
}
