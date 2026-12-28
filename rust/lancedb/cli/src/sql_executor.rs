// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use crate::dml_result::DmlResult;
use anyhow::Result;
use arrow_array::RecordBatch;
use async_trait::async_trait;

#[async_trait]
pub trait SqlQueryExecutor: Send + Sync {
    /// Execute a SQL query and return a structured result.
    async fn execute_query(&mut self, query: &str) -> Result<SqlResult>;

    /// Check if the executor is connected and ready
    async fn is_connected(&self) -> bool;

    /// Get the connection info for display purposes
    fn connection_info(&self) -> Option<String>;

    /// Connect to the server. `server_url` may carry an `http://` or `https://`
    /// scheme; a bare `host:port` is treated as plaintext.
    async fn connect(&mut self, server_url: &str) -> Result<()>;

    /// Set the current database
    fn set_database(&mut self, database: String);
}

/// Result of a SQL execution
#[derive(Debug)]
pub enum SqlResult {
    /// Query returned data
    Query(Vec<RecordBatch>),
    /// DML result (INSERT, DELETE, UPDATE)
    Dml(DmlResult),
    /// DDL statement (CREATE, DROP, etc.) completed
    Success,
}

impl From<Vec<RecordBatch>> for SqlResult {
    fn from(batches: Vec<RecordBatch>) -> Self {
        let mut non_empty = batches.iter().filter(|b| b.num_rows() > 0);
        match (non_empty.next(), non_empty.next()) {
            (Some(batch), None) if batches.iter().all(|b| b.schema() == batch.schema()) => {
                match DmlResult::try_from_batch(batch) {
                    Some(dml) => Self::Dml(dml),
                    None => Self::Query(batches),
                }
            }
            _ => Self::Query(batches),
        }
    }
}

/// SQL execution through the public SDK's asynchronous query lifecycle.
pub struct SdkSqlExecutor {
    connection: Option<lancedb::Connection>,
    server_url: String,
    database: String,
    authentication: crate::server_config::Authentication,
    tls: crate::server_config::TlsOptions,
    azure_storage_account_name: Option<String>,
    connect_timeout: std::time::Duration,
}

impl SdkSqlExecutor {
    pub(crate) fn from_connection(conn: &crate::server_config::ResolvedConnection) -> Self {
        let mut executor =
            Self::new_with_authentication(String::new(), conn.authentication.clone())
                .with_tls(conn.tls.clone());
        executor.azure_storage_account_name = conn.azure_storage_account_name.clone();
        executor.connect_timeout = conn.connect_timeout;
        executor
    }

    pub fn new_with_authentication(
        server_url: String,
        authentication: crate::server_config::Authentication,
    ) -> Self {
        Self {
            connection: None,
            server_url,
            database: "test".into(),
            authentication,
            tls: Default::default(),
            azure_storage_account_name: None,
            connect_timeout: std::time::Duration::from_secs(
                crate::server_config::DEFAULT_CONNECT_TIMEOUT_SECS,
            ),
        }
    }

    pub fn new_with_api_key(server_url: String, api_key: String) -> Self {
        Self::new_with_authentication(
            server_url,
            crate::server_config::Authentication::ApiKey(api_key),
        )
    }

    pub fn with_tls(mut self, tls: crate::server_config::TlsOptions) -> Self {
        self.tls = tls;
        self
    }
}

#[async_trait]
impl SqlQueryExecutor for SdkSqlExecutor {
    async fn execute_query(&mut self, query: &str) -> Result<SqlResult> {
        use futures::TryStreamExt;
        let connection = self
            .connection
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("Flight SQL client not connected"))?;
        let mut builder = connection.execute_query_async(query);
        if let Ok(namespace) = std::env::var("LANCEDB_NAMESPACE_PATH") {
            builder = builder.default_namespace_path(namespace.split('$'));
        }
        let query = builder.execute().await?;
        let reader = query.reader().await?;
        let schema = reader.schema();
        let mut batches: Vec<RecordBatch> = reader.try_collect().await?;
        if batches.is_empty() {
            // Flight can send a schema without sending any record batches.
            batches.push(RecordBatch::new_empty(schema));
        }
        Ok(batches.into())
    }

    async fn is_connected(&self) -> bool {
        self.connection.is_some()
    }

    fn connection_info(&self) -> Option<String> {
        self.connection
            .as_ref()
            .map(|_| format!("Connected to {}", self.server_url))
    }

    async fn connect(&mut self, server_url: &str) -> Result<()> {
        use crate::server_config::{parse_grpc_endpoint, Authentication, DEFAULT_SQL_PORT};
        self.connection = None;
        self.server_url = server_url.to_owned();
        let endpoint = parse_grpc_endpoint(server_url, DEFAULT_SQL_PORT)?.url();
        let mut builder = lancedb::connect(&format!("db://{}", self.database))
            .region("self-hosted")
            .sql_host_override(&endpoint);
        builder = match &self.authentication {
            Authentication::ApiKey(key) => builder.api_key(key),
            _ => builder.api_key(""),
        };
        if let Some(account) = &self.azure_storage_account_name {
            builder = builder.storage_option("azure_storage_account_name", account);
        }
        let mut config =
            crate::lancedb_client_config(&self.tls, &self.authentication).unwrap_or_default();
        // The SDK bounds the TCP/TLS connect and its reply check by this
        // timeout. The CLI bounds both together by `connect_timeout` below, so
        // give the SDK a little more and the CLI's error, which names the
        // setting, is the one reported.
        config.timeout_config.connect_timeout =
            Some(self.connect_timeout + std::time::Duration::from_secs(1));
        builder = builder.client_config(config);
        let timeout = self.connect_timeout;
        let connection = tokio::time::timeout(timeout, async {
            let connection = builder.execute().await?;
            connection.check_sql_connection().await?;
            Ok::<_, anyhow::Error>(connection)
        })
        .await
        .map_err(|_| crate::client::ConnectCheckTimeout { timeout })??;
        self.connection = Some(connection);
        Ok(())
    }

    fn set_database(&mut self, database: String) {
        if self.database != database {
            self.connection = None;
        }
        self.database = database;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dml_result::DmlOperation;

    #[test]
    fn test_sql_result_from_single_dml_batch() {
        let dml = DmlResult::new("users", DmlOperation::Insert, 5, 2);
        match SqlResult::from(vec![dml.to_record_batch()]) {
            SqlResult::Dml(actual) => assert_eq!(actual, dml),
            other => panic!("expected SqlResult::Dml, got {other:?}"),
        }
    }

    #[test]
    fn test_sql_result_from_leading_and_trailing_empty_dml_batches() {
        let dml = DmlResult::new("users", DmlOperation::Update, 3, 4);
        let dml_batch = dml.to_record_batch();
        let empty = RecordBatch::new_empty(dml_batch.schema());

        match SqlResult::from(vec![empty.clone(), dml_batch.clone()]) {
            SqlResult::Dml(actual) => assert_eq!(actual, dml),
            other => panic!("expected SqlResult::Dml with leading empty batch, got {other:?}"),
        }

        match SqlResult::from(vec![dml_batch, empty]) {
            SqlResult::Dml(actual) => assert_eq!(actual, dml),
            other => panic!("expected SqlResult::Dml with trailing empty batch, got {other:?}"),
        }
    }

    #[test]
    fn test_sql_result_from_multi_batch_query_with_dml_like_first_batch_stays_query() {
        let batch1 = DmlResult::new("users", DmlOperation::Insert, 1, 1).to_record_batch();
        let batch2 = DmlResult::new("users", DmlOperation::Delete, 2, 2).to_record_batch();

        match SqlResult::from(vec![batch1, batch2]) {
            SqlResult::Query(batches) => {
                assert_eq!(batches.len(), 2);
                assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 2);
            }
            other => panic!("expected multi-batch result to stay SqlResult::Query, got {other:?}"),
        }
    }

    #[test]
    fn test_sql_result_from_empty_batches_stays_query() {
        let empty = RecordBatch::new_empty(
            DmlResult::new("users", DmlOperation::Insert, 1, 1)
                .to_record_batch()
                .schema(),
        );
        assert!(matches!(SqlResult::from(vec![]), SqlResult::Query(b) if b.is_empty()));
        assert!(matches!(SqlResult::from(vec![empty]), SqlResult::Query(b) if b.len() == 1));
    }
}
