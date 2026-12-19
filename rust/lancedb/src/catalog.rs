// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

//! Catalogs manage databases at the server root. Storage integrations belong to databases.
//!
//! ```
//! # #[cfg(feature = "remote")]
//! # async fn example() -> lancedb::Result<()> {
//! let catalog = lancedb::connect_catalog("https://my-server.example")
//!     .api_key("my-api-key")
//!     .execute().await?;
//! let database = catalog.create_database("analytics").await?;
//! # Ok(())
//! # }
//! ```

use std::collections::HashSet;
use std::fmt;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use futures::future::BoxFuture;
use futures::{FutureExt, Stream};

use crate::connection::Connection;
use crate::database::Database;
use crate::embeddings::{EmbeddingRegistry, MemoryRegistry};
use crate::{Error, Result};

/// Options for creating a database. By default an existing name is an error.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct CreateDatabaseRequest {
    /// Logical database name, including any literal slashes.
    pub name: String,
    /// Open the existing database if it is already registered.
    pub exist_ok: bool,
}

impl CreateDatabaseRequest {
    /// Initialize a request with the default behavior.
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            exist_ok: false,
        }
    }

    /// Open an existing database instead of failing if its name already exists.
    pub fn exist_ok(mut self, value: bool) -> Self {
        self.exist_ok = value;
        self
    }
}

impl<T: Into<String>> From<T> for CreateDatabaseRequest {
    fn from(name: T) -> Self {
        Self::new(name)
    }
}

/// Options for database deletion. The database must be empty unless `cascade` is set.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct DropDatabaseRequest {
    /// Logical database name, including any literal slashes.
    pub name: String,
    /// Succeed if the database is absent.
    pub ignore_missing: bool,
    /// Drop everything in the database first.
    pub cascade: bool,
}

impl DropDatabaseRequest {
    /// Initialize a request with the default behavior.
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            ignore_missing: false,
            cascade: false,
        }
    }

    /// Succeed when the database does not exist.
    pub fn ignore_missing(mut self, value: bool) -> Self {
        self.ignore_missing = value;
        self
    }

    /// Drop every table, view, function, secret and namespace in the database first. The
    /// server cleans up their storage in the background, and the name stays taken until then.
    pub fn cascade(mut self, value: bool) -> Self {
        self.cascade = value;
        self
    }
}

impl<T: Into<String>> From<T> for DropDatabaseRequest {
    fn from(name: T) -> Self {
        Self::new(name)
    }
}

/// Pagination options for listing databases.
#[derive(Clone, Debug, Default)]
#[non_exhaustive]
pub struct ListDatabasesRequest {
    /// Maximum number of names to return. None uses the server default.
    pub limit: Option<u32>,
    /// Opaque continuation token from a previous response. None starts a listing.
    pub page_token: Option<String>,
}

impl ListDatabasesRequest {
    /// Set the maximum page size (1 through 2147483647).
    pub fn limit(mut self, limit: u32) -> Self {
        self.limit = Some(limit);
        self
    }
    /// Resume a listing from an opaque continuation token.
    pub fn page_token(mut self, token: impl Into<String>) -> Self {
        self.page_token = Some(token.into());
        self
    }
}

/// One page of database names, relative to the catalog.
#[derive(Clone, Debug, Default)]
pub struct ListDatabasesResponse {
    /// Logical database names on this page.
    pub databases: Vec<String>,
    /// None indicates the end of the listing.
    pub page_token: Option<String>,
}

/// A lazy stream of database names with inspectable pagination state.
///
/// The continuation token advances when a page is fetched, so resuming from it
/// skips any names still cached in this stream. Drain the cache before saving a
/// token if those names must be included. Errors terminate the stream; the token
/// for the failed request remains available for resuming with a new stream.
pub struct DatabaseNames {
    catalog: Arc<dyn Catalog>,
    names: std::vec::IntoIter<String>,
    page_token: Option<String>,
    page_limit: Option<u32>,
    done: bool,
    seen_tokens: HashSet<String>,
    pending: Option<BoxFuture<'static, Result<ListDatabasesResponse>>>,
}

impl DatabaseNames {
    /// Number of names available without another REST request.
    pub fn num_page_results(&self) -> usize {
        self.names.len()
    }

    /// Token for the next REST request, or `None` after the last page is fetched.
    ///
    /// Before the first request, returns the supplied starting token (`None`
    /// means start from the beginning). A final page can still have cached names.
    pub fn page_token(&self) -> Option<&str> {
        self.page_token.as_deref()
    }
}

impl Stream for DatabaseNames {
    type Item = Result<String>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        loop {
            if let Some(name) = this.names.next() {
                return Poll::Ready(Some(Ok(name)));
            }
            if this.done {
                return Poll::Ready(None);
            }
            let pending = this.pending.get_or_insert_with(|| {
                let catalog = this.catalog.clone();
                let request = ListDatabasesRequest {
                    page_token: this.page_token.clone(),
                    limit: this.page_limit,
                };
                async move { catalog.list_databases(request).await }.boxed()
            });
            let response = futures::ready!(pending.as_mut().poll(cx));
            this.pending = None;
            match response {
                Ok(response) => {
                    let next_token = response.page_token.filter(|token| !token.is_empty());
                    if next_token
                        .as_ref()
                        .is_some_and(|token| !this.seen_tokens.insert(token.clone()))
                    {
                        this.done = true;
                        return Poll::Ready(Some(Err(Error::Runtime {
                            message: "Database listing response repeated a page_token".into(),
                        })));
                    }
                    this.page_token = next_token;
                    this.done = this.page_token.is_none();
                    this.names = response.databases.into_iter();
                }
                Err(error) => {
                    this.done = true;
                    return Poll::Ready(Some(Err(error)));
                }
            }
        }
    }
}

/// A backend that manages databases.
#[async_trait::async_trait]
pub trait Catalog: Send + Sync + std::fmt::Debug + 'static {
    /// Obtain deployment-wide authorization, if supported by this backend.
    fn authz(&self) -> Result<Arc<dyn crate::authz::Authorization>> {
        Err(crate::Error::NotSupported {
            message: crate::docs::DocLink::Authorization
                .append_to("Authorization administration is not supported by this catalog"),
        })
    }

    /// Catalog endpoint or location.
    fn uri(&self) -> &str;
    /// Create a database, or open it when `exist_ok` permits.
    async fn create_database(&self, request: CreateDatabaseRequest) -> Result<Arc<dyn Database>>;
    /// Drop a database, which must be empty unless the request cascades.
    async fn drop_database(&self, request: DropDatabaseRequest) -> Result<()>;
    /// List a page of database names.
    async fn list_databases(&self, request: ListDatabasesRequest) -> Result<ListDatabasesResponse>;
    /// Connect to an existing database by its logical name.
    async fn connect_database(&self, name: &str) -> Result<Arc<dyn Database>>;
}

/// A catalog connection that returns ordinary LanceDB database connections.
#[derive(Clone)]
pub struct CatalogConnection {
    catalog: Arc<dyn Catalog>,
    embedding_registry: Arc<dyn EmbeddingRegistry>,
}

impl fmt::Debug for CatalogConnection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CatalogConnection")
            .field("uri", &self.uri())
            .finish_non_exhaustive()
    }
}

impl CatalogConnection {
    /// Wrap a catalog implementation using the default in-memory embedding registry.
    pub fn new(catalog: Arc<dyn Catalog>) -> Self {
        Self {
            catalog,
            embedding_registry: Arc::new(MemoryRegistry::new()),
        }
    }

    /// Provide the registry used by databases opened through this connection.
    pub fn with_embedding_registry(mut self, registry: Arc<dyn EmbeddingRegistry>) -> Self {
        self.embedding_registry = registry;
        self
    }

    /// The catalog endpoint or location.
    pub fn uri(&self) -> &str {
        self.catalog.uri()
    }
    /// Obtain a handle sharing this catalog's deployment scope and credentials.
    pub fn authz(&self) -> Result<Arc<dyn crate::authz::Authorization>> {
        self.catalog.authz()
    }

    /// Access the underlying backend.
    pub fn catalog(&self) -> &Arc<dyn Catalog> {
        &self.catalog
    }
    /// Create a database; pass a name or [`CreateDatabaseRequest`] for additional options.
    pub async fn create_database(
        &self,
        request: impl Into<CreateDatabaseRequest>,
    ) -> Result<Connection> {
        Ok(Connection::new(
            self.catalog.create_database(request.into()).await?,
            self.embedding_registry.clone(),
        ))
    }

    /// Drop a database; pass a name or [`DropDatabaseRequest`] for options such as `cascade`.
    pub async fn drop_database(&self, request: impl Into<DropDatabaseRequest>) -> Result<()> {
        self.catalog.drop_database(request.into()).await
    }

    /// Iterate lazily over all database names, fetching more results as needed.
    ///
    /// `page_token` starts at a saved continuation token; `None` starts at the
    /// beginning. `page_limit` limits each REST response (not the whole stream);
    /// `None` uses the server default. Errors terminate the listing.
    ///
    /// ```
    /// # async fn example(catalog: &lancedb::catalog::CatalogConnection) -> lancedb::Result<()> {
    /// use futures::TryStreamExt;
    /// let mut names = catalog.list_databases(None, None);
    /// while let Some(name) = names.try_next().await? {
    ///     println!("{name}");
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub fn list_databases(
        &self,
        page_token: Option<String>,
        page_limit: Option<u32>,
    ) -> DatabaseNames {
        let seen_tokens = page_token
            .iter()
            .filter(|t| !t.is_empty())
            .cloned()
            .collect();
        DatabaseNames {
            catalog: self.catalog.clone(),
            names: Vec::new().into_iter(),
            page_token,
            page_limit,
            done: false,
            seen_tokens,
            pending: None,
        }
    }

    /// Connect to a database without creating it if it is missing.
    pub async fn connect_database(&self, name: impl AsRef<str>) -> Result<Connection> {
        Ok(Connection::new(
            self.catalog.connect_database(name.as_ref()).await?,
            self.embedding_registry.clone(),
        ))
    }
}

/// Configure a connection to a remote catalog.
#[cfg(feature = "remote")]
#[derive(Debug)]
pub struct ConnectCatalogBuilder {
    endpoint: String,
    options: crate::remote::RemoteCatalogOptions,
}

#[cfg(feature = "remote")]
impl ConnectCatalogBuilder {
    /// Start configuring a remote HTTP(S) catalog connection.
    pub fn new(endpoint: impl Into<String>) -> Self {
        Self {
            endpoint: endpoint.into(),
            options: Default::default(),
        }
    }
    /// Authenticate with an API key.
    pub fn api_key(mut self, key: impl Into<String>) -> Self {
        self.options.api_key = Some(key.into());
        self
    }
    /// Configure headers, TLS, timeouts, and other shared client settings.
    pub fn client_config(mut self, config: crate::remote::ClientConfig) -> Self {
        self.options.client_config = config;
        self
    }
    /// Set storage options inherited by the catalog's remote database connections.
    pub fn storage_options(
        mut self,
        options: impl IntoIterator<Item = (impl Into<String>, impl Into<String>)>,
    ) -> Self {
        self.options.storage_options.extend(
            options
                .into_iter()
                .map(|(key, value)| (key.into(), value.into())),
        );
        self
    }
    /// Set the SQL service endpoint inherited by database connections.
    ///
    /// Required to execute SQL when the catalog endpoint uses HTTPS. The SQL
    /// connection is initialized lazily, using the ordinary remote SQL client.
    pub fn sql_host_override(mut self, endpoint: impl Into<String>) -> Self {
        self.options.sql_host_override = Some(endpoint.into());
        self
    }
    /// Configure table read consistency for opened databases.
    pub fn read_consistency_interval(mut self, interval: std::time::Duration) -> Self {
        self.options.read_consistency_interval = Some(interval);
        self
    }
    /// Authenticate using OAuth; mutually exclusive with API keys and header providers.
    pub fn oauth_config(mut self, config: crate::remote::OAuthConfig) -> Self {
        self.options.oauth_config = Some(config);
        self
    }
    /// Connect to the server's root namespace. Database-scoped headers are omitted.
    pub async fn execute(self) -> Result<CatalogConnection> {
        Ok(CatalogConnection::new(Arc::new(
            crate::remote::RemoteCatalog::try_new(&self.endpoint, self.options)?,
        )))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use futures::StreamExt;

    use super::*;

    type ListDatabasesHandler =
        Box<dyn Fn(&ListDatabasesRequest) -> Result<ListDatabasesResponse> + Send + Sync>;

    struct MockCatalog {
        requests: Mutex<Vec<ListDatabasesRequest>>,
        handler: ListDatabasesHandler,
    }

    impl MockCatalog {
        fn new(
            handler: impl Fn(&ListDatabasesRequest) -> Result<ListDatabasesResponse>
            + Send
            + Sync
            + 'static,
        ) -> Arc<Self> {
            Arc::new(Self {
                requests: Mutex::new(Vec::new()),
                handler: Box::new(handler),
            })
        }

        fn requests(&self) -> Vec<Option<String>> {
            self.requests
                .lock()
                .unwrap()
                .iter()
                .map(|req| req.page_token.clone())
                .collect()
        }
    }

    impl fmt::Debug for MockCatalog {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.debug_struct("MockCatalog").finish_non_exhaustive()
        }
    }

    #[async_trait::async_trait]
    impl Catalog for MockCatalog {
        fn uri(&self) -> &str {
            "mock://catalog"
        }

        async fn create_database(
            &self,
            _request: CreateDatabaseRequest,
        ) -> Result<Arc<dyn Database>> {
            unreachable!("not used in list_databases tests")
        }

        async fn drop_database(&self, _request: DropDatabaseRequest) -> Result<()> {
            unreachable!("not used in list_databases tests")
        }

        async fn list_databases(
            &self,
            request: ListDatabasesRequest,
        ) -> Result<ListDatabasesResponse> {
            self.requests.lock().unwrap().push(request.clone());
            (self.handler)(&request)
        }

        async fn connect_database(&self, _name: &str) -> Result<Arc<dyn Database>> {
            unreachable!("not used in list_databases tests")
        }
    }

    #[tokio::test]
    async fn normal_multi_page_pagination() {
        let mock = MockCatalog::new(|request| {
            let (databases, page_token) = match request.page_token.as_deref() {
                None => (vec!["db1".into(), "db2".into()], Some("tok1".into())),
                Some("tok1") => (vec![], Some("tok2".into())),
                Some("tok2") => (vec!["db3".into()], Some(String::new())),
                other => panic!("unexpected page_token: {other:?}"),
            };
            Ok(ListDatabasesResponse {
                databases,
                page_token,
            })
        });
        let catalog = CatalogConnection::new(mock.clone());
        let mut names = catalog.list_databases(None, None);

        let mut collected = Vec::new();
        while let Some(item) = names.next().await {
            collected.push(item.unwrap());
        }
        assert_eq!(collected, vec!["db1", "db2", "db3"]);
        assert_eq!(names.page_token(), None);
        assert_eq!(names.num_page_results(), 0);
        assert!(names.next().await.is_none());
        assert_eq!(
            mock.requests(),
            vec![None, Some("tok1".into()), Some("tok2".into())]
        );
    }

    #[tokio::test]
    async fn empty_initial_token_is_not_treated_as_seen() {
        let mock = MockCatalog::new(|request| {
            let (databases, page_token) = match request.page_token.as_deref() {
                Some("") => (vec!["db1".into()], Some(String::new())),
                other => panic!("unexpected page_token: {other:?}"),
            };
            Ok(ListDatabasesResponse {
                databases,
                page_token,
            })
        });
        let catalog = CatalogConnection::new(mock.clone());
        let mut names = catalog.list_databases(Some(String::new()), None);

        assert_eq!(names.next().await.unwrap().unwrap(), "db1");
        assert_eq!(names.page_token(), None);
        assert!(names.next().await.is_none());
        assert_eq!(mock.requests(), vec![Some(String::new())]);
    }

    #[tokio::test]
    async fn echoed_initial_token_is_rejected() {
        let mock = MockCatalog::new(|request| {
            assert_eq!(request.page_token.as_deref(), Some("tok1"));
            Ok(ListDatabasesResponse {
                databases: vec!["db1".into()],
                page_token: Some("tok1".into()),
            })
        });
        let catalog = CatalogConnection::new(mock.clone());
        let mut names = catalog.list_databases(Some("tok1".into()), None);

        let err = names.next().await.unwrap().unwrap_err();
        assert!(
            matches!(err, Error::Runtime { ref message } if message == "Database listing response repeated a page_token"),
            "unexpected error: {err:?}"
        );
        assert_eq!(names.page_token(), Some("tok1"));
        assert_eq!(names.num_page_results(), 0);
        assert!(names.next().await.is_none());
        assert_eq!(mock.requests(), vec![Some("tok1".into())]);
    }

    #[tokio::test]
    async fn repeated_token_on_empty_page_is_rejected() {
        let mock = MockCatalog::new(|request| match request.page_token.as_deref() {
            None => Ok(ListDatabasesResponse {
                databases: vec!["db1".into()],
                page_token: Some("tok1".into()),
            }),
            Some("tok1") => Ok(ListDatabasesResponse {
                databases: vec![],
                page_token: Some("tok1".into()),
            }),
            other => panic!("unexpected page_token: {other:?}"),
        });
        let catalog = CatalogConnection::new(mock.clone());
        let mut names = catalog.list_databases(None, None);

        assert_eq!(names.next().await.unwrap().unwrap(), "db1");
        assert_eq!(names.page_token(), Some("tok1"));

        let err = names.next().await.unwrap().unwrap_err();
        assert!(
            matches!(err, Error::Runtime { ref message } if message == "Database listing response repeated a page_token"),
            "unexpected error: {err:?}"
        );
        assert_eq!(names.page_token(), Some("tok1"));
        assert_eq!(names.num_page_results(), 0);
        assert!(names.next().await.is_none());
        assert_eq!(mock.requests(), vec![None, Some("tok1".into())]);
    }

    #[tokio::test]
    async fn multi_page_token_cycle_is_rejected() {
        let mock = MockCatalog::new(|request| match request.page_token.as_deref() {
            None => Ok(ListDatabasesResponse {
                databases: vec!["db1".into()],
                page_token: Some("A".into()),
            }),
            Some("A") => Ok(ListDatabasesResponse {
                databases: vec!["db2".into()],
                page_token: Some("B".into()),
            }),
            Some("B") => Ok(ListDatabasesResponse {
                databases: vec!["db3".into()],
                page_token: Some("A".into()),
            }),
            other => panic!("unexpected page_token: {other:?}"),
        });
        let catalog = CatalogConnection::new(mock.clone());
        let mut names = catalog.list_databases(None, None);

        assert_eq!(names.next().await.unwrap().unwrap(), "db1");
        assert_eq!(names.page_token(), Some("A"));
        assert_eq!(names.next().await.unwrap().unwrap(), "db2");
        assert_eq!(names.page_token(), Some("B"));

        let err = names.next().await.unwrap().unwrap_err();
        assert!(
            matches!(err, Error::Runtime { ref message } if message == "Database listing response repeated a page_token"),
            "unexpected error: {err:?}"
        );
        assert_eq!(names.page_token(), Some("B"));
        assert_eq!(names.num_page_results(), 0);
        assert!(names.next().await.is_none());
        assert_eq!(
            mock.requests(),
            vec![None, Some("A".into()), Some("B".into())]
        );
    }
}
