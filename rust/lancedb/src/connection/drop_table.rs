// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use futures::future::BoxFuture;

use crate::Result;
use crate::database::Database;

/// Configure dropping a table with [`super::Connection::drop_table`].
///
/// The builder is itself a [`Future`], so `connection.drop_table("t", &[]).await`
/// behaves as it always has, and the builder can be passed anywhere a future is
/// expected.
#[must_use = "futures do nothing unless you `.await` or poll them"]
pub struct DropTableBuilder {
    request: Option<DropTableRequest>,
    in_flight: Option<BoxFuture<'static, Result<()>>>,
}

struct DropTableRequest {
    database: Arc<dyn Database>,
    name: String,
    namespace_path: Vec<String>,
    ignore_missing: bool,
}

impl DropTableBuilder {
    pub(super) fn new(
        database: Arc<dyn Database>,
        name: String,
        namespace_path: Vec<String>,
    ) -> Self {
        Self {
            request: Some(DropTableRequest {
                database,
                name,
                namespace_path,
                ignore_missing: false,
            }),
            in_flight: None,
        }
    }

    /// Succeed without error when the table does not exist.
    ///
    /// Defaults to false, which reports [`Error::TableNotFound`](crate::Error::TableNotFound)
    /// for a missing table. Older LanceDB Enterprise servers answer a drop of a missing table
    /// with success, so against them a missing table is never reported and this
    /// setting has no effect. On an Enterprise cluster that drops tables in the
    /// background, dropping a table again while the earlier drop is still
    /// cleaning up may succeed. Near the end of the cleanup it reports the table
    /// missing instead, even while the cleanup job still reports running.
    pub fn ignore_missing(mut self, ignore_missing: bool) -> Self {
        if let Some(request) = self.request.as_mut() {
            request.ignore_missing = ignore_missing;
        }
        self
    }

    /// Drop the table.
    pub async fn execute(self) -> Result<()> {
        self.await
    }
}

impl DropTableRequest {
    async fn execute(self) -> Result<()> {
        if self.ignore_missing {
            self.database
                .drop_table_if_exists(&self.name, &self.namespace_path)
                .await
        } else {
            self.database
                .drop_table(&self.name, &self.namespace_path)
                .await
        }
    }
}

impl Future for DropTableBuilder {
    type Output = Result<()>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = &mut *self;
        let in_flight = this.in_flight.get_or_insert_with(|| {
            let request = this
                .request
                .take()
                .expect("DropTableBuilder polled after completion");
            Box::pin(request.execute())
        });
        in_flight.as_mut().poll(cx)
    }
}

#[cfg(test)]
mod tests {
    use crate::connect;

    /// The builder is a plain future, so it works where a `Future` is required, not only
    /// with `.await`.
    #[tokio::test]
    async fn drop_table_is_a_future() {
        let tmp_dir = tempfile::tempdir().unwrap();
        let conn = connect(tmp_dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();

        let (missing, ignored) = futures::join!(
            conn.drop_table("missing", &[]),
            conn.drop_table("missing", &[]).ignore_missing(true),
        );
        assert!(matches!(missing, Err(crate::Error::TableNotFound { .. })));
        ignored.unwrap();

        tokio::spawn(conn.drop_table("missing", &[]).ignore_missing(true))
            .await
            .unwrap()
            .unwrap();
    }
}
