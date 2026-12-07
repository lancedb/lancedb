// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::future::{Future, IntoFuture};
use std::pin::Pin;
use std::sync::Arc;

use crate::Result;
use crate::database::Database;

/// Configure dropping a table with [`super::Connection::drop_table`].
///
/// The builder implements [`IntoFuture`], so `connection.drop_table("t", &[]).await`
/// behaves as it always has. Where a [`Future`] is required, as with `join!` or
/// `tokio::spawn`, call [`IntoFuture::into_future`] or [`DropTableBuilder::execute`].
#[must_use = "the table is dropped only once this is awaited"]
pub struct DropTableBuilder {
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
            database,
            name,
            namespace_path,
            ignore_missing: false,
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
        self.ignore_missing = ignore_missing;
        self
    }

    /// Drop the table.
    pub async fn execute(self) -> Result<()> {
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

impl IntoFuture for DropTableBuilder {
    type Output = Result<()>;
    type IntoFuture = Pin<Box<dyn Future<Output = Self::Output> + Send>>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(self.execute())
    }
}

#[cfg(test)]
mod tests {
    use std::future::IntoFuture;

    use crate::connect;

    /// The builder converts into a future that works where a `Future` is required, not
    /// only with `.await`.
    #[tokio::test]
    async fn drop_table_converts_into_a_future() {
        let tmp_dir = tempfile::tempdir().unwrap();
        let conn = connect(tmp_dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();

        let (missing, ignored) = futures::join!(
            conn.drop_table("missing", &[]).into_future(),
            conn.drop_table("missing", &[])
                .ignore_missing(true)
                .into_future(),
        );
        assert!(matches!(missing, Err(crate::Error::TableNotFound { .. })));
        ignored.unwrap();

        tokio::spawn(
            conn.drop_table("missing", &[])
                .ignore_missing(true)
                .into_future(),
        )
        .await
        .unwrap()
        .unwrap();
    }
}
