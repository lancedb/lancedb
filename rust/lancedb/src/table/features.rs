// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

//! The features of a table, and requests to change them.

use lance::dataset::{Dataset, FeatureChange};
use serde::{Deserialize, Serialize};

use crate::Result;

/// The features that a table has enabled.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableFeatures {
    /// The enabled features relative to the nearest edition, such as
    /// `16 +stable_row_ids`.
    pub features: String,
    /// The data file version that writes use by default, such as `2.2`.
    pub file_version: String,
    /// The first Lance version that supports every enabled feature, such as `16.0`.
    /// `None` when the Lance version that read the table does not know one of them.
    pub min_lance_version: Option<String>,
}

impl From<&Dataset> for TableFeatures {
    fn from(dataset: &Dataset) -> Self {
        Self {
            features: dataset.features().to_string(),
            file_version: dataset
                .manifest()
                .data_storage_format
                .lance_file_format()
                .to_string(),
            min_lance_version: dataset.features().min_lance_version(),
        }
    }
}

/// A request to change the features of a table. See
/// [`Table::update_features`](super::Table::update_features).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FeatureUpdate {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    edition: Option<String>,
    #[serde(default)]
    enable: Vec<String>,
    #[serde(default)]
    disable: Vec<String>,
}

impl FeatureUpdate {
    pub fn new() -> Self {
        Self::default()
    }

    /// Move the table to another edition. Extra features that it has are kept.
    pub fn edition(mut self, edition: impl Into<String>) -> Self {
        self.edition = Some(edition.into());
        self
    }

    /// Enable features by name. Features they depend on are enabled too.
    pub fn enable(mut self, features: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.enable.extend(features.into_iter().map(Into::into));
        self
    }

    /// Disable features by name. This fails for a feature that the table still uses,
    /// that belongs to its edition, or that can never be disabled.
    pub fn disable(mut self, features: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.disable.extend(features.into_iter().map(Into::into));
        self
    }

    /// Resolve the names. Fails if this version of Lance does not know one.
    pub fn to_lance(&self) -> Result<FeatureChange> {
        Ok(FeatureChange::parse(
            self.edition.as_deref(),
            &self.enable,
            &self.disable,
        )?)
    }
}

#[cfg(test)]
mod tests {
    use arrow_array::record_batch;
    use rstest::rstest;

    use super::*;
    use crate::database::CreateTableMode;
    use crate::{Connection, Error, connect, table::Table};

    async fn connection() -> Connection {
        connect("memory://").execute().await.unwrap()
    }

    async fn table(db: &Connection) -> Table {
        db.create_table("events", record_batch!(("id", Int32, [1, 2])).unwrap())
            .execute()
            .await
            .unwrap()
    }

    #[rstest]
    #[case(None, &[], None, "14", "2.2")]
    #[case(Some("16"), &["stable_row_ids"], None, "16 +stable_row_ids", "2.2")]
    #[case(Some("14"), &[], None, "14", "2.1")]
    // The connection's file version is a default, so the edition wins over it.
    #[case(Some("16"), &[], Some("2.1"), "16", "2.2")]
    #[case(None, &["stable_row_ids"], Some("2.1"), "14 +stable_row_ids", "2.1")]
    #[tokio::test]
    async fn create_with_features(
        #[case] edition: Option<&str>,
        #[case] features: &[&str],
        #[case] connection_version: Option<&str>,
        #[case] expected: &str,
        #[case] file_version: &str,
    ) {
        let mut db = connect("memory://");
        if let Some(version) = connection_version {
            db = db.storage_option("new_table_data_storage_version", version);
        }
        let db = db.execute().await.unwrap();
        let mut create = db
            .create_table("events", record_batch!(("id", Int32, [1, 2])).unwrap())
            .features(features.iter().copied());
        if let Some(edition) = edition {
            create = create.edition(edition);
        }
        let actual = create.execute().await.unwrap().features().await.unwrap();
        assert_eq!(actual.features, expected);
        assert_eq!(actual.file_version, file_version);
    }

    #[tokio::test]
    async fn request_options_win_over_the_edition_and_connection() {
        let db = connect("memory://")
            .storage_option("new_table_enable_stable_row_ids", "true")
            .execute()
            .await
            .unwrap();
        let table = db
            .create_table("events", record_batch!(("id", Int32, [1, 2])).unwrap())
            .edition("16")
            .storage_option("new_table_data_storage_version", "2.1")
            .execute()
            .await
            .unwrap();
        let actual = table.features().await.unwrap();
        assert_eq!(actual.features, "16 +stable_row_ids");
        assert_eq!(actual.file_version, "2.1");
    }

    #[tokio::test]
    async fn write_params_name_features_only_when_the_request_does_not() {
        let db = connect("memory://")
            .storage_option("new_table_data_storage_version", "2.1")
            .execute()
            .await
            .unwrap();
        let create = |name: &str| {
            db.create_table(name, record_batch!(("id", Int32, [1, 2])).unwrap())
                .write_options(crate::table::WriteOptions {
                    lance_write_params: Some(lance::dataset::WriteParams {
                        features: FeatureUpdate::new().edition("16").to_lance().unwrap(),
                        ..Default::default()
                    }),
                })
        };
        let table = create("from_params").execute().await.unwrap();
        let actual = table.features().await.unwrap();
        assert_eq!(actual.features, "16");
        assert_eq!(actual.file_version, "2.2");

        let both = create("from_both").features(["stable_row_ids"]);
        let error = both.execute().await.unwrap_err();
        assert!(error.to_string().contains("not both"), "{error}");
    }

    #[tokio::test]
    async fn overwrite_applies_the_edition() {
        let db = connection().await;
        let batch = || record_batch!(("id", Int32, [1, 2])).unwrap();
        let create = || db.create_table("events", batch());
        create().edition("14").execute().await.unwrap();
        let overwrite = || create().mode(CreateTableMode::Overwrite);

        let table = overwrite().edition("16").execute().await.unwrap();
        let actual = table.features().await.unwrap();
        assert_eq!(actual.features, "16");
        assert_eq!(actual.file_version, "2.2");

        let error = overwrite()
            .features(["stable_row_ids"])
            .execute()
            .await
            .unwrap_err();
        assert!(error.to_string().contains("update_features"), "{error}");
    }

    #[rstest]
    #[case::newer_edition(Some("16"), &[], Some("inline_deletions"))]
    #[case::extra_feature(None, &["stable_row_ids"], Some("stable_row_ids"))]
    #[case::unknown_edition(Some("15"), &[], Some("Unknown edition '15'"))]
    #[case::already_enabled(Some("14"), &["mixed_data_file_versions"], None)]
    #[case::none_named(None, &[], None)]
    #[tokio::test]
    async fn exist_ok_refuses_features_the_table_lacks(
        #[case] edition: Option<&str>,
        #[case] features: &[&str],
        #[case] refused: Option<&str>,
        #[values(false, true)] namespace: bool,
    ) {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_str().unwrap().to_string();
        let db = if namespace {
            crate::connect_namespace("dir", [("root".to_string(), root)].into())
                .execute()
                .await
        } else {
            connect(&root).execute().await
        }
        .unwrap();
        let create = || db.create_table("events", record_batch!(("id", Int32, [1, 2])).unwrap());
        create()
            .features(["mixed_data_file_versions"])
            .execute()
            .await
            .unwrap();

        let mut again = create()
            .mode(CreateTableMode::exist_ok(|request| request))
            .features(features.iter().copied());
        if let Some(edition) = edition {
            again = again.edition(edition);
        }
        match (again.execute().await, refused) {
            (Ok(_), None) => {}
            (Err(error), Some(expected)) => {
                assert!(error.to_string().contains(expected), "{error}")
            }
            (result, _) => panic!("unexpected {result:?}"),
        }
        let table = db.open_table("events").execute().await.unwrap();
        assert_eq!(
            table.features().await.unwrap().features,
            "14 +mixed_data_file_versions"
        );
    }

    #[tokio::test]
    async fn update_features_returns_the_new_state() {
        let db = connection().await;
        let table = table(&db).await;
        let updated = table
            .update_features(
                FeatureUpdate::new()
                    .edition("16")
                    .enable(["stable_row_ids"]),
            )
            .await
            .unwrap();
        assert_eq!(updated.features, "16 +stable_row_ids");
        assert_eq!(updated.min_lance_version.as_deref(), Some("16.0"));
        assert_eq!(table.features().await.unwrap(), updated);

        let reopened = db.open_table("events").execute().await.unwrap();
        assert_eq!(reopened.features().await.unwrap(), updated);
    }

    #[tokio::test]
    async fn unknown_and_permanent_features_are_refused() {
        let table = table(&connection().await).await;
        for (update, expected) in [
            (
                FeatureUpdate::new().enable(["row_lineage_v2"]),
                "Unknown feature 'row_lineage_v2'",
            ),
            (FeatureUpdate::new().edition("15"), "Unknown edition '15'"),
        ] {
            let error = table.update_features(update).await.unwrap_err();
            assert!(error.to_string().contains(expected), "{error}");
        }

        table
            .update_features(FeatureUpdate::new().enable(["stable_row_ids"]))
            .await
            .unwrap();
        let error = table
            .update_features(FeatureUpdate::new().disable(["stable_row_ids"]))
            .await
            .unwrap_err();
        assert!(error.to_string().contains("stable_row_ids"), "{error}");
    }

    #[tokio::test]
    async fn old_versions_are_read_only() {
        let table = table(&connection().await).await;
        table.checkout(1).await.unwrap();
        let error = table
            .update_features(FeatureUpdate::new().edition("16"))
            .await
            .unwrap_err();
        assert!(matches!(error, Error::InvalidInput { .. }), "{error}");
    }
}
