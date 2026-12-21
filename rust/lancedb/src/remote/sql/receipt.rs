// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use arrow_array::{Array, ArrayRef, LargeStringArray, RecordBatch, StringArray, StringViewArray};
use futures::TryStreamExt;

use crate::sql::Query;
use crate::{Error, Result};

/// The single row returned by a SQL job submission, after its stream completed successfully.
pub(in crate::remote) struct ReceiptRow(RecordBatch);

impl ReceiptRow {
    /// Empty batches carry no receipt data. Zero or multiple rows yield `None`.
    pub(in crate::remote) async fn read(query: &Query) -> Result<Option<Self>> {
        let mut reader = query.reader().await?;
        let mut receipt = None;
        let mut rows = 0usize;
        while let Some(batch) = reader.try_next().await? {
            rows = rows.saturating_add(batch.num_rows());
            if rows == 1 && batch.num_rows() == 1 {
                receipt = Some(Self(batch));
            }
        }
        Ok(receipt.filter(|_| rows == 1))
    }

    #[cfg(test)]
    pub(super) fn from_batch(batch: RecordBatch) -> Self {
        Self(batch)
    }

    pub(in crate::remote) fn column(&self, name: &str) -> Option<&ArrayRef> {
        self.0.column_by_name(name)
    }

    /// Reads row 0 of `name` across Arrow UTF-8 representations (`Utf8`, `LargeUtf8`, `Utf8View`).
    /// Returns `Ok(None)` when absent, `Ok(Some(None))` when null, and `Ok(Some(Some(value)))`
    /// when non-null.
    pub(in crate::remote) fn utf8_value(
        &self,
        name: &str,
        non_utf8_message: &str,
    ) -> Result<Option<Option<&str>>> {
        let Some(column) = self.column(name) else {
            return Ok(None);
        };
        if let Some(values) = column.as_any().downcast_ref::<StringArray>() {
            Ok(Some((!values.is_null(0)).then(|| values.value(0))))
        } else if let Some(values) = column.as_any().downcast_ref::<LargeStringArray>() {
            Ok(Some((!values.is_null(0)).then(|| values.value(0))))
        } else if let Some(values) = column.as_any().downcast_ref::<StringViewArray>() {
            Ok(Some((!values.is_null(0)).then(|| values.value(0))))
        } else {
            Err(Error::Runtime {
                message: non_utf8_message.into(),
            })
        }
    }

    /// An absent column or an empty string can represent a completed no-op.
    /// Each command decides whether its receipt permits that outcome.
    pub(in crate::remote) fn job_id(&self) -> Result<Option<&str>> {
        let Some(value) = self.utf8_value("job_id", "SQL job receipt job_id is not UTF-8")? else {
            return Ok(None);
        };
        let Some(id) = value else {
            return Err(Error::Runtime {
                message: "SQL job receipt contains a null job_id".into(),
            });
        };
        if id.is_empty() {
            Ok(None)
        } else if id.trim().is_empty() {
            Err(Error::Runtime {
                message: "SQL job receipt contains a blank job_id".into(),
            })
        } else {
            Ok(Some(id))
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::Int64Array;

    use super::*;

    fn receipt_with_column(name: &str, array: ArrayRef) -> ReceiptRow {
        ReceiptRow::from_batch(RecordBatch::try_from_iter([(name, array)]).unwrap())
    }

    fn utf8_arrays(value: Option<&str>) -> [ArrayRef; 3] {
        [
            Arc::new(StringArray::from(vec![value])),
            Arc::new(LargeStringArray::from(vec![value])),
            Arc::new(StringViewArray::from(vec![value])),
        ]
    }

    #[test]
    fn job_id_accepts_all_utf8_representations() {
        for array in utf8_arrays(Some("job-123")) {
            let row = receipt_with_column("job_id", array);
            assert_eq!(row.job_id().unwrap(), Some("job-123"));
        }
    }

    #[test]
    fn job_id_empty_string_returns_none() {
        for array in utf8_arrays(Some("")) {
            let row = receipt_with_column("job_id", array);
            assert_eq!(row.job_id().unwrap(), None);
        }
    }

    #[test]
    fn job_id_blank_string_returns_error() {
        for array in utf8_arrays(Some(" \t ")) {
            let row = receipt_with_column("job_id", array);
            let err = row.job_id().unwrap_err();
            assert_eq!(
                err.to_string(),
                "Runtime error: SQL job receipt contains a blank job_id"
            );
        }
    }

    #[test]
    fn job_id_null_returns_error() {
        for array in utf8_arrays(None) {
            let row = receipt_with_column("job_id", array);
            let err = row.job_id().unwrap_err();
            assert_eq!(
                err.to_string(),
                "Runtime error: SQL job receipt contains a null job_id"
            );
        }
    }

    #[test]
    fn job_id_absent_column_returns_none() {
        let row = receipt_with_column("other", Arc::new(StringArray::from(vec!["x"])));
        assert_eq!(row.job_id().unwrap(), None);
    }

    #[test]
    fn job_id_non_utf8_returns_error() {
        let row = receipt_with_column("job_id", Arc::new(Int64Array::from(vec![42])));
        let err = row.job_id().unwrap_err();
        assert_eq!(
            err.to_string(),
            "Runtime error: SQL job receipt job_id is not UTF-8"
        );
    }
}
