// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use arrow_schema::DataType;
use lance::Dataset;
use lance::index::vector::utils::validate_distance_type_for;
use lance::index::{DatasetIndexExt, DatasetIndexInternalExt};
use lance_index::metrics::NoOpMetricsCollector;
use lance_index::pb::{VectorIndexDetails, VectorMetricType};
use lance_linalg::distance::DistanceType as LanceDistanceType;
use lance_table::format::IndexMetadata;
use prost::Message;

use crate::{DistanceType, Error, Result};

/// Diagnose an explicit metric that would leave a `fast_search` without a
/// covering index. Ordinary queries leave index selection and fallback to Lance.
pub(super) async fn check_metric(
    dataset: &Dataset,
    column: &str,
    vector_type: &DataType,
    element_type: &DataType,
    query_metric: DistanceType,
) -> Result<()> {
    // This is the scanner's cached listing. Index descriptions require a
    // fragment bitmap, which a searchable legacy segment may not have.
    let indices = dataset.load_indices().await?;
    check_index_metrics(
        dataset,
        column,
        vector_type,
        element_type,
        query_metric,
        &indices,
    )
    .await
}

async fn check_index_metrics(
    dataset: &Dataset,
    column: &str,
    vector_type: &DataType,
    element_type: &DataType,
    query_metric: DistanceType,
    indices: &[IndexMetadata],
) -> Result<()> {
    let fragments = dataset.fragment_bitmap();
    if fragments.is_empty() {
        return Ok(());
    }
    let column_id = dataset.schema().field_id(column)?;
    let covers_fragment = |index: &IndexMetadata| {
        index
            .fragment_bitmap
            .as_ref()
            .is_none_or(|bitmap| !bitmap.is_disjoint(fragments))
    };
    let index_has_coverage = |name: &str| {
        // Lance groups all segments of the chosen logical index by name.
        indices
            .iter()
            .any(|index| index.name == name && covers_fragment(index))
    };

    // Match the default selector in Lance's dataset/scanner/vector.rs. Its
    // listing already excludes unreadable types. Older writers can drop the
    // covering-field declaration, but the first field is still the vector key.
    let mut keyed_indices = indices
        .iter()
        .filter(|index| index.fields.first() == Some(&column_id));
    let default_index = keyed_indices.clone().next();
    let mut default_metric = None;
    let mut matching_index = None;
    let mut covering_metrics = Vec::new();
    for (position, index) in keyed_indices.clone().enumerate() {
        // A cosine query skips declared scalar indexes. An omitted metric uses
        // the very first keyed candidate, regardless of that exception.
        if query_metric == DistanceType::Cosine && !may_be_vector_index(index) {
            continue;
        }
        let metric = match metric_from_index_metadata(index) {
            Some(metric) => metric,
            None => dataset
                .open_vector_index(column, &index.uuid, &NoOpMetricsCollector)
                .await?
                .metric_type()
                .into(),
        };
        if position == 0 {
            default_metric = Some(metric);
        }
        if metric == query_metric {
            // Once Lance selects a metric match, it won't open later indexes
            // even when the selected logical index has no coverage.
            matching_index = Some(index);
            break;
        }
        if covers_fragment(index) && !covering_metrics.contains(&metric) {
            covering_metrics.push(metric);
        }
    }

    let reason = if let Some(index) = matching_index {
        if index_has_coverage(&index.name)
            || !keyed_indices.any(|index| may_be_vector_index(index) && covers_fragment(index))
        {
            return Ok(());
        }
        format!(
            "the first matching index '{}' covers no current fragments",
            index.name
        )
    } else {
        if covering_metrics.is_empty() {
            return Ok(());
        }
        let mut covering_metrics = covering_metrics
            .into_iter()
            .map(|metric| metric.to_string())
            .collect::<Vec<_>>();
        covering_metrics.sort_unstable();
        format!(
            "no covering vector index uses that metric. Covering indexes use {}",
            covering_metrics.join(", ")
        )
    };

    let mut message = format!(
        "Cannot use fast_search on column '{column}' with distance type {query_metric} because {reason}."
    );
    if let (Some(index), Some(metric)) = (default_index, default_metric)
        && index_has_coverage(&index.name)
        && validate_distance_type_for(metric.into(), element_type).is_ok()
    {
        message.push_str(&format!(
            " Omit distance_type or distanceType to use the default index metric ({metric})."
        ));
    }
    // The exact distance kernel also excludes Int8 multivectors.
    if validate_distance_type_for(query_metric.into(), element_type).is_ok()
        && !matches!(
            (vector_type, element_type),
            (DataType::List(_), DataType::Int8)
        )
    {
        message.push_str(&format!(
            " Remove fast_search for an exact scan with {query_metric}."
        ));
    }
    Err(Error::InvalidInput { message })
}

/// The metric of the first vector index on a column, which a search without a metric uses.
pub(super) async fn index_metric(dataset: &Dataset, column: &str) -> Result<Option<DistanceType>> {
    let column_id = dataset.schema().field_id(column)?;
    let indices = dataset.load_indices().await?;
    let Some(index) = indices
        .iter()
        .find(|index| index.fields.first() == Some(&column_id) && may_be_vector_index(index))
    else {
        return Ok(None);
    };
    if let Some(metric) = metric_from_index_metadata(index) {
        return Ok(Some(metric));
    }
    // Older indexes only have the metric in their files. An exact scan doesn't need
    // the index, so it still works if they can't be read.
    let opened = dataset
        .open_vector_index(column, &index.uuid, &NoOpMetricsCollector)
        .await;
    Ok(opened.ok().map(|index| index.metric_type().into()))
}

const LEGACY_VECTOR_DETAILS: &str = "lance.table.VectorIndexDetails";

fn has_metric_details(name: &str) -> bool {
    name.eq_ignore_ascii_case("lance.index.pb.VectorIndexDetails")
        || name.eq_ignore_ascii_case("lance.index.VectorIndexDetails")
}

pub(super) fn may_be_vector_index(index: &IndexMetadata) -> bool {
    index.index_details.as_ref().is_none_or(|details| {
        details.type_url.rsplit_once('/').is_some_and(|(_, name)| {
            has_metric_details(name) || name.eq_ignore_ascii_case(LEGACY_VECTOR_DETAILS)
        })
    })
}

pub(super) fn metric_from_index_metadata(index: &IndexMetadata) -> Option<DistanceType> {
    let details = index.index_details.as_ref()?;
    let (_, name) = details.type_url.rsplit_once('/')?;
    if details.value.is_empty() || !has_metric_details(name) {
        return None;
    }
    // Decode the value after recognizing the type name, including Lance's
    // pre-pb alias. The legacy table marker has no metric in its payload.
    let decoded = VectorIndexDetails::decode(details.value.as_slice()).ok()?;
    let metric = VectorMetricType::try_from(decoded.metric_type).ok()?;
    Some(LanceDistanceType::from(metric).into())
}

#[cfg(test)]
mod tests;
