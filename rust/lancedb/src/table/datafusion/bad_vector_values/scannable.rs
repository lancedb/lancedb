// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::sync::Arc;

use arrow_schema::SchemaRef;
use datafusion_execution::TaskContext;
use datafusion_physical_plan::{ExecutionPlan, execute_stream};
use futures::TryStreamExt;
use lance_datafusion::exec::OneShotExec;

use super::{handle_bad_vector_values, is_vector_or_multivector_field};
use crate::Error;
use crate::arrow::{
    SendableRecordBatchStream, SendableRecordBatchStreamExt, SimpleRecordBatchStream,
};
use crate::data::scannable::Scannable;
use crate::table::BadVectorValueHandling;

/// Wraps a [`Scannable`] so any stream read through it applies `handling` to
/// vector and multivector columns using [`handle_bad_vector_values`].
pub fn handle_bad_vector_values_scannable(
    inner: Box<dyn Scannable>,
    handling: BadVectorValueHandling,
) -> Box<dyn Scannable> {
    let schema = inner.schema();
    if !schema
        .fields()
        .iter()
        .any(|f| is_vector_or_multivector_field(f))
    {
        return inner;
    }
    Box::new(BadVectorValuesScannable {
        inner,
        schema,
        handling,
    })
}

struct BadVectorValuesScannable {
    inner: Box<dyn Scannable>,
    schema: SchemaRef,
    handling: BadVectorValueHandling,
}

impl Scannable for BadVectorValuesScannable {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn scan_as_stream(&mut self) -> SendableRecordBatchStream {
        let schema = self.schema.clone();
        let inner_stream = self.inner.scan_as_stream().into_df_stream();
        let plan: Arc<dyn ExecutionPlan> = Arc::new(OneShotExec::new(inner_stream));
        let wrapped = match handle_bad_vector_values(plan, self.handling)
            .and_then(|p| execute_stream(p, Arc::new(TaskContext::default())).map_err(Error::from))
        {
            Ok(stream) => stream,
            Err(err) => {
                return Box::pin(SimpleRecordBatchStream {
                    schema,
                    stream: futures::stream::once(std::future::ready(Err(err))),
                });
            }
        };
        Box::pin(SimpleRecordBatchStream {
            schema,
            stream: wrapped.map_err(Error::from),
        })
    }

    fn num_rows(&self) -> Option<usize> {
        self.inner.num_rows()
    }

    fn rescannable(&self) -> bool {
        self.inner.rescannable()
    }
}
