// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::sync::Arc;

use lancedb::SnippetGenerator as LanceSnippetGenerator;
use napi_derive::napi;

use crate::error::NapiErrorExt;

/// Native handle for building highlighted HTML excerpts from an FTS index snapshot.
#[napi]
pub struct NativeSnippetGenerator {
    inner: Arc<LanceSnippetGenerator>,
}

impl NativeSnippetGenerator {
    pub(crate) fn new(inner: LanceSnippetGenerator) -> Self {
        Self {
            inner: Arc::new(inner),
        }
    }
}

#[napi]
impl NativeSnippetGenerator {
    /// Generate an escaped HTML snippet with `<mark>` tags, or `None` if no match fits.
    #[napi(catch_unwind)]
    pub async fn snippet(&self, text: String) -> napi::Result<Option<String>> {
        let inner = Arc::clone(&self.inner);
        napi::bindgen_prelude::spawn_blocking(move || inner.snippet(&text))
            .await
            .map_err(|err| napi::Error::from_reason(err.to_string()))?
            .default_error()
    }
}
