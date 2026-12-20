// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use lance_index::scalar::InvertedIndexParams;
use lance_index::scalar::inverted::query::collect_query_tokens;

use crate::{Error, Result};

/// A token produced by the tokenizer configured on a full-text search index.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FtsToken {
    /// The token text after the index tokenizer has applied its filters.
    pub text: String,
    /// The token position used by full-text query matching.
    pub position: u32,
}

/// Tokenize a full-text search query using an explicit FTS tokenizer configuration.
///
/// This does not require a table or FTS index. Use
/// [`crate::index::scalar::FtsIndexBuilder`] to supply the same tokenizer
/// options used when creating an FTS index.
/// The first use of a supported Jieba or Lindera tokenizer installs its default
/// dictionary. Set `LANCE_LANGUAGE_MODEL_HOME` to use your own model files.
pub fn tokenize(query: &str, params: &InvertedIndexParams) -> Result<Vec<FtsToken>> {
    if let Some(model) = crate::index::tokenizer_model::Model::for_params(params)? {
        model.ensure()?;
    }
    tokenize_with_params(query, params)
}

pub(super) fn tokenize_with_params(
    query: &str,
    params: &InvertedIndexParams,
) -> Result<Vec<FtsToken>> {
    let mut tokenizer = params.build().map_err(|err| Error::InvalidInput {
        message: format!("Failed to build tokenizer: {}", err),
    })?;
    let tokens = collect_query_tokens(query, &mut tokenizer);
    Ok((0..tokens.len())
        .map(|idx| FtsToken {
            text: tokens.get_token(idx).to_string(),
            position: tokens.position(idx),
        })
        .collect())
}

#[cfg(test)]
mod tests {
    use super::FtsToken;

    #[test]
    fn test_tokenize_uses_explicit_simple_tokenizer() {
        let params =
            crate::index::scalar::FtsIndexBuilder::default().base_tokenizer("simple".to_string());
        let tokens = crate::tokenize("Running in cafés", &params).unwrap();

        assert_eq!(
            tokens,
            vec![
                FtsToken {
                    text: "run".to_string(),
                    position: 0,
                },
                FtsToken {
                    text: "cafe".to_string(),
                    position: 2,
                },
            ]
        );
    }
}
